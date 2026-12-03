//! Measures LCOM4 (lack of cohesion of methods) for the structs of a Rust crate.
//!
//! For each struct, the methods with a `self` receiver are the nodes of a graph.
//! Two methods connect if they use the same field, or if one calls the other.
//! LCOM4 is the number of connected groups. README.md gives the rules and limits.

use proc_macro2::{Delimiter, TokenStream, TokenTree};
use std::cmp::Reverse;
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::path::{Path, PathBuf};
use syn::visit::{self, Visit};
use syn::{Expr, ImplItem, ImplItemFn, Item, Member};

const USAGE: &str = "usage: lcom4 <dir> [--accessors=exclude] [--traits] \
                     [--whole-self=all|ignore] [--top=N] [--detail=NAME]...";

/// The command line.
struct Args {
    root: PathBuf,
    /// The number of structs in the table.
    top: usize,
    /// The structs to print in detail, as `NAME` or `FILE:NAME`.
    detail: Vec<String>,
    rules: Rules,
}

/// The rules that the command line can change.
#[derive(Debug, Clone, Copy)]
struct Rules {
    /// Remove getters and setters, and give their field to their callers.
    exclude_accessors: bool,
    /// Also use the methods of trait impl blocks as nodes.
    include_traits: bool,
    /// A method that uses `self` as a whole value uses all fields.
    whole_self_uses_all_fields: bool,
}

/// One Rust file.
struct Source {
    /// The path relative to the scanned directory.
    path: String,
    text: String,
}

#[derive(Debug, Clone)]
struct StructDef {
    name: String,
    file: String,
    line: usize,
    /// The named fields, or "0", "1", ... for a tuple struct.
    fields: Vec<String>,
}

/// What one method body uses of `self`.
#[derive(Debug, Clone, Default)]
struct Usage {
    fields: BTreeSet<String>,
    /// The methods that the body calls on `self`.
    calls: BTreeSet<String>,
    /// True if the body uses `self` as a whole value, for example `helper(self)`.
    whole_self: bool,
}

/// A method with a `self` receiver.
#[derive(Debug, Clone)]
struct Method {
    name: String,
    file: String,
    line: usize,
    /// The trait of the impl block, if the block is a trait impl.
    trait_name: Option<String>,
    usage: Usage,
    /// The number of statements in the body.
    statements: usize,
}

/// The methods of one impl block.
struct ImplBlock {
    /// The last segment of the type, for example `Pager` for `impl Pager`.
    self_ty: String,
    file: String,
    trait_name: Option<String>,
    methods: Vec<Method>,
}

/// One connected group of methods.
struct Component {
    /// Indexes into `StructReport::methods`.
    methods: Vec<usize>,
    fields: BTreeSet<String>,
}

/// The LCOM4 result of one struct. LCOM4 is the number of components.
struct StructReport {
    def: StructDef,
    methods: Vec<Method>,
    /// From the largest component to the smallest.
    components: Vec<Component>,
    /// Indexes into `methods`: the methods that use no state. They are in no
    /// component.
    stateless: Vec<usize>,
}

impl StructReport {
    /// The number of methods in the second-largest component. A split needs two
    /// components, so this is the size of the smaller part of the best split.
    fn split(&self) -> usize {
        self.components.get(1).map_or(0, |c| c.methods.len())
    }

    /// The number of methods in the components.
    fn grouped_methods(&self) -> usize {
        self.methods.len() - self.stateless.len()
    }
}

fn main() {
    let args = match Args::parse(std::env::args().skip(1)) {
        Ok(args) => args,
        Err(message) => {
            eprintln!("{message}\n{USAGE}");
            std::process::exit(2);
        }
    };
    let sources = read_sources(&args.root);
    let reports = scan(&sources, args.rules);
    print_table(&reports, args.top);
    for name in &args.detail {
        print_detail(&reports, name);
    }
}

impl Args {
    fn parse(args: impl Iterator<Item = String>) -> Result<Self, String> {
        let mut root = None;
        let mut top = 30;
        let mut detail = vec![];
        let mut rules = Rules {
            exclude_accessors: false,
            include_traits: false,
            whole_self_uses_all_fields: true,
        };
        for arg in args {
            match arg.as_str() {
                "--accessors=exclude" => rules.exclude_accessors = true,
                "--traits" => rules.include_traits = true,
                "--whole-self=all" => rules.whole_self_uses_all_fields = true,
                "--whole-self=ignore" => rules.whole_self_uses_all_fields = false,
                _ => {
                    if let Some(n) = arg.strip_prefix("--top=") {
                        top = n.parse().map_err(|_| format!("not a number: {arg}"))?;
                    } else if let Some(name) = arg.strip_prefix("--detail=") {
                        detail.push(name.to_string());
                    } else if arg.starts_with("--") {
                        return Err(format!("unknown flag: {arg}"));
                    } else if root.replace(PathBuf::from(&arg)).is_some() {
                        return Err(format!("more than one directory: {arg}"));
                    }
                }
            }
        }
        let root = root.ok_or("no directory")?;
        Ok(Args {
            root,
            top,
            detail,
            rules,
        })
    }
}

/// Read every `.rs` file under `root`, in path order.
fn read_sources(root: &Path) -> Vec<Source> {
    let mut paths = vec![];
    walk(root, &mut paths);
    paths
        .iter()
        .map(|path| Source {
            path: path
                .strip_prefix(root)
                .unwrap_or(path)
                .to_string_lossy()
                .into_owned(),
            text: std::fs::read_to_string(path)
                .unwrap_or_else(|e| panic!("cannot read {}: {e}", path.display())),
        })
        .collect()
}

fn walk(dir: &Path, out: &mut Vec<PathBuf>) {
    let mut paths: Vec<PathBuf> = std::fs::read_dir(dir)
        .unwrap_or_else(|e| panic!("cannot read {}: {e}", dir.display()))
        .flatten()
        .map(|entry| entry.path())
        .collect();
    paths.sort();
    for path in paths {
        if path.is_dir() {
            walk(&path, out);
        } else if path.extension().is_some_and(|x| x == "rs") {
            out.push(path);
        }
    }
}

/// Compute the report of each struct that has fields, the worst first.
fn scan(sources: &[Source], rules: Rules) -> Vec<StructReport> {
    let mut structs = vec![];
    let mut impls = vec![];
    let mut parse_errors = 0;
    for source in sources {
        match syn::parse_file(&source.text) {
            Ok(file) => collect_items(&file.items, &source.path, &mut structs, &mut impls),
            Err(e) => {
                parse_errors += 1;
                eprintln!("cannot parse {}: {e}", source.path);
            }
        }
    }
    eprintln!(
        "files={} structs={} impls={} parse_errors={parse_errors}",
        sources.len(),
        structs.len(),
        impls.len()
    );
    let mut reports: Vec<StructReport> = methods_by_struct(&structs, &impls, rules.include_traits)
        .into_iter()
        .filter(|(index, _)| !structs[*index].fields.is_empty())
        .map(|(index, methods)| analyze_struct(structs[index].clone(), methods, rules))
        .collect();
    // The best candidates for a split first. A component with one method is a
    // weak signal, so the number of components alone is not a good order.
    reports.sort_by_key(|r| {
        let groups_of_two = r.components.iter().filter(|c| c.methods.len() >= 2);
        (
            Reverse(r.split()),
            Reverse(groups_of_two.count()),
            Reverse(r.grouped_methods()),
        )
    });
    reports
}

fn collect_items(
    items: &[Item],
    file: &str,
    structs: &mut Vec<StructDef>,
    impls: &mut Vec<ImplBlock>,
) {
    for item in items {
        match item {
            Item::Struct(s) => structs.push(StructDef {
                name: s.ident.to_string(),
                file: file.to_string(),
                line: s.ident.span().start().line,
                fields: struct_fields(&s.fields),
            }),
            Item::Impl(block) => {
                let Some(self_ty) = type_last_ident(&block.self_ty) else {
                    continue;
                };
                let trait_name = block
                    .trait_
                    .as_ref()
                    .and_then(|(_, path, _)| path.segments.last())
                    .map(|segment| segment.ident.to_string());
                let methods = block
                    .items
                    .iter()
                    .filter_map(|item| match item {
                        ImplItem::Fn(f) if f.sig.receiver().is_some() => {
                            Some(method_from(f, file, &self_ty, &trait_name))
                        }
                        _ => None,
                    })
                    .collect();
                impls.push(ImplBlock {
                    self_ty,
                    file: file.to_string(),
                    trait_name,
                    methods,
                });
            }
            Item::Mod(m) => {
                if let Some((_, items)) = &m.content {
                    collect_items(items, file, structs, impls);
                }
            }
            Item::Fn(f) => {
                // A function body can define structs and impl blocks too.
                let nested: Vec<Item> = f
                    .block
                    .stmts
                    .iter()
                    .filter_map(|stmt| match stmt {
                        syn::Stmt::Item(item) => Some(item.clone()),
                        _ => None,
                    })
                    .collect();
                collect_items(&nested, file, structs, impls);
            }
            _ => {}
        }
    }
}

fn struct_fields(fields: &syn::Fields) -> Vec<String> {
    match fields {
        syn::Fields::Named(named) => named
            .named
            .iter()
            .filter_map(|field| field.ident.as_ref())
            .map(|ident| ident.to_string())
            .collect(),
        syn::Fields::Unnamed(unnamed) => {
            (0..unnamed.unnamed.len()).map(|i| i.to_string()).collect()
        }
        syn::Fields::Unit => vec![],
    }
}

fn method_from(f: &ImplItemFn, file: &str, self_ty: &str, trait_name: &Option<String>) -> Method {
    let mut visitor = BodyVisitor {
        usage: Usage::default(),
        type_name: self_ty,
    };
    visitor.visit_block(&f.block);
    Method {
        name: f.sig.ident.to_string(),
        file: file.to_string(),
        line: f.sig.ident.span().start().line,
        trait_name: trait_name.clone(),
        usage: visitor.usage,
        statements: f.block.stmts.len(),
    }
}

fn type_last_ident(ty: &syn::Type) -> Option<String> {
    match ty {
        syn::Type::Path(p) => p.path.segments.last().map(|s| s.ident.to_string()),
        syn::Type::Reference(r) => type_last_ident(&r.elem),
        syn::Type::Paren(p) => type_last_ident(&p.elem),
        syn::Type::Group(g) => type_last_ident(&g.elem),
        _ => None,
    }
}

/// Records what one method body uses of `self`.
struct BodyVisitor<'a> {
    usage: Usage,
    /// The type of the impl block, for calls such as `Pager::f(self)`.
    type_name: &'a str,
}

impl<'ast> Visit<'ast> for BodyVisitor<'_> {
    fn visit_item(&mut self, _item: &'ast Item) {
        // `self` of the method is not in scope inside a nested item.
    }

    fn visit_expr_field(&mut self, node: &'ast syn::ExprField) {
        if is_self_expr(&node.base) {
            self.usage.fields.insert(member_name(&node.member));
            return;
        }
        visit::visit_expr_field(self, node);
    }

    fn visit_expr_method_call(&mut self, node: &'ast syn::ExprMethodCall) {
        if is_self_expr(&node.receiver) {
            self.usage.calls.insert(node.method.to_string());
            for arg in &node.args {
                self.visit_expr(arg);
            }
            return;
        }
        visit::visit_expr_method_call(self, node);
    }

    fn visit_expr_call(&mut self, node: &'ast syn::ExprCall) {
        // `Self::f(self, ..)` or `TypeName::f(self, ..)`.
        if let Expr::Path(p) = &*node.func {
            let segments: Vec<String> = p
                .path
                .segments
                .iter()
                .map(|s| s.ident.to_string())
                .collect();
            if let [ty, method] = segments.as_slice() {
                if (ty == "Self" || ty == self.type_name)
                    && node.args.first().is_some_and(is_self_expr)
                {
                    self.usage.calls.insert(method.clone());
                    for arg in node.args.iter().skip(1) {
                        self.visit_expr(arg);
                    }
                    return;
                }
            }
        }
        visit::visit_expr_call(self, node);
    }

    fn visit_expr_path(&mut self, node: &'ast syn::ExprPath) {
        if node.qself.is_none() && node.path.is_ident("self") {
            self.usage.whole_self = true;
        }
        visit::visit_expr_path(self, node);
    }

    fn visit_pat_struct(&mut self, node: &'ast syn::PatStruct) {
        // `let Self { a, b, .. } = self;` uses the fields `a` and `b`.
        if let [segment] = node.path.segments.iter().collect::<Vec<_>>().as_slice() {
            if segment.ident == "Self" || segment.ident == self.type_name {
                for field in &node.fields {
                    self.usage.fields.insert(member_name(&field.member));
                }
            }
        }
        visit::visit_pat_struct(self, node);
    }

    fn visit_macro(&mut self, node: &'ast syn::Macro) {
        // syn does not parse the arguments of a macro, so read their tokens.
        self.scan_macro_tokens(node.tokens.clone());
    }
}

impl BodyVisitor<'_> {
    /// Find `self.name(` (a call), `self.name` (a field) and `self` alone (a
    /// whole-value use) in the tokens of a macro.
    fn scan_macro_tokens(&mut self, tokens: TokenStream) {
        let tokens: Vec<TokenTree> = tokens.into_iter().collect();
        let is_punct = |i: usize, c: char| matches!(tokens.get(i), Some(TokenTree::Punct(p)) if p.as_char() == c);
        let mut i = 0;
        while i < tokens.len() {
            match &tokens[i] {
                TokenTree::Group(group) => self.scan_macro_tokens(group.stream()),
                TokenTree::Ident(ident) if ident == "self" => {
                    if is_punct(i + 1, ':') {
                        // `self::path`
                    } else if is_punct(i + 1, '.') {
                        let name = match tokens.get(i + 2) {
                            Some(TokenTree::Ident(name)) => Some(name.to_string()),
                            Some(TokenTree::Literal(index)) => Some(index.to_string()),
                            _ => None,
                        };
                        if let Some(name) = name {
                            let is_call = is_punct(i + 3, ':')
                                || matches!(tokens.get(i + 3), Some(TokenTree::Group(g)) if g.delimiter() == Delimiter::Parenthesis);
                            if is_call {
                                self.usage.calls.insert(name);
                            } else {
                                self.usage.fields.insert(name);
                            }
                            i += 3;
                            continue;
                        }
                        self.usage.whole_self = true;
                    } else {
                        self.usage.whole_self = true;
                    }
                }
                _ => {}
            }
            i += 1;
        }
    }
}

fn member_name(member: &Member) -> String {
    match member {
        Member::Named(ident) => ident.to_string(),
        Member::Unnamed(index) => index.index.to_string(),
    }
}

/// True for `self`, `*self`, `&self` and `(self)`.
fn is_self_expr(expr: &Expr) -> bool {
    match expr {
        Expr::Path(p) => p.qself.is_none() && p.path.is_ident("self"),
        Expr::Paren(p) => is_self_expr(&p.expr),
        Expr::Unary(u) if matches!(u.op, syn::UnOp::Deref(_)) => is_self_expr(&u.expr),
        Expr::Reference(r) => is_self_expr(&r.expr),
        _ => false,
    }
}

/// Give the methods of each impl block to the struct of the block, by index in
/// `structs`. The tool has no type information, so it finds the struct by name.
/// If two structs have the name, it takes the one in the file of the block, else
/// the one whose path shares the most directories with that file.
fn methods_by_struct(
    structs: &[StructDef],
    impls: &[ImplBlock],
    include_traits: bool,
) -> BTreeMap<usize, Vec<Method>> {
    let mut by_name: HashMap<&str, Vec<usize>> = HashMap::new();
    for (index, def) in structs.iter().enumerate() {
        by_name.entry(def.name.as_str()).or_default().push(index);
    }
    let mut methods: BTreeMap<usize, Vec<Method>> = BTreeMap::new();
    for block in impls {
        if block.trait_name.is_some() && !include_traits {
            continue;
        }
        let Some(candidates) = by_name.get(block.self_ty.as_str()) else {
            continue;
        };
        let index = candidates
            .iter()
            .copied()
            .find(|&i| structs[i].file == block.file)
            .or_else(|| {
                candidates
                    .iter()
                    .copied()
                    .max_by_key(|&i| common_prefix_len(&structs[i].file, &block.file))
            })
            .expect("each name in by_name has a struct");
        methods
            .entry(index)
            .or_default()
            .extend(block.methods.iter().cloned());
    }
    methods
}

fn common_prefix_len(a: &str, b: &str) -> usize {
    a.split('/')
        .zip(b.split('/'))
        .take_while(|(x, y)| x == y)
        .count()
}

fn analyze_struct(def: StructDef, mut methods: Vec<Method>, rules: Rules) -> StructReport {
    // A deref to another type can give `self.x` for a field that this struct
    // does not declare.
    for method in &mut methods {
        method
            .usage
            .fields
            .retain(|field| def.fields.contains(field));
    }
    mark_unknown_calls_as_whole_self(&mut methods);
    if rules.exclude_accessors {
        fold_accessors(&mut methods);
    }
    let stateless = stateless_methods(&methods);
    let components =
        connected_components(&def, &methods, &stateless, rules.whole_self_uses_all_fields);
    StructReport {
        def,
        methods,
        components,
        stateless,
    }
}

/// A call on `self` to a method that is not a node, for example `self.clone()`
/// or a trait method, can use any field. Count it as a use of `self` as a whole
/// value.
fn mark_unknown_calls_as_whole_self(methods: &mut [Method]) {
    let names: BTreeSet<String> = methods.iter().map(|m| m.name.clone()).collect();
    for method in methods {
        let calls = method.usage.calls.len();
        method.usage.calls.retain(|call| names.contains(call));
        if method.usage.calls.len() != calls {
            method.usage.whole_self = true;
        }
    }
}

/// Remove the getters and setters, and give their field to their callers.
/// Without this rule, each getter that no method calls is a group of its own.
/// A name is a getter or setter if one of its cfg copies is one, and each other
/// copy is one too or uses nothing of `self`.
fn fold_accessors(methods: &mut Vec<Method>) {
    let names: BTreeSet<String> = methods.iter().map(|m| m.name.clone()).collect();
    let mut accessors: HashMap<String, BTreeSet<String>> = HashMap::new();
    for name in names {
        let copies: Vec<&Method> = methods.iter().filter(|m| m.name == name).collect();
        if copies.iter().any(|m| is_accessor(m))
            && copies.iter().all(|m| is_accessor(m) || uses_nothing(m))
        {
            let fields = copies
                .iter()
                .flat_map(|m| m.usage.fields.iter().cloned())
                .collect();
            accessors.insert(name, fields);
        }
    }
    methods.retain(|m| !accessors.contains_key(&m.name));
    for method in methods.iter_mut() {
        let called: Vec<String> = method
            .usage
            .calls
            .iter()
            .filter(|call| accessors.contains_key(*call))
            .cloned()
            .collect();
        for name in called {
            method.usage.calls.remove(&name);
            method.usage.fields.extend(accessors[&name].iter().cloned());
        }
    }
}

/// One statement, one field, no call on `self` and no whole-value use.
fn is_accessor(method: &Method) -> bool {
    method.statements == 1
        && !method.usage.whole_self
        && method.usage.calls.is_empty()
        && method.usage.fields.len() == 1
}

fn uses_nothing(method: &Method) -> bool {
    !method.usage.whole_self && method.usage.calls.is_empty() && method.usage.fields.is_empty()
}

/// The methods that use no state: they use no field, do not use `self` as a
/// whole value, and call only such methods. They are candidates for associated
/// functions, not groups. The cfg copies of a method count as one method.
fn stateless_methods(methods: &[Method]) -> Vec<usize> {
    let mut uses_state: BTreeSet<&str> = methods
        .iter()
        .filter(|m| !m.usage.fields.is_empty() || m.usage.whole_self)
        .map(|m| m.name.as_str())
        .collect();
    loop {
        let callers: Vec<&str> = methods
            .iter()
            .filter(|m| !uses_state.contains(m.name.as_str()))
            .filter(|m| {
                m.usage
                    .calls
                    .iter()
                    .any(|c| uses_state.contains(c.as_str()))
            })
            .map(|m| m.name.as_str())
            .collect();
        if callers.is_empty() {
            break;
        }
        uses_state.extend(callers);
    }
    (0..methods.len())
        .filter(|&i| !uses_state.contains(methods[i].name.as_str()))
        .collect()
}

/// Two methods are in one component if they use the same field, if one calls
/// the other, or if they have the same name (cfg copies of one method). A
/// stateless method is in no component, so it cannot connect two methods.
fn connected_components(
    def: &StructDef,
    methods: &[Method],
    stateless: &[usize],
    whole_self_uses_all_fields: bool,
) -> Vec<Component> {
    let fields_of: Vec<BTreeSet<String>> = methods
        .iter()
        .map(|m| {
            if m.usage.whole_self && whole_self_uses_all_fields {
                def.fields.iter().cloned().collect()
            } else {
                m.usage.fields.clone()
            }
        })
        .collect();
    let grouped: Vec<usize> = (0..methods.len())
        .filter(|i| !stateless.contains(i))
        .collect();
    let mut by_name: HashMap<&str, Vec<usize>> = HashMap::new();
    for &i in &grouped {
        by_name.entry(methods[i].name.as_str()).or_default().push(i);
    }
    let mut users: HashMap<&str, Vec<usize>> = HashMap::new();
    for (i, fields) in fields_of.iter().enumerate() {
        for field in fields {
            users.entry(field.as_str()).or_default().push(i);
        }
    }
    let mut groups = UnionFind::new(methods.len());
    for same in users.values().chain(by_name.values()) {
        for pair in same.windows(2) {
            groups.union(pair[0], pair[1]);
        }
    }
    for (i, method) in methods.iter().enumerate() {
        for callee in method
            .usage
            .calls
            .iter()
            .filter_map(|c| by_name.get(c.as_str()))
        {
            for &j in callee {
                groups.union(i, j);
            }
        }
    }
    let mut members: BTreeMap<usize, Vec<usize>> = BTreeMap::new();
    for &i in &grouped {
        members.entry(groups.find(i)).or_default().push(i);
    }
    let mut components: Vec<Component> = members
        .into_values()
        .map(|methods| Component {
            fields: methods
                .iter()
                .flat_map(|&i| fields_of[i].iter().cloned())
                .collect(),
            methods,
        })
        .collect();
    // Equal sizes keep the order of their first method, so that each run prints
    // the same order.
    components.sort_by_key(|c| (std::cmp::Reverse(c.methods.len()), c.methods[0]));
    components
}

struct UnionFind(Vec<usize>);

impl UnionFind {
    fn new(len: usize) -> Self {
        Self((0..len).collect())
    }

    fn find(&mut self, i: usize) -> usize {
        if self.0[i] != i {
            let root = self.find(self.0[i]);
            self.0[i] = root;
        }
        self.0[i]
    }

    fn union(&mut self, a: usize, b: usize) {
        let (a, b) = (self.find(a), self.find(b));
        if a != b {
            self.0[a] = b;
        }
    }
}

fn print_table(reports: &[StructReport], top: usize) {
    println!(
        "{:>5} {:>5} {:>7} {:>6} {:>9}  struct",
        "split", "LCOM4", "methods", "fields", "stateless"
    );
    for report in reports.iter().take(top) {
        println!(
            "{:>5} {:>5} {:>7} {:>6} {:>9}  {} ({}:{})",
            report.split(),
            report.components.len(),
            report.grouped_methods(),
            report.def.fields.len(),
            report.stateless.len(),
            report.def.name,
            report.def.file,
            report.def.line
        );
    }
}

/// Print each component of the structs called `name` (or `file:name`), with the
/// fields and calls of each method.
fn print_detail(reports: &[StructReport], name: &str) {
    let matches: Vec<&StructReport> = reports
        .iter()
        .filter(|r| r.def.name == name || format!("{}:{}", r.def.file, r.def.name) == name)
        .collect();
    if matches.is_empty() {
        eprintln!("no struct with fields and methods is called {name}");
    }
    for report in matches {
        let def = &report.def;
        println!(
            "\n=== {} ({}:{}) split={} LCOM4={} methods={} fields={}",
            def.name,
            def.file,
            def.line,
            report.split(),
            report.components.len(),
            report.grouped_methods(),
            def.fields.len()
        );
        let stateless: Vec<&String> = report
            .stateless
            .iter()
            .map(|&i| &report.methods[i].name)
            .collect();
        println!("stateless methods: {stateless:?}");
        let used: BTreeSet<&String> = report.components.iter().flat_map(|c| &c.fields).collect();
        let unused: Vec<&String> = def.fields.iter().filter(|f| !used.contains(f)).collect();
        println!("fields used by no method: {unused:?}");
        for (i, component) in report.components.iter().enumerate() {
            println!(
                "-- component {i}: {} methods, fields {:?}",
                component.methods.len(),
                component.fields
            );
            for &m in &component.methods {
                let method = &report.methods[m];
                let trait_name = method
                    .trait_name
                    .as_ref()
                    .map(|t| format!(" [impl {t}]"))
                    .unwrap_or_default();
                let whole_self = if method.usage.whole_self {
                    " WHOLE_SELF"
                } else {
                    ""
                };
                println!(
                    "     {}{trait_name} ({}:{}) fields={:?} calls={:?}{whole_self}",
                    method.name, method.file, method.line, method.usage.fields, method.usage.calls
                );
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const DEFAULT: Rules = Rules {
        exclude_accessors: false,
        include_traits: false,
        whole_self_uses_all_fields: true,
    };
    const NO_ACCESSORS: Rules = Rules {
        exclude_accessors: true,
        ..DEFAULT
    };

    /// The LCOM4 of the struct `S` in one file.
    fn lcom4(text: &str, rules: Rules) -> usize {
        let reports = scan_files(&[("lib.rs", text)], rules);
        let report = reports.iter().find(|r| r.def.name == "S");
        report.map_or(0, |r| r.components.len())
    }

    fn scan_files(files: &[(&str, &str)], rules: Rules) -> Vec<StructReport> {
        let sources: Vec<Source> = files
            .iter()
            .map(|(path, text)| Source {
                path: path.to_string(),
                text: text.to_string(),
            })
            .collect();
        scan(&sources, rules)
    }

    #[test]
    fn methods_on_disjoint_fields_form_two_groups() {
        let text = "
            struct S { a: u32, b: u32 }
            impl S {
                fn set_a(&mut self) { self.a = 1; self.a += 1; }
                fn get_a(&self) -> u32 { self.a }
                fn set_b(&mut self) { self.b = 1; self.b += 1; }
                fn get_b(&self) -> u32 { self.b }
            }";
        assert_eq!(lcom4(text, DEFAULT), 2);
    }

    #[test]
    fn a_call_joins_two_groups() {
        let text = "
            struct S { a: u32, b: u32 }
            impl S {
                fn f(&self) -> u32 { self.a + self.g() }
                fn g(&self) -> u32 { self.b }
            }";
        assert_eq!(lcom4(text, DEFAULT), 1);
    }

    #[test]
    fn getters_are_not_groups_of_their_own() {
        let text = "
            struct S { a: u32, b: u32, c: u32 }
            impl S {
                fn a(&self) -> u32 { self.a }
                fn b(&self) -> u32 { self.b }
                fn total(&self) -> u32 { let x = self.c; x + self.c }
            }";
        assert_eq!(lcom4(text, DEFAULT), 3);
        assert_eq!(lcom4(text, NO_ACCESSORS), 1);
    }

    #[test]
    fn a_call_to_a_getter_uses_its_field() {
        let text = "
            struct S { a: u32, b: u32 }
            impl S {
                fn a(&self) -> u32 { self.a }
                fn f(&self) -> u32 { let x = self.a(); x + 1 }
                fn g(&self) -> u32 { let y = self.a; y + 1 }
                fn h(&self) -> u32 { let z = self.b; z + 1 }
            }";
        assert_eq!(lcom4(text, NO_ACCESSORS), 2);
    }

    #[test]
    fn cfg_copies_of_a_method_are_one_node() {
        let text = "
            struct S { a: u32 }
            impl S {
                #[cfg(unix)]
                fn f(&self) -> u32 { let x = self.a; x }
                #[cfg(not(unix))]
                fn f(&self) -> u32 { 0 }
                fn g(&self) -> u32 { let y = self.a; y }
            }";
        assert_eq!(lcom4(text, DEFAULT), 1);
    }

    #[test]
    fn fields_and_calls_in_macro_arguments_count() {
        let text = r#"
            struct S { a: u32, b: u32 }
            impl S {
                fn f(&self) { assert!(self.a > 0 && self.h() > 0); }
                fn g(&self) { println!("{}", self.a); }
                fn h(&self) -> u32 { self.b }
            }"#;
        assert_eq!(lcom4(text, DEFAULT), 1);
    }

    #[test]
    fn a_whole_value_use_of_self_uses_all_fields() {
        let text = "
            struct S { a: u32, b: u32 }
            fn helper(_: &S) {}
            impl S {
                fn f(&self) -> u32 { self.a }
                fn g(&self) -> u32 { self.b }
                fn h(&self) { helper(self) }
            }";
        assert_eq!(lcom4(text, DEFAULT), 1);
        let ignore = Rules {
            whole_self_uses_all_fields: false,
            ..DEFAULT
        };
        assert_eq!(lcom4(text, ignore), 3);
    }

    #[test]
    fn a_call_to_a_method_that_is_not_a_node_uses_all_fields() {
        let text = "
            #[derive(Clone)]
            struct S { a: u32, b: u32 }
            impl S {
                fn f(&self) -> u32 { self.a }
                fn g(&self) -> u32 { self.b }
                fn h(&self) -> S { self.clone() }
            }";
        assert_eq!(lcom4(text, DEFAULT), 1);
    }

    #[test]
    fn trait_methods_are_nodes_only_with_the_traits_rule() {
        let text = r#"
            struct S { a: u32, b: u32 }
            impl S {
                fn f(&self) -> u32 { self.a }
            }
            impl std::fmt::Display for S {
                fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
                    write!(f, "{}", self.b)
                }
            }"#;
        assert_eq!(lcom4(text, DEFAULT), 1);
        let with_traits = Rules {
            include_traits: true,
            ..DEFAULT
        };
        assert_eq!(lcom4(text, with_traits), 2);
    }

    #[test]
    fn an_impl_block_goes_to_the_struct_in_its_file() {
        let x = "
            struct S { a: u32, b: u32 }
            impl S {
                fn f(&self) -> u32 { self.a }
                fn g(&self) -> u32 { self.b }
            }";
        let y = "
            struct S { c: u32 }
            impl S {
                fn h(&self) -> u32 { self.c }
            }";
        let reports = scan_files(&[("a/x.rs", x), ("b/y.rs", y)], DEFAULT);
        let lcom4_in = |file: &str| {
            let report = reports.iter().find(|r| r.def.file == file).unwrap();
            (report.methods.len(), report.components.len())
        };
        assert_eq!(lcom4_in("a/x.rs"), (2, 2));
        assert_eq!(lcom4_in("b/y.rs"), (1, 1));
    }

    #[test]
    fn stateless_methods_are_not_groups_and_do_not_join_groups() {
        let text = r#"
            struct S { a: u32, b: u32 }
            impl S {
                fn f(&self) -> u32 { self.a + self.k() }
                fn g(&self) -> u32 { self.b + self.k() }
                fn h(&self) -> u32 { self.g() }
                fn k(&self) -> u32 { self.one() }
                fn one(&self) -> u32 { 1 }
                fn name(&self) -> &str { "s" }
            }"#;
        let reports = scan_files(&[("lib.rs", text)], DEFAULT);
        let report = &reports[0];
        let stateless: Vec<&str> = report
            .stateless
            .iter()
            .map(|&i| report.methods[i].name.as_str())
            .collect();
        assert_eq!(stateless, ["k", "one", "name"]);
        let groups: Vec<usize> = report.components.iter().map(|c| c.methods.len()).collect();
        assert_eq!(groups, [2, 1]);
    }

    #[test]
    fn structs_rank_by_the_second_largest_group() {
        // `Many` has 4 groups of 1 method. `Two` has 2 groups of 2 methods.
        let text = "
            struct Many { a: u32, b: u32, c: u32, d: u32 }
            impl Many {
                fn a(&mut self) { self.a += 1; }
                fn b(&mut self) { self.b += 1; }
                fn c(&mut self) { self.c += 1; }
                fn d(&mut self) { self.d += 1; }
            }
            struct Two { a: u32, b: u32 }
            impl Two {
                fn a1(&mut self) { self.a += 1; }
                fn a2(&mut self) { self.a += 2; }
                fn b1(&mut self) { self.b += 1; }
                fn b2(&mut self) { self.b += 2; }
            }";
        let reports = scan_files(&[("lib.rs", text)], DEFAULT);
        let order: Vec<(&str, usize, usize)> = reports
            .iter()
            .map(|r| (r.def.name.as_str(), r.split(), r.components.len()))
            .collect();
        assert_eq!(order, [("Two", 2, 2), ("Many", 1, 4)]);
    }
}
