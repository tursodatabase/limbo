//! Measures LCOM4 (lack of cohesion of methods) for the structs of a Rust crate.
//!
//! For each struct, the nodes of a graph are its methods with a `self` receiver,
//! and the functions that read its fields through a parameter. Two nodes connect
//! if they use the same field, or if one calls the other. LCOM4 is the number of
//! connected groups. README.md gives the rules and limits.
//!
//! With `--clumps`, the tool finds data clumps instead. See `clumps.rs`.

mod clumps;

use proc_macro2::{Delimiter, Ident, TokenStream, TokenTree};
use std::cmp::Reverse;
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::path::{Path, PathBuf};
use syn::visit::{self, Visit};
use syn::{Expr, ImplItem, ImplItemFn, Item, Member};

const USAGE: &str = "usage: lcom4 <dir> [--accessors=exclude|include] [--traits=all|none] \
                     [--skip-trait=NAME]... [--whole-self=opaque|all] \
                     [--free-fns=module|all|none] [--hub=PERCENT] [--top=N] \
                     [--detail=NAME]... [--format=table|json]\n       \
                     lcom4 <dir> --clumps [--min-items=N] [--min-places=N] \
                     [--variants=exclude|include] [--tests=exclude|include] \
                     [--sort=items|saved|fixes] \
                     [--top=N] [--detail=RANK|ITEM]... [--format=table|json]";

/// The calls on `self` that use no field: the methods of `Clone`, `Debug`,
/// `Display`, `PartialEq`, `PartialOrd`, `Ord`, `Hash` and `Drop`, and of their
/// blanket impls. With a receiver `self: &Arc<Self>`, `self.clone()` clones the
/// `Arc`. A derived `Clone` copies all fields, and this tells nothing about the
/// groups.
const BOILERPLATE_METHODS: &[&str] = &[
    "clone",
    "clone_from",
    "to_owned",
    "fmt",
    "to_string",
    "eq",
    "ne",
    "partial_cmp",
    "lt",
    "le",
    "gt",
    "ge",
    "cmp",
    "max",
    "min",
    "clamp",
    "hash",
    "drop",
];

/// The traits whose methods are not nodes. Their methods often use all fields,
/// so they connect all groups. `Drop` is the destructor. Constructors are not
/// nodes either, because they have no `self` receiver.
const SKIPPED_TRAITS: &[&str] = &[
    "Debug",
    "Display",
    "Clone",
    "PartialEq",
    "PartialOrd",
    "Ord",
    "Hash",
    "Drop",
];

/// With `--hub`, a struct with fewer grouped nodes has no hub fields. In a
/// small struct, a field that most nodes use is the main field of the struct.
/// It is not a hub that connects unrelated jobs.
const HUB_MIN_NODES: usize = 20;

/// The command line.
struct Args {
    root: PathBuf,
    /// The number of structs in the table.
    top: usize,
    /// The structs to print in detail, as `NAME` or `FILE:NAME`.
    detail: Vec<String>,
    /// Print all structs as JSON, not the table and the details.
    json: bool,
    rules: Rules,
    /// Find data clumps, not the LCOM4 of the structs.
    clumps: bool,
    clump_rules: clumps::ClumpRules,
}

/// The rules that the command line can change.
#[derive(Debug, Clone)]
struct Rules {
    /// Remove getters and setters, and give their field to their callers.
    exclude_accessors: bool,
    /// Use the methods of trait impl blocks as nodes, except the methods of the
    /// traits in `skip_traits`.
    include_traits: bool,
    /// The traits whose methods are not nodes. A call to one of their methods
    /// uses nothing.
    skip_traits: BTreeSet<String>,
    /// A use of `self` that the tool cannot resolve, for example `helper(self)`,
    /// uses all fields. Without this rule, such a use gives no edge.
    opaque_uses_all_fields: bool,
    free_fns: FreeFns,
    /// With `Some(p)`, a field that more than `p` percent of the grouped nodes
    /// use is a hub, if the struct has `HUB_MIN_NODES` grouped nodes or more.
    /// A hub field does not connect nodes.
    hub_percent: Option<usize>,
}

/// The functions, other than the methods of the struct, that are nodes. Such a
/// function is a node only if it reads a field of the struct, or calls one of
/// its methods, through a parameter.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum FreeFns {
    /// The functions in the module of the struct or in a child module. Only this
    /// code can read the private fields of the struct.
    Module,
    /// The functions in all modules.
    All,
    /// No function.
    Off,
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

/// What one body uses of its subject: `self` in a method, or a parameter in a
/// function. The comments of the fields use `self` for the subject.
#[derive(Debug, Clone, Default)]
struct Usage {
    /// The fields that the body uses: `self.f`, or `f` in `let Self { f, .. } = self`.
    fields: BTreeSet<String>,
    /// The methods that the body calls on `self`: `self.m(..)` or `Self::m(self, ..)`.
    calls: BTreeSet<String>,
    /// The functions, and the methods of other values, that get `self` as an
    /// argument: `f(self)` or `x.m(&self)`.
    passes: BTreeSet<String>,
    /// True if the body uses `self` as a whole value in another way, for example
    /// `*self = ..` or `return self`.
    bare: bool,
}

/// A function body that uses a struct: a method of the struct, or a function
/// that gets the struct as a parameter.
#[derive(Debug, Clone)]
struct Body {
    name: String,
    file: String,
    line: usize,
    kind: Kind,
    usage: Usage,
    /// The number of statements in the body.
    statements: usize,
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum Kind {
    /// A method of an inherent impl block of the struct.
    Inherent,
    /// A method of a trait impl block of the struct.
    Trait(String),
    /// A function, or a method of another type, that gets the struct as the
    /// parameter `param`. `owner` is the type of its impl block, if it has one.
    Function {
        owner: Option<String>,
        param: String,
    },
}

impl Body {
    /// The value that the body uses: `self`, or the parameter of a function.
    fn subject(&self) -> &str {
        match &self.kind {
            Kind::Function { param, .. } => param,
            _ => "self",
        }
    }

    /// The name, with the trait or the impl type, for example `Iterator::next`
    /// or `fn Program::step`.
    fn label(&self) -> String {
        match &self.kind {
            Kind::Inherent => self.name.clone(),
            Kind::Trait(t) => format!("{t}::{}", self.name),
            Kind::Function {
                owner: Some(owner), ..
            } => format!("fn {owner}::{}", self.name),
            Kind::Function { owner: None, .. } => format!("fn {}", self.name),
        }
    }
}

/// The methods of one impl block.
struct ImplBlock {
    /// The last segment of the type, for example `Pager` for `impl Pager`.
    self_ty: String,
    file: String,
    methods: Vec<Body>,
}

/// A function, or a method of another type, that reads a field of a struct, or
/// calls a method, through a parameter.
struct ParamUse {
    /// The struct name of the type of the parameter, for example `Pager` for
    /// `&Pager`.
    type_name: String,
    body: Body,
}

/// What the tool collects from the files.
#[derive(Default)]
struct Items {
    structs: Vec<StructDef>,
    impls: Vec<ImplBlock>,
    param_uses: Vec<ParamUse>,
}

/// A node of the graph: a method or a function, and its copies. A struct can
/// have two copies of a method, each with its own `cfg` attribute, for example a
/// stub for builds without a feature.
struct Node {
    /// The copies of the method or function. There is at least one.
    copies: Vec<Body>,
    /// The fields that the node uses. With `--accessors=exclude`, this includes
    /// the fields of the getters and setters that the node calls.
    fields: BTreeSet<String>,
    /// Indexes into `StructReport::nodes`: the nodes that this node calls.
    calls: BTreeSet<usize>,
    /// The uses of `self` that the tool cannot resolve, for example `helper(self)`.
    opaque: BTreeSet<String>,
    role: Role,
}

impl Node {
    fn name(&self) -> &str {
        &self.copies[0].name
    }

    fn label(&self) -> String {
        self.copies[0].label()
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Role {
    /// The node is in a component.
    Grouped,
    /// A getter or a setter, with `--accessors=exclude`. The nodes that call it
    /// use its field.
    Accessor,
    /// The node uses no field, does not call a node that uses one, and has no
    /// opaque use. It is a candidate for an associated function.
    Stateless,
    /// The node uses no field and does not call a node that uses one, but it
    /// has an opaque use, or calls a node that has one.
    Opaque,
    /// With `--hub`, the node uses only hub fields, and calls only nodes that do.
    HubOnly,
}

/// One connected group of nodes.
struct Component {
    /// Indexes into `StructReport::nodes`.
    nodes: Vec<usize>,
    fields: BTreeSet<String>,
}

/// The LCOM4 result of one struct. LCOM4 is the number of components.
struct StructReport {
    def: StructDef,
    nodes: Vec<Node>,
    /// From the largest component to the smallest.
    components: Vec<Component>,
    hub_fields: BTreeSet<String>,
}

impl StructReport {
    /// The number of nodes in the second-largest component. A split needs two
    /// components, so this is the size of the smaller part of the best split.
    fn split(&self) -> usize {
        self.components.get(1).map_or(0, |c| c.nodes.len())
    }

    fn count(&self, role: Role) -> usize {
        self.nodes.iter().filter(|n| n.role == role).count()
    }

    /// The number of nodes with an opaque use. A high number means that the tool
    /// did not see much of how the methods use `self`.
    fn opaque_nodes(&self) -> usize {
        self.nodes.iter().filter(|n| !n.opaque.is_empty()).count()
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
    if args.clumps {
        let scan = clumps::scan(&sources, &args.clump_rules);
        if args.json {
            clumps::print_json(&scan);
            return;
        }
        clumps::print_table(&scan, args.top);
        for selector in &args.detail {
            clumps::print_detail(&scan, selector);
        }
        return;
    }
    let reports = scan(&sources, &args.rules);
    if args.json {
        print_json(&reports);
        return;
    }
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
        let mut json = false;
        let mut rules = Rules::default();
        let mut clumps = false;
        let mut clump_rules = clumps::ClumpRules::default();
        for arg in args {
            match arg.as_str() {
                "--clumps" => clumps = true,
                "--variants=exclude" => clump_rules.variants = false,
                "--variants=include" => clump_rules.variants = true,
                "--tests=exclude" => clump_rules.tests = false,
                "--tests=include" => clump_rules.tests = true,
                "--sort=saved" => clump_rules.sort = clumps::ClumpSort::Saved,
                "--sort=items" => clump_rules.sort = clumps::ClumpSort::Items,
                "--sort=fixes" => clump_rules.sort = clumps::ClumpSort::Fixes,
                "--accessors=exclude" => rules.exclude_accessors = true,
                "--accessors=include" => rules.exclude_accessors = false,
                "--format=table" => json = false,
                "--format=json" => json = true,
                "--traits=all" => rules.skip_traits.clear(),
                "--traits=none" => rules.include_traits = false,
                "--whole-self=opaque" => rules.opaque_uses_all_fields = false,
                "--whole-self=all" => rules.opaque_uses_all_fields = true,
                "--free-fns=module" => rules.free_fns = FreeFns::Module,
                "--free-fns=all" => rules.free_fns = FreeFns::All,
                "--free-fns=none" => rules.free_fns = FreeFns::Off,
                _ => {
                    if let Some(n) = arg.strip_prefix("--top=") {
                        top = n.parse().map_err(|_| format!("not a number: {arg}"))?;
                    } else if let Some(name) = arg.strip_prefix("--detail=") {
                        detail.push(name.to_string());
                    } else if let Some(n) = arg.strip_prefix("--min-items=") {
                        clump_rules.min_items = at_least_two(n, &arg)?;
                    } else if let Some(n) = arg.strip_prefix("--min-places=") {
                        clump_rules.min_places = at_least_two(n, &arg)?;
                    } else if let Some(name) = arg.strip_prefix("--skip-trait=") {
                        rules.skip_traits.insert(name.to_string());
                    } else if let Some(percent) = arg.strip_prefix("--hub=") {
                        let percent = percent
                            .parse()
                            .map_err(|_| format!("not a number: {arg}"))?;
                        if percent > 100 {
                            return Err(format!("not a percentage: {arg}"));
                        }
                        rules.hub_percent = Some(percent);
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
            json,
            rules,
            clumps,
            clump_rules,
        })
    }
}

/// A clump needs two items or more, in two places or more.
fn at_least_two(n: &str, arg: &str) -> Result<usize, String> {
    match n.parse() {
        Ok(n) if n >= 2 => Ok(n),
        _ => Err(format!("not a number of 2 or more: {arg}")),
    }
}

impl Default for Rules {
    fn default() -> Self {
        Rules {
            exclude_accessors: true,
            include_traits: true,
            skip_traits: SKIPPED_TRAITS.iter().map(|t| t.to_string()).collect(),
            opaque_uses_all_fields: false,
            free_fns: FreeFns::Module,
            hub_percent: None,
        }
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
fn scan(sources: &[Source], rules: &Rules) -> Vec<StructReport> {
    let mut items = Items::default();
    let mut parse_errors = 0;
    for source in sources {
        match syn::parse_file(&source.text) {
            Ok(file) => collect_items(&file.items, &source.path, &mut items),
            Err(e) => {
                parse_errors += 1;
                eprintln!("cannot parse {}: {e}", source.path);
            }
        }
    }
    eprintln!(
        "files={} structs={} impls={} functions={} parse_errors={parse_errors}",
        sources.len(),
        items.structs.len(),
        items.impls.len(),
        items.param_uses.len()
    );
    let mut reports: Vec<StructReport> = bodies_by_struct(&items, rules.free_fns)
        .into_iter()
        .filter(|(index, _)| !items.structs[*index].fields.is_empty())
        .map(|(index, bodies)| analyze_struct(items.structs[index].clone(), bodies, rules))
        .collect();
    // The best candidates for a split first. A component with one method is a
    // weak signal, so the number of components alone is not a good order.
    reports.sort_by_key(|r| {
        let groups_of_two = r.components.iter().filter(|c| c.nodes.len() >= 2);
        (
            Reverse(r.split()),
            Reverse(groups_of_two.count()),
            Reverse(r.count(Role::Grouped)),
        )
    });
    reports
}

fn collect_items(items: &[Item], file: &str, out: &mut Items) {
    for item in items {
        match item {
            Item::Struct(s) => out.structs.push(StructDef {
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
                let mut methods = vec![];
                for item in &block.items {
                    let ImplItem::Fn(f) = item else {
                        continue;
                    };
                    if f.sig.receiver().is_some() {
                        methods.push(method_from(f, file, &self_ty, &trait_name));
                    }
                    collect_param_uses(&f.sig, &f.block, file, Some(&self_ty), out);
                }
                out.impls.push(ImplBlock {
                    self_ty,
                    file: file.to_string(),
                    methods,
                });
            }
            Item::Mod(m) => {
                if let Some((_, items)) = &m.content {
                    collect_items(items, file, out);
                }
            }
            Item::Fn(f) => {
                collect_param_uses(&f.sig, &f.block, file, None, out);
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
                collect_items(&nested, file, out);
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

fn method_from(f: &ImplItemFn, file: &str, self_ty: &str, trait_name: &Option<String>) -> Body {
    let mut visitor = BodyVisitor {
        usage: Usage::default(),
        subject: "self",
        type_name: self_ty,
    };
    let statements = visit_body(&mut visitor, &f.block);
    Body {
        name: f.sig.ident.to_string(),
        file: file.to_string(),
        line: f.sig.ident.span().start().line,
        kind: trait_name.clone().map_or(Kind::Inherent, Kind::Trait),
        usage: visitor.usage,
        statements,
    }
}

/// Record each parameter of a function whose type names a struct, if the body
/// reads a field or calls a method through it. `owner` is the type of the impl
/// block of the
/// function. A method does not count for a parameter of its own type, because
/// the method is a node of that type already.
fn collect_param_uses(
    sig: &syn::Signature,
    block: &syn::Block,
    file: &str,
    owner: Option<&str>,
    out: &mut Items,
) {
    let has_receiver = sig.receiver().is_some();
    for input in &sig.inputs {
        let syn::FnArg::Typed(typed) = input else {
            continue;
        };
        let syn::Pat::Ident(pat) = &*typed.pat else {
            continue;
        };
        let Some(type_name) = param_struct_name(&typed.ty, owner) else {
            continue;
        };
        if pat.subpat.is_some() || (has_receiver && Some(type_name.as_str()) == owner) {
            continue;
        }
        let param = pat.ident.to_string();
        let mut visitor = BodyVisitor {
            usage: Usage::default(),
            subject: &param,
            type_name: &type_name,
        };
        let statements = visit_body(&mut visitor, block);
        if visitor.usage.fields.is_empty() && visitor.usage.calls.is_empty() {
            continue;
        }
        let usage = visitor.usage;
        out.param_uses.push(ParamUse {
            body: Body {
                name: sig.ident.to_string(),
                file: file.to_string(),
                line: sig.ident.span().start().line,
                kind: Kind::Function {
                    owner: owner.map(str::to_string),
                    param,
                },
                usage,
                statements,
            },
            type_name,
        });
    }
}

/// The struct name in a parameter type: `Foo` for `Foo`, `&Foo` or `&mut Foo`,
/// and for an `Arc`, `Rc` or `Box` of these. `Self` is the type of the impl
/// block.
fn param_struct_name(ty: &syn::Type, impl_ty: Option<&str>) -> Option<String> {
    match ty {
        syn::Type::Reference(r) => param_struct_name(&r.elem, impl_ty),
        syn::Type::Paren(p) => param_struct_name(&p.elem, impl_ty),
        syn::Type::Group(g) => param_struct_name(&g.elem, impl_ty),
        syn::Type::Path(p) if p.qself.is_none() => {
            let last = p.path.segments.last()?;
            let name = last.ident.to_string();
            match name.as_str() {
                "Arc" | "Rc" | "Box" => match &last.arguments {
                    syn::PathArguments::AngleBracketed(args) => {
                        args.args.iter().find_map(|arg| match arg {
                            syn::GenericArgument::Type(inner) => param_struct_name(inner, impl_ty),
                            _ => None,
                        })
                    }
                    _ => None,
                },
                "Self" => impl_ty.map(str::to_string),
                _ if name.starts_with(|c: char| c.is_ascii_uppercase()) => Some(name),
                _ => None,
            }
        }
        _ => None,
    }
}

/// Visit a function body and return its number of statements. A builder method
/// ends with `self` alone to return the value. This is not a use of the whole
/// value, and the tool does not count that statement. Thus a builder method that
/// sets one field is a setter.
fn visit_body(visitor: &mut BodyVisitor<'_>, block: &syn::Block) -> usize {
    let mut stmts = block.stmts.as_slice();
    if let Some((syn::Stmt::Expr(tail, None), rest)) = stmts.split_last() {
        if is_subject_expr(tail, visitor.subject) {
            stmts = rest;
        }
    }
    for stmt in stmts {
        visitor.visit_stmt(stmt);
    }
    stmts.len()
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

/// Records what one body uses of its subject.
struct BodyVisitor<'a> {
    usage: Usage,
    /// The value whose uses the visitor records: `self`, or a parameter.
    subject: &'a str,
    /// The type of the subject, for calls such as `Pager::f(self)`.
    type_name: &'a str,
}

impl<'ast> Visit<'ast> for BodyVisitor<'_> {
    fn visit_item(&mut self, _item: &'ast Item) {
        // The subject is not in scope inside a nested item.
    }

    fn visit_local(&mut self, node: &'ast syn::Local) {
        // `let Self { a, b, .. } = self;` uses `a` and `b`, not the whole value.
        if let Some(init) = &node.init {
            if is_subject_expr(&init.expr, self.subject) && matches!(node.pat, syn::Pat::Struct(_))
            {
                self.visit_pat(&node.pat);
                if let Some((_, diverge)) = &init.diverge {
                    self.visit_expr(diverge);
                }
                return;
            }
        }
        visit::visit_local(self, node);
    }

    fn visit_expr_field(&mut self, node: &'ast syn::ExprField) {
        if is_subject_expr(&node.base, self.subject) {
            self.usage.fields.insert(member_name(&node.member));
            return;
        }
        visit::visit_expr_field(self, node);
    }

    fn visit_expr_method_call(&mut self, node: &'ast syn::ExprMethodCall) {
        let subject = self.subject;
        if is_subject_expr(&node.receiver, subject) {
            self.usage.calls.insert(node.method.to_string());
            for arg in &node.args {
                self.visit_expr(arg);
            }
            return;
        }
        if node.args.iter().any(|arg| is_subject_expr(arg, subject)) {
            // `x.m(self)`: another value gets the subject.
            self.usage.passes.insert(node.method.to_string());
            self.visit_expr(&node.receiver);
            for arg in node
                .args
                .iter()
                .filter(|arg| !is_subject_expr(arg, subject))
            {
                self.visit_expr(arg);
            }
            return;
        }
        visit::visit_expr_method_call(self, node);
    }

    fn visit_expr_call(&mut self, node: &'ast syn::ExprCall) {
        let subject = self.subject;
        if let Expr::Path(p) = &*node.func {
            let segments = &p.path.segments;
            if let Some(last) = segments.last() {
                // `Self::m(self, ..)`, `Pager::m(self, ..)` or `<Self as T>::m(self, ..)`.
                let method_path = p.qself.is_some()
                    || (segments.len() == 2
                        && (segments[0].ident == "Self" || segments[0].ident == self.type_name));
                if method_path
                    && node
                        .args
                        .first()
                        .is_some_and(|a| is_subject_expr(a, subject))
                {
                    self.usage.calls.insert(last.ident.to_string());
                    for arg in node.args.iter().skip(1) {
                        self.visit_expr(arg);
                    }
                    return;
                }
                // `f(self)` or `path::f(&mut self)`: a function gets the subject.
                if node.args.iter().any(|arg| is_subject_expr(arg, subject)) {
                    self.usage.passes.insert(last.ident.to_string());
                    for arg in node
                        .args
                        .iter()
                        .filter(|arg| !is_subject_expr(arg, subject))
                    {
                        self.visit_expr(arg);
                    }
                    return;
                }
            }
        }
        visit::visit_expr_call(self, node);
    }

    fn visit_expr_path(&mut self, node: &'ast syn::ExprPath) {
        if node.qself.is_none() && node.path.is_ident(self.subject) {
            self.usage.bare = true;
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
    /// Find `self.name(` (a call), `self.name` (a field), `f(self)` (a function
    /// that gets `self`) and `self` alone (another whole-value use) in the tokens
    /// of a macro.
    fn scan_macro_tokens(&mut self, tokens: TokenStream) {
        let tokens: Vec<TokenTree> = tokens.into_iter().collect();
        let is_punct = |i: usize, c: char| matches!(tokens.get(i), Some(TokenTree::Punct(p)) if p.as_char() == c);
        let is_ident =
            |i: usize, s: &str| matches!(tokens.get(i), Some(TokenTree::Ident(x)) if x == s);
        let mut i = 0;
        while i < tokens.len() {
            match &tokens[i] {
                TokenTree::Group(group) => self.scan_macro_tokens(group.stream()),
                TokenTree::Ident(ident) if ident == self.subject => {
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
                        self.usage.bare = true;
                    } else {
                        self.usage.bare = true;
                    }
                }
                TokenTree::Ident(name) => {
                    if let Some(TokenTree::Group(args)) = tokens.get(i + 1) {
                        // `Self::name(self, ..)` is a call.
                        let qualified = i >= 3
                            && is_punct(i - 1, ':')
                            && is_punct(i - 2, ':')
                            && (is_ident(i - 3, "Self") || is_ident(i - 3, self.type_name));
                        if args.delimiter() == Delimiter::Parenthesis
                            && self.scan_call_args(name, args.stream(), qualified)
                        {
                            i += 2;
                            continue;
                        }
                    }
                }
                _ => {}
            }
            i += 1;
        }
    }

    /// Read the arguments of a call `name(..)` in a macro. If an argument is the
    /// subject alone, record the call and return true.
    fn scan_call_args(&mut self, name: &Ident, args: TokenStream, qualified: bool) -> bool {
        let tokens: Vec<TokenTree> = args.into_iter().collect();
        let args: Vec<&[TokenTree]> = tokens
            .split(|t| matches!(t, TokenTree::Punct(p) if p.as_char() == ','))
            .collect();
        let subject = self.subject;
        let is_subject = |arg: &[TokenTree]| {
            let rest: Vec<&TokenTree> = arg
                .iter()
                .skip_while(|t| match t {
                    TokenTree::Punct(p) => p.as_char() == '&' || p.as_char() == '*',
                    TokenTree::Ident(x) => x == "mut",
                    _ => false,
                })
                .collect();
            matches!(rest.as_slice(), [TokenTree::Ident(x)] if x == subject)
        };
        if !args.iter().any(|arg| is_subject(arg)) {
            return false;
        }
        if qualified && is_subject(args[0]) {
            self.usage.calls.insert(name.to_string());
        } else {
            self.usage.passes.insert(name.to_string());
        }
        let others: Vec<TokenStream> = args
            .into_iter()
            .filter(|arg| !is_subject(arg))
            .map(|arg| arg.iter().cloned().collect())
            .collect();
        for arg in others {
            self.scan_macro_tokens(arg);
        }
        true
    }
}

fn member_name(member: &Member) -> String {
    match member {
        Member::Named(ident) => ident.to_string(),
        Member::Unnamed(index) => index.index.to_string(),
    }
}

/// True for `s`, `*s`, `&s`, `&mut s` and `(s)`, where `s` is the subject.
fn is_subject_expr(expr: &Expr, subject: &str) -> bool {
    match expr {
        Expr::Path(p) => p.qself.is_none() && p.path.is_ident(subject),
        Expr::Paren(p) => is_subject_expr(&p.expr, subject),
        Expr::Unary(u) if matches!(u.op, syn::UnOp::Deref(_)) => is_subject_expr(&u.expr, subject),
        Expr::Reference(r) => is_subject_expr(&r.expr, subject),
        _ => false,
    }
}

/// Give each body to its struct, by index in `items.structs`. The methods of an
/// impl block go to the struct of the block. A function goes to the struct of
/// the type of its parameter, if `free_fns` allows it. The tool has no type
/// information, so it finds a struct by name. If two structs have the name, it
/// takes the one in the file of the code, else the one whose path shares the
/// most directories with that file.
fn bodies_by_struct(items: &Items, free_fns: FreeFns) -> BTreeMap<usize, Vec<Body>> {
    let mut by_name: HashMap<&str, Vec<usize>> = HashMap::new();
    for (index, def) in items.structs.iter().enumerate() {
        by_name.entry(def.name.as_str()).or_default().push(index);
    }
    let structs = &items.structs;
    let find = |name: &str, file: &str| {
        let candidates = by_name.get(name)?;
        candidates
            .iter()
            .copied()
            .find(|&i| structs[i].file == file)
            .or_else(|| {
                candidates
                    .iter()
                    .copied()
                    .max_by_key(|&i| common_prefix_len(&structs[i].file, file))
            })
    };
    let mut bodies: BTreeMap<usize, Vec<Body>> = BTreeMap::new();
    for block in &items.impls {
        if let Some(index) = find(&block.self_ty, &block.file) {
            bodies
                .entry(index)
                .or_default()
                .extend(block.methods.iter().cloned());
        }
    }
    for param_use in &items.param_uses {
        let file = &param_use.body.file;
        let Some(index) = find(&param_use.type_name, file) else {
            continue;
        };
        let allowed = match free_fns {
            FreeFns::Module => in_module_tree(file, &structs[index].file),
            FreeFns::All => true,
            FreeFns::Off => false,
        };
        if allowed {
            bodies
                .entry(index)
                .or_default()
                .push(param_use.body.clone());
        }
    }
    bodies
}

fn common_prefix_len(a: &str, b: &str) -> usize {
    a.split('/')
        .zip(b.split('/'))
        .take_while(|(x, y)| x == y)
        .count()
}

/// True if `file` is the file of the module of `struct_file`, or the file of a
/// child module. For example, `vdbe/execute.rs` is in the tree of `vdbe/mod.rs`,
/// and `connection/reparse.rs` is in the tree of `connection.rs`.
fn in_module_tree(file: &str, struct_file: &str) -> bool {
    let module_dir = match struct_file.rsplit_once('/') {
        Some((dir, "mod.rs" | "lib.rs" | "main.rs")) => dir,
        None if matches!(struct_file, "mod.rs" | "lib.rs" | "main.rs") => return true,
        _ => struct_file.trim_end_matches(".rs"),
    };
    file == struct_file || file.starts_with(&format!("{module_dir}/"))
}

fn analyze_struct(def: StructDef, mut bodies: Vec<Body>, rules: &Rules) -> StructReport {
    // The methods of skipped traits are not nodes, and a call to one of them
    // uses nothing.
    let boilerplate: BTreeSet<String> = bodies
        .iter()
        .filter(|b| matches!(&b.kind, Kind::Trait(t) if rules.skip_traits.contains(t)))
        .map(|b| b.name.clone())
        .collect();
    bodies.retain(|b| match &b.kind {
        Kind::Trait(t) => rules.include_traits && !rules.skip_traits.contains(t),
        _ => true,
    });
    // A deref to another type can give `self.x` for a field that this struct
    // does not declare.
    for body in &mut bodies {
        body.usage.fields.retain(|field| def.fields.contains(field));
    }
    // A function is a node only if it reads a field or calls a method of this
    // struct. A call can also be to a method of another type, for example of
    // the target of a deref.
    let methods: BTreeSet<String> = bodies
        .iter()
        .filter(|b| !matches!(b.kind, Kind::Function { .. }))
        .map(|b| b.name.clone())
        .collect();
    bodies.retain(|b| {
        !matches!(b.kind, Kind::Function { .. })
            || !b.usage.fields.is_empty()
            || b.usage.calls.iter().any(|c| methods.contains(c))
    });
    let mut nodes = merge_copies(bodies);
    resolve_uses(&mut nodes, &boilerplate);
    if rules.exclude_accessors {
        fold_accessors(&mut nodes);
    }
    if rules.opaque_uses_all_fields {
        for node in nodes.iter_mut().filter(|n| !n.opaque.is_empty()) {
            node.fields = def.fields.iter().cloned().collect();
        }
    }
    assign_roles(&mut nodes);
    let hub_fields = match rules.hub_percent {
        Some(percent) => mark_hubs(&mut nodes, percent),
        None => BTreeSet::new(),
    };
    let components = connected_components(&nodes, &hub_fields);
    StructReport {
        def,
        nodes,
        components,
        hub_fields,
    }
}

/// Make one node of the copies of each method or function: the bodies with the
/// same label, and for a function, in the same file.
fn merge_copies(bodies: Vec<Body>) -> Vec<Node> {
    let mut index: HashMap<(String, String), usize> = HashMap::new();
    let mut nodes: Vec<Node> = vec![];
    for body in bodies {
        let file = match body.kind {
            Kind::Function { .. } => body.file.clone(),
            _ => String::new(),
        };
        let key = (body.label(), file);
        if let Some(&i) = index.get(&key) {
            nodes[i].copies.push(body);
            continue;
        }
        index.insert(key, nodes.len());
        nodes.push(Node {
            copies: vec![body],
            fields: BTreeSet::new(),
            calls: BTreeSet::new(),
            opaque: BTreeSet::new(),
            role: Role::Grouped,
        });
    }
    nodes
}

/// Find the nodes of each call. A call `self.m()` goes to the inherent method
/// `m` if there is one, else to each trait method `m`, else to the function `m`.
/// A function that gets `self` as an argument goes to the function node with
/// that name. A call to a boilerplate method, for example `self.clone()`, uses
/// nothing. Each other use of `self` that the tool cannot resolve is opaque.
fn resolve_uses(nodes: &mut [Node], boilerplate: &BTreeSet<String>) {
    let mut inherent: HashMap<String, Vec<usize>> = HashMap::new();
    let mut of_traits: HashMap<String, Vec<usize>> = HashMap::new();
    let mut functions: HashMap<String, Vec<usize>> = HashMap::new();
    for (i, node) in nodes.iter().enumerate() {
        let by_name = match node.copies[0].kind {
            Kind::Inherent => &mut inherent,
            Kind::Trait(_) => &mut of_traits,
            Kind::Function { .. } => &mut functions,
        };
        by_name.entry(node.name().to_string()).or_default().push(i);
    }
    let files: Vec<String> = nodes.iter().map(|n| n.copies[0].file.clone()).collect();
    // Of the functions with this name, the one whose file is nearest to `file`.
    let function = |name: &str, file: &str| {
        functions
            .get(name)?
            .iter()
            .copied()
            .max_by_key(|&i| (files[i] == file, common_prefix_len(&files[i], file)))
    };
    let is_boilerplate =
        |name: &String| BOILERPLATE_METHODS.contains(&name.as_str()) || boilerplate.contains(name);
    for node in nodes.iter_mut() {
        for body in &node.copies {
            let usage = &body.usage;
            node.fields.extend(usage.fields.iter().cloned());
            for name in &usage.calls {
                if let Some(targets) = inherent.get(name).or_else(|| of_traits.get(name)) {
                    node.calls.extend(targets.iter().copied());
                } else if let Some(target) = function(name, &body.file) {
                    node.calls.insert(target);
                } else if !is_boilerplate(name) {
                    node.opaque.insert(format!("{name}()"));
                }
            }
            for name in &usage.passes {
                if let Some(target) = function(name, &body.file) {
                    node.calls.insert(target);
                } else if !is_boilerplate(name) {
                    node.opaque.insert(format!("{name}({})", body.subject()));
                }
            }
            if usage.bare {
                node.opaque.insert(body.subject().to_string());
            }
        }
    }
}

/// Mark the getters and setters, and give their field to their callers. Without
/// this rule, each getter that no method calls is a group of its own. A node is
/// a getter or setter if one of its copies is one, and each other copy is one
/// too or uses nothing of `self`.
fn fold_accessors(nodes: &mut [Node]) {
    let accessors: Vec<bool> = nodes
        .iter()
        .map(|n| {
            n.copies.iter().any(is_accessor)
                && n.copies.iter().all(|m| is_accessor(m) || uses_nothing(m))
        })
        .collect();
    for i in 0..nodes.len() {
        if accessors[i] {
            nodes[i].role = Role::Accessor;
            continue;
        }
        let called: Vec<usize> = nodes[i]
            .calls
            .iter()
            .copied()
            .filter(|&j| accessors[j])
            .collect();
        for j in called {
            let fields = nodes[j].fields.clone();
            nodes[i].fields.extend(fields);
            nodes[i].calls.remove(&j);
        }
    }
}

/// One statement, one field, and no other use of `self`.
fn is_accessor(body: &Body) -> bool {
    let usage = &body.usage;
    body.statements == 1
        && usage.fields.len() == 1
        && usage.calls.is_empty()
        && usage.passes.is_empty()
        && !usage.bare
}

fn uses_nothing(body: &Body) -> bool {
    let usage = &body.usage;
    usage.fields.is_empty() && usage.calls.is_empty() && usage.passes.is_empty() && !usage.bare
}

/// A node that uses a field, or that calls a node that uses one, is in a group.
/// Each other node is opaque if it has an opaque use or calls a node that has
/// one. Else it is stateless.
fn assign_roles(nodes: &mut [Node]) {
    let mut uses_state: Vec<bool> = nodes.iter().map(|n| !n.fields.is_empty()).collect();
    let mut uses_opaque: Vec<bool> = nodes.iter().map(|n| !n.opaque.is_empty()).collect();
    let mut changed = true;
    while changed {
        changed = false;
        for (i, node) in nodes.iter().enumerate() {
            for &j in &node.calls {
                if uses_state[j] && !uses_state[i] {
                    uses_state[i] = true;
                    changed = true;
                }
                if uses_opaque[j] && !uses_opaque[i] {
                    uses_opaque[i] = true;
                    changed = true;
                }
            }
        }
    }
    for (i, node) in nodes.iter_mut().enumerate() {
        if node.role == Role::Accessor {
            continue;
        }
        node.role = if uses_state[i] {
            Role::Grouped
        } else if uses_opaque[i] {
            Role::Opaque
        } else {
            Role::Stateless
        };
    }
}

/// Find the hub fields: the fields that more than `percent` percent of the
/// grouped nodes use, for example the program counter of the VDBE. Mark the
/// grouped nodes that use only hub fields, and call only nodes that do, as
/// `HubOnly`. Return the hub fields.
fn mark_hubs(nodes: &mut [Node], percent: usize) -> BTreeSet<String> {
    let grouped: Vec<usize> = (0..nodes.len())
        .filter(|&i| nodes[i].role == Role::Grouped)
        .collect();
    if grouped.len() < HUB_MIN_NODES {
        return BTreeSet::new();
    }
    let mut users: BTreeMap<&str, usize> = BTreeMap::new();
    for &i in &grouped {
        for field in &nodes[i].fields {
            *users.entry(field.as_str()).or_default() += 1;
        }
    }
    let hubs: BTreeSet<String> = users
        .into_iter()
        .filter(|&(_, n)| n * 100 > percent * grouped.len())
        .map(|(field, _)| field.to_string())
        .collect();
    let mut uses_other: Vec<bool> = nodes
        .iter()
        .map(|n| n.fields.iter().any(|f| !hubs.contains(f)))
        .collect();
    let mut changed = true;
    while changed {
        changed = false;
        for &i in &grouped {
            if !uses_other[i] && nodes[i].calls.iter().any(|&j| uses_other[j]) {
                uses_other[i] = true;
                changed = true;
            }
        }
    }
    for &i in &grouped {
        if !uses_other[i] {
            nodes[i].role = Role::HubOnly;
        }
    }
    hubs
}

/// Two grouped nodes are in one component if they use the same field that is
/// not a hub, or if one calls the other. The other nodes are in no component,
/// so they cannot connect two nodes.
fn connected_components(nodes: &[Node], hub_fields: &BTreeSet<String>) -> Vec<Component> {
    let grouped: Vec<usize> = (0..nodes.len())
        .filter(|&i| nodes[i].role == Role::Grouped)
        .collect();
    let mut groups = UnionFind::new(nodes.len());
    let mut first_user: HashMap<&str, usize> = HashMap::new();
    for &i in &grouped {
        for field in nodes[i].fields.iter().filter(|f| !hub_fields.contains(*f)) {
            let first = *first_user.entry(field.as_str()).or_insert(i);
            groups.union(i, first);
        }
        for &j in &nodes[i].calls {
            if nodes[j].role == Role::Grouped {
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
        .map(|members| Component {
            fields: members
                .iter()
                .flat_map(|&i| nodes[i].fields.iter())
                .filter(|f| !hub_fields.contains(*f))
                .cloned()
                .collect(),
            nodes: members,
        })
        .collect();
    // Equal sizes keep the order of their first node, so that each run prints
    // the same order.
    components.sort_by_key(|c| (Reverse(c.nodes.len()), c.nodes[0]));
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
        "{:>5} {:>5} {:>7} {:>6} {:>9} {:>6}  struct",
        "split", "LCOM4", "methods", "fields", "stateless", "opaque"
    );
    for report in reports.iter().take(top) {
        println!(
            "{:>5} {:>5} {:>7} {:>6} {:>9} {:>6}  {} ({}:{})",
            report.split(),
            report.components.len(),
            report.count(Role::Grouped),
            report.def.fields.len(),
            report.count(Role::Stateless),
            report.opaque_nodes(),
            report.def.name,
            report.def.file,
            report.def.line
        );
    }
}

/// Print each component of the structs called `name` (or `file:name`), with the
/// fields and calls of each node, then the nodes that are in no component.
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
            report.count(Role::Grouped),
            def.fields.len()
        );
        let used: BTreeSet<&String> = report.nodes.iter().flat_map(|n| &n.fields).collect();
        let unused: Vec<&String> = def.fields.iter().filter(|f| !used.contains(f)).collect();
        println!("fields used by no method: {unused:?}");
        let mut users: BTreeMap<&str, usize> = BTreeMap::new();
        for node in report.nodes.iter() {
            if matches!(node.role, Role::Grouped | Role::HubOnly) {
                for field in &node.fields {
                    *users.entry(field.as_str()).or_default() += 1;
                }
            }
        }
        let mut most_used: Vec<(&str, usize)> = users.into_iter().collect();
        most_used.sort_by_key(|&(field, n)| (Reverse(n), field));
        let most_used: Vec<String> = most_used
            .iter()
            .take(5)
            .map(|(field, n)| format!("{field} ({n})"))
            .collect();
        println!("most used fields: {}", most_used.join(", "));
        if !report.hub_fields.is_empty() {
            println!("hub fields: {:?}", report.hub_fields);
        }
        for (i, component) in report.components.iter().enumerate() {
            println!(
                "-- component {i}: {} methods, fields {:?}",
                component.nodes.len(),
                component.fields
            );
            for &n in &component.nodes {
                print_node(report, n);
            }
        }
        let others = [
            (Role::HubOnly, "only hub fields"),
            (Role::Opaque, "opaque"),
            (Role::Stateless, "stateless"),
        ];
        for (role, title) in others {
            let nodes: Vec<usize> = (0..report.nodes.len())
                .filter(|&n| report.nodes[n].role == role)
                .collect();
            if !nodes.is_empty() {
                println!("-- {title}: {} methods", nodes.len());
                for n in nodes {
                    print_node(report, n);
                }
            }
        }
    }
}

fn print_node(report: &StructReport, n: usize) {
    let node = &report.nodes[n];
    let body = &node.copies[0];
    let copies = match node.copies.len() {
        1 => String::new(),
        n => format!(" ({n} copies)"),
    };
    let calls: Vec<String> = node
        .calls
        .iter()
        .map(|&j| report.nodes[j].label())
        .collect();
    let opaque = match node.opaque.is_empty() {
        true => String::new(),
        false => format!(" opaque={:?}", node.opaque),
    };
    println!(
        "     {}{copies} ({}:{}) fields={:?} calls={calls:?}{opaque}",
        node.label(),
        body.file,
        body.line,
        node.fields
    );
}

/// Print all reports as a JSON array, the best candidates first.
fn print_json(reports: &[StructReport]) {
    let structs: Vec<String> = reports.iter().map(report_json).collect();
    println!("[\n{}\n]", structs.join(",\n"));
}

fn report_json(report: &StructReport) -> String {
    let labels = |role: Role| {
        let nodes = report.nodes.iter().filter(|n| n.role == role);
        json_list(nodes.map(|n| n.label()))
    };
    let groups: Vec<String> = report
        .components
        .iter()
        .map(|c| {
            format!(
                "{{\"methods\":{},\"fields\":{}}}",
                json_list(c.nodes.iter().map(|&n| report.nodes[n].label())),
                json_list(c.fields.iter())
            )
        })
        .collect();
    let def = &report.def;
    format!(
        "{{\"name\":{},\"file\":{},\"line\":{},\"split\":{},\"lcom4\":{},\"methods\":{},\
         \"fields\":{},\"opaque_uses\":{},\"hub_fields\":{},\"stateless\":{},\"opaque\":{},\
         \"hub_only\":{},\"groups\":[{}]}}",
        json_string(&def.name),
        json_string(&def.file),
        def.line,
        report.split(),
        report.components.len(),
        report.count(Role::Grouped),
        def.fields.len(),
        report.opaque_nodes(),
        json_list(report.hub_fields.iter()),
        labels(Role::Stateless),
        labels(Role::Opaque),
        labels(Role::HubOnly),
        groups.join(",")
    )
}

fn json_list<T: AsRef<str>>(items: impl Iterator<Item = T>) -> String {
    let items: Vec<String> = items.map(|item| json_string(item.as_ref())).collect();
    format!("[{}]", items.join(","))
}

fn json_string(text: &str) -> String {
    let mut out = String::from("\"");
    for c in text.chars() {
        match c {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            c if u32::from(c) < 0x20 => out.push_str(&format!("\\u{:04x}", u32::from(c))),
            c => out.push(c),
        }
    }
    out.push('"');
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The default rules, but the getters and setters stay nodes.
    fn rules() -> Rules {
        Rules {
            exclude_accessors: false,
            ..Rules::default()
        }
    }

    fn no_accessors() -> Rules {
        Rules {
            exclude_accessors: true,
            ..rules()
        }
    }

    /// The LCOM4 of the struct `S` in one file.
    fn lcom4(text: &str, rules: &Rules) -> usize {
        let reports = scan_files(&[("lib.rs", text)], rules);
        let report = reports.iter().find(|r| r.def.name == "S");
        report.map_or(0, |r| r.components.len())
    }

    fn scan_files(files: &[(&str, &str)], rules: &Rules) -> Vec<StructReport> {
        let sources: Vec<Source> = files
            .iter()
            .map(|(path, text)| Source {
                path: path.to_string(),
                text: text.to_string(),
            })
            .collect();
        scan(&sources, rules)
    }

    /// The report of the struct `S` in one file.
    fn report_of_s(text: &str, rules: &Rules) -> StructReport {
        let reports = scan_files(&[("lib.rs", text)], rules);
        reports.into_iter().find(|r| r.def.name == "S").unwrap()
    }

    fn group_sizes(report: &StructReport) -> Vec<usize> {
        report.components.iter().map(|c| c.nodes.len()).collect()
    }

    fn names_with_role(report: &StructReport, role: Role) -> Vec<&str> {
        report
            .nodes
            .iter()
            .filter(|n| n.role == role)
            .map(|n| n.name())
            .collect()
    }

    fn node<'a>(report: &'a StructReport, name: &str) -> &'a Node {
        report.nodes.iter().find(|n| n.name() == name).unwrap()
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
        assert_eq!(lcom4(text, &rules()), 2);
    }

    #[test]
    fn a_call_joins_two_groups() {
        let text = "
            struct S { a: u32, b: u32 }
            impl S {
                fn f(&self) -> u32 { self.a + self.g() }
                fn g(&self) -> u32 { self.b }
            }";
        assert_eq!(lcom4(text, &rules()), 1);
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
        assert_eq!(lcom4(text, &rules()), 3);
        assert_eq!(lcom4(text, &no_accessors()), 1);
        assert_eq!(lcom4(text, &Rules::default()), 1);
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
        assert_eq!(lcom4(text, &no_accessors()), 2);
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
        assert_eq!(lcom4(text, &rules()), 1);
        assert_eq!(node(&report_of_s(text, &rules()), "f").copies.len(), 2);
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
        assert_eq!(lcom4(text, &rules()), 1);
    }

    #[test]
    fn the_methods_of_skipped_traits_are_not_nodes() {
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
        assert_eq!(lcom4(text, &rules()), 1);
        let all_traits = Rules {
            skip_traits: BTreeSet::new(),
            ..rules()
        };
        assert_eq!(lcom4(text, &all_traits), 2);
    }

    #[test]
    fn trait_methods_are_nodes() {
        let text = "
            struct S { a: u32, b: u32 }
            impl S {
                fn f(&self) -> u32 { self.a }
            }
            impl Iterator for S {
                type Item = u32;
                fn next(&mut self) -> Option<u32> { self.b += 1; Some(self.b) }
            }";
        assert_eq!(lcom4(text, &rules()), 2);
        let no_traits = Rules {
            include_traits: false,
            ..rules()
        };
        assert_eq!(lcom4(text, &no_traits), 1);
    }

    #[test]
    fn a_trait_method_is_not_a_copy_of_an_inherent_method_with_its_name() {
        let text = "
            struct S { a: u32, b: u32 }
            trait Size { fn len(&self) -> u32; }
            impl S {
                fn len(&self) -> u32 { self.a }
            }
            impl Size for S {
                fn len(&self) -> u32 { self.b }
            }";
        let report = report_of_s(text, &rules());
        let labels: Vec<String> = report.nodes.iter().map(|n| n.label()).collect();
        assert_eq!(labels, ["len", "Size::len"]);
        assert_eq!(group_sizes(&report), [1, 1]);
    }

    #[test]
    fn a_call_to_a_method_of_a_skipped_trait_uses_nothing() {
        let text = "
            struct S { a: u32, b: u32 }
            trait TryClone: Sized { fn try_clone(&self) -> Option<Self>; }
            impl TryClone for S {
                fn try_clone(&self) -> Option<Self> { Some(S { a: self.a, b: self.b }) }
            }
            impl S {
                fn f(&self) -> u32 { self.a }
                fn g(&self) -> u32 { self.b }
                fn dup(&self) -> Option<S> { self.try_clone() }
            }";
        // `try_clone` uses both fields, so it joins the two groups.
        assert_eq!(lcom4(text, &rules()), 1);
        let mut rules = rules();
        rules.skip_traits.insert("TryClone".to_string());
        let report = report_of_s(text, &rules);
        assert_eq!(group_sizes(&report), [1, 1]);
        assert_eq!(names_with_role(&report, Role::Stateless), ["dup"]);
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
        let reports = scan_files(&[("a/x.rs", x), ("b/y.rs", y)], &rules());
        let lcom4_in = |file: &str| {
            let report = reports.iter().find(|r| r.def.file == file).unwrap();
            (report.nodes.len(), report.components.len())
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
        let report = report_of_s(text, &rules());
        assert_eq!(
            names_with_role(&report, Role::Stateless),
            ["k", "one", "name"]
        );
        assert_eq!(group_sizes(&report), [2, 1]);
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
        let reports = scan_files(&[("lib.rs", text)], &rules());
        let order: Vec<(&str, usize, usize)> = reports
            .iter()
            .map(|r| (r.def.name.as_str(), r.split(), r.components.len()))
            .collect();
        assert_eq!(order, [("Two", 2, 2), ("Many", 1, 4)]);
    }

    #[test]
    fn a_method_that_gives_self_to_a_function_is_opaque() {
        let text = "
            struct S { a: u32, b: u32 }
            fn helper(_: &S) {}
            impl S {
                fn f(&self) -> u32 { self.a }
                fn g(&self) -> u32 { self.b }
                fn h(&self) { helper(self) }
                fn k(&self) -> u32 { self.h(); self.a }
            }";
        let report = report_of_s(text, &rules());
        assert_eq!(group_sizes(&report), [2, 1]);
        assert_eq!(names_with_role(&report, Role::Opaque), ["h"]);
        assert_eq!(
            node(&report, "h").opaque,
            BTreeSet::from(["helper(self)".to_string()])
        );
        let all = Rules {
            opaque_uses_all_fields: true,
            ..rules()
        };
        assert_eq!(lcom4(text, &all), 1);
    }

    #[test]
    fn a_clone_of_self_is_no_use() {
        let text = "
            use std::sync::Arc;
            #[derive(Clone)]
            struct S { a: u32, b: u32 }
            impl S {
                fn f(&self) -> u32 { self.a }
                fn g(&self) -> u32 { self.b }
                fn copy(&self) -> S { self.clone() }
                fn handle(self: &Arc<Self>) -> Arc<Self> { Arc::clone(self) }
            }";
        let report = report_of_s(text, &rules());
        assert_eq!(group_sizes(&report), [1, 1]);
        assert_eq!(
            names_with_role(&report, Role::Stateless),
            ["copy", "handle"]
        );
    }

    #[test]
    fn a_struct_pattern_of_self_uses_its_fields() {
        let text = "
            struct S { a: u32, b: u32, c: u32 }
            impl S {
                fn f(&self) -> u32 { let Self { a, b, .. } = self; a + b }
                fn g(&self) -> u32 { self.b }
                fn h(&self) -> u32 { self.c }
            }";
        let report = report_of_s(text, &rules());
        assert_eq!(group_sizes(&report), [2, 1]);
        assert!(node(&report, "f").opaque.is_empty());
    }

    #[test]
    fn self_in_the_arguments_of_a_macro_is_a_call_or_an_opaque_use() {
        let text = r#"
            struct S { a: u32, b: u32 }
            fn helper(_: &S) -> bool { true }
            impl S {
                fn f(&self) -> bool { self.a > 0 }
                fn g(&self) { assert!(Self::f(self)); }
                fn h(&self) { assert!(helper(&self), "{}", self.b); }
            }"#;
        let report = report_of_s(text, &rules());
        assert_eq!(group_sizes(&report), [2, 1]);
        assert_eq!(
            node(&report, "h").opaque,
            BTreeSet::from(["helper(self)".to_string()])
        );
    }

    #[test]
    fn a_function_in_the_module_of_the_struct_is_a_node() {
        let s = "
            pub struct S { a: u32, b: u32 }
            impl S {
                fn f(&self) -> u32 { self.a }
            }";
        let child = "
            fn g(s: &mut super::S) { s.b += 1; }
            fn calls_f(s: &super::S) -> u32 { s.f() }
            fn calls_no_method_of_s(s: &super::S) -> usize { s.len() }";
        let other = "
            fn h(s: &crate::s::S) -> u32 { s.a + s.b }";
        let files = [("s.rs", s), ("s/child.rs", child), ("other.rs", other)];
        let groups = |rules: &Rules| -> Vec<Vec<String>> {
            let reports = scan_files(&files, rules);
            let report = reports.iter().find(|r| r.def.name == "S").unwrap();
            report
                .components
                .iter()
                .map(|c| c.nodes.iter().map(|&n| report.nodes[n].label()).collect())
                .collect()
        };
        assert_eq!(groups(&rules()), [vec!["f", "fn calls_f"], vec!["fn g"]]);
        let all = Rules {
            free_fns: FreeFns::All,
            ..rules()
        };
        assert_eq!(groups(&all), [vec!["f", "fn g", "fn calls_f", "fn h"]]);
        let off = Rules {
            free_fns: FreeFns::Off,
            ..rules()
        };
        assert_eq!(groups(&off), [vec!["f"]]);
    }

    #[test]
    fn a_function_with_two_struct_parameters_is_a_node_of_both() {
        let text = "
            struct P { x: u32, y: u32 }
            struct S { a: u32, b: u32 }
            impl P { fn y(&self) -> u32 { self.y } }
            impl S { fn b(&self) -> u32 { self.b } }
            fn step(p: &P, s: &mut S) { s.a += p.x; }";
        let reports = scan_files(&[("lib.rs", text)], &rules());
        for name in ["P", "S"] {
            let report = reports.iter().find(|r| r.def.name == name).unwrap();
            let labels: Vec<String> = report.nodes.iter().map(|n| n.label()).collect();
            assert_eq!(labels[1], "fn step");
            assert_eq!(group_sizes(report), [1, 1]);
        }
    }

    #[test]
    fn a_method_that_gives_self_to_a_function_node_calls_it() {
        let text = "
            struct S { a: u32, b: u32 }
            fn helper(s: &S) -> u32 { s.b }
            impl S {
                fn f(&self) -> u32 { self.a + helper(self) }
                fn g(&self) -> u32 { self.b }
                fn h(&self) -> u32 { Self::assoc(self) }
                fn assoc(this: &Self) -> u32 { this.a }
            }";
        let report = report_of_s(text, &rules());
        assert_eq!(group_sizes(&report), [5]);
        assert_eq!(report.opaque_nodes(), 0);
    }

    #[test]
    fn a_function_that_gives_its_parameter_away_has_an_opaque_use() {
        let text = "
            struct S { a: u32 }
            fn op(state: &mut S) { state.a += 1; other(state); }";
        let report = report_of_s(text, &rules());
        assert_eq!(
            node(&report, "op").opaque,
            BTreeSet::from(["other(state)".to_string()])
        );
    }

    #[test]
    fn a_builder_method_that_returns_self_is_a_setter() {
        let text = "
            struct S { a: bool, b: bool }
            impl S {
                fn with_a(mut self, a: bool) -> Self { self.a = a; self }
                fn with_b(mut self, b: bool) -> Self { self.b = b; self }
                fn both(&self) -> bool { let a = self.a; a && self.b }
            }";
        let report = report_of_s(text, &no_accessors());
        assert_eq!(
            names_with_role(&report, Role::Accessor),
            ["with_a", "with_b"]
        );
        assert_eq!(group_sizes(&report), [1]);
        assert_eq!(report.opaque_nodes(), 0);
    }

    #[test]
    fn hub_fields_do_not_connect_nodes() {
        // 10 functions use `a`, 10 use `b`, and 1 uses only `pc`. All use `pc`.
        let mut text = String::from("struct S { pc: u32, a: u32, b: u32 }");
        for i in 0..10 {
            text += &format!("fn op_a{i}(s: &mut S) {{ s.pc += 1; s.a += {i}; }}");
            text += &format!("fn op_b{i}(s: &mut S) {{ s.pc += 1; s.b += {i}; }}");
        }
        text += "fn op_nop(s: &mut S) { s.pc += 1; s.pc += 0; }";
        assert_eq!(lcom4(&text, &rules()), 1);
        let hub = Rules {
            hub_percent: Some(50),
            ..rules()
        };
        let report = report_of_s(&text, &hub);
        assert_eq!(report.hub_fields, BTreeSet::from(["pc".to_string()]));
        assert_eq!(group_sizes(&report), [10, 10]);
        assert_eq!(names_with_role(&report, Role::HubOnly), ["op_nop"]);
    }

    #[test]
    fn a_small_struct_has_no_hub_fields() {
        let text = "
            struct S { pc: u32, a: u32, b: u32 }
            fn op_a(s: &mut S) { s.pc += 1; s.a += 1; }
            fn op_b(s: &mut S) { s.pc += 1; s.b += 1; }";
        let hub = Rules {
            hub_percent: Some(50),
            ..rules()
        };
        let report = report_of_s(text, &hub);
        assert!(report.hub_fields.is_empty());
        assert_eq!(group_sizes(&report), [2]);
    }

    #[test]
    fn the_json_output_has_the_groups() {
        let text = "
            struct S { a: u32, b: u32 }
            impl S {
                fn f(&self) -> u32 { let x = self.a; x }
                fn g(&self) -> u32 { let y = self.b; y }
                fn k(&self) -> u32 { 1 }
            }";
        let report = report_of_s(text, &rules());
        assert_eq!(
            report_json(&report),
            r#"{"name":"S","file":"lib.rs","line":2,"split":1,"lcom4":2,"methods":2,"fields":2,"opaque_uses":0,"hub_fields":[],"stateless":["k"],"opaque":[],"hub_only":[],"groups":[{"methods":["f"],"fields":["a"]},{"methods":["g"],"fields":["b"]}]}"#
        );
        assert_eq!(json_string("a\"b\\c\n"), r#""a\"b\\c\u000a""#);
    }
}
