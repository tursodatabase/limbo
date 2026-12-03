//! Finds data clumps: groups of fields or parameters that occur together in
//! many places. Martin Fowler names this smell in "Refactoring". A clump is a
//! type that the code does not have, or a type that the code has but does not
//! pass. README.md gives the rules and limits.

use crate::{json_list, json_string, type_last_ident, Source};
use quote::ToTokens;
use std::cmp::Reverse;
use std::collections::{HashMap, HashSet};
use syn::visit::{self, Visit};

/// The search stops when it has this number of candidate groups. Each candidate
/// is the intersection of the items of two or more places, and real code has
/// much fewer.
const MAX_GROUPS: usize = 500_000;

/// The rules that the command line can change.
#[derive(Debug, Clone)]
pub(crate) struct ClumpRules {
    /// A clump has this number of items or more.
    pub(crate) min_items: usize,
    /// A clump occurs in this number of places or more.
    pub(crate) min_places: usize,
    /// Use the enum variants with named fields as places.
    pub(crate) variants: bool,
    /// Use the code of tests: `#[test]` functions and `#[cfg(test)]` items.
    pub(crate) tests: bool,
    pub(crate) sort: ClumpSort,
}

/// The order of the clumps.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ClumpSort {
    /// The most items first. These clumps give small changes.
    Items,
    /// The most declarations that a new type removes first.
    Saved,
    /// The most functions that would not need to allow clippy's
    /// `too_many_arguments` lint first.
    Fixes,
}

impl Default for ClumpRules {
    fn default() -> Self {
        ClumpRules {
            min_items: 3,
            min_places: 3,
            variants: false,
            tests: false,
            sort: ClumpSort::Items,
        }
    }
}

/// Clippy's `too_many_arguments` lint finds a function with more parameters
/// than this. The receiver counts as a parameter.
const CLIPPY_MAX_PARAMS: usize = 7;

/// A field or a parameter. Two items are one item if they have the same name
/// and the same type key. See `type_key`.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct Item {
    name: String,
    ty: String,
}

/// A place where items occur together: the parameters of a function, or the
/// named fields of a struct or of an enum variant.
#[derive(Debug, Clone)]
struct Place {
    kind: PlaceKind,
    /// `fn f`, `fn Type::f`, `struct S` or `E::V`.
    label: String,
    /// The type of the place: the impl type or the trait of a function, the
    /// struct itself, or the enum of a variant.
    owner: Option<String>,
    file: String,
    line: usize,
    /// Indexes into `ClumpScan::items`, sorted, with no duplicates.
    items: Vec<usize>,
    /// The number of parameters of a function, with the receiver.
    params: usize,
    /// True if the function allows clippy's `too_many_arguments` lint.
    allows_long: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PlaceKind {
    Function,
    Struct,
    Variant,
}

/// A group of items, and the places where all of them occur.
struct Clump {
    /// Indexes into `ClumpScan::items`, sorted.
    items: Vec<usize>,
    /// Indexes into `ClumpScan::places`.
    places: Vec<usize>,
    /// The functions of a struct or an enum whose fields hold the clump, for
    /// example a constructor. Such a function often takes the fields to make the
    /// value, so it does not count as a place.
    dependents: Vec<usize>,
}

impl Clump {
    /// The number of declarations that one type for the clump removes: each
    /// place declares one item in place of the items of the clump.
    fn saved(&self) -> usize {
        self.places.len() * (self.items.len() - 1)
    }

    /// The places that allow clippy's `too_many_arguments` lint.
    fn long_places<'a>(&'a self, places: &'a [Place]) -> impl Iterator<Item = &'a Place> {
        self.places
            .iter()
            .map(|&p| &places[p])
            .filter(|p| p.allows_long)
    }

    /// The number of places that would not need to allow clippy's
    /// `too_many_arguments` lint if one type replaced the clump.
    fn fixes(&self, places: &[Place]) -> usize {
        let removed = self.items.len() - 1;
        self.long_places(places)
            .filter(|p| p.params - removed <= CLIPPY_MAX_PARAMS)
            .count()
    }
}

/// A clump and the clumps that are subsets or supersets of it. Such clumps
/// are variants of one change, so the table shows only the best one.
struct Family {
    /// An index into `ClumpScan::clumps`.
    head: usize,
    /// Indexes into `ClumpScan::clumps`, the best first.
    variants: Vec<usize>,
}

/// The places and the clumps of the scanned files.
pub(crate) struct ClumpScan {
    items: Vec<Item>,
    places: Vec<Place>,
    /// The best clumps first.
    clumps: Vec<Clump>,
    /// The best family first: the family of the best clump.
    families: Vec<Family>,
}

/// Find the clumps of the files, the best first.
pub(crate) fn scan(sources: &[Source], rules: &ClumpRules) -> ClumpScan {
    let mut collector = Collector {
        variants: rules.variants,
        tests: rules.tests,
        ..Collector::default()
    };
    let mut parse_errors = 0;
    for source in sources {
        match syn::parse_file(&source.text) {
            Ok(file) => {
                collector.file = source.path.clone();
                collector.visit_file(&file);
            }
            Err(e) => {
                parse_errors += 1;
                eprintln!("cannot parse {}: {e}", source.path);
            }
        }
    }
    let Collector { items, places, .. } = collector;
    let mut clumps = find_clumps(&places, rules);
    clumps.sort_by_cached_key(|c| {
        let (saved, items, fixes) = (c.saved(), c.items.len(), c.fixes(&places));
        let key = match rules.sort {
            ClumpSort::Items => (items, saved, fixes),
            ClumpSort::Saved => (saved, items, fixes),
            ClumpSort::Fixes => (fixes, saved, items),
        };
        // The label of the first place makes the order the same in each run.
        (Reverse(key), places[c.places[0]].label.clone())
    });
    let families = families(&clumps);
    eprintln!(
        "files={} places={} items={} clumps={} families={} parse_errors={parse_errors}",
        sources.len(),
        places.len(),
        items.len(),
        clumps.len(),
        families.len()
    );
    ClumpScan {
        items,
        places,
        clumps,
        families,
    }
}

/// Collects the places of the files.
#[derive(Default)]
struct Collector {
    /// The file that the visitor reads.
    file: String,
    variants: bool,
    tests: bool,
    /// The impl blocks and traits around the visitor, the inner one last.
    owners: Vec<Owner>,
    items: Vec<Item>,
    item_index: HashMap<Item, usize>,
    places: Vec<Place>,
    /// The label and the file of each place, to find the copies of a function
    /// with different `cfg` attributes.
    labels: HashSet<(String, String)>,
}

/// An impl block or a trait.
#[derive(Clone)]
struct Owner {
    /// The type of an impl block, or the name of a trait.
    name: Option<String>,
    /// The type that `Self` names. A trait does not know it.
    self_ty: Option<String>,
    trait_impl: bool,
}

impl<'ast> Visit<'ast> for Collector {
    fn visit_item(&mut self, node: &'ast syn::Item) {
        let attrs = match node {
            syn::Item::Fn(f) => &f.attrs,
            syn::Item::Mod(m) => &m.attrs,
            syn::Item::Impl(i) => &i.attrs,
            syn::Item::Struct(s) => &s.attrs,
            syn::Item::Enum(e) => &e.attrs,
            syn::Item::Trait(t) => &t.attrs,
            _ => return visit::visit_item(self, node),
        };
        if self.tests || !is_test_code(attrs) {
            visit::visit_item(self, node);
        }
    }

    fn visit_item_fn(&mut self, node: &'ast syn::ItemFn) {
        self.add_function(&node.sig, &node.attrs, None, None);
        visit::visit_item_fn(self, node);
    }

    fn visit_item_impl(&mut self, node: &'ast syn::ItemImpl) {
        let self_ty = type_last_ident(&node.self_ty);
        self.owners.push(Owner {
            name: self_ty.clone(),
            self_ty,
            trait_impl: node.trait_.is_some(),
        });
        visit::visit_item_impl(self, node);
        self.owners.pop();
    }

    fn visit_impl_item_fn(&mut self, node: &'ast syn::ImplItemFn) {
        // A method of a trait impl has the parameters of the trait method. The
        // trait is the place, so that each impl does not count again.
        if let Some(owner) = self.owners.last().cloned() {
            if !owner.trait_impl && (self.tests || !is_test_code(&node.attrs)) {
                let (name, self_ty) = (owner.name.as_deref(), owner.self_ty.as_deref());
                self.add_function(&node.sig, &node.attrs, name, self_ty);
            }
        }
        visit::visit_impl_item_fn(self, node);
    }

    fn visit_item_trait(&mut self, node: &'ast syn::ItemTrait) {
        self.owners.push(Owner {
            name: Some(node.ident.to_string()),
            self_ty: None,
            trait_impl: false,
        });
        visit::visit_item_trait(self, node);
        self.owners.pop();
    }

    fn visit_trait_item_fn(&mut self, node: &'ast syn::TraitItemFn) {
        if let Some(owner) = self.owners.last().cloned() {
            self.add_function(&node.sig, &node.attrs, owner.name.as_deref(), None);
        }
        visit::visit_trait_item_fn(self, node);
    }

    fn visit_item_struct(&mut self, node: &'ast syn::ItemStruct) {
        if let syn::Fields::Named(fields) = &node.fields {
            let name = node.ident.to_string();
            let items = self.field_items(fields, &name);
            let line = node.ident.span().start().line;
            let place = Place {
                kind: PlaceKind::Struct,
                label: format!("struct {name}"),
                owner: Some(name),
                file: self.file.clone(),
                line,
                items,
                params: 0,
                allows_long: false,
            };
            self.add_place(place);
        }
        visit::visit_item_struct(self, node);
    }

    fn visit_item_enum(&mut self, node: &'ast syn::ItemEnum) {
        if self.variants {
            let name = node.ident.to_string();
            for variant in &node.variants {
                if let syn::Fields::Named(fields) = &variant.fields {
                    let items = self.field_items(fields, &name);
                    let line = variant.ident.span().start().line;
                    let place = Place {
                        kind: PlaceKind::Variant,
                        label: format!("{name}::{}", variant.ident),
                        owner: Some(name.clone()),
                        file: self.file.clone(),
                        line,
                        items,
                        params: 0,
                        allows_long: false,
                    };
                    self.add_place(place);
                }
            }
        }
        visit::visit_item_enum(self, node);
    }
}

impl Collector {
    /// Add the parameters of a function as a place. `owner` is the type of the
    /// impl block or the trait, and `self_ty` is the type that `Self` names.
    fn add_function(
        &mut self,
        sig: &syn::Signature,
        attrs: &[syn::Attribute],
        owner: Option<&str>,
        self_ty: Option<&str>,
    ) {
        let mut items = vec![];
        for input in &sig.inputs {
            // The receiver is not an item, because each method of the type has
            // it.
            let syn::FnArg::Typed(typed) = input else {
                continue;
            };
            let syn::Pat::Ident(pat) = &*typed.pat else {
                continue;
            };
            items.push(self.intern(&pat.ident.to_string(), &typed.ty, self_ty));
        }
        let label = match owner {
            Some(owner) => format!("fn {owner}::{}", sig.ident),
            None => format!("fn {}", sig.ident),
        };
        let place = Place {
            kind: PlaceKind::Function,
            label,
            owner: owner.map(str::to_string),
            file: self.file.clone(),
            line: sig.ident.span().start().line,
            items,
            params: sig.inputs.len(),
            allows_long: allows_too_many_arguments(attrs),
        };
        self.add_place(place);
    }

    fn field_items(&mut self, fields: &syn::FieldsNamed, self_ty: &str) -> Vec<usize> {
        let mut items = vec![];
        for field in &fields.named {
            if let Some(ident) = &field.ident {
                items.push(self.intern(&ident.to_string(), &field.ty, Some(self_ty)));
            }
        }
        items
    }

    /// The index of an item. A leading `_` is not part of the name, so that the
    /// stub of a function has the items of the function.
    fn intern(&mut self, name: &str, ty: &syn::Type, self_ty: Option<&str>) -> usize {
        let item = Item {
            name: name.trim_start_matches('_').to_string(),
            ty: type_key(ty, self_ty),
        };
        if let Some(&index) = self.item_index.get(&item) {
            return index;
        }
        self.item_index.insert(item.clone(), self.items.len());
        self.items.push(item);
        self.items.len() - 1
    }

    /// Add a place, unless it is a copy of a place with the same label in the
    /// same file, for example a function with a `cfg` attribute for each target.
    fn add_place(&mut self, mut place: Place) {
        if !self
            .labels
            .insert((place.label.clone(), place.file.clone()))
        {
            return;
        }
        place.items.sort_unstable();
        place.items.dedup();
        self.places.push(place);
    }
}

/// True for `#[test]` and `#[cfg(test)]`.
fn is_test_code(attrs: &[syn::Attribute]) -> bool {
    attrs.iter().any(|attr| {
        attr.path().is_ident("test")
            || (attr.path().is_ident("cfg")
                && matches!(&attr.meta, syn::Meta::List(list) if tokens(&list.tokens) == "test"))
    })
}

/// True for `#[allow(clippy::too_many_arguments)]`, and for `expect` and
/// `cfg_attr` attributes with this lint.
fn allows_too_many_arguments(attrs: &[syn::Attribute]) -> bool {
    attrs.iter().any(|attr| {
        let path = attr.path();
        (path.is_ident("allow") || path.is_ident("expect") || path.is_ident("cfg_attr"))
            && tokens(&attr.meta).contains("too_many_arguments")
    })
}

/// The type of an item, without references, lifetimes and the smart pointers
/// `Arc`, `Rc` and `Box`, and with only the last segment of each path. Thus the
/// field `pager: Arc<Pager>` and the parameter `pager: &Pager` are one item,
/// and so are `dyn crate::io::IO` and `dyn IO`. `Self` is `self_ty`.
fn type_key(ty: &syn::Type, self_ty: Option<&str>) -> String {
    match ty {
        syn::Type::Reference(r) => type_key(&r.elem, self_ty),
        syn::Type::Paren(p) => type_key(&p.elem, self_ty),
        syn::Type::Group(g) => type_key(&g.elem, self_ty),
        syn::Type::Slice(s) => format!("[{}]", type_key(&s.elem, self_ty)),
        syn::Type::Array(a) => format!("[{};{}]", type_key(&a.elem, self_ty), tokens(&a.len)),
        syn::Type::Tuple(t) => {
            let elems: Vec<String> = t.elems.iter().map(|e| type_key(e, self_ty)).collect();
            format!("({})", elems.join(","))
        }
        syn::Type::TraitObject(t) => format!("dyn {}", bounds_key(&t.bounds, self_ty)),
        syn::Type::ImplTrait(t) => format!("impl {}", bounds_key(&t.bounds, self_ty)),
        syn::Type::Path(p) if p.qself.is_none() => {
            let Some(last) = p.path.segments.last() else {
                return tokens(ty);
            };
            let mut name = last.ident.to_string();
            if let (true, Some(self_ty)) = (name == "Self", self_ty) {
                name = self_ty.to_string();
            }
            let args: Vec<String> = match &last.arguments {
                syn::PathArguments::None => vec![],
                syn::PathArguments::AngleBracketed(args) => args
                    .args
                    .iter()
                    .filter_map(|arg| match arg {
                        syn::GenericArgument::Lifetime(_) => None,
                        syn::GenericArgument::Type(t) => Some(type_key(t, self_ty)),
                        other => Some(tokens(other)),
                    })
                    .collect(),
                // `Fn(A) -> B`
                syn::PathArguments::Parenthesized(_) => return tokens(last),
            };
            match (name.as_str(), args.as_slice()) {
                ("Arc" | "Rc" | "Box", [inner]) => inner.clone(),
                (_, []) => name,
                _ => format!("{name}<{}>", args.join(",")),
            }
        }
        _ => tokens(ty),
    }
}

/// The trait bounds of `dyn` or `impl`, without lifetimes, for example
/// `Fn(u8)->bool+Send`.
fn bounds_key(
    bounds: &syn::punctuated::Punctuated<syn::TypeParamBound, syn::Token![+]>,
    self_ty: Option<&str>,
) -> String {
    let keys: Vec<String> = bounds
        .iter()
        .filter_map(|bound| match bound {
            syn::TypeParamBound::Trait(t) => {
                let path = syn::Type::Path(syn::TypePath {
                    qself: None,
                    path: t.path.clone(),
                });
                Some(type_key(&path, self_ty))
            }
            syn::TypeParamBound::Lifetime(_) => None,
            other => Some(tokens(other)),
        })
        .collect();
    keys.join("+")
}

/// The tokens of a syntax node, with a space only between two words, for
/// example `dyn IO` and `Option<&str>`.
fn tokens(node: &impl ToTokens) -> String {
    let is_word = |c: char| c.is_alphanumeric() || c == '_';
    let mut out = String::new();
    let mut space = false;
    for c in node.to_token_stream().to_string().chars() {
        if c == ' ' {
            space = true;
            continue;
        }
        if space && out.ends_with(is_word) && is_word(c) {
            out.push(' ');
        }
        space = false;
        out.push(c);
    }
    out
}

/// Find the groups of `min_items` items or more that occur together in
/// `min_places` places or more. Each group is closed: no other item occurs in
/// all its places. A closed group is the intersection of the items of some
/// places. Thus the search starts from the items of each place, and intersects
/// each group with each place until it finds no new group.
fn find_clumps(places: &[Place], rules: &ClumpRules) -> Vec<Clump> {
    let item_count = places
        .iter()
        .flat_map(|p| p.items.iter().copied())
        .max()
        .map_or(0, |max| max + 1);
    // For each item, the places that have it and enough items.
    let mut postings: Vec<Vec<usize>> = vec![vec![]; item_count];
    for (i, place) in places.iter().enumerate() {
        if place.items.len() >= rules.min_items {
            for &item in &place.items {
                postings[item].push(i);
            }
        }
    }
    let mut groups: HashSet<Vec<usize>> = HashSet::new();
    let mut queue: Vec<Vec<usize>> = vec![];
    for place in places.iter().filter(|p| p.items.len() >= rules.min_items) {
        if groups.insert(place.items.clone()) {
            queue.push(place.items.clone());
        }
    }
    while let Some(group) = queue.pop() {
        for common in common_items(&group, &postings).into_values() {
            if common.len() >= rules.min_items
                && common.len() < group.len()
                && groups.insert(common.clone())
            {
                queue.push(common);
            }
        }
        if groups.len() > MAX_GROUPS {
            eprintln!("stopped the search at {MAX_GROUPS} groups: the result is not complete");
            break;
        }
    }
    // Two groups can have the same places after the dependents go. Then only
    // the larger group is a clump, because it is closed for these places.
    let mut by_places: HashMap<Vec<usize>, Clump> = HashMap::new();
    for items in groups {
        let all = places_with_all(&items, &postings, places);
        let holders: HashSet<&str> = all
            .iter()
            .filter(|&&i| places[i].kind != PlaceKind::Function)
            .filter_map(|&i| places[i].owner.as_deref())
            .collect();
        let (dependents, counted): (Vec<usize>, Vec<usize>) = all.into_iter().partition(|&i| {
            places[i].kind == PlaceKind::Function
                && places[i]
                    .owner
                    .as_deref()
                    .is_some_and(|owner| holders.contains(owner))
        });
        if counted.len() < rules.min_places {
            continue;
        }
        let larger = by_places
            .get(&counted)
            .is_some_and(|other| other.items.len() >= items.len());
        if !larger {
            by_places.insert(
                counted.clone(),
                Clump {
                    items,
                    places: counted,
                    dependents,
                },
            );
        }
    }
    by_places.into_values().collect()
}

/// For each place that shares an item with `group`, the items of `group` that
/// it has, in order.
fn common_items(group: &[usize], postings: &[Vec<usize>]) -> HashMap<usize, Vec<usize>> {
    let mut common: HashMap<usize, Vec<usize>> = HashMap::new();
    for &item in group {
        for &place in &postings[item] {
            common.entry(place).or_default().push(item);
        }
    }
    common
}

/// The places that have all items of `group`.
fn places_with_all(group: &[usize], postings: &[Vec<usize>], places: &[Place]) -> Vec<usize> {
    let rarest = group
        .iter()
        .copied()
        .min_by_key(|&item| postings[item].len())
        .expect("a group has items");
    postings[rarest]
        .iter()
        .copied()
        .filter(|&i| {
            group
                .iter()
                .all(|item| places[i].items.binary_search(item).is_ok())
        })
        .collect()
}

/// Put each clump in the family of the first better clump that is a subset or
/// a superset of it. A clump with no such clump starts a family. `clumps` is
/// sorted, the best first.
fn families(clumps: &[Clump]) -> Vec<Family> {
    let mut families: Vec<Family> = vec![];
    for (c, clump) in clumps.iter().enumerate() {
        let related = families.iter_mut().find(|f| {
            let head = &clumps[f.head].items;
            is_subset(head, &clump.items) || is_subset(&clump.items, head)
        });
        match related {
            Some(family) => family.variants.push(c),
            None => families.push(Family {
                head: c,
                variants: vec![],
            }),
        }
    }
    families
}

/// True if each item of the sorted list `a` is in the sorted list `b`.
fn is_subset(a: &[usize], b: &[usize]) -> bool {
    a.len() <= b.len() && a.iter().all(|item| b.binary_search(item).is_ok())
}

/// Print the best `top` families, one per row, with the best clump of each.
pub(crate) fn print_table(scan: &ClumpScan, top: usize) {
    println!(
        "{:>4} {:>5} {:>6} {:>5} {:>4} {:>5} {:>8}  {:<32}  items",
        "rank", "saved", "places", "items", "long", "fixes", "variants", "where"
    );
    for (rank, family) in scan.families.iter().enumerate().take(top) {
        let clump = &scan.clumps[family.head];
        println!(
            "{:>4} {:>5} {:>6} {:>5} {:>4} {:>5} {:>8}  {:<32}  {}",
            rank + 1,
            clump.saved(),
            clump.places.len(),
            clump.items.len(),
            clump.long_places(&scan.places).count(),
            clump.fixes(&scan.places),
            family.variants.len(),
            where_summary(scan, clump),
            item_list(scan, &clump.items)
        );
    }
}

/// The kinds of the places of a clump, for example `2 structs, 5 fns`. One
/// struct is given by name, because the functions can take it.
fn where_summary(scan: &ClumpScan, clump: &Clump) -> String {
    let count = |kind: PlaceKind| {
        clump
            .places
            .iter()
            .filter(|&&p| scan.places[p].kind == kind)
            .count()
    };
    let mut parts = vec![];
    let structs: Vec<&str> = clump
        .places
        .iter()
        .map(|&p| &scan.places[p])
        .filter(|p| p.kind == PlaceKind::Struct)
        .map(|p| p.label.as_str())
        .collect();
    match structs.as_slice() {
        [] => {}
        [one] => parts.push(one.to_string()),
        many => parts.push(format!("{} structs", many.len())),
    }
    match count(PlaceKind::Variant) {
        0 => {}
        1 => parts.push("1 variant".to_string()),
        n => parts.push(format!("{n} variants")),
    }
    match count(PlaceKind::Function) {
        0 => {}
        1 => parts.push("1 fn".to_string()),
        n => parts.push(format!("{n} fns")),
    }
    parts.join(", ")
}

/// The items as `name: Type`, separated by commas.
fn item_list(scan: &ClumpScan, items: &[usize]) -> String {
    let items: Vec<String> = items
        .iter()
        .map(|&i| format!("{}: {}", scan.items[i].name, scan.items[i].ty))
        .collect();
    items.join(", ")
}

/// Print the places of the best clump of a family, and the variants of the
/// family. `selector` is the rank of the family in the table, or the name of an
/// item: then print each family with a clump that has the item.
pub(crate) fn print_detail(scan: &ClumpScan, selector: &str) {
    let has_item = |c: usize| {
        scan.clumps[c]
            .items
            .iter()
            .any(|&i| scan.items[i].name == selector)
    };
    let chosen: Vec<usize> = match selector.parse::<usize>() {
        Ok(rank) if (1..=scan.families.len()).contains(&rank) => vec![rank - 1],
        _ => (0..scan.families.len())
            .filter(|&f| {
                let family = &scan.families[f];
                has_item(family.head) || family.variants.iter().any(|&c| has_item(c))
            })
            .collect(),
    };
    if chosen.is_empty() {
        eprintln!("no family has the rank or an item called {selector}");
    }
    for f in chosen {
        let family = &scan.families[f];
        let clump = &scan.clumps[family.head];
        println!(
            "\n=== family {}: {} items in {} places, saves {}, long {}, fixes {}",
            f + 1,
            clump.items.len(),
            clump.places.len(),
            clump.saved(),
            clump.long_places(&scan.places).count(),
            clump.fixes(&scan.places)
        );
        println!("items: {}", item_list(scan, &clump.items));
        for &p in &clump.places {
            print_place(scan, p);
        }
        if !clump.dependents.is_empty() {
            println!("-- functions of a type that holds the items (not counted):");
            for &p in &clump.dependents {
                print_place(scan, p);
            }
        }
        if !family.variants.is_empty() {
            println!("-- variants: the items that a variant adds (+) or does not have (-)");
        }
        for &c in &family.variants {
            let variant = &scan.clumps[c];
            let added: Vec<usize> = variant
                .items
                .iter()
                .copied()
                .filter(|i| clump.items.binary_search(i).is_err())
                .collect();
            let removed: Vec<usize> = clump
                .items
                .iter()
                .copied()
                .filter(|i| variant.items.binary_search(i).is_err())
                .collect();
            let (sign, diff) = match added.is_empty() {
                true => ("-", removed),
                false => ("+", added),
            };
            println!(
                "     {sign} {}: {} places, saves {}, long {}, fixes {}",
                item_list(scan, &diff),
                variant.places.len(),
                variant.saved(),
                variant.long_places(&scan.places).count(),
                variant.fixes(&scan.places)
            );
        }
    }
}

/// Print a place. For a function, print the number of its parameters, and if
/// it allows clippy's `too_many_arguments` lint.
fn print_place(scan: &ClumpScan, p: usize) {
    let place = &scan.places[p];
    let params = match (place.kind, place.allows_long) {
        (PlaceKind::Function, false) => format!(" {} params", place.params),
        (PlaceKind::Function, true) => format!(" {} params, long", place.params),
        _ => String::new(),
    };
    println!(
        "     {} ({}:{}){params}",
        place.label, place.file, place.line
    );
}

/// Print all families as a JSON array, the best first.
pub(crate) fn print_json(scan: &ClumpScan) {
    let families: Vec<String> = scan
        .families
        .iter()
        .map(|family| {
            let variants: Vec<String> = family
                .variants
                .iter()
                .map(|&c| clump_json(scan, &scan.clumps[c]))
                .collect();
            format!(
                "{{\"clump\":{},\"variants\":[{}]}}",
                clump_json(scan, &scan.clumps[family.head]),
                variants.join(",")
            )
        })
        .collect();
    println!("[\n{}\n]", families.join(",\n"));
}

fn clump_json(scan: &ClumpScan, clump: &Clump) -> String {
    let items: Vec<String> = clump
        .items
        .iter()
        .map(|&i| {
            let item = &scan.items[i];
            format!(
                "{{\"name\":{},\"type\":{}}}",
                json_string(&item.name),
                json_string(&item.ty)
            )
        })
        .collect();
    let places = |list: &[usize]| {
        let places: Vec<String> = list
            .iter()
            .map(|&p| {
                let place = &scan.places[p];
                let kind = match place.kind {
                    PlaceKind::Function => "function",
                    PlaceKind::Struct => "struct",
                    PlaceKind::Variant => "variant",
                };
                format!(
                    "{{\"kind\":\"{kind}\",\"name\":{},\"file\":{},\"line\":{},\"params\":{},\"long\":{}}}",
                    json_string(&place.label),
                    json_string(&place.file),
                    place.line,
                    place.params,
                    place.allows_long
                )
            })
            .collect();
        format!("[{}]", places.join(","))
    };
    format!(
        "{{\"saved\":{},\"long\":{},\"fixes\":{},\"items\":[{}],\"names\":{},\"places\":{},\"dependents\":{}}}",
        clump.saved(),
        clump.long_places(&scan.places).count(),
        clump.fixes(&scan.places),
        items.join(","),
        json_list(clump.items.iter().map(|&i| &scan.items[i].name)),
        places(&clump.places),
        places(&clump.dependents)
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    fn scan_text(text: &str, rules: &ClumpRules) -> ClumpScan {
        let sources = [Source {
            path: "lib.rs".to_string(),
            text: text.to_string(),
        }];
        scan(&sources, rules)
    }

    /// The item names of each clump, sorted, the best clump first.
    fn clump_names(scan: &ClumpScan) -> Vec<Vec<&str>> {
        scan.clumps
            .iter()
            .map(|clump| {
                let mut names: Vec<&str> = clump
                    .items
                    .iter()
                    .map(|&i| scan.items[i].name.as_str())
                    .collect();
                names.sort_unstable();
                names
            })
            .collect()
    }

    fn labels<'a>(scan: &'a ClumpScan, places: &[usize]) -> Vec<&'a str> {
        places
            .iter()
            .map(|&p| scan.places[p].label.as_str())
            .collect()
    }

    fn with_min_places(min_places: usize) -> ClumpRules {
        ClumpRules {
            min_places,
            ..ClumpRules::default()
        }
    }

    #[test]
    fn the_same_parameters_in_three_functions_are_a_clump() {
        let scan = scan_text(
            "fn f(a: u8, b: u16, c: u32) {}
             fn g(c: u32, a: u8, b: u16, x: bool) {}
             fn h(b: u16, a: u8, c: u32) {}",
            &ClumpRules::default(),
        );
        assert_eq!(clump_names(&scan), vec![vec!["a", "b", "c"]]);
        assert_eq!(
            labels(&scan, &scan.clumps[0].places),
            vec!["fn f", "fn g", "fn h"]
        );
    }

    #[test]
    fn a_clump_needs_the_minimum_number_of_places() {
        let text = "fn f(a: u8, b: u8, c: u8) {}
                    fn g(a: u8, b: u8, c: u8) {}";
        assert!(scan_text(text, &ClumpRules::default()).clumps.is_empty());
        let scan = scan_text(text, &with_min_places(2));
        assert_eq!(clump_names(&scan), vec![vec!["a", "b", "c"]]);
    }

    #[test]
    fn items_with_the_same_name_and_another_type_are_not_one_item() {
        let scan = scan_text(
            "fn f(a: u8, b: u8, c: u32) {}
             fn g(a: u8, b: u8, c: u64) {}
             fn h(a: u8, b: u8, c: u32) {}",
            &ClumpRules::default(),
        );
        assert!(scan.clumps.is_empty());
    }

    #[test]
    fn references_and_smart_pointers_do_not_change_the_type() {
        let scan = scan_text(
            "fn f(pager: &Pager, conn: &Arc<Conn>, schema: &mut Schema) {}
             fn g(pager: Arc<Pager>, conn: &Conn, schema: Box<Schema>) {}
             fn h(pager: &'a Pager, conn: Rc<Conn>, schema: &Schema) {}",
            &ClumpRules::default(),
        );
        assert_eq!(clump_names(&scan), vec![vec!["conn", "pager", "schema"]]);
    }

    #[test]
    fn a_clump_can_be_in_more_places_than_each_pair_of_places_shares() {
        // Each two functions share four items, but only `a`, `b` and `c` are in
        // all three.
        let scan = scan_text(
            "fn f(a: u8, b: u8, c: u8, x: u8, y: u8) {}
             fn g(a: u8, b: u8, c: u8, x: u8, z: u8) {}
             fn h(a: u8, b: u8, c: u8, y: u8, z: u8) {}",
            &ClumpRules::default(),
        );
        assert_eq!(clump_names(&scan), vec![vec!["a", "b", "c"]]);
    }

    #[test]
    fn the_methods_of_trait_impls_are_not_places() {
        let scan = scan_text(
            "trait T { fn m(&self, a: u8, b: u8, c: u8); }
             impl T for S1 { fn m(&self, a: u8, b: u8, c: u8) {} }
             impl T for S2 { fn m(&self, a: u8, b: u8, c: u8) {} }
             impl T for S3 { fn m(&self, a: u8, b: u8, c: u8) {} }
             fn f(a: u8, b: u8, c: u8) {}",
            &ClumpRules::default(),
        );
        assert!(scan.clumps.is_empty());
        let scan = scan_text(
            "trait T { fn m(&self, a: u8, b: u8, c: u8); }
             impl S { fn n(&self, a: u8, b: u8, c: u8) {} }
             fn f(a: u8, b: u8, c: u8) {}",
            &ClumpRules::default(),
        );
        assert_eq!(
            labels(&scan, &scan.clumps[0].places),
            vec!["fn T::m", "fn S::n", "fn f"]
        );
    }

    #[test]
    fn the_cfg_copies_of_a_function_are_one_place() {
        let scan = scan_text(
            "#[cfg(unix)]
             fn f(a: u8, b: u8, c: u8) {}
             #[cfg(not(unix))]
             fn f(a: u8, b: u8, c: u8) {}
             fn g(a: u8, b: u8, c: u8) {}",
            &ClumpRules::default(),
        );
        assert!(scan.clumps.is_empty());
    }

    #[test]
    fn a_leading_underscore_is_not_part_of_a_name() {
        let scan = scan_text(
            "fn f(a: u8, b: u8, c: u8) {}
             fn g(_a: u8, b: u8, c: u8) {}
             fn h(a: u8, _b: u8, c: u8) {}",
            &ClumpRules::default(),
        );
        assert_eq!(clump_names(&scan), vec![vec!["a", "b", "c"]]);
    }

    #[test]
    fn a_struct_is_a_place_and_its_functions_are_dependents() {
        let scan = scan_text(
            "struct S { a: u8, b: u8, c: u8, d: u8 }
             impl S { fn new(a: u8, b: u8, c: u8, d: u8) -> Self { S { a, b, c, d } } }
             fn f(a: &u8, b: u8, c: u8) {}
             fn g(a: u8, b: u8, c: u8) {}",
            &ClumpRules::default(),
        );
        // The constructor does not count, so `a, b, c, d` has one place.
        assert_eq!(clump_names(&scan), vec![vec!["a", "b", "c"]]);
        let clump = &scan.clumps[0];
        assert_eq!(
            labels(&scan, &clump.places),
            vec!["struct S", "fn f", "fn g"]
        );
        assert_eq!(labels(&scan, &clump.dependents), vec!["fn S::new"]);
    }

    #[test]
    fn test_code_is_not_scanned_by_default() {
        let text = "fn f(a: u8, b: u8, c: u8) {}
                    fn g(a: u8, b: u8, c: u8) {}
                    #[test]
                    fn h(a: u8, b: u8, c: u8) {}
                    #[cfg(test)]
                    mod tests { fn k(a: u8, b: u8, c: u8) {} }";
        let scan = scan_text(text, &ClumpRules::default());
        assert!(scan.clumps.is_empty());
        let rules = ClumpRules {
            tests: true,
            ..ClumpRules::default()
        };
        let scan = scan_text(text, &rules);
        assert_eq!(scan.clumps[0].places.len(), 4);
    }

    #[test]
    fn enum_variants_are_places_only_on_request() {
        let text = "enum E { A { a: u8, b: u8, c: u8 }, B { a: u8, b: u8, c: u8, d: u8 } }
                    fn f(a: u8, b: u8, c: u8) {}";
        assert!(scan_text(text, &ClumpRules::default()).clumps.is_empty());
        let rules = ClumpRules {
            variants: true,
            ..ClumpRules::default()
        };
        let scan = scan_text(text, &rules);
        assert_eq!(
            labels(&scan, &scan.clumps[0].places),
            vec!["E::A", "E::B", "fn f"]
        );
    }

    #[test]
    fn fixes_count_the_functions_that_would_not_need_the_allowance() {
        // One type for `a, b, c, d` removes three parameters: `f` gets 5, which
        // is not too many, and `g` gets 8, which is.
        let scan = scan_text(
            "#[allow(clippy::too_many_arguments)]
             fn f(a: u8, b: u8, c: u8, d: u8, x1: u8, x2: u8, x3: u8, x4: u8) {}
             #[expect(clippy::too_many_arguments)]
             fn g(a: u8, b: u8, c: u8, d: u8, y1: u8, y2: u8, y3: u8, y4: u8, y5: u8, y6: u8, y7: u8) {}
             fn h(a: u8, b: u8, c: u8, d: u8) {}",
            &ClumpRules::default(),
        );
        let clump = &scan.clumps[0];
        assert_eq!(clump.items.len(), 4);
        assert_eq!(clump.long_places(&scan.places).count(), 2);
        assert_eq!(clump.fixes(&scan.places), 1);
    }

    #[test]
    fn subsets_and_supersets_are_variants_of_one_family() {
        let scan = scan_text(
            "fn f(a: u8, b: u8, c: u8, d: u8) {}
             fn g(a: u8, b: u8, c: u8, d: u8) {}
             fn h(a: u8, b: u8, c: u8, d: u8) {}
             fn i(a: u8, b: u8, c: u8) {}
             fn j(x: u8, y: u8, z: u8) {}
             fn k(x: u8, y: u8, z: u8) {}
             fn l(x: u8, y: u8, z: u8) {}",
            &ClumpRules::default(),
        );
        assert_eq!(
            clump_names(&scan),
            vec![
                vec!["a", "b", "c", "d"],
                vec!["a", "b", "c"],
                vec!["x", "y", "z"]
            ]
        );
        let heads: Vec<usize> = scan.families.iter().map(|f| f.head).collect();
        assert_eq!(heads, vec![0, 2]);
        assert_eq!(scan.families[0].variants, vec![1]);
        // Sorted by saved, the clump in five places is the head.
        let rules = ClumpRules {
            sort: ClumpSort::Saved,
            ..ClumpRules::default()
        };
        let scan = scan_text(
            "fn f(a: u8, b: u8, c: u8, d: u8) {}
             fn g(a: u8, b: u8, c: u8, d: u8) {}
             fn h(a: u8, b: u8, c: u8, d: u8) {}
             fn i(a: u8, b: u8, c: u8) {}
             fn m(a: u8, b: u8, c: u8) {}",
            &rules,
        );
        assert_eq!(
            clump_names(&scan),
            vec![vec!["a", "b", "c"], vec!["a", "b", "c", "d"]]
        );
        let saved: Vec<usize> = scan.clumps.iter().map(|c| c.saved()).collect();
        assert_eq!(saved, vec![10, 9]);
        assert_eq!(scan.families.len(), 1);
    }

    #[test]
    fn type_keys_drop_references_lifetimes_and_paths() {
        let key = |text: &str| type_key(&syn::parse_str(text).unwrap(), Some("S"));
        assert_eq!(key("&Arc<Pager>"), "Pager");
        assert_eq!(key("Option<&'a str>"), "Option<str>");
        assert_eq!(key("&mut [WhereTerm]"), "[WhereTerm]");
        assert_eq!(key("crate::schema::Schema"), "Schema");
        assert_eq!(key("&dyn crate::io::IO"), "dyn IO");
        assert_eq!(
            key("Box<dyn Fn(u8) -> bool + Send>"),
            "dyn Fn(u8)->bool+Send"
        );
        assert_eq!(
            key("impl Iterator<Item = u8> + 'a"),
            "impl Iterator<Item=u8>"
        );
        assert_eq!(key("&Self"), "S");
        assert_eq!(key("(u8, &str)"), "(u8,str)");
    }

    #[test]
    fn json_lists_each_family_with_its_variants() {
        let scan = scan_text(
            "fn f(a: u8, b: u8, c: u8, d: u8) {}
             fn g(a: u8, b: u8, c: u8, d: u8) {}
             fn h(a: u8, b: u8, c: u8, d: u8) {}
             fn i(a: u8, b: u8, c: u8) {}",
            &ClumpRules::default(),
        );
        assert_eq!(
            clump_json(&scan, &scan.clumps[1]),
            r#"{"saved":8,"long":0,"fixes":0,"items":[{"name":"a","type":"u8"},{"name":"b","type":"u8"},{"name":"c","type":"u8"}],"names":["a","b","c"],"places":[{"kind":"function","name":"fn f","file":"lib.rs","line":1,"params":4,"long":false},{"kind":"function","name":"fn g","file":"lib.rs","line":2,"params":4,"long":false},{"kind":"function","name":"fn h","file":"lib.rs","line":3,"params":4,"long":false},{"kind":"function","name":"fn i","file":"lib.rs","line":4,"params":3,"long":false}],"dependents":[]}"#
        );
    }
}
