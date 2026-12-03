# lcom4

`lcom4` measures LCOM4 (lack of cohesion of methods) for the structs of a Rust crate. It finds structs that do more than one job.

For each struct, the tool makes a graph. The nodes are the methods of the struct, and the functions that read the struct through a parameter. Two nodes connect if they use the same field, or if one calls the other. LCOM4 is the number of connected groups. A value of 1 is cohesive. A value of 2 or more can show a struct that does more than one job, with one group for each job.

The tool found `ProcessLocalOwnershipState` in `core/storage/shared_wal_coordination.rs`, which had 4 groups. [Pull request 13075](https://github.com/tursodatabase/turso/pull/13075) split it.

With `--clumps`, the tool finds data clumps instead: groups of fields or parameters that occur together in many places. See "Data clumps".

The crate has its own workspace. Thus it does not change the builds, the lock file or the CI jobs of the main workspace.

## Usage

Scan `core` and print the 20 best candidates for a split:

```bash
cargo run --release --manifest-path tools/lcom4/Cargo.toml -- core --top=20
```

Print the groups of one struct:

```bash
cargo run --release --manifest-path tools/lcom4/Cargo.toml -- core --top=0 --detail=Connection
```

Write all structs as JSON, for a script or an agent:

```bash
cargo run --release --manifest-path tools/lcom4/Cargo.toml -- core --format=json > lcom4.json
```

| Flag | Effect |
|---|---|
| `--top=N` | Print the N best candidates. The default is 30. |
| `--detail=NAME` | Print the groups of the struct `NAME` or `FILE:NAME`. You can give this flag more than one time. |
| `--format=json` | Print all structs as one JSON array, the best candidates first. The default is `--format=table`. |
| `--hub=PERCENT` | A field that more than PERCENT percent of the nodes use is a hub. A hub does not connect nodes. See "Hub fields". |
| `--accessors=include` | Keep the getters and setters as nodes. See "Nodes". |
| `--traits=none` | Use only the methods of inherent impl blocks. |
| `--traits=all` | Also use the methods of the skipped traits. See "Nodes". |
| `--skip-trait=NAME` | Add a trait to the skipped traits. You can give this flag more than one time. |
| `--free-fns=all` | Use the functions of all files, not only the functions in the module of the struct. |
| `--free-fns=none` | Use no functions. Use only methods. |
| `--whole-self=all` | An opaque use uses all fields. See "Edges". |

## Output

The tool writes one summary line to stderr. Then it prints one row for each struct, the best candidates first:

```text
files=309 structs=1050 impls=1690 functions=5118 parse_errors=0
split LCOM4 methods fields stateless opaque  struct
    5     2      17      5         0      0  WindowsFile (io/win_iocp.rs:718)
    3     7     208     87         7     14  Connection (connection.rs:375)
    3     2       6      5         0      0  Columns (json/vtab.rs:683)
    2     2      19     14         0      1  Column (schema.rs:8459)
    2     2       6      2         0      0  Subjournal (storage/subjournal.rs:12)
    1     3     118     35         3      3  Pager (storage/pager.rs:1696)
```

This output is for `core` at commit 227cc032.

| Column | Meaning |
|---|---|
| `split` | The number of nodes in the second-largest group. |
| `LCOM4` | The number of groups. |
| `methods` | The number of nodes in the groups. A node is a method or a function. |
| `fields` | The number of fields of the struct. |
| `stateless` | The number of nodes that use no field. See "Roles". |
| `opaque` | The number of nodes with an opaque use. A high number shows that the tool did not see much of how the nodes use the struct. |

The tool sorts the structs by `split`, because a split needs two large groups. A large struct with 5 small methods that each use a different field has LCOM4 = 6, but `split` = 1. When two structs have the same `split`, the struct with more groups of 2 or more nodes comes first.

`--detail` prints these items for each struct:

- The fields that no node uses.
- The 5 most used fields, each with the number of nodes that use it.
- The hub fields, if you give `--hub`.
- Each group with its nodes. For each node, the fields that it uses, the nodes that it calls and its opaque uses.
- The nodes that are in no group, for each role.

The name of a node shows its kind:

| Name | Kind |
|---|---|
| `name` | A method of an inherent impl block. |
| `Trait::name` | A method of a trait impl block. |
| `fn name` | A free function. |
| `fn Type::name` | A function of an impl block of another type. |

With `--format=json`, each struct is one object with these keys: `name`, `file`, `line`, `split`, `lcom4`, `methods`, `fields`, `opaque_uses` (the `opaque` column), `hub_fields`, `stateless`, `opaque` and `hub_only` (the names of the nodes with each role), and `groups`. Each group has the names of its nodes in `methods` and the fields that they use in `fields`.

## How it works

The tool parses each `.rs` file under the directory with `syn`.

### Nodes

- Each method with a `self` receiver is a node. This includes the methods of trait impl blocks.
- The methods of these traits are not nodes: `Debug`, `Display`, `Clone`, `PartialEq`, `PartialOrd`, `Ord`, `Hash` and `Drop`. These methods often use all fields, so they connect all groups.
- A function is a node if it has a parameter of type `Foo`, `&Foo` or `&mut Foo` (also in an `Arc`, `Rc` or `Box`), and it uses a field or calls a method through that parameter. For example, the `op_*` functions of the VDBE are nodes of `ProgramState`.
- A function is a node only if its file is in the module of the struct: the file of the struct, or the file of a child module. Only these files can read the private fields of the struct. Give `--free-fns=all` to use all files.
- The copies of one method with different `cfg` attributes are one node.
- A getter or a setter is not a node. It is a method with one statement, one field, and no other use of `self`. A node that calls it uses its field. Without this rule, each getter that no method calls is a group of its own.

Constructors have no `self` receiver, so they are not nodes.

### Edges

The tool reads these uses in the body of a node:

- Fields: `self.f`, `(*self).f`, and patterns such as `let Self { a, b, .. } = self`. In a function, `p.f`, where `p` is the parameter.
- Calls: `self.m(..)`, `Self::m(self, ..)` and `Foo::m(self, ..)`. A call goes to the node with that name: first a method, then a trait method, then the nearest function.
- `f(self)`: if `f` is a node, this is a call to `f`.
- The arguments of macros. `syn` does not parse them, so the tool reads their tokens. It finds `self.f`, `self.m(` and `self` as an argument.

Two nodes connect if they use the same field, or if one calls the other.

Some uses of `self` tell nothing about the groups:

- A call to a method of a skipped trait, for example `self.clone()`, uses no field.
- A method that returns `self` as its last expression, such as a builder method, does not use `self` for that expression.

An opaque use is a use of `self` as a whole value that the tool cannot resolve. Examples are `helper(self)` when `helper` is not a node, `self.into()` and `*self = ..`. An opaque use gives no edge, because the tool does not know which fields it uses. With `--whole-self=all`, an opaque use uses all fields. Then it connects all groups.

### Roles

Each node has one role:

- Grouped: the node uses a field, or it calls a node that uses one. Only grouped nodes are in groups.
- Stateless: the node uses no field and has no opaque use, and it calls only stateless nodes. It does not need `self`.
- Opaque: the node uses no field, but it has an opaque use, or it calls a node that has one.
- Only hub fields: with `--hub`, the node uses only hub fields, and it calls only nodes that do.

Only grouped nodes connect groups. A method that does not need `self` is not a group of its own.

### Hub fields

Some fields connect almost all nodes, for example the program counter `pc` of `ProgramState`. Such a field can hide the groups behind it. With `--hub=50`, a field that more than 50 percent of the grouped nodes use is a hub. A hub does not connect nodes.

A struct with fewer than 20 grouped nodes has no hubs. In a small struct, the field that most nodes use is the main field of the struct. It is not a hub that connects unrelated jobs.

## Limits

- A high `split` is a lead, not a result. Read the groups before you split a struct. For example, a struct that holds the columns of a row has one group for each column, but it has one job.
- The tool has no type information. It finds the struct of an impl block or of a parameter by name. If two structs have the same name, it takes the one in the file of the impl block. Else it takes the one whose path shares the most directories with that file.
- It finds the node of a call by name only.
- It does not expand macros. It reads only the tokens of macro arguments.
- An opaque use gives no edge. Thus the tool can show two groups that an opaque use connects.
- A function is a node only if it gets the struct through a parameter. A function that gets the struct from a map or from a local variable is not a node.
- The getter rule looks only at the syntax. It can miss a getter, or take a small method for a getter.
- It reads all `cfg` branches together, not the code of one target.
- It reads one directory tree. Impl blocks outside that tree do not count.
- It skips enums, and structs with no fields.

## Data clumps

A data clump is a group of fields or parameters that occur together in many places. Martin Fowler names this smell in "Refactoring". Such a group is a type that the code does not have. Sometimes the code has the type, but the functions do not take it.

Scan `core` and print the 20 best families of clumps:

```bash
cargo run --release --manifest-path tools/lcom4/Cargo.toml -- core --clumps --top=20
```

Print the places of the family in row 3, and of each family with an item called `schema`:

```bash
cargo run --release --manifest-path tools/lcom4/Cargo.toml -- core --clumps --top=0 --detail=3 --detail=schema
```

| Flag | Effect |
|---|---|
| `--clumps` | Find data clumps, not LCOM4. |
| `--min-items=N` | A clump has N items or more. The default is 3. |
| `--min-places=N` | A clump occurs in N places or more. The default is 3. |
| `--sort=items` | Put the clumps with the most items first. This is the default. These clumps give small changes. |
| `--sort=saved` | Put the clumps that remove the most declarations first. These clumps give large changes. |
| `--sort=fixes` | Put the clumps that remove the most allowances of clippy's `too_many_arguments` lint first. |
| `--tests=include` | Also use test code: `#[test]` functions and items with `#[cfg(test)]`. |
| `--variants=include` | Also use the enum variants with named fields as places. |
| `--top=N` | Print the N best families. The default is 30. |
| `--detail=RANK`, `--detail=ITEM` | Print the family in row RANK, or each family with an item called ITEM. You can give this flag more than one time. |
| `--format=json` | Print all families as one JSON array, the best first. |

### Output

```text
files=309 places=9627 items=6177 clumps=697 families=354 parse_errors=0
rank saved places items long fixes variants  where                             items
   1    33      3    12    2     2       20  struct JoinSearch, 2 fns          schema: Schema, analyze_stats: AnalyzeStats, ...
   2    30      3    11    2     1       20  struct MultiIndexSearch, 2 fns    schema: Schema, analyze_stats: AnalyzeStats, ...
   3    24      3     9    3     1       11  3 fns                             schema: Schema, analyze_stats: AnalyzeStats, ...
   4    28      4     8    4     2        2  4 fns                             table_references: TableReferences, ...
   5    21      3     8    3     3        5  3 fns                             dialect: dyn Dialect, io: dyn IO, ...
```

This output is for `core` at commit 1e0bf4c2. Each row is the best clump of one family.

| Column | Meaning |
|---|---|
| `saved` | The number of declarations that one new type removes: places × (items − 1). |
| `places` | The number of places that have all items of the clump. |
| `items` | The number of items in the clump. |
| `long` | The number of functions in the places that allow clippy's `too_many_arguments` lint. |
| `fixes` | The number of these functions that have 7 parameters or fewer if one type replaces the items. These functions do not need the allowance after the change. |
| `variants` | The number of other clumps in the family. See "Families". |
| `where` | The kinds of the places. One struct is given by name: it holds the items, so the functions can take it. |

`--detail` prints each place with the number of its parameters. `long` marks a function that allows the lint. Then it prints the dependents and the variants of the family.

With `--format=json`, each family is one object with the keys `clump` and `variants`. Each clump has the keys `saved`, `long`, `fixes`, `items` (each with `name` and `type`), `names`, `places` and `dependents`. Each place has the keys `kind`, `name`, `file`, `line`, `params` and `long`.

### Places and items

A place is the parameter list of a function, or the named fields of a struct. With `--variants=include`, the named fields of an enum variant are a place too.

- The receiver of a method is not an item.
- The methods of a trait impl block are not places. They have the parameters of the trait method, and the method of the trait is the place.
- The copies of one function with different `cfg` attributes are one place.

An item is a name and a type. Two items are one item if they have the same name and the same type key. The type key has no references, no lifetimes, no `Arc`, `Rc` or `Box`, and only the last segment of each path. Thus `pager: Arc<Pager>` and `pager: &Pager` are one item. A leading `_` is not part of the name.

### Search

A clump is a group of `--min-items` items or more that occur together in `--min-places` places or more. The tool finds only closed groups: no other item occurs in all places of the group. Each closed group is the intersection of the items of two or more places. Thus the tool starts with the items of each place. Then it intersects each group with each place until it finds no new group.

If a struct holds the items of a clump, the functions of its impl blocks are dependents, not places. A constructor often takes the fields of its struct, and this is not a clump.

### Families

A clump that is a subset or a superset of a better clump goes into the family of that clump. The clumps of a family are variants of one change, for example a type with 3 items or the same type with 2 more items. The table shows only the best clump of each family. `--detail` shows the variants. A `+` adds items to the best clump, and a `-` removes items from it.

### Limits

- A clump is a lead, not a result. Fowler gives a test: remove one item from the clump. If the other items lose their meaning, the items are one concept.
- Some clumps are an interface by design. For example, each `op_*` function of the VDBE has the same parameters, because the VDBE calls these functions through one function pointer type.
- Two items with the same meaning but different names or types are different items.
- The tool does not read the call sites. Thus it does not count the arguments that a change removes from the calls.
- It does not expand macros.

## Tests

```bash
cargo test --manifest-path tools/lcom4/Cargo.toml
```
