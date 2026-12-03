# lcom4

`lcom4` measures LCOM4 (lack of cohesion of methods) for the structs of a Rust crate.

LCOM4 is the number of groups of methods in a struct that share no field and do not call each other. A value of 1 is cohesive. A value of 2 or more shows a struct that does more than one job. You can split such a struct into one struct for each group. A value of 0 means that the struct has no methods that the tool counts.

The tool found `ProcessLocalOwnershipState` in `core/storage/shared_wal_coordination.rs`, which had LCOM4 = 4. [Pull request 13075](https://github.com/tursodatabase/turso/pull/13075) split it.

The crate has its own workspace, so it does not change the builds, the lock file or the CI jobs of the main workspace.

## Usage

Scan `core` with the recommended rules and print the 20 worst structs:

```bash
cargo run --release --manifest-path tools/lcom4/Cargo.toml -- core --accessors=exclude --top=20
```

Print the groups of one struct:

```bash
cargo run --release --manifest-path tools/lcom4/Cargo.toml -- core --accessors=exclude --top=0 --detail=Connection
```

| Flag | Effect |
|---|---|
| `--accessors=exclude` | Remove getters and setters, and give their field to their callers. Use this flag for most scans. |
| `--traits` | Also use the methods of trait impl blocks as nodes. |
| `--whole-self=ignore` | Do not count a use of `self` as a whole value as a use of all fields. The default is `--whole-self=all`. |
| `--top=N` | Print the N worst structs. The default is 30. |
| `--detail=NAME` | Print the groups of the struct `NAME` or `FILE:NAME`. You can give this flag more than one time. |

## Output

The tool writes one summary line to stderr. Then it prints one row for each struct, the worst first:

```text
files=309 structs=1050 impls=1690 parse_errors=0
LCOM4 methods fields isolated no-field  struct
    4     216     87        3        3  Connection (connection.rs:375)
    3     144     41        2        2  MvStore (mvcc/database/mod.rs:4591)
    2     130     13        1        1  Schema (schema.rs:1377)
```

This output is for `core` at commit 227cc032.

| Column | Meaning |
|---|---|
| `LCOM4` | The number of groups. |
| `methods` | The number of methods that are nodes. |
| `fields` | The number of fields of the struct. |
| `isolated` | The number of groups with one method. |
| `no-field` | The number of groups that use no field. A method in such a group does not need `self`. |

`--detail` prints each group with its methods. For each method, it prints the fields that the method uses and the methods that it calls on `self`. `WHOLE_SELF` marks a method that uses `self` as a whole value.

## How it works

The tool parses each `.rs` file under the directory with `syn`. For each struct, it makes a graph:

- Each method with a `self` receiver in an inherent impl block is a node. Constructors and other functions without `self` are not nodes.
- Two methods connect if they use the same field, or if one calls the other.
- LCOM4 is the number of connected groups.

The tool reads these uses of `self` in a method body:

- Field uses: `self.f`, `(*self).f`, and patterns such as `let Self { a, b, .. } = self`.
- Calls: `self.m(..)` and `Self::m(self, ..)`.
- Uses of `self` as a whole value, for example `helper(self)` or `*self = ..`.
- The arguments of macros. `syn` does not parse them, so the tool reads their tokens and looks for `self.name` and `self.name(`.

These rules always apply:

- Methods with the same name are one node. A struct can have two copies of a method, each with its own `cfg` attribute, for example a stub for builds without a feature.
- A call on `self` to a method that is not a node, for example `self.clone()`, `self.into()` or a trait method, is a use of `self` as a whole value. That method can use any field.
- A use of `self` as a whole value is a use of all fields, unless you give `--whole-self=ignore`.
- Only the fields that the struct declares count. A deref to another type can give `self.x` for a field of the other type.

With `--accessors=exclude`, a method with one statement and one field, with no call on `self` and no use of `self` as a whole value, is a getter or a setter. The tool removes it, and each method that calls it uses its field. Without this rule, a struct with 6 getters that no method calls has LCOM4 = 6. This is a known weak point of LCOM4.

## Limits

- The tool has no type information. It finds the struct of an impl block by name. If two structs have the same name, it takes the one in the file of the impl block, else the one whose path shares the most directories with that file.
- It finds the method of a call by name only.
- If a method gives `self` to a helper function, the tool counts all fields as used. This can hide a struct that you can split.
- The getter rule looks only at the syntax. It can miss a getter, or take a small method for a getter.
- It reads all `cfg` branches together, not the code of one target.
- It reads one directory tree. Impl blocks outside that tree do not count.
- It skips enums, and structs with no fields.

## Tests

```bash
cargo test --manifest-path tools/lcom4/Cargo.toml
```
