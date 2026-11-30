# Operations: a draft specification

Status: draft. This file is the plan for the code in this folder. The folder holds only
the operation layer: the operations and their lowering to bytecode. Section 9 says what is
implemented.

## 1. Goal

Translator code describes what it wants as **operations**. One module, the **lowering**,
turns operations into `Insn`s. Outside the lowering, no code names a register, a label or
a cursor id, and no code calls `emit_insn`.

Decisions that are already taken:

- Operations are data. They are not closures that emit.
- The migration changes no behavior. A difference between two similar sites of today
  becomes a named option of the operation. It is not removed.
- There is no control-flow graph, no SSA form and no optimizer. The lowering emits
  through today's `ProgramBuilder`, in one pass.
- One escape hatch for raw bytecode exists. Its uses are counted, and the count of a
  file can only go down.

## 2. How an operation runs

An operation is a small tree. Translator code builds it and gives it to the lowering:

```rust
let rowid: Val = cx.run(op)?;      // lowered now, in the order of the tree
```

`cx` is a `Scope`. It wraps `&mut ProgramBuilder` and does not give it out. The lowering
of one operation finishes before `run` returns, so operations and hand-written code can
share one program during the migration. A handle that `run` returns is already bound to
its register; the caller cannot read the number.

This is the answer to "data or streaming": **data inside one operation, streaming between
operations**. It gives the lowering the whole operation to look at, and it keeps the order
of allocation that today's code has.

## 3. Handles

All handles are `Copy` ids. The statement owns the arena, so a handle can be stored in a
plan struct or in the AST, where registers and cursor ids are stored today.

| Handle | Meaning |
|---|---|
| `Val` | A value with one defining operation. A merge of several paths counts as one. |
| `Range` | An ordered list of values in registers that follow each other. `slice` gives a part. |
| `Slot` | A cell that code changes: `Flag`, `Counter`, `Cell`, `RowSet`. It keeps its value across loop turns, calls and yields. |
| `Group` | Slots that are adjacent, with `Clear(group)`. A row image is a group. |
| `Cursor` | A cursor with a kind (table, index, ephemeral, sorter, pseudo, virtual, `Dup(of)`). |
| `Sub`, `Co` | A subroutine and a coroutine. Each is declared first and defined later, because a body can name its own handle. |

Rules for allocation, so that the output stays as it is today:

1. A handle gets its register, or its cursor number, at its `Decl` node, or when the
   operation that defines it is lowered. Never later, and never lazily.
2. `Reserve(n)` allocates registers that nothing uses. Some sites of today do this.
3. The lowering never merges two registers and never drops an instruction, also not a
   `Goto` to the next instruction.
4. A cursor can get its number at `Decl` and be opened later (`open: Explicit | OnFirstUse`).

An operation that changes a range in place (`Affinity`, type conversion, encode) takes the
`Range` and returns a new handle on the same registers. The INSERT row needs this: it has
the stages `UserFacing`, `Converted` and `Stored`.

## 4. Building blocks

**Values.** `ast::Expr` stays the expression tree, and `translate/expr/` stays its
lowering. Only the entry changes: `Eval { expr, place, env, hoist }`, where `place` is
`Any | Val | Elem(range, i) | Slot` and `hoist` is `Allowed | InPlace(reason)`. `EvalRange`
evaluates N expressions into one range.

**Environment.** `Env` holds scoped bindings: "this table is this `Row`", "this expression
is in this slot". It replaces the expression-to-register cache, cursor overrides,
`id_register_overrides` and the registers stored in `Expr::SubqueryResult`.

**Rows.** `Row` is the row a cursor is on. `RowFrom(record)` and `RowFromVals(range)` give
a row from a record value or from registers.

**Control.**

- `Seq`, `If { cond, null: AsFalse | AsTrue, then, else }`, `Match`.
- `Block { body, arms }` with `Exit(arm)`: a forward jump out of a construct. An arm has
  an explicit `emit` flag.
- `Loop { name, source, body, null_extend }` with `Continue(name)` and `Break(name)`.
  Sources: scan, seek range, rowid lookup, sorter, ephemeral table, coroutine, IN list,
  `Single`, `Manual` (no cursor: retry loops, peer loops).
- `Position(cursor, First | Last)` and `Advance(cursor)` for a cursor that code moves by
  hand. Both can be the test of an `If`.
- `Once(body)`.
- `Decl(sub)`, `SubBody(sub, body)`, `Call(sub)`. Options: placement
  `Inline | InlineSkipped | Detached | CalledInPlace`; linkage
  `ReturnAddr | ModeFlag(flag)`.
- `Decl(co)`, `CoBody(co, body)`, `Yield(range)`; the consumer uses a loop with a
  coroutine source.
- `Subprogram { program, params }` for triggers and foreign key actions.
- `Template { param, body }`: a tree with a hole for a row. A query destination is a
  template. The consumer side is a separate `Source = Co | Cursor`.
- `Chain { marks, body }`, `Mark`, `Jump`: named points in one sequence. This is a label
  as data. Its uses are counted like `Raw`.

**Escape.** `Raw { reads, writes, cursors, effect, emit }`. `emit` is the only closure. It
gets the `ProgramBuilder`.

## 5. The first operations

### 5.1 Rows of an internal table

For `sqlite_schema` and the stored catalog tables. The lowering knows every index of the
table, so a write cannot forget one.

```rust
cx.run(Change {
    table: PG_DESCRIPTION,
    rows: Scan::all().filter(OBJOID.eq(oid).and(CLASSOID.eq(1259))),
    each: Match::on(OBJSUBID.cmp(n), &[
        (Ordering::Equal,   Action::Delete),
        (Ordering::Greater, Action::Update(&[OBJSUBID.set(OBJSUBID.val() - 1)])),
    ]),
    if_missing: IfMissing::Skip,
    then: None,                       // or Some(ApplyToCatalog { .. }) with named values
})?;
```

Also `Insert { table, values, on_duplicate, then }` and `Lookup`. The node types of
`core/dialect/catalog_rows.rs` on tursodatabase/turso#12698 (`Rows`, `Plan`, `Action`,
`Update`, `Pred`, `Val`) are the starting point. Options that today's sites need: index
entry before or after the row, the MVCC `Delete` before an overwrite, halt or skip when no
row is found. Sites: 13 delete loops in DDL, about 22 inserts, about 105 of the 110
`emit_insn` calls of the PostgreSQL frontend.

### 5.2 Constant result row

```rust
cx.run(EmitRow(&[text(name), int(value)]))?;
```

About 55 sites, almost all in `pragma.rs`.

### 5.3 Function call

```rust
let result: Val = cx.run(CallFunction { func, args: &[a, b, c] })?;
```

The lowering owns the argument range. About 75 sites. Three of them assume today that
separate allocations are adjacent.

## 6. Order of work

1. `Scope`, the handles and `Raw`. No call site moves.
2. Operations 5.2 and 5.3, each with all of its sites.
3. Operation 5.1, on top of tursodatabase/turso#12698.
4. `Env`, first for the expression cache. This removes the hidden state that most of the
   hard cases depend on.
5. Split `QueryDestination` into `Template` and `Source`.
6. Row-write parts: index key, uniqueness probe, constraint halt, foreign key probe.
7. Loops and joins, then subroutines and coroutines.

## 7. The gate

Each commit that moves a call site passes `scripts/bytecode-diff.sh`: the bytecode of every
statement of the `.sqltest` corpus is the same before and after. The default is equality
up to a renaming of registers and cursors. `--exact` asks for equal numbers.

A count of `emit_insn`, `alloc_register`, `allocate_label` and `Raw` for each file of
`core/translate/` and `postgres/frontend/` is kept in the repository. CI fails when a
count goes up.

Decided: the gate is equality up to renaming. So a migrated site may allocate its
registers in a different order than before, and may leave out a register that nothing
used. It may not share a register that was not shared, or stop sharing one that was.

## 8. Open questions

1. Does `Catalog::emit` return a tree, or does it keep a `Scope` and run operations?
2. May a handle be made at plan time? Subquery results are allocated there today.
3. Where do the hand-moved cursors of the window code stop being checked? Their position
   can be declared, but not proved.

## 9. What is implemented

| Part | State |
|---|---|
| The gate (section 7): `core/vdbe/operands.rs`, `core/vdbe/compare.rs`, `scripts/bytecode-diff.sh` | Done. No CI job yet. |
| `Scope`, `Operation` | Done. |
| Constant result row (5.2): `EmitRow`, `RowBuffer`, `Value` | Done. Used by a first part of `core/translate/pragma.rs`. |
| Handles of section 3 other than `RowBuffer` | Not started. |
| Function call (5.3) | Not started. |
| Rows of an internal table (5.1) | Not started here. A first form is on tursodatabase/turso#12698. |
| `Raw`, and the count of raw emission for each file | Not started. |
