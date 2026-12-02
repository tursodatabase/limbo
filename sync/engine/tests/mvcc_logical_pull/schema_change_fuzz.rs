//! A randomized test of logical pull across ALTER TABLE changes. The remote
//! drops, adds and renames regular and generated columns, and the replica
//! pulls. A pull can fail, but after a pull that succeeds the replica must be
//! the same as the remote.
//!
//! The replica sees only the table before and after a remote transaction, so
//! it cannot find the changes of some transactions. When a case has such a
//! transaction (see `Model::known_problem`), a divergence is counted as known
//! and does not fail the test.
//!
//! Environment variables:
//! - `SEED`: the seed of the random generator (default 0).
//! - `FUZZ_CASES`: the number of cases (default `DEFAULT_CASES`).
//! - `FUZZ_NO_FAIL=1`: print the totals and the shortest repros, but do not fail.

use rand::{seq::IndexedRandom, Rng, SeedableRng};
use rand_chacha::ChaCha8Rng;
use turso_sync_engine::Result;

use crate::harness::{Remote, Snapshot};

const DEFAULT_CASES: usize = 200;
const MAX_PRINTED_REPROS: usize = 5;

#[derive(Clone, Copy, PartialEq)]
enum RegularType {
    Text,
    Int,
}

#[derive(Clone)]
enum Expr {
    Bang(String),
    Upper(String),
    Concat(String, String),
}

impl Expr {
    fn render(&self) -> String {
        match self {
            Expr::Bang(a) => format!("{a} || '!'"),
            Expr::Upper(a) => format!("upper({a})"),
            Expr::Concat(a, b) => format!("coalesce({a}, '') || coalesce({b}, '')"),
        }
    }

    fn deps(&self) -> Vec<&String> {
        match self {
            Expr::Bang(a) | Expr::Upper(a) => vec![a],
            Expr::Concat(a, b) => vec![a, b],
        }
    }

    fn rename_dep(&mut self, old: &str, new: &str) {
        let fix = |d: &mut String| {
            if d == old {
                *d = new.to_string();
            }
        };
        match self {
            Expr::Bang(a) | Expr::Upper(a) => fix(a),
            Expr::Concat(a, b) => {
                fix(a);
                fix(b);
            }
        }
    }
}

#[derive(Clone)]
enum Kind {
    Regular(RegularType),
    Generated(Expr),
}

#[derive(Clone)]
struct Column {
    name: String,
    kind: Kind,
}

impl Column {
    fn definition(&self) -> String {
        match &self.kind {
            Kind::Regular(RegularType::Text) => format!("{} TEXT", self.name),
            Kind::Regular(RegularType::Int) => format!("{} INT", self.name),
            Kind::Generated(e) => format!("{} TEXT AS ({})", self.name, e.render()),
        }
    }

    fn is_generated(&self) -> bool {
        matches!(self.kind, Kind::Generated(_))
    }
}

/// The model of table `t`. The column `id TEXT PRIMARY KEY` is implicit.
struct Model {
    columns: Vec<Column>,
    next_name: usize,
    next_row: usize,
    /// Names that the current transaction dropped or renamed away.
    freed: Vec<String>,
    /// The changes of the current transaction to regular columns.
    txn: TxnChanges,
}

/// The changes of one transaction to the regular columns and the rows of `t`.
#[derive(Default)]
struct TxnChanges {
    dropped_regular: bool,
    added_regular: bool,
    renamed_regular: bool,
    /// A regular column got a name that this transaction freed.
    renamed_regular_to_freed_name: bool,
    inserted: bool,
}

impl Model {
    fn fresh_name(&mut self) -> String {
        self.next_name += 1;
        format!("c{}", self.next_name)
    }

    fn is_used(&self, name: &str) -> bool {
        name == "id" || self.columns.iter().any(|c| c.name == name)
    }

    fn has_users(&self, name: &str) -> bool {
        self.columns.iter().any(|c| match &c.kind {
            Kind::Generated(e) => e.deps().iter().any(|d| *d == name),
            Kind::Regular(_) => false,
        })
    }

    fn droppable(&self) -> Vec<usize> {
        (0..self.columns.len())
            .filter(|&i| !self.has_users(&self.columns[i].name))
            .collect()
    }

    fn random_regular(rng: &mut ChaCha8Rng) -> Kind {
        Kind::Regular(if rng.random_bool(0.5) {
            RegularType::Text
        } else {
            RegularType::Int
        })
    }

    fn random_expr(&self, rng: &mut ChaCha8Rng) -> Expr {
        let mut names: Vec<String> = vec!["id".to_string()];
        names.extend(self.columns.iter().map(|c| c.name.clone()));
        let a = names.choose(rng).unwrap().clone();
        match rng.random_range(0..3) {
            0 => Expr::Bang(a),
            1 => Expr::Upper(a),
            _ => Expr::Concat(a, names.choose(rng).unwrap().clone()),
        }
    }

    fn random_kind(&self, rng: &mut ChaCha8Rng) -> Kind {
        if rng.random_bool(0.5) {
            Self::random_regular(rng)
        } else {
            Kind::Generated(self.random_expr(rng))
        }
    }

    /// A fresh name, or a name that this transaction freed and that no column has now.
    fn target_name(&mut self, rng: &mut ChaCha8Rng) -> String {
        let reusable: Vec<String> = self
            .freed
            .iter()
            .filter(|n| !self.is_used(n))
            .cloned()
            .collect();
        if !reusable.is_empty() && rng.random_bool(0.6) {
            reusable.choose(rng).unwrap().clone()
        } else {
            self.fresh_name()
        }
    }

    fn add(&mut self, column: Column) -> String {
        if !column.is_generated() {
            self.txn.added_regular = true;
        }
        let sql = format!("ALTER TABLE t ADD COLUMN {}", column.definition());
        self.columns.push(column);
        sql
    }

    fn drop(&mut self, index: usize) -> String {
        let column = self.columns.remove(index);
        if !column.is_generated() {
            self.txn.dropped_regular = true;
        }
        let sql = format!("ALTER TABLE t DROP COLUMN {}", column.name);
        self.freed.push(column.name);
        sql
    }

    fn rename(&mut self, index: usize, new: String) -> String {
        if !self.columns[index].is_generated() {
            self.txn.renamed_regular = true;
            if self.freed.contains(&new) {
                self.txn.renamed_regular_to_freed_name = true;
            }
        }
        let old = std::mem::replace(&mut self.columns[index].name, new.clone());
        for c in &mut self.columns {
            if let Kind::Generated(e) = &mut c.kind {
                e.rename_dep(&old, &new);
            }
        }
        let sql = format!("ALTER TABLE t RENAME COLUMN {old} TO {new}");
        self.freed.push(old);
        sql
    }

    fn insert(&mut self) -> String {
        self.txn.inserted = true;
        self.next_row += 1;
        let n = self.next_row;
        let mut names = vec!["id".to_string()];
        let mut values = vec![format!("'r{n}'")];
        for c in &self.columns {
            if let Kind::Regular(ty) = c.kind {
                names.push(c.name.to_string());
                values.push(match ty {
                    RegularType::Text => format!("'{}{n}'", c.name),
                    RegularType::Int => format!("{}", n * 10 + names.len()),
                });
            }
        }
        format!(
            "INSERT INTO t ({}) VALUES ({})",
            names.join(", "),
            values.join(", ")
        )
    }

    /// Returns why the replica can match the columns of the current
    /// transaction incorrectly, or `None`. The table always has rows, so a
    /// transaction changes rows when it drops a regular column or inserts. When
    /// it changes rows, the replica cannot tell a rename from a drop and an
    /// add. https://github.com/tursodatabase/turso/issues/9430
    fn known_problem(&self) -> Option<&'static str> {
        let txn = &self.txn;
        if txn.dropped_regular && (txn.added_regular || txn.renamed_regular) {
            Some("drop of a regular column and an add or a rename in one transaction")
        } else if txn.inserted && txn.renamed_regular_to_freed_name {
            Some("rename of a regular column to a freed name and an insert in one transaction")
        } else {
            None
        }
    }

    /// Appends the statements of one random operation to `out`.
    fn random_op(&mut self, rng: &mut ChaCha8Rng, out: &mut Vec<String>) {
        match rng.random_range(0..8) {
            0 => {
                let name = self.target_name(rng);
                let kind = Self::random_regular(rng);
                out.push(self.add(Column { name, kind }));
            }
            1 => {
                let name = self.target_name(rng);
                let kind = Kind::Generated(self.random_expr(rng));
                out.push(self.add(Column { name, kind }));
            }
            2 => {
                if let Some(&i) = self.droppable().choose(rng) {
                    out.push(self.drop(i));
                }
            }
            3 => {
                if !self.columns.is_empty() {
                    let i = rng.random_range(0..self.columns.len());
                    let name = self.target_name(rng);
                    out.push(self.rename(i, name));
                }
            }
            // Drop a generated column, then add a regular column.
            4 => {
                let generated: Vec<usize> = self
                    .droppable()
                    .into_iter()
                    .filter(|&i| self.columns[i].is_generated())
                    .collect();
                if let Some(&i) = generated.choose(rng) {
                    out.push(self.drop(i));
                    let name = self.target_name(rng);
                    let kind = Self::random_regular(rng);
                    out.push(self.add(Column { name, kind }));
                }
            }
            // Drop a column and add it again with the other kind.
            5 => {
                if let Some(&i) = self.droppable().choose(rng) {
                    let was_generated = self.columns[i].is_generated();
                    let name = self.columns[i].name.clone();
                    out.push(self.drop(i));
                    let kind = if was_generated {
                        Self::random_regular(rng)
                    } else {
                        Kind::Generated(self.random_expr(rng))
                    };
                    out.push(self.add(Column { name, kind }));
                }
            }
            // Drop a column, then rename the next column to its name.
            6 => {
                let candidates: Vec<usize> = self
                    .droppable()
                    .into_iter()
                    .filter(|&i| i + 1 < self.columns.len())
                    .collect();
                if let Some(&i) = candidates.choose(rng) {
                    let name = self.columns[i].name.clone();
                    out.push(self.drop(i));
                    out.push(self.rename(i, name));
                }
            }
            // Rename a regular column to a fresh name, then rename an earlier
            // regular column to the freed name.
            _ => {
                let regular: Vec<usize> = (0..self.columns.len())
                    .filter(|&i| !self.columns[i].is_generated())
                    .collect();
                if regular.len() >= 2 {
                    let a = rng.random_range(0..regular.len() - 1);
                    let b = rng.random_range(a + 1..regular.len());
                    let (a, b) = (regular[a], regular[b]);
                    let name = self.columns[b].name.clone();
                    let fresh = self.fresh_name();
                    out.push(self.rename(b, fresh));
                    out.push(self.rename(a, name));
                }
            }
        }
    }
}

#[derive(Default)]
struct Totals {
    ok: usize,
    diverged: usize,
    known_diverged: usize,
    pull_error: usize,
    remote_error: usize,
}

enum Outcome {
    Ok,
    Diverged(String),
    KnownDiverged(&'static str, String),
    PullError(String),
    RemoteError(String),
}

fn seed_u64() -> u64 {
    std::env::var("SEED")
        .unwrap_or("0".to_string())
        .parse()
        .unwrap_or(0)
}

#[test]
fn fuzz_schema_changes_keep_replica_equal_to_remote() -> Result<()> {
    let seed = seed_u64();
    let cases: usize = std::env::var("FUZZ_CASES")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(DEFAULT_CASES);
    let no_fail = std::env::var("FUZZ_NO_FAIL").is_ok_and(|v| v == "1");
    let mut rng = ChaCha8Rng::seed_from_u64(seed);
    let mut totals = Totals::default();
    // (number of statements, text) of each pull error and divergence.
    let mut repros: Vec<(usize, String)> = Vec::new();
    for case in 0..cases {
        let mut history = Vec::new();
        let outcome = run_case(&mut rng, &mut history)?;
        let report = |kind: &str, detail: &str| {
            format!(
                "seed={seed} case={case} {kind}\n{}\n{detail}",
                history.join("\n")
            )
        };
        match outcome {
            Outcome::Ok => totals.ok += 1,
            Outcome::RemoteError(e) => {
                totals.remote_error += 1;
                eprintln!("{}", report("REMOTE_ERROR (generator bug)", &e));
            }
            Outcome::PullError(e) => {
                totals.pull_error += 1;
                repros.push((history.len(), report("PULL_ERROR", &e)));
            }
            Outcome::KnownDiverged(problem, d) => {
                totals.known_diverged += 1;
                repros.push((
                    history.len(),
                    report(&format!("KNOWN_DIVERGED ({problem})"), &d),
                ));
            }
            Outcome::Diverged(d) => {
                totals.diverged += 1;
                let text = report("DIVERGED", &d);
                if !no_fail {
                    panic!("{text}");
                }
                repros.push((history.len(), text));
            }
        }
    }
    repros.sort_by_key(|(len, _)| *len);
    let printed = std::env::var("FUZZ_PRINTED_REPROS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(MAX_PRINTED_REPROS);
    for (_, text) in repros.iter().take(printed) {
        eprintln!("{text}\n");
    }
    eprintln!(
        "schema_change_fuzz totals: seed={seed} cases={cases} ok={} diverged={} known_diverged={} pull_error={} remote_error={}",
        totals.ok, totals.diverged, totals.known_diverged, totals.pull_error, totals.remote_error
    );
    Ok(())
}

fn run_case(rng: &mut ChaCha8Rng, history: &mut Vec<String>) -> Result<Outcome> {
    let mut model = Model {
        columns: Vec::new(),
        next_name: 0,
        next_row: 0,
        freed: Vec::new(),
        txn: TxnChanges::default(),
    };
    for _ in 0..rng.random_range(1..=5) {
        let name = model.fresh_name();
        let kind = model.random_kind(rng);
        model.columns.push(Column { name, kind });
    }
    let mut definitions = vec!["id TEXT PRIMARY KEY".to_string()];
    definitions.extend(model.columns.iter().map(Column::definition));
    let setup = [
        format!("CREATE TABLE t ({})", definitions.join(", ")),
        model.insert(),
        model.insert(),
    ];
    let pull_each = rng.random_bool(0.5);
    history.push(format!(
        "-- pull mode: {}",
        if pull_each {
            "after each transaction"
        } else {
            "at the end"
        }
    ));
    history.push("-- setup".to_string());
    history.extend(setup.iter().cloned());
    let setup_refs: Vec<&str> = setup.iter().map(String::as_str).collect();
    let remote = match Remote::new(&setup_refs) {
        Ok(remote) => remote,
        Err(e) => return Ok(Outcome::RemoteError(format!("{e:?}"))),
    };
    let replica = remote.bootstrap_replica()?;

    // A known problem of an earlier transaction stays in the replica.
    let mut known_problem = None;
    let pull = |history: &mut Vec<String>,
                known_problem: Option<&'static str>|
     -> Result<Option<Outcome>> {
        history.push("-- pull".to_string());
        if let Err(e) = replica.pull() {
            return Ok(Some(Outcome::PullError(format!("pull error: {e:?}"))));
        }
        let (local, remote) = (replica.snapshot()?, remote.snapshot()?);
        // The replica can write the same CREATE TABLE with other spaces or
        // quotes, for example `upper (id)` for `upper(id)`. The values and the
        // names in this test have no spaces or quotes, so remove them all.
        let normalize = |s: String| s.replace(['"', '\\', ' '], "");
        let same = |local: &Snapshot, remote: &Snapshot| {
            normalize(format!("{local:?}")) == normalize(format!("{remote:?}"))
        };
        if !same(&local, &remote) {
            let diff = format!("replica: {local:?}\nremote:  {remote:?}");
            // The replica drops a generated column and adds it again when it
            // cannot rename the column. Then the column moves to the end of
            // the table, but it has the same values.
            let problem = if same(
                &local.with_generated_columns_last(),
                &remote.with_generated_columns_last(),
            ) {
                Some("generated column at another position")
            } else {
                known_problem
            };
            return Ok(Some(match problem {
                Some(problem) => Outcome::KnownDiverged(problem, diff),
                None => Outcome::Diverged(diff),
            }));
        }
        Ok(None)
    };

    let transactions = rng.random_range(1..=3);
    for _ in 0..transactions {
        model.freed.clear();
        model.txn = TxnChanges::default();
        let mut statements = Vec::new();
        for _ in 0..rng.random_range(1..=4) {
            model.random_op(rng, &mut statements);
        }
        if rng.random_bool(0.5) {
            statements.push(model.insert());
        }
        if statements.is_empty() {
            continue;
        }
        known_problem = known_problem.or(model.known_problem());
        history.push("-- transaction".to_string());
        history.extend(statements.iter().cloned());
        let refs: Vec<&str> = statements.iter().map(String::as_str).collect();
        if let Err(e) = remote.execute_transaction(&refs) {
            return Ok(Outcome::RemoteError(format!("{e:?}")));
        }
        if pull_each {
            if let Some(outcome) = pull(history, known_problem)? {
                return Ok(outcome);
            }
        }
    }
    if !pull_each {
        if let Some(outcome) = pull(history, known_problem)? {
            return Ok(outcome);
        }
    }
    let insert = model.insert();
    history.push("-- transaction".to_string());
    history.push(insert.clone());
    if let Err(e) = remote.execute_transaction(&[&insert]) {
        return Ok(Outcome::RemoteError(format!("{e:?}")));
    }
    Ok(pull(history, known_problem)?.unwrap_or(Outcome::Ok))
}
