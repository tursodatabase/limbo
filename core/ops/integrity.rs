//! The report of `PRAGMA integrity_check` and `PRAGMA quick_check`.
//!
//! The pragma gives one result row for each problem that it finds, and
//! stops after a number of problems. The handle [`IntegrityReport`] holds
//! the message, the count of problems that may still follow, and whether a
//! problem was found. [`ReportUnless`] is a check: it gives a problem when
//! a fact does not hold. [`ReportProblem`] gives a problem that other code
//! found. [`ReportOkIfClean`] gives the row "ok" at the end.
//!
//! The paths in the comments are relative to `core/translate/`.

use super::{
    target::Target,
    val::{OpenCursor, Val, Vals},
    Operation,
};
use crate::{
    translate::collate::CollationSeq,
    types::ValueType,
    vdbe::{
        builder::ProgramBuilder,
        insn::{CmpInsFlags, Insn},
    },
};

/// The state of the report of an integrity check.
#[derive(Debug, Clone, Copy)]
pub struct IntegrityReport {
    message: usize,
    scratch: usize,
    had_error: usize,
    remaining_errors: usize,
}

/// Gives a new report that stops the statement after `max_errors`
/// problems. Sites: `integrity_check.rs`.
pub struct DeclareIntegrityReport {
    pub max_errors: usize,
}

impl Operation for DeclareIntegrityReport {
    type Output = IntegrityReport;

    fn lower(self, program: &mut ProgramBuilder) -> IntegrityReport {
        let remaining_errors = program.alloc_register();
        let had_error = program.alloc_register();
        let message = program.alloc_register();
        let scratch = program.alloc_register();
        program.emit_insn(Insn::Integer {
            value: self.max_errors.saturating_sub(1) as i64,
            dest: remaining_errors,
        });
        program.emit_insn(Insn::Integer {
            value: 0,
            dest: had_error,
        });
        IntegrityReport {
            message,
            scratch,
            had_error,
            remaining_errors,
        }
    }
}

/// A problem that the report gives as one row.
pub enum Problem<'a> {
    /// A message that the check knows when the statement compiles.
    Text(String),
    /// "row N missing from index I", with the row number of the scan.
    RowMissingFromIndex { row_number: Val, index: &'a str },
}

/// A fact that a check of [`ReportUnless`] tests.
pub enum Holds {
    /// The value has the type `value_type`. When `column` names a cursor
    /// and a column of the record of its row, the serial type of the
    /// column in the record header gives the type, as in SQLite: a NaN
    /// REAL reads into a register as NULL. Sites: the column types of a
    /// STRICT table.
    IsType {
        value: Val,
        column: Option<(OpenCursor, usize)>,
        value_type: ValueType,
    },
    /// The value is not NULL. Sites: NOT NULL columns.
    NotNull(Val),
    /// The value is true or NULL. Sites: CHECK constraints, which pass for
    /// NULL.
    TrueOrNull(Val),
    /// The two counts are equal. Sites: the count of the entries of an
    /// index against the count of the rows of its table.
    Equal(Val, Val),
    /// The index of `cursor` has an entry with the key `key`. Sites: the
    /// entry of each row in each index.
    InIndex { cursor: OpenCursor, key: Vals },
}

/// Gives `problem` as a row of the report unless the fact holds.
pub struct ReportUnless<'a> {
    pub report: IntegrityReport,
    pub holds: Holds,
    pub problem: Problem<'a>,
    /// A place to jump to after the problem is reported. Sites: a NULL in
    /// a NOT NULL column of a STRICT table, which skips the type check of
    /// the column, as in SQLite.
    pub then_jump: Option<Target>,
}

impl Operation for ReportUnless<'_> {
    type Output = ();

    fn lower(self, program: &mut ProgramBuilder) {
        let holds = program.allocate_label();
        program.emit_insn(match self.holds {
            Holds::IsType {
                value,
                column,
                value_type,
            } => Insn::IsType {
                reg: value.reg,
                column: column.map(|(cursor, column)| (cursor.cursor, column)),
                target_pc: holds,
                value_type,
            },
            Holds::NotNull(value) => Insn::NotNull {
                reg: value.reg,
                target_pc: holds,
            },
            Holds::TrueOrNull(value) => Insn::If {
                reg: value.reg,
                target_pc: holds,
                jump_if_null: true,
            },
            Holds::Equal(lhs, rhs) => Insn::Eq {
                lhs: lhs.reg,
                rhs: rhs.reg,
                target_pc: holds,
                flags: CmpInsFlags::default(),
                collation: CollationSeq::for_internal_values(),
            },
            Holds::InIndex { cursor, key } => Insn::Found {
                cursor_id: cursor.cursor,
                target_pc: holds,
                record_reg: key.start,
                num_regs: key.count,
            },
        });
        report_problem(program, self.report, self.problem);
        if let Some(target) = self.then_jump {
            program.emit_insn(Insn::Goto {
                target_pc: target.label,
            });
        }
        program.preassign_label_to_next_insn(holds);
    }
}

/// Gives `problem` as a row of the report. Sites: a non-unique entry of a
/// unique index, which the code around it found with its own jumps.
pub struct ReportProblem<'a> {
    pub report: IntegrityReport,
    pub problem: Problem<'a>,
}

impl Operation for ReportProblem<'_> {
    type Output = ();

    fn lower(self, program: &mut ProgramBuilder) {
        report_problem(program, self.report, self.problem);
    }
}

/// Checks the B-trees of `roots` and the free list of the database, and
/// gives each problem that it finds as one row, after the line "*** in
/// database NAME ***". This is the first part of the pragma, as in SQLite.
pub struct CheckBtrees {
    pub report: IntegrityReport,
    pub db: usize,
    pub max_errors: usize,
    pub roots: Vec<i64>,
    pub dropped_roots: Vec<i64>,
    pub database_name: String,
}

impl Operation for CheckBtrees {
    type Output = ();

    fn lower(self, program: &mut ProgramBuilder) {
        let report = self.report;
        program.emit_insn(Insn::IntegrityCk {
            data: Box::new(crate::vdbe::insn::IntegrityCkData {
                db: self.db,
                max_errors: self.max_errors,
                roots: self.roots,
                dropped_roots: self.dropped_roots,
                message_register: report.message,
            }),
        });
        let no_problem = program.allocate_label();
        program.emit_insn(Insn::IsNull {
            reg: report.message,
            target_pc: no_problem,
        });
        program.emit_insn(Insn::String8 {
            value: format!("*** in database {} ***\n", self.database_name),
            dest: report.scratch,
        });
        program.emit_insn(Insn::Concat {
            lhs: report.scratch,
            rhs: report.message,
            dest: report.message,
        });
        emit_report_row(program, report);
        program.preassign_label_to_next_insn(no_problem);
    }
}

/// Gives the row "ok" when the report gave no problem.
pub struct ReportOkIfClean(pub IntegrityReport);

impl Operation for ReportOkIfClean {
    type Output = ();

    fn lower(self, program: &mut ProgramBuilder) {
        let report = self.0;
        let had_error = program.allocate_label();
        program.emit_insn(Insn::If {
            reg: report.had_error,
            target_pc: had_error,
            jump_if_null: false,
        });
        program.emit_insn(Insn::String8 {
            value: "ok".to_string(),
            dest: report.message,
        });
        program.emit_insn(Insn::ResultRow {
            start_reg: report.message,
            count: 1,
        });
        program.preassign_label_to_next_insn(had_error);
    }
}

/// Puts the message of `problem` in the message register and gives the
/// row.
fn report_problem(program: &mut ProgramBuilder, report: IntegrityReport, problem: Problem) {
    match problem {
        Problem::Text(text) => program.emit_insn(Insn::String8 {
            value: text,
            dest: report.message,
        }),
        Problem::RowMissingFromIndex { row_number, index } => {
            program.emit_insn(Insn::String8 {
                value: "row ".to_string(),
                dest: report.message,
            });
            program.emit_insn(Insn::Concat {
                lhs: report.message,
                rhs: row_number.reg,
                dest: report.message,
            });
            for text in [" missing from index ", index] {
                program.emit_insn(Insn::String8 {
                    value: text.to_string(),
                    dest: report.scratch,
                });
                program.emit_insn(Insn::Concat {
                    lhs: report.message,
                    rhs: report.scratch,
                    dest: report.message,
                });
            }
        }
    }
    emit_report_row(program, report);
}

/// Gives the message as a row, and stops the statement when this was the
/// last problem that the report may give.
fn emit_report_row(program: &mut ProgramBuilder, report: IntegrityReport) {
    program.emit_insn(Insn::Integer {
        value: 1,
        dest: report.had_error,
    });
    program.emit_insn(Insn::ResultRow {
        start_reg: report.message,
        count: 1,
    });
    let more_allowed = program.allocate_label();
    program.emit_insn(Insn::IfPos {
        reg: report.remaining_errors,
        target_pc: more_allowed,
        decrement_by: 1,
    });
    program.emit_insn(Insn::Halt {
        constraint_info: None,
        err_code: 0,
        on_error: None,
        description_reg: None,
        description: String::new(),
    });
    program.preassign_label_to_next_insn(more_allowed);
}
