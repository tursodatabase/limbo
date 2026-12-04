//! Steps of a hash join.
//!
//! [`BeginUnmatchedBuildRows`] with a body is a loop over the rows of the
//! build side that no probe row matched. A join that keeps those rows (FULL
//! OUTER) runs it after the probe loop, and again for each partition of a
//! grace hash join.
//!
//! The paths in the comments are relative to `core/translate/`.

use super::{target::Target, val::OpenCursor, Operation, Part};
use crate::vdbe::{builder::ProgramBuilder, insn::Insn, BranchOffset};

/// The build side of a hash join: its hash table, and the places that a
/// matched or unmatched entry is read into.
#[derive(Debug, Clone, Copy)]
pub struct BuildSide {
    hash_table: usize,
    /// The register that gets the rowid of the build row of an entry.
    entry_rowid: usize,
    /// The registers that get the payload columns of an entry, when the
    /// hash table stores a payload.
    payload_start: Option<usize>,
    payload_count: usize,
    /// The cursor on the build table. `None` when the payload holds every
    /// column that the query reads, and the table is not read.
    table_cursor: Option<usize>,
}

impl BuildSide {
    /// A seam of the migration: the handle of the build side that
    /// `HashCtx` describes with registers and a cursor. Hand-written code
    /// builds the hash table and reads the payload registers.
    ///
    /// Count the uses with `rg 'seam_from_hash_ctx'`. The count can only go
    /// down.
    pub(crate) fn seam_from_hash_ctx(
        hash_table_reg: usize,
        match_reg: usize,
        payload_start_reg: Option<usize>,
        payload_count: usize,
        build_table_cursor_id: Option<usize>,
    ) -> Self {
        Self {
            hash_table: hash_table_reg,
            entry_rowid: match_reg,
            payload_start: payload_start_reg,
            payload_count,
            table_cursor: build_table_cursor_id,
        }
    }
}

/// A loop over the unmatched rows of a build side. The body of the loop is
/// the body that the site gives to [`BeginUnmatchedBuildRows`]. Its end
/// goes to the next unmatched entry.
#[must_use = "the loop must have a body"]
pub struct UnmatchedBuildRows {
    build: BuildSide,
    loop_start: BranchOffset,
    next_row: Target,
    done: BranchOffset,
}

impl UnmatchedBuildRows {
    /// The place that ends the current row: the loop goes to the next
    /// unmatched entry. The code that tests the conditions of a row jumps
    /// here.
    pub fn next_row(&self) -> Target {
        self.next_row
    }
}

/// Starts a loop over the rows of the build side that no probe row
/// matched. In the body, the probe cursor `probe` reads as a row of NULLs,
/// the payload registers hold the payload of the build row, and the cursor
/// of the build table is on the build row.
///
/// The loop ends when the build table has no row for an entry. It does not
/// go to the next entry.
///
/// Sites: the two copies of the scan in `main_loop/hash.rs`: after the
/// probe loop, and for each partition of a grace hash join.
pub struct BeginUnmatchedBuildRows {
    pub build: BuildSide,
    pub probe: OpenCursor,
}

impl Operation for BeginUnmatchedBuildRows {
    type Output = UnmatchedBuildRows;

    fn lower(self, program: &mut ProgramBuilder) -> UnmatchedBuildRows {
        let build = self.build;
        let done = program.allocate_label();
        let loop_start = program.allocate_label();
        let next_row = Target {
            label: program.allocate_label(),
        };
        program.emit_insn(Insn::NullRow {
            cursor_id: self.probe.cursor,
        });
        program.emit_insn(Insn::HashScanUnmatched {
            hash_table_id: build.hash_table,
            dest_reg: build.entry_rowid,
            target_pc: done,
            payload_dest_reg: build.payload_start,
            num_payload: build.payload_count,
        });
        program.preassign_label_to_next_insn(loop_start);
        if let Some(cursor_id) = build.table_cursor {
            program.emit_insn(Insn::SeekRowid {
                cursor_id,
                src_reg: build.entry_rowid,
                target_pc: done,
            });
        }
        UnmatchedBuildRows {
            build,
            loop_start,
            next_row,
            done,
        }
    }
}

/// Ends the loop of [`BeginUnmatchedBuildRows`]: places
/// [`UnmatchedBuildRows::next_row`] and goes to the next unmatched entry.
impl Part for UnmatchedBuildRows {
    fn close(self, program: &mut ProgramBuilder) {
        let UnmatchedBuildRows {
            build,
            loop_start,
            next_row,
            done,
        } = self;
        program.preassign_label_to_next_insn(next_row.label);
        program.emit_insn(Insn::HashNextUnmatched {
            hash_table_id: build.hash_table,
            dest_reg: build.entry_rowid,
            target_pc: done,
            payload_dest_reg: build.payload_start,
            num_payload: build.payload_count,
        });
        program.emit_insn(Insn::Goto {
            target_pc: loop_start,
        });
        program.preassign_label_to_next_insn(done);
    }
}
