//! The registers, cursors and jump targets of each instruction.
//!
//! [`Insn::map_operands`] is the one place that knows which fields of an
//! instruction are registers, which are cursors and which are jump targets,
//! and whether the instruction reads or writes each register. Its `match` has
//! no wildcard arm, so a new instruction does not compile until its operands
//! are listed here.
//!
//! The bytecode verifier and the bytecode comparison of this module's
//! siblings are built on it.
//!
//! No production code uses these modules, so they are compiled only for
//! tests and with the `test_helper` feature.

use super::{
    insn::{Insn, RegisterOrLiteral},
    BranchOffset, CursorID,
};

/// How an instruction uses a register.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Access {
    /// The instruction reads the value and does not change it.
    Read,
    /// The instruction sets the value and does not read the old one.
    Write,
    /// The instruction reads the value and then changes it.
    ReadWrite,
}

impl Access {
    pub const fn reads(self) -> bool {
        matches!(self, Self::Read | Self::ReadWrite)
    }

    pub const fn writes(self) -> bool {
        matches!(self, Self::Write | Self::ReadWrite)
    }
}

/// How an instruction uses a cursor.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CursorRole {
    /// The instruction opens the cursor.
    Open,
    /// The instruction needs the cursor to be open.
    Use,
    /// The instruction closes the cursor.
    Close,
}

/// One operand of an instruction.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum Operand {
    /// One register.
    Reg {
        reg: usize,
        access: Access,
    },
    /// `count` registers that follow each other, from `start`. The count can
    /// be zero.
    Range {
        start: usize,
        count: usize,
        access: Access,
    },
    Cursor {
        id: CursorID,
        role: CursorRole,
    },
    Jump {
        target: BranchOffset,
    },
}

/// Gives a new value for each operand of an instruction. The default methods
/// keep the operand.
pub trait OperandMap {
    fn reg(&mut self, reg: usize, _access: Access) -> usize {
        reg
    }

    /// Returns the new first register of the range. The count stays.
    fn range(&mut self, start: usize, _count: usize, _access: Access) -> usize {
        start
    }

    fn cursor(&mut self, id: CursorID, _role: CursorRole) -> CursorID {
        id
    }

    fn jump(&mut self, target: BranchOffset) -> BranchOffset {
        target
    }
}

struct Collect<F: FnMut(Operand)>(F);

impl<F: FnMut(Operand)> OperandMap for Collect<F> {
    fn reg(&mut self, reg: usize, access: Access) -> usize {
        (self.0)(Operand::Reg { reg, access });
        reg
    }

    fn range(&mut self, start: usize, count: usize, access: Access) -> usize {
        (self.0)(Operand::Range {
            start,
            count,
            access,
        });
        start
    }

    fn cursor(&mut self, id: CursorID, role: CursorRole) -> CursorID {
        (self.0)(Operand::Cursor { id, role });
        id
    }

    fn jump(&mut self, target: BranchOffset) -> BranchOffset {
        (self.0)(Operand::Jump { target });
        target
    }
}

use Access::{Read, ReadWrite, Write};
use CursorRole::{Close, Open, Use};

impl Insn {
    /// Returns the operands of the instruction, in the order of
    /// [`Insn::map_operands`].
    pub fn operands(&self) -> Vec<Operand> {
        let mut operands = Vec::new();
        // map_operands takes the instruction by mutable reference so that one
        // match serves both reading and renaming. The clone keeps `self` as
        // it is; only verification and tests call this.
        self.clone()
            .map_operands(&mut Collect(|operand| operands.push(operand)));
        operands
    }

    /// Replaces each register, cursor and jump target of the instruction with
    /// the value that `map` gives for it.
    pub fn map_operands(&mut self, map: &mut impl OperandMap) {
        // One register in a `usize` or `u32` field.
        macro_rules! reg {
            ($field:expr, $access:expr) => {
                *$field = map.reg(*$field as usize, $access) as _
            };
        }
        // One register in a `u32` field.
        macro_rules! reg32 {
            ($field:expr, $access:expr) => {
                *$field = map.reg(*$field as usize, $access) as u32
            };
        }
        // One register in an `Option<usize>` or `Option<u32>` field.
        macro_rules! opt_reg {
            ($field:expr, $access:expr) => {
                if let Some(reg) = $field {
                    *reg = map.reg(*reg as usize, $access) as _;
                }
            };
        }
        // A range of registers with its first register in a `usize` or
        // `u32` field.
        macro_rules! range {
            ($start:expr, $count:expr, $access:expr) => {
                *$start = map.range(*$start as usize, ($count) as usize, $access) as _
            };
        }
        macro_rules! range32 {
            ($start:expr, $count:expr, $access:expr) => {
                *$start = map.range(*$start as usize, $count as usize, $access) as u32
            };
        }
        macro_rules! cursor {
            ($field:expr, $role:expr) => {
                *$field = map.cursor(*$field, $role)
            };
        }
        macro_rules! jump {
            ($field:expr) => {
                *$field = map.jump(*$field)
            };
        }
        // The registers that an error message of a constraint reads.
        macro_rules! constraint {
            ($info:expr) => {
                if let Some(info) = $info {
                    for reg in &mut info.violation_regs {
                        reg!(reg, Read);
                    }
                }
            };
        }
        // `dest = lhs op rhs`.
        macro_rules! binary {
            ($lhs:expr, $rhs:expr, $dest:expr) => {{
                reg!($lhs, Read);
                reg!($rhs, Read);
                reg!($dest, Write);
            }};
        }
        // A key that is `num_regs` registers, or one record register when
        // `num_regs` is zero.
        macro_rules! key {
            ($start:expr, $num_regs:expr) => {
                if $num_regs == 0 {
                    reg!($start, Read);
                } else {
                    range!($start, $num_regs, Read);
                }
            };
        }

        match self {
            Insn::Init { target_pc } | Insn::Goto { target_pc } => jump!(target_pc),
            Insn::Next {
                cursor_id,
                pc_if_next,
                fullscan: _,
                is_index: _,
            } => {
                cursor!(cursor_id, Use);
                jump!(pc_if_next);
            }
            Insn::Prev {
                cursor_id,
                pc_if_prev,
                fullscan: _,
                is_index: _,
            } => {
                cursor!(cursor_id, Use);
                jump!(pc_if_prev);
            }
            Insn::VNext {
                cursor_id,
                pc_if_next,
            }
            | Insn::SorterNext {
                cursor_id,
                pc_if_next,
            } => {
                cursor!(cursor_id, Use);
                jump!(pc_if_next);
            }
            Insn::ResultRow { start_reg, count } => range!(start_reg, *count, Read),
            Insn::Column {
                cursor_id,
                column: _,
                dest,
                default: _,
            }
            | Insn::VColumn {
                cursor_id,
                column: _,
                dest,
            } => {
                cursor!(cursor_id, Use);
                reg!(dest, Write);
            }
            Insn::ColumnRange {
                cursor_id,
                start_column: _,
                dest,
                defaults,
            } => {
                cursor!(cursor_id, Use);
                range!(dest, defaults.len(), Write);
            }
            Insn::RowId { cursor_id, dest }
            | Insn::RowData { cursor_id, dest }
            | Insn::IdxRowId { cursor_id, dest } => {
                cursor!(cursor_id, Use);
                reg!(dest, Write);
            }
            Insn::Eq {
                lhs,
                rhs,
                target_pc,
                flags: _,
                collation: _,
            }
            | Insn::Ne {
                lhs,
                rhs,
                target_pc,
                flags: _,
                collation: _,
            }
            | Insn::Lt {
                lhs,
                rhs,
                target_pc,
                flags: _,
                collation: _,
            }
            | Insn::Le {
                lhs,
                rhs,
                target_pc,
                flags: _,
                collation: _,
            }
            | Insn::Gt {
                lhs,
                rhs,
                target_pc,
                flags: _,
                collation: _,
            }
            | Insn::Ge {
                lhs,
                rhs,
                target_pc,
                flags: _,
                collation: _,
            } => {
                reg!(lhs, Read);
                reg!(rhs, Read);
                jump!(target_pc);
            }
            Insn::If {
                reg,
                target_pc,
                jump_if_null: _,
            }
            | Insn::IfNot {
                reg,
                target_pc,
                jump_if_null: _,
            } => {
                reg!(reg, Read);
                jump!(target_pc);
            }
            Insn::NotNull { reg, target_pc }
            | Insn::IsNull { reg, target_pc }
            | Insn::IfNeg { reg, target_pc }
            => {
                reg!(reg, Read);
                jump!(target_pc);
            }
            Insn::IsType {
                reg,
                column,
                target_pc,
                value_type: _,
            } => {
                reg!(reg, Read);
                if let Some((cursor_id, _)) = column {
                    cursor!(cursor_id, Use);
                }
                jump!(target_pc);
            }
            Insn::IfPos {
                reg,
                target_pc,
                decrement_by: _,
            }
            | Insn::DecrJumpZero { reg, target_pc } => {
                reg!(reg, ReadWrite);
                jump!(target_pc);
            }
            Insn::Gosub {
                target_pc,
                return_reg,
            } => {
                reg!(return_reg, Write);
                jump!(target_pc);
            }
            Insn::Return {
                return_reg,
                can_fallthrough: _,
            } => reg!(return_reg, Read),
            Insn::Integer { value: _, dest }
            | Insn::Real { value: _, dest }
            | Insn::String8 { value: _, dest }
            | Insn::Blob { value: _, dest }
            | Insn::Variable { index: _, dest }
            | Insn::ChangeCount { dest } => reg!(dest, Write),
            Insn::Int64 {
                _p1,
                out_reg,
                _p3,
                value: _,
            } => reg!(out_reg, Write),
            Insn::Null { dest, dest_end } | Insn::BeginSubrtn { dest, dest_end } => {
                match dest_end {
                    // `dest_end` is the last register of the range.
                    Some(end) => {
                        let count = *end + 1 - *dest;
                        range!(dest, count, Write);
                        *end = *dest + count - 1;
                    }
                    None => reg!(dest, Write),
                }
            }
            Insn::NullRow { cursor_id } => cursor!(cursor_id, Use),
            Insn::IfNullRow {
                cursor_id,
                target_pc,
                dest,
            } => {
                cursor!(cursor_id, Use);
                reg!(dest, Write);
                jump!(target_pc);
            }
            Insn::Add { lhs, rhs, dest }
            | Insn::Subtract { lhs, rhs, dest }
            | Insn::Multiply { lhs, rhs, dest }
            | Insn::Divide { lhs, rhs, dest }
            | Insn::Remainder { lhs, rhs, dest }
            | Insn::BitAnd { lhs, rhs, dest }
            | Insn::BitOr { lhs, rhs, dest }
            | Insn::ShiftRight { lhs, rhs, dest }
            | Insn::ShiftLeft { lhs, rhs, dest }
            | Insn::Concat { lhs, rhs, dest }
            | Insn::And { lhs, rhs, dest }
            | Insn::Or { lhs, rhs, dest }
            | Insn::ArrayConcat { lhs, rhs, dest } => binary!(lhs, rhs, dest),
            Insn::ZeroOrNull { rg1, rg2, dest } => binary!(rg1, rg2, dest),
            Insn::MemMax { dest_reg, src_reg } => {
                reg!(dest_reg, ReadWrite);
                reg!(src_reg, Read);
            }
            Insn::Compare {
                start_reg_a,
                start_reg_b,
                count,
                key_info: _,
            } => {
                range!(start_reg_a, *count, Read);
                range!(start_reg_b, *count, Read);
            }
            Insn::BitNot { reg, dest }
            | Insn::Not { reg, dest }
            | Insn::IsTrue {
                reg,
                dest,
                null_value: _,
                invert: _,
            }
            | Insn::ArrayLength { reg, dest }
            | Insn::ArrayLowerBound { reg, dest } => {
                reg!(reg, Read);
                reg!(dest, Write);
            }
            Insn::Checkpoint {
                database: _,
                checkpoint_mode: _,
                dest,
            } => range!(dest, 3, Write),
            Insn::Jump {
                target_pc_lt,
                target_pc_eq,
                target_pc_gt,
            } => {
                jump!(target_pc_lt);
                jump!(target_pc_eq);
                jump!(target_pc_gt);
            }
            Insn::Move {
                source_reg,
                dest_reg,
                count,
            } => {
                // Move leaves NULL in the source registers.
                range!(source_reg, *count, ReadWrite);
                range!(dest_reg, *count, Write);
            }
            Insn::Copy {
                src_reg,
                dst_reg,
                extra_amount,
            } => {
                range!(src_reg, *extra_amount + 1, Read);
                range!(dst_reg, *extra_amount + 1, Write);
            }
            Insn::Filter {
                cursor_id,
                target_pc,
                key_reg,
                num_keys,
            } => {
                cursor!(cursor_id, Use);
                range!(key_reg, *num_keys, Read);
                jump!(target_pc);
            }
            Insn::FilterAdd {
                cursor_id,
                key_reg,
                num_keys,
            } => {
                cursor!(cursor_id, Use);
                range!(key_reg, *num_keys, Read);
            }
            Insn::OpenRead {
                cursor_id,
                root_page: _,
                db: _,
            } => cursor!(cursor_id, Open),
            Insn::OpenWrite {
                cursor_id,
                root_page,
                db: _,
            } => {
                if let RegisterOrLiteral::Register(reg) = root_page {
                    reg!(reg, Read);
                }
                cursor!(cursor_id, Open);
            }
            Insn::VOpen { cursor_id }
            | Insn::OpenEphemeral {
                cursor_id,
                is_table: _,
            }
            | Insn::OpenAutoindex { cursor_id } => cursor!(cursor_id, Open),
            Insn::OpenDup {
                new_cursor_id,
                original_cursor_id,
            } => {
                cursor!(original_cursor_id, Use);
                cursor!(new_cursor_id, Open);
            }
            Insn::OpenPseudo {
                cursor_id,
                content_reg,
                num_fields: _,
            } => {
                // The cursor reads the register later, each time a column of
                // the cursor is read.
                reg!(content_reg, Read);
                cursor!(cursor_id, Open);
            }
            Insn::VCreate {
                module_name,
                table_name,
                args_reg,
            } => {
                reg!(module_name, Read);
                reg!(table_name, Read);
                opt_reg!(args_reg, Read);
            }
            Insn::VFilter {
                cursor_id,
                pc_if_empty,
                arg_count,
                args_reg,
                idx_str,
                idx_num: _,
            } => {
                cursor!(cursor_id, Use);
                range!(args_reg, *arg_count, Read);
                opt_reg!(idx_str, Read);
                jump!(pc_if_empty);
            }
            Insn::VUpdate {
                cursor_id,
                arg_count,
                start_reg,
                conflict_action: _,
            } => {
                cursor!(cursor_id, Use);
                range!(start_reg, *arg_count, Read);
            }
            Insn::VDestroy {
                table_name: _,
                db: _,
            } => {}
            Insn::VBegin { cursor_id } => cursor!(cursor_id, Use),
            Insn::VRename {
                cursor_id,
                new_name_reg,
            } => {
                cursor!(cursor_id, Use);
                reg!(new_name_reg, Read);
            }
            Insn::Rewind {
                cursor_id,
                pc_if_empty,
            }
            | Insn::Last {
                cursor_id,
                pc_if_empty,
            }
            | Insn::SorterSort {
                cursor_id,
                pc_if_empty,
            } => {
                cursor!(cursor_id, Use);
                jump!(pc_if_empty);
            }
            Insn::ColumnHasField {
                cursor_id,
                column: _,
                target_pc,
            } => {
                cursor!(cursor_id, Use);
                jump!(target_pc);
            }
            Insn::TypeCheck {
                start_reg,
                count,
                check_generated: _,
                table_reference: _,
            } => range!(start_reg, *count, ReadWrite),
            Insn::ConvertToType {
                reg,
                storage_class: _,
                description: _,
            } => reg!(reg, ReadWrite),
            Insn::TypeConversion {
                function: _,
                reg,
                params_reg,
                param_count,
                description: _,
            } => {
                reg!(reg, ReadWrite);
                range!(params_reg, *param_count, Read);
            }
            Insn::ArrayEncode { data } => reg!(&mut data.reg, ReadWrite),
            Insn::ArrayDecode {
                reg,
                element_output: _,
            } => reg!(reg, ReadWrite),
            Insn::ValueOutput { reg, output: _ } => reg!(reg, ReadWrite),
            Insn::ArrayElement {
                array_reg,
                index_reg,
                dest,
                subscript: _,
            } => binary!(array_reg, index_reg, dest),
            Insn::ArraySetLowerBound { reg, bound_reg } => {
                reg!(reg, ReadWrite);
                reg!(bound_reg, Read);
            }
            Insn::MakeArray {
                start_reg,
                count,
                dest,
            } => {
                range!(start_reg, *count, Read);
                reg!(dest, Write);
            }
            Insn::StructField {
                src_reg,
                field_index: _,
                dest,
            }
            | Insn::UnionTag {
                src_reg,
                dest,
                tag_names: _,
            }
            | Insn::UnionExtract {
                src_reg,
                expected_tag: _,
                dest,
            } => {
                reg!(src_reg, Read);
                reg!(dest, Write);
            }
            Insn::UnionPack {
                tag_index: _,
                value_reg,
                dest,
            } => {
                reg!(value_reg, Read);
                reg!(dest, Write);
            }
            Insn::BlobRead {
                cursor,
                column: _,
                offset,
                amount,
                dest,
            } => {
                cursor!(cursor, Use);
                reg!(offset, Read);
                reg!(amount, Read);
                reg!(dest, Write);
            }
            Insn::BlobWrite {
                cursor,
                column: _,
                offset,
                src,
                dest,
            } => {
                cursor!(cursor, Use);
                reg!(offset, Read);
                reg!(src, Read);
                reg!(dest, Write);
            }
            Insn::BlobLen {
                cursor,
                column: _,
                dest,
            } => {
                cursor!(cursor, Use);
                reg!(dest, Write);
            }
            Insn::ArraySetElement {
                array_reg,
                index_reg,
                value_reg,
                dest,
            } => {
                reg!(array_reg, Read);
                reg!(index_reg, Read);
                reg!(value_reg, Read);
                reg!(dest, Write);
            }
            Insn::ArraySlice {
                array_reg,
                start_reg,
                end_reg,
                dest,
            } => {
                reg!(array_reg, Read);
                reg!(start_reg, Read);
                reg!(end_reg, Read);
                reg!(dest, Write);
            }
            Insn::MakeRecord {
                start_reg,
                count,
                dest_reg,
                index_name: _,
                affinity_str: _,
            } => {
                range32!(start_reg, *count, Read);
                reg32!(dest_reg, Write);
            }
            Insn::Halt {
                constraint_info,
                err_code: _,
                description: _,
                on_error: _,
                description_reg,
            } => {
                opt_reg!(description_reg, Read);
                constraint!(constraint_info);
            }
            Insn::HaltIfNull {
                constraint_info,
                target_reg,
                description: _,
                err_code: _,
                on_error: _,
            } => {
                reg!(target_reg, Read);
                constraint!(constraint_info);
            }
            Insn::RowSecurityViolation { denial: _ }
            | Insn::Transaction {
                db: _,
                tx_mode: _,
                schema_cookie: _,
            }
            | Insn::AutoCommit {
                auto_commit: _,
                rollback: _,
                concurrent: _,
                read_only: _,
            }
            | Insn::Savepoint { op: _, name: _ }
            | Insn::ResetCount
            | Insn::Noop => {}
            Insn::Program {
                param_registers,
                program: _,
                ignore_jump_target,
            } => {
                for reg in param_registers {
                    reg!(reg, Read);
                }
                jump!(ignore_jump_target);
            }
            Insn::RealAffinity { register } => reg!(register, ReadWrite),
            Insn::SeekRowid {
                cursor_id,
                src_reg,
                target_pc,
            } => {
                cursor!(cursor_id, Use);
                reg!(src_reg, Read);
                jump!(target_pc);
            }
            Insn::SeekEnd { cursor_id }
            | Insn::FinishSeek { cursor_id }
            | Insn::ResetSorter { cursor_id } => cursor!(cursor_id, Use),
            Insn::DeferredSeek {
                index_cursor_id,
                table_cursor_id,
            } => {
                cursor!(index_cursor_id, Use);
                cursor!(table_cursor_id, Use);
            }
            Insn::SeekGE {
                is_index: _,
                cursor_id,
                start_reg,
                num_regs,
                target_pc,
                eq_only: _,
                null_matching_mask: _,
            }
            | Insn::SeekLE {
                is_index: _,
                cursor_id,
                start_reg,
                num_regs,
                target_pc,
                eq_only: _,
                null_matching_mask: _,
            }
            | Insn::SeekGT {
                is_index: _,
                cursor_id,
                start_reg,
                num_regs,
                target_pc,
            }
            | Insn::SeekLT {
                is_index: _,
                cursor_id,
                start_reg,
                num_regs,
                target_pc,
            }
            | Insn::IdxGE {
                cursor_id,
                start_reg,
                num_regs,
                target_pc,
            }
            | Insn::IdxGT {
                cursor_id,
                start_reg,
                num_regs,
                target_pc,
            }
            | Insn::IdxLE {
                cursor_id,
                start_reg,
                num_regs,
                target_pc,
            }
            | Insn::IdxLT {
                cursor_id,
                start_reg,
                num_regs,
                target_pc,
            } => {
                cursor!(cursor_id, Use);
                range!(start_reg, *num_regs, Read);
                jump!(target_pc);
            }
            Insn::IdxInsert {
                cursor_id,
                record_reg,
                unpacked_start,
                unpacked_count,
                flags: _,
            } => {
                cursor!(cursor_id, Use);
                reg!(record_reg, Read);
                if let (Some(start), Some(count)) = (unpacked_start, unpacked_count) {
                    range!(start, *count as usize, Read);
                }
            }
            Insn::AggStep { data } => {
                reg!(&mut data.acc_reg, ReadWrite);
                // Register 0 means that the function does not have the
                // argument.
                if data.col != 0 {
                    reg!(&mut data.col, Read);
                }
                if data.delimiter != 0 {
                    reg!(&mut data.delimiter, Read);
                }
                opt_reg!(&mut data.minmax_keeps_best_reg, Write);
            }
            Insn::AggInverse {
                acc_reg,
                col,
                delimiter,
                func: _,
            } => {
                reg!(acc_reg, ReadWrite);
                if *col != 0 {
                    reg!(col, Read);
                }
                if *delimiter != 0 {
                    reg!(delimiter, Read);
                }
            }
            Insn::AggFinal {
                register,
                func: _,
                collation: _,
            } => reg!(register, ReadWrite),
            Insn::AggValue {
                acc_reg,
                dest_reg,
                func: _,
                collation: _,
            } => {
                reg!(acc_reg, Read);
                reg!(dest_reg, Write);
            }
            // The number of payload registers depends on the function, so
            // only the first one is listed.
            Insn::AggContextLoad {
                acc_reg,
                payload_start_reg,
                func: _,
            } => {
                reg!(acc_reg, Write);
                reg!(payload_start_reg, Read);
            }
            Insn::AggContextStore {
                acc_reg,
                payload_start_reg,
                func: _,
            } => {
                reg!(acc_reg, Read);
                reg!(payload_start_reg, Write);
            }
            Insn::IvmSumStep { data } => {
                reg!(&mut data.arg_reg, Read);
                reg!(&mut data.weight_reg, Read);
                reg!(&mut data.int_wrapped_reg, ReadWrite);
                reg!(&mut data.int_wrap_count_reg, ReadWrite);
                reg!(&mut data.float_sum_reg, ReadWrite);
                reg!(&mut data.float_err_reg, ReadWrite);
                reg!(&mut data.non_int_count_reg, ReadWrite);
                reg!(&mut data.non_null_count_reg, ReadWrite);
            }
            Insn::IvmSumFinalize { data } => {
                reg!(&mut data.int_wrapped_reg, Read);
                reg!(&mut data.int_wrap_count_reg, Read);
                reg!(&mut data.float_sum_reg, Read);
                reg!(&mut data.float_err_reg, Read);
                reg!(&mut data.non_int_count_reg, Read);
                reg!(&mut data.non_null_count_reg, Read);
                reg!(&mut data.dest_reg, Write);
            }
            Insn::SorterOpen { data } => cursor!(&mut data.cursor_id, Open),
            Insn::SorterInsert {
                cursor_id,
                record_reg,
            } => {
                cursor!(cursor_id, Use);
                reg!(record_reg, Read);
            }
            Insn::SorterCompare {
                cursor_id,
                pc_when_nonequal,
                sorted_record_reg,
                num_regs: _,
            } => {
                cursor!(cursor_id, Use);
                reg!(sorted_record_reg, Read);
                jump!(pc_when_nonequal);
            }
            Insn::SorterData {
                cursor_id,
                dest_reg,
                pseudo_cursor,
            } => {
                cursor!(cursor_id, Use);
                reg!(dest_reg, Write);
                cursor!(pseudo_cursor, Use);
            }
            Insn::RowSetAdd {
                rowset_reg,
                value_reg,
            } => {
                reg!(rowset_reg, ReadWrite);
                reg!(value_reg, Read);
            }
            Insn::RowSetRead {
                rowset_reg,
                pc_if_empty,
                dest_reg,
            } => {
                reg!(rowset_reg, ReadWrite);
                reg!(dest_reg, Write);
                jump!(pc_if_empty);
            }
            Insn::RowSetTest {
                rowset_reg,
                pc_if_found,
                value_reg,
                batch: _,
            } => {
                reg!(rowset_reg, ReadWrite);
                reg!(value_reg, Read);
                jump!(pc_if_found);
            }
            Insn::Function {
                constant_mask: _,
                start_reg,
                dest,
                func,
            } => {
                range!(start_reg, func.arg_count, Read);
                match func.func {
                    // These functions write a whole row of the schema table:
                    // type, name, tbl_name, rootpage and sql.
                    crate::function::Func::AlterTable(_) => range!(dest, 5, Write),
                    _ => reg!(dest, Write),
                }
            }
            Insn::Cast { reg, affinity: _ } => reg!(reg, ReadWrite),
            Insn::InitCoroutine {
                yield_reg,
                jump_on_definition,
                start_offset,
            } => {
                reg!(yield_reg, Write);
                jump!(jump_on_definition);
                jump!(start_offset);
            }
            Insn::EndCoroutine { yield_reg } => reg!(yield_reg, Read),
            Insn::Yield {
                yield_reg,
                end_offset,
                subtype_clear_start_reg,
                subtype_clear_count,
            } => {
                reg!(yield_reg, ReadWrite);
                range!(subtype_clear_start_reg, *subtype_clear_count, ReadWrite);
                jump!(end_offset);
            }
            Insn::Insert {
                cursor,
                key_reg,
                record_reg,
                flag: _,
                table_name: _,
            } => {
                cursor!(cursor, Use);
                reg!(key_reg, Read);
                reg!(record_reg, Read);
            }
            Insn::Delete {
                cursor_id,
                table_name: _,
                is_part_of_update: _,
            } => cursor!(cursor_id, Use),
            Insn::IdxDelete {
                start_reg,
                num_regs,
                cursor_id,
                raise_error_if_no_matching_entry: _,
            } => {
                cursor!(cursor_id, Use);
                range!(start_reg, *num_regs, Read);
            }
            Insn::NewRowid {
                cursor,
                rowid_reg,
                prev_largest_reg,
            } => {
                cursor!(cursor, Use);
                reg!(rowid_reg, Write);
                // Register 0 means that there is no such register.
                if *prev_largest_reg != 0 {
                    reg!(prev_largest_reg, ReadWrite);
                }
            }
            Insn::MustBeInt { reg, target_pc } => {
                reg!(reg, ReadWrite);
                if let Some(target_pc) = target_pc {
                    jump!(target_pc);
                }
            }
            Insn::GetSubtype { src_reg, dest_reg } => {
                reg!(src_reg, Read);
                reg!(dest_reg, Write);
            }
            Insn::SetSubtype {
                subtype_reg,
                dest_reg,
            } => {
                reg!(subtype_reg, Read);
                reg!(dest_reg, ReadWrite);
            }
            Insn::SoftNull { reg } => reg!(reg, Write),
            Insn::NoConflict {
                cursor_id,
                target_pc,
                record_reg,
                num_regs,
            }
            | Insn::Found {
                cursor_id,
                target_pc,
                record_reg,
                num_regs,
            }
            | Insn::NotFound {
                cursor_id,
                target_pc,
                record_reg,
                num_regs,
            } => {
                cursor!(cursor_id, Use);
                key!(record_reg, *num_regs);
                jump!(target_pc);
            }
            Insn::NotExists {
                cursor,
                rowid_reg,
                target_pc,
            } => {
                cursor!(cursor, Use);
                reg!(rowid_reg, Read);
                jump!(target_pc);
            }
            Insn::OffsetLimit {
                limit_reg,
                combined_reg,
                offset_reg,
            } => {
                reg!(limit_reg, Read);
                reg!(offset_reg, Read);
                reg!(combined_reg, Write);
            }
            Insn::CreateBtree {
                db: _,
                root,
                flags: _,
            } => reg!(root, Write),
            Insn::IndexMethodCreate { db: _, cursor_id }
            | Insn::IndexMethodDestroy { db: _, cursor_id }
            | Insn::IndexMethodOptimize { db: _, cursor_id } => cursor!(cursor_id, Use),
            Insn::IndexMethodQuery {
                db: _,
                cursor_id,
                start_reg,
                // The number of registers, not a register.
                count_reg,
                pc_if_empty,
            } => {
                cursor!(cursor_id, Use);
                range!(start_reg, *count_reg, Read);
                jump!(pc_if_empty);
            }
            Insn::ClearBtree {
                db: _,
                root: _,
                count: _,
            } => {}
            Insn::Destroy {
                db: _,
                root: _,
                former_root_reg,
                is_temp: _,
            } => reg!(former_root_reg, Write),
            Insn::DropTable {
                db: _,
                namespace: _,
                _p2,
                _p3,
                table_name: _,
            } => {}
            Insn::DropView {
                db: _,
                namespace: _,
                view_name: _,
            }
            | Insn::DropIndex {
                db: _,
                namespace: _,
                index: _,
            }
            | Insn::DropTrigger {
                db: _,
                namespace: _,
                trigger_name: _,
            }
            | Insn::DropType {
                db: _,
                type_name: _,
            }
            | Insn::AddSequence { data: _ }
            | Insn::DropSequence {
                db: _,
                namespace: _,
                seq_name: _,
            }
            | Insn::AddNamespace {
                db: _,
                namespace: _,
                name: _,
            }
            | Insn::DropNamespace {
                db: _,
                namespace: _,
            }
            | Insn::AddType { db: _, sql: _ } => {}
            Insn::SequenceBeginInnerTx {
                db: _,
                path_kind_reg,
                saved_outer_reg,
            } => {
                reg!(path_kind_reg, Write);
                reg!(saved_outer_reg, Write);
            }
            Insn::SequenceCommitInnerTx {
                db: _,
                path_kind_reg,
                saved_outer_reg,
                status_reg,
            } => {
                reg!(path_kind_reg, Read);
                reg!(saved_outer_reg, Read);
                reg!(status_reg, Write);
            }
            Insn::SequenceComputeNext { data } => {
                reg!(&mut data.in_value_reg, Read);
                reg!(&mut data.in_is_called_reg, Read);
                reg!(&mut data.was_empty_reg, Read);
                reg!(&mut data.out_value_reg, Write);
            }
            Insn::SetSequenceCurrval {
                db: _,
                namespace: _,
                seq_name: _,
                value_reg,
            }
            | Insn::SequenceTrackAllocation {
                db: _,
                namespace: _,
                seq_name: _,
                value_reg,
            } => reg!(value_reg, Read),
            Insn::SequenceRegisterAllocation {
                db: _,
                namespace: _,
                seq_name: _,
                value_reg,
                saved_outer_reg,
            } => {
                reg!(value_reg, Read);
                reg!(saved_outer_reg, Read);
            }
            Insn::CatalogApply {
                db: _,
                apply: _,
                value_regs,
            } => {
                for reg in value_regs {
                    reg!(reg, Read);
                }
            }
            Insn::Close { cursor_id } => cursor!(cursor_id, Close),
            Insn::ParseSchema {
                db: _,
                where_clause: _,
                trigger_target_database_id: _,
            } => {}
            Insn::PopulateMaterializedViews { cursors } => {
                for (_, cursor_id) in cursors {
                    cursor!(cursor_id, Use);
                }
            }
            Insn::AddImm { register, value: _ } => reg!(register, ReadWrite),
            Insn::PageCount { db: _, dest }
            | Insn::ReadCookie {
                db: _,
                dest,
                cookie: _,
            }
            | Insn::MaxPgcnt {
                db: _,
                dest,
                new_max: _,
            }
            | Insn::JournalMode {
                db: _,
                dest,
                new_mode: _,
            } => reg!(dest, Write),
            Insn::SetCookie {
                db: _,
                cookie: _,
                value: _,
                p5: _,
            } => {}
            Insn::Once {
                target_pc_when_reentered,
            } => jump!(target_pc_when_reentered),
            Insn::ResetOnce { region_end } => jump!(region_end),
            Insn::Affinity {
                start_reg,
                count,
                affinities: _,
            } => range!(start_reg, count.get(), ReadWrite),
            Insn::Count {
                cursor_id,
                target_reg,
                exact: _,
            }
            | Insn::Sequence {
                cursor_id,
                target_reg,
            } => {
                cursor!(cursor_id, Use);
                reg!(target_reg, Write);
            }
            Insn::SequenceTest {
                cursor_id,
                target_pc,
                // The instruction does not use this register.
                value_reg: _,
            } => {
                cursor!(cursor_id, Use);
                jump!(target_pc);
            }
            Insn::IntegrityCk { data } => reg!(&mut data.message_register, Write),
            Insn::RenameTable { data: _ }
            | Insn::DropColumn {
                db: _,
                namespace: _,
                table: _,
                column_index: _,
            }
            | Insn::AddColumn { data: _ }
            | Insn::AlterColumn { data: _ }
            | Insn::Explain {
                p1: _,
                p2: _,
                detail: _,
            }
            | Insn::FkCheck { deferred: _ } => {}
            Insn::FkCounter {
                constraint_info,
                increment_value: _,
                deferred: _,
            } => constraint!(constraint_info),
            Insn::FkIfZero {
                deferred: _,
                target_pc,
            } => jump!(target_pc),
            // Hash tables have ids of their own. They are not cursors and are
            // not listed.
            Insn::HashBuild { data } => {
                cursor!(&mut data.cursor_id, Use);
                range!(&mut data.key_start_reg, data.num_keys, Read);
                if let Some(start) = &mut data.payload_start_reg {
                    range!(start, data.num_payload, Read);
                }
            }
            Insn::HashDistinct { data } => {
                range!(&mut data.key_start_reg, data.num_keys, Read);
                jump!(&mut data.target_pc);
            }
            Insn::HashProbe {
                hash_table_id: _,
                key_start_reg,
                num_keys,
                dest_reg,
                target_pc,
                deferred_target_pc,
                payload_dest_reg,
                num_payload,
                probe_rowid_reg,
            } => {
                range32!(key_start_reg, *num_keys, Read);
                if let Some(reg) = probe_rowid_reg {
                    reg32!(reg, Read);
                }
                reg32!(dest_reg, Write);
                if let Some(start) = payload_dest_reg {
                    range32!(start, *num_payload, Write);
                }
                jump!(target_pc);
                jump!(deferred_target_pc);
            }
            Insn::HashNext {
                hash_table_id: _,
                dest_reg,
                target_pc,
                payload_dest_reg,
                num_payload,
            }
            | Insn::HashScanUnmatched {
                hash_table_id: _,
                dest_reg,
                target_pc,
                payload_dest_reg,
                num_payload,
            }
            | Insn::HashNextUnmatched {
                hash_table_id: _,
                dest_reg,
                target_pc,
                payload_dest_reg,
                num_payload,
            } => {
                reg!(dest_reg, Write);
                if let Some(start) = payload_dest_reg {
                    range!(start, *num_payload, Write);
                }
                jump!(target_pc);
            }
            Insn::HashBuildFinalize { hash_table_id: _ }
            | Insn::HashClose { hash_table_id: _ }
            | Insn::HashClear { hash_table_id: _ }
            | Insn::HashMarkMatched { hash_table_id: _ }
            | Insn::HashProbeInit { hash_table_id: _ } => {}
            Insn::HashGraceInit {
                hash_table_id: _,
                target_pc,
            }
            | Insn::HashGraceLoadPartition {
                hash_table_id: _,
                target_pc,
            }
            | Insn::HashGraceAdvancePartition {
                hash_table_id: _,
                target_pc,
            } => jump!(target_pc),
            Insn::HashGraceNextProbe {
                hash_table_id: _,
                key_start_reg,
                num_keys,
                probe_rowid_dest,
                target_pc,
            } => {
                range32!(key_start_reg, *num_keys, Write);
                reg32!(probe_rowid_dest, Write);
                jump!(target_pc);
            }
            Insn::VacuumInto {
                schema_name: _,
                dest_reg,
            } => reg!(dest_reg, Read),
            Insn::Vacuum { db: _ }
            | Insn::InitCdcVersion {
                cdc_table_name: _,
                version: _,
                cdc_mode: _,
            } => {}
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Adds 100 to each register and cursor.
    struct Shift;

    impl OperandMap for Shift {
        fn reg(&mut self, reg: usize, _access: Access) -> usize {
            reg + 100
        }

        fn range(&mut self, start: usize, _count: usize, _access: Access) -> usize {
            start + 100
        }

        fn cursor(&mut self, id: CursorID, _role: CursorRole) -> CursorID {
            id + 100
        }
    }

    #[test]
    fn operands_give_the_access_of_each_register() {
        let insn = Insn::Add {
            lhs: 1,
            rhs: 2,
            dest: 3,
        };
        assert_eq!(
            insn.operands(),
            vec![
                Operand::Reg {
                    reg: 1,
                    access: Read
                },
                Operand::Reg {
                    reg: 2,
                    access: Read
                },
                Operand::Reg {
                    reg: 3,
                    access: Write
                },
            ]
        );
    }

    #[test]
    fn a_range_keeps_its_count_when_it_moves() {
        let mut insn = Insn::Null {
            dest: 4,
            dest_end: Some(6),
        };
        assert_eq!(
            insn.operands(),
            vec![Operand::Range {
                start: 4,
                count: 3,
                access: Write
            }]
        );
        insn.map_operands(&mut Shift);
        assert!(matches!(
            insn,
            Insn::Null {
                dest: 104,
                dest_end: Some(106)
            }
        ));
    }

    #[test]
    fn map_operands_renames_registers_cursors_and_keeps_jumps() {
        let mut insn = Insn::SeekRowid {
            cursor_id: 2,
            src_reg: 7,
            target_pc: BranchOffset::Offset(9),
        };
        insn.map_operands(&mut Shift);
        assert!(matches!(
            insn,
            Insn::SeekRowid {
                cursor_id: 102,
                src_reg: 107,
                target_pc: BranchOffset::Offset(9),
            }
        ));
    }

    #[test]
    fn a_key_of_zero_registers_is_one_record_register() {
        let insn = Insn::NotFound {
            cursor_id: 0,
            target_pc: BranchOffset::Offset(0),
            record_reg: 5,
            num_regs: 0,
        };
        assert!(insn.operands().contains(&Operand::Reg {
            reg: 5,
            access: Read
        }));
    }
}
