//! Checks on a finished bytecode program.
//!
//! The checks read only the instruction list, through
//! [`Insn::operands`](super::insn::Insn::operands). They do not know which
//! translator code emitted an instruction, so they apply to hand-written
//! bytecode and to bytecode from any higher layer alike.
//!
//! The checks here do not follow control flow. They find operands that are
//! wrong on every path: a register that no instruction of the program writes,
//! a cursor that no instruction opens, and operands that are out of range.

use super::{
    insn::Insn,
    operands::{CursorRole, Operand},
    BranchOffset,
};

/// What is wrong with one operand.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Problem {
    /// A jump target is still a label or a placeholder.
    JumpNotResolved,
    /// A jump target is past the end of the program.
    JumpOutOfRange { target: usize },
    /// A register is not below the register count of the program.
    RegisterOutOfRange { reg: usize },
    /// An instruction reads a register that no instruction of the program
    /// writes.
    RegisterNeverWritten { reg: usize },
    /// A cursor is not below the cursor count of the program.
    CursorOutOfRange { cursor: usize },
    /// An instruction uses a cursor that no instruction of the program opens.
    CursorNeverOpened { cursor: usize },
}

/// A problem and the instruction that has it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Finding {
    /// The position of the instruction in the program.
    pub pc: usize,
    pub problem: Problem,
}

/// The facts about a program that the checks need and that the instruction
/// list does not hold.
#[derive(Debug, Clone, Copy)]
pub struct ProgramShape {
    /// Registers have numbers below this.
    pub register_count: usize,
    /// Cursors have numbers below this.
    pub cursor_count: usize,
    /// The registers `1..=parameter_registers` are written by the caller of
    /// the program before it starts. Zero for a program that is not a
    /// subprogram.
    pub parameter_registers: usize,
}

/// Returns the problems of the program, in the order of its instructions.
pub fn verify<'a>(insns: impl IntoIterator<Item = &'a Insn>, shape: ProgramShape) -> Vec<Finding> {
    let operands: Vec<Vec<Operand>> = insns.into_iter().map(Insn::operands).collect();
    let insn_count = operands.len();

    let mut written = vec![false; shape.register_count];
    let mut opened = vec![false; shape.cursor_count];
    mark(&mut written, 1, shape.parameter_registers);
    for operand in operands.iter().flatten() {
        match *operand {
            Operand::Reg { reg, access } if access.writes() => mark(&mut written, reg, 1),
            Operand::Range {
                start,
                count,
                access,
            } if access.writes() => mark(&mut written, start, count),
            Operand::Cursor {
                id,
                role: CursorRole::Open,
            } => mark(&mut opened, id, 1),
            _ => {}
        }
    }

    let mut findings = Vec::new();
    for (pc, insn_operands) in operands.iter().enumerate() {
        let mut report = |problem| findings.push(Finding { pc, problem });
        for operand in insn_operands {
            match *operand {
                Operand::Reg { reg, access } => {
                    check_registers(reg, 1, access.reads(), &written, &mut report);
                }
                Operand::Range {
                    start,
                    count,
                    access,
                } => check_registers(start, count, access.reads(), &written, &mut report),
                Operand::Cursor { id, role } => {
                    if id >= shape.cursor_count {
                        report(Problem::CursorOutOfRange { cursor: id });
                    } else if role != CursorRole::Open && !opened[id] {
                        report(Problem::CursorNeverOpened { cursor: id });
                    }
                }
                Operand::Jump { target } => match target {
                    BranchOffset::Offset(target) => {
                        let target = target as usize;
                        // A jump to the position after the last instruction
                        // ends the program.
                        if target > insn_count {
                            report(Problem::JumpOutOfRange { target });
                        }
                    }
                    BranchOffset::Label(_) | BranchOffset::Placeholder => {
                        report(Problem::JumpNotResolved);
                    }
                },
            }
        }
    }
    findings
}

fn mark(flags: &mut [bool], start: usize, count: usize) {
    for flag in flags.iter_mut().skip(start).take(count) {
        *flag = true;
    }
}

fn check_registers(
    start: usize,
    count: usize,
    reads: bool,
    written: &[bool],
    report: &mut impl FnMut(Problem),
) {
    for reg in start..start + count {
        if reg >= written.len() {
            report(Problem::RegisterOutOfRange { reg });
        } else if reads && !written[reg] {
            report(Problem::RegisterNeverWritten { reg });
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn problems(insns: &[Insn], register_count: usize, cursor_count: usize) -> Vec<Finding> {
        verify(
            insns,
            ProgramShape {
                register_count,
                cursor_count,
                parameter_registers: 0,
            },
        )
    }

    fn integer(dest: usize) -> Insn {
        Insn::Integer { value: 1, dest }
    }

    #[test]
    fn a_correct_program_has_no_findings() {
        let insns = [
            Insn::OpenEphemeral {
                cursor_id: 0,
                is_table: true,
            },
            integer(1),
            integer(2),
            Insn::Add {
                lhs: 1,
                rhs: 2,
                dest: 3,
            },
            Insn::ResultRow {
                start_reg: 3,
                count: 1,
            },
            Insn::Rewind {
                cursor_id: 0,
                pc_if_empty: BranchOffset::Offset(7),
            },
            Insn::Close { cursor_id: 0 },
        ];
        assert_eq!(problems(&insns, 4, 1), vec![]);
    }

    #[test]
    fn a_read_of_a_register_that_nothing_writes_is_found() {
        let insns = [
            integer(1),
            Insn::Add {
                lhs: 1,
                rhs: 2,
                dest: 3,
            },
        ];
        assert_eq!(
            problems(&insns, 4, 0),
            vec![Finding {
                pc: 1,
                problem: Problem::RegisterNeverWritten { reg: 2 }
            }]
        );
    }

    #[test]
    fn each_register_of_a_range_is_checked() {
        let insns = [
            integer(1),
            Insn::ResultRow {
                start_reg: 1,
                count: 3,
            },
        ];
        assert_eq!(
            problems(&insns, 3, 0),
            vec![
                Finding {
                    pc: 1,
                    problem: Problem::RegisterNeverWritten { reg: 2 }
                },
                Finding {
                    pc: 1,
                    problem: Problem::RegisterOutOfRange { reg: 3 }
                },
            ]
        );
    }

    #[test]
    fn a_parameter_register_counts_as_written() {
        let insns = [Insn::ResultRow {
            start_reg: 1,
            count: 2,
        }];
        let shape = ProgramShape {
            register_count: 3,
            cursor_count: 0,
            parameter_registers: 2,
        };
        assert_eq!(verify(&insns, shape), vec![]);
    }

    #[test]
    fn a_cursor_that_nothing_opens_is_found() {
        let insns = [Insn::Close { cursor_id: 0 }, Insn::Close { cursor_id: 5 }];
        assert_eq!(
            problems(&insns, 1, 1),
            vec![
                Finding {
                    pc: 0,
                    problem: Problem::CursorNeverOpened { cursor: 0 }
                },
                Finding {
                    pc: 1,
                    problem: Problem::CursorOutOfRange { cursor: 5 }
                },
            ]
        );
    }

    #[test]
    fn a_jump_that_is_not_resolved_or_out_of_range_is_found() {
        let insns = [
            Insn::Goto {
                target_pc: BranchOffset::Label(0),
            },
            Insn::Goto {
                target_pc: BranchOffset::Offset(4),
            },
            // A jump to the position after the last instruction is correct.
            Insn::Goto {
                target_pc: BranchOffset::Offset(3),
            },
        ];
        assert_eq!(
            problems(&insns, 1, 0),
            vec![
                Finding {
                    pc: 0,
                    problem: Problem::JumpNotResolved
                },
                Finding {
                    pc: 1,
                    problem: Problem::JumpOutOfRange { target: 4 }
                },
            ]
        );
    }
}
