//! Comparison of two bytecode programs up to a renaming of registers and
//! cursors.
//!
//! When translator code changes how it allocates registers, the bytecode it
//! emits changes in every instruction, although the program does the same
//! work. [`canonical_form`] removes that noise: it numbers registers and
//! cursors in the order in which the program first names them. Two programs
//! have the same canonical form exactly when one becomes the other by a
//! one-to-one renaming of registers and of cursors.
//!
//! The comparison is strict in all other ways. The instructions, their order,
//! their jump targets, their flags and constants, and which registers of an
//! instruction form a range must all be the same.

use super::{
    insn::{Insn, Subprogram},
    operands::{Access, CursorRole, OperandMap},
    BranchOffset, CursorID,
};
use crate::sync::{Arc, OnceLock};
use rustc_hash::FxHashMap;
use std::fmt::Write;

/// Returns one line for each instruction. The line holds the instruction with
/// its registers and cursors renamed to the order of first use.
pub fn canonical_form<'a>(insns: impl IntoIterator<Item = &'a Insn>) -> Vec<String> {
    render(insns, false)
}

/// Returns one line for each instruction, as [`canonical_form`] does, but
/// with the register and cursor numbers of the program.
pub fn exact_form<'a>(insns: impl IntoIterator<Item = &'a Insn>) -> Vec<String> {
    render(insns, true)
}

fn render<'a>(insns: impl IntoIterator<Item = &'a Insn>, exact: bool) -> Vec<String> {
    let mut names = Names {
        exact,
        ..Names::default()
    };
    insns
        .into_iter()
        .map(|insn| {
            let mut insn = insn.clone();
            let mut line = String::new();
            insn.map_operands(&mut Canonical {
                names: &mut names,
                line: &mut line,
            });
            // A subprogram has registers and cursors of its own. Its debug
            // form would show them with their numbers, and would show
            // addresses of the process too. So the subprogram is taken out
            // and rendered as a program.
            let subprogram = take_subprogram(&mut insn);
            // After the map, the registers, cursors and jump targets of the
            // instruction are all zero. Its debug form then shows only what
            // the operand list does not: the kind of instruction, flags and
            // constants.
            let mut text = format!("{insn:?} |{line}");
            if let Some(subprogram) = subprogram {
                text.push_str(" sub[");
                text.push_str(&subprogram);
                text.push(']');
            }
            without_addresses(&text)
        })
        .collect()
}

/// Replaces the subprogram of a `Program` instruction with an empty one and
/// returns the lines of the subprogram, joined. Returns `None` for other
/// instructions.
fn take_subprogram(insn: &mut Insn) -> Option<String> {
    let Insn::Program { program, .. } = insn else {
        return None;
    };
    let empty = Subprogram::Pending(Arc::new(OnceLock::new()));
    let lines = match std::mem::replace(program, empty) {
        Subprogram::PreparedProgram(prepared) => {
            // A subprogram is a program of its own, so its names start again.
            canonical_or_exact(&prepared.insns, false)
        }
        // A program that calls itself. Its instructions are those of the
        // program that is being rendered.
        Subprogram::Pending(_) => vec!["recursive".to_string()],
    };
    Some(lines.join(" ;; "))
}

fn canonical_or_exact(insns: &[(Insn, usize)], exact: bool) -> Vec<String> {
    render(insns.iter().map(|(insn, _)| insn), exact)
}

/// Replaces each address in the debug form of an instruction with `0x_`. An
/// instruction can hold a function pointer, and its address differs from one
/// run of the process to the next.
fn without_addresses(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    let mut rest = text;
    while let Some(at) = rest.find("0x") {
        let digits = rest[at + 2..]
            .bytes()
            .take_while(u8::is_ascii_hexdigit)
            .count();
        out.push_str(&rest[..at + 2]);
        // A short number is a constant of the program, not an address.
        if digits >= 8 {
            out.push('_');
        } else {
            out.push_str(&rest[at + 2..at + 2 + digits]);
        }
        rest = &rest[at + 2 + digits..];
    }
    out.push_str(rest);
    out
}

/// Returns the position of the first instruction at which the two programs
/// differ after renaming, with the canonical line of each program there. A
/// program that ends first gives `None` for its line. Returns `None` when the
/// programs are the same up to renaming.
pub fn first_difference<'a>(
    left: impl IntoIterator<Item = &'a Insn>,
    right: impl IntoIterator<Item = &'a Insn>,
) -> Option<(usize, Option<String>, Option<String>)> {
    let left = canonical_form(left);
    let right = canonical_form(right);
    let mut left = left.into_iter();
    let mut right = right.into_iter();
    let mut pc = 0;
    loop {
        match (left.next(), right.next()) {
            (None, None) => return None,
            (l, r) if l == r => pc += 1,
            (l, r) => return Some((pc, l, r)),
        }
    }
}

/// Writes the bytecode of each program that this process builds to a file,
/// so that the programs of two builds can be compared. See
/// `scripts/bytecode-diff.sh`.
///
/// This does nothing unless the environment variable `TURSO_BYTECODE_DUMP`
/// names a directory. The process appends to the file `<process id>.txt` in
/// it one line for each program: the SQL text, a tab, and the instructions
/// with ` ;; ` between them. With `TURSO_BYTECODE_DUMP_EXACT` set, the
/// instructions keep their register and cursor numbers. Without it they are
/// in canonical form.
#[cfg(feature = "test_helper")]
pub(crate) fn dump_if_requested(sql: &str, insns: &[(Insn, usize)]) {
    use std::{
        fs::File,
        io::Write as _,
        sync::{Mutex, OnceLock},
    };

    struct Dump {
        file: Mutex<File>,
        exact: bool,
    }
    static DUMP: OnceLock<Option<Dump>> = OnceLock::new();

    let dump = DUMP.get_or_init(|| {
        let dir = std::path::PathBuf::from(std::env::var_os("TURSO_BYTECODE_DUMP")?);
        let path = dir.join(format!("{}.txt", std::process::id()));
        let file = File::options().create(true).append(true).open(path).ok()?;
        Some(Dump {
            file: Mutex::new(file),
            exact: std::env::var_os("TURSO_BYTECODE_DUMP_EXACT").is_some(),
        })
    });
    let Some(dump) = dump else {
        return;
    };

    let lines = canonical_or_exact(insns, dump.exact);
    // One program is one line, so that the lines of a run can be sorted.
    let mut record = one_line(sql);
    record.push('\t');
    record.push_str(&one_line(&lines.join(" ;; ")));
    record.push('\n');
    // A failed write loses a line of a test tool. It must not fail the
    // statement.
    if let Ok(mut file) = dump.file.lock() {
        let _ = file.write_all(record.as_bytes());
    }
}

#[cfg(feature = "test_helper")]
fn one_line(text: &str) -> String {
    text.replace(['\n', '\r', '\t'], " ")
}

/// The new numbers of the registers and cursors seen so far.
#[derive(Default)]
struct Names {
    /// Keep the numbers of the program.
    exact: bool,
    registers: FxHashMap<usize, usize>,
    cursors: FxHashMap<CursorID, usize>,
}

impl Names {
    fn register(&mut self, reg: usize) -> usize {
        if self.exact {
            return reg;
        }
        let next = self.registers.len();
        *self.registers.entry(reg).or_insert(next)
    }

    fn cursor(&mut self, cursor: CursorID) -> usize {
        if self.exact {
            return cursor;
        }
        let next = self.cursors.len();
        *self.cursors.entry(cursor).or_insert(next)
    }
}

/// Writes the renamed operands of one instruction to `line` and sets each
/// operand of the instruction to zero.
struct Canonical<'a> {
    names: &'a mut Names,
    line: &'a mut String,
}

impl OperandMap for Canonical<'_> {
    fn reg(&mut self, reg: usize, access: Access) -> usize {
        let name = self.names.register(reg);
        let _ = write!(self.line, " {}r{name}", access_mark(access));
        0
    }

    fn range(&mut self, start: usize, count: usize, access: Access) -> usize {
        // Each register of the range is named, so that two programs agree
        // only when their ranges cover the same registers.
        let _ = write!(self.line, " {}[", access_mark(access));
        for reg in start..start + count {
            let name = self.names.register(reg);
            let _ = write!(self.line, "r{name} ");
        }
        self.line.push(']');
        0
    }

    fn cursor(&mut self, id: CursorID, role: CursorRole) -> CursorID {
        let name = self.names.cursor(id);
        let mark = match role {
            CursorRole::Open => "open ",
            CursorRole::Use => "",
            CursorRole::Close => "close ",
        };
        let _ = write!(self.line, " {mark}c{name}");
        0
    }

    fn jump(&mut self, target: BranchOffset) -> BranchOffset {
        let _ = write!(self.line, " ->{target:?}");
        BranchOffset::Offset(0)
    }
}

const fn access_mark(access: Access) -> &'static str {
    match access {
        Access::Read => "",
        Access::Write => "=",
        Access::ReadWrite => "~",
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn program(base: usize, cursor: CursorID) -> Vec<Insn> {
        vec![
            Insn::OpenEphemeral {
                cursor_id: cursor,
                is_table: true,
            },
            Insn::Integer {
                value: 7,
                dest: base,
            },
            Insn::Integer {
                value: 8,
                dest: base + 1,
            },
            Insn::ResultRow {
                start_reg: base,
                count: 2,
            },
            Insn::Rewind {
                cursor_id: cursor,
                pc_if_empty: BranchOffset::Offset(5),
            },
        ]
    }

    #[test]
    fn programs_that_differ_only_in_numbers_are_the_same() {
        assert_eq!(first_difference(&program(1, 0), &program(10, 3)), None);
    }

    #[test]
    fn the_exact_form_keeps_the_numbers() {
        assert_ne!(exact_form(&program(1, 0)), exact_form(&program(10, 3)));
        assert_eq!(exact_form(&program(1, 0)), exact_form(&program(1, 0)));
        assert!(exact_form(&program(10, 3))[1].contains("=r10"));
    }

    #[test]
    fn an_address_is_hidden_and_a_short_number_is_kept() {
        assert_eq!(
            without_addresses("f: 0x55f14a4cea20, mask: 0x1f, g: 0x7ffd00001234"),
            "f: 0x_, mask: 0x1f, g: 0x_"
        );
    }

    #[test]
    fn a_different_constant_is_a_difference() {
        let left = program(1, 0);
        let mut right = program(1, 0);
        right[2] = Insn::Integer { value: 9, dest: 2 };
        let (pc, _, _) = first_difference(&left, &right).unwrap();
        assert_eq!(pc, 2);
    }

    #[test]
    fn a_different_jump_target_is_a_difference() {
        let left = program(1, 0);
        let mut right = program(1, 0);
        right[4] = Insn::Rewind {
            cursor_id: 0,
            pc_if_empty: BranchOffset::Offset(4),
        };
        let (pc, _, _) = first_difference(&left, &right).unwrap();
        assert_eq!(pc, 4);
    }

    #[test]
    fn a_register_that_is_shared_in_one_program_only_is_a_difference() {
        // The left program writes two registers. The right program writes
        // one register two times. No one-to-one renaming joins them.
        let left = program(1, 0);
        let mut right = program(1, 0);
        right[2] = Insn::Integer { value: 8, dest: 1 };
        let (pc, _, _) = first_difference(&left, &right).unwrap();
        assert_eq!(pc, 2);
    }

    #[test]
    fn a_range_and_single_registers_are_a_difference() {
        let left = vec![Insn::Null {
            dest: 1,
            dest_end: Some(2),
        }];
        let right = vec![
            Insn::Null {
                dest: 1,
                dest_end: None,
            },
            Insn::Null {
                dest: 2,
                dest_end: None,
            },
        ];
        let (pc, _, _) = first_difference(&left, &right).unwrap();
        assert_eq!(pc, 0);
    }

    #[test]
    fn a_longer_program_is_a_difference_at_its_extra_instruction() {
        let left = program(1, 0);
        let mut right = program(1, 0);
        right.push(Insn::Close { cursor_id: 0 });
        assert!(matches!(
            first_difference(&left, &right),
            Some((5, None, Some(_)))
        ));
    }
}
