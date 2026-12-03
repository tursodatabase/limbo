//! The differential trace: when `TURSO_VDBE_DIFF_TRACE=<file>` is set, each
//! program and each run of a program goes to the file as JSON lines. The
//! checker in `formal/vdbe-lean` (`vdbe-check --trace`) replays each step of
//! a run against the model and reports the steps that the model does not
//! allow.
//!
//! Each register starts as a sentinel blob, so that the trace can show which
//! registers no instruction wrote. NULL cannot do this, because instructions
//! also write NULL.

#[cfg(debug_assertions)]
use super::builder::{CursorKey, CursorType};
#[cfg(debug_assertions)]
use super::insn::Insn;
use super::registers::Registers;
use super::{Program, ProgramState};
use crate::types::Value;
use crate::vdbe::Register;
use std::collections::HashSet;
use std::fmt::Write as _;
use std::fs::File;
#[cfg(debug_assertions)]
use std::hash::{Hash, Hasher};
use std::io::{BufWriter, Write as _};
use std::sync::{Mutex, OnceLock};

/// The value of each register that no instruction wrote.
const UNDEFINED: [u8; 16] = *b"\xfeturso-undef-reg";

/// A run with more steps stops recording, so that one long loop does not
/// fill the disk. The statement continues to run.
const MAX_STEPS: usize = 200_000;

struct Sink {
    out: BufWriter<File>,
    /// The ids of the programs that have a line in the file already.
    #[cfg_attr(not(debug_assertions), allow(dead_code))]
    programs: HashSet<u64>,
}

/// The environment is read one time for each process, so that a step does
/// not read it again. Only debug builds have the trace, because the program
/// line comes from the debug-only verifier module.
fn sink() -> Option<&'static Mutex<Sink>> {
    static SINK: OnceLock<Option<Mutex<Sink>>> = OnceLock::new();
    SINK.get_or_init(|| {
        if !cfg!(debug_assertions) {
            return None;
        }
        let path = std::env::var_os("TURSO_VDBE_DIFF_TRACE")?;
        let file = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(&path)
            .unwrap_or_else(|e| panic!("cannot open TURSO_VDBE_DIFF_TRACE file {path:?}: {e}"));
        Some(Mutex::new(Sink {
            out: BufWriter::new(file),
            programs: HashSet::new(),
        }))
    })
    .as_ref()
}

fn lock(sink: &Mutex<Sink>) -> std::sync::MutexGuard<'_, Sink> {
    sink.lock().unwrap_or_else(|e| e.into_inner())
}

/// The trace state of one statement.
pub(crate) enum DiffTrace {
    /// The trace is disabled for the process.
    Off,
    /// The next instruction starts a new run.
    Idle,
    Active(Box<Run>),
    /// The run ended. Only a reset starts a new run.
    Ended,
}

impl DiffTrace {
    pub(crate) fn new() -> Self {
        if sink().is_some() {
            DiffTrace::Idle
        } else {
            DiffTrace::Off
        }
    }

    /// True when the dispatch loop must call the hooks.
    #[inline(always)]
    pub(crate) fn is_recording(&self) -> bool {
        matches!(self, DiffTrace::Idle | DiffTrace::Active(_))
    }

    /// Ends the active run with the reason `end`. The drop of the run writes
    /// its line.
    fn finish(&mut self, end: &'static str) {
        if let DiffTrace::Active(run) = self {
            run.end = end;
        }
        *self = DiffTrace::Ended;
    }
}

/// Sets each register to the sentinel at the start of a run. A run that
/// was active ends with "reset".
pub(crate) fn restart(state: &mut ProgramState) {
    if matches!(state.diff_trace, DiffTrace::Off) {
        return;
    }
    state.diff_trace = DiffTrace::Idle;
    fill_undefined(&mut state.registers);
}

pub(crate) fn fill_undefined(registers: &mut Registers) {
    for i in 0..registers.len() {
        let blob = crate::types::value_blob_from_slice(&UNDEFINED)
            .expect("16 bytes for the sentinel register value");
        registers.set_value(i, Value::from_blob(blob));
    }
}

/// Panics when one of `regs` holds the sentinel, so that a test with the
/// trace fails when a constraint error reads a register that no instruction
/// wrote.
pub(crate) fn assert_written(state: &ProgramState, regs: &[usize]) {
    if matches!(state.diff_trace, DiffTrace::Off) {
        return;
    }
    for &reg in regs {
        assert!(
            abs(&state.registers[reg]) != Abs::Undefined,
            "the constraint error at pc {} reads r{reg}, which no instruction wrote",
            state.pc
        );
    }
}

#[derive(Clone, Copy, PartialEq)]
enum Abs {
    Undefined,
    Null,
    Int(i64),
    Other,
}

fn abs(register: &Register) -> Abs {
    match register {
        Register::Value(Value::Blob(b)) if b[..] == UNDEFINED => Abs::Undefined,
        Register::Value(Value::Null) => Abs::Null,
        Register::Value(Value::Numeric(crate::Numeric::Integer(k))) => Abs::Int(*k),
        _ => Abs::Other,
    }
}

fn push_value(out: &mut String, r: usize, v: Abs) {
    let _ = match v {
        Abs::Undefined => write!(out, "[{r},\"u\"]"),
        Abs::Null => write!(out, "[{r},\"n\"]"),
        Abs::Int(k) => write!(out, "[{r},{k}]"),
        Abs::Other => write!(out, "[{r},\"o\"]"),
    };
}

pub(crate) struct Run {
    prog: u64,
    init: String,
    steps: String,
    n_steps: usize,
    /// The pc of the instruction that started and did not complete, and the
    /// registers before its first attempt. An instruction that waits for IO
    /// runs again at the same pc, and the trace shows it as one step.
    pending: Option<(usize, Vec<Abs>)>,
    end: &'static str,
}

impl Run {
    fn push_step(&mut self, pc: usize, pre: &[Abs], registers: &Registers) {
        if self.n_steps > 0 {
            self.steps.push(',');
        }
        self.n_steps += 1;
        let _ = write!(self.steps, "[{pc},[");
        let mut first = true;
        for (r, (old, register)) in pre.iter().zip(registers.iter()).enumerate() {
            let new = abs(register);
            if new != *old {
                if !first {
                    self.steps.push(',');
                }
                first = false;
                push_value(&mut self.steps, r, new);
            }
        }
        self.steps.push_str("]]");
    }
}

/// The drop writes the run line, so that a statement that is reset or
/// dropped in the middle of a run also writes it.
impl Drop for Run {
    fn drop(&mut self) {
        let Some(sink) = sink() else {
            return;
        };
        let mut sink = lock(sink);
        let _ = writeln!(
            sink.out,
            "{{\"run\":\"{:016x}\",\"init\":[{}],\"steps\":[{}],\"end\":\"{}\"}}",
            self.prog, self.init, self.steps, self.end
        );
        let _ = sink.out.flush();
    }
}

fn snapshot(registers: &Registers) -> Vec<Abs> {
    registers.iter().map(abs).collect()
}

/// Writes the program line the first time the process runs the program,
/// and returns the program id.
#[cfg(not(debug_assertions))]
fn program_id(_program: &Program) -> u64 {
    unreachable!("the trace is enabled only in debug builds")
}

/// Writes the program line the first time the process runs the program,
/// and returns the program id.
#[cfg(debug_assertions)]
fn program_id(program: &Program) -> u64 {
    let dump = dump_program(
        &program.insns,
        program.max_registers,
        &program.cursor_ref,
        &program.sql,
    );
    let dump = dump.trim_end();
    let mut hasher = std::hash::DefaultHasher::new();
    dump.hash(&mut hasher);
    let id = hasher.finish();
    let sink = sink().expect("a run starts only when the trace is enabled");
    let mut sink = lock(sink);
    if sink.programs.insert(id) {
        let _ = writeln!(sink.out, "{{\"prog\":\"{id:016x}\",{}", &dump[1..]);
    }
    id
}

/// Called before each attempt of the instruction at `state.pc`.
pub(crate) fn before_insn(program: &Program, state: &mut ProgramState) {
    if matches!(state.diff_trace, DiffTrace::Idle) {
        let mut init = String::new();
        for (r, register) in state.registers.iter().enumerate() {
            let v = abs(register);
            if v != Abs::Undefined {
                if !init.is_empty() {
                    init.push(',');
                }
                push_value(&mut init, r, v);
            }
        }
        state.diff_trace = DiffTrace::Active(Box::new(Run {
            prog: program_id(program),
            init,
            steps: String::new(),
            n_steps: 0,
            pending: None,
            end: "reset",
        }));
    }
    let DiffTrace::Active(run) = &mut state.diff_trace else {
        return;
    };
    let pc = state.pc as usize;
    match run.pending.take() {
        Some((pending_pc, pre)) if pending_pc == pc => {
            run.pending = Some((pending_pc, pre));
            return;
        }
        // The pc changed without a completion that the dispatch loop saw.
        // The trace shows the change as a completion of that instruction.
        Some((pending_pc, pre)) => run.push_step(pending_pc, &pre, &state.registers),
        None => {}
    }
    if run.n_steps >= MAX_STEPS {
        state.diff_trace.finish("trunc");
        return;
    }
    run.pending = Some((pc, snapshot(&state.registers)));
}

/// Called after each attempt of an instruction. `completed` is true when
/// the instruction finished (Step, Row or Done) and false when it waits for
/// IO or was interrupted. `stepped` is true when the result is Step.
///
/// Some instructions (IdxInsert, OpenEphemeral, OpenAutoindex) are state
/// machines that return Step with the same pc to run again without IO. Such
/// a Step is not a completion: the trace shows the instruction as one step
/// from its first attempt to the attempt that moves the pc. Turso does not
/// emit an instruction that jumps to itself, so this merges no real steps.
pub(crate) fn after_insn(state: &mut ProgramState, completed: bool, stepped: bool, failed: bool) {
    let DiffTrace::Active(run) = &mut state.diff_trace else {
        return;
    };
    if failed {
        state.diff_trace.finish("error");
        return;
    }
    if !completed {
        return;
    }
    if let Some((pc, pre)) = run.pending.take() {
        if stepped && pc == state.pc as usize {
            run.pending = Some((pc, pre));
        } else {
            run.push_step(pc, &pre, &state.registers);
        }
    }
}

/// Ends the run when the step call returns Done or an error.
pub(crate) fn after_step(state: &mut ProgramState, done: bool, failed: bool) {
    if done {
        state.diff_trace.finish("halt");
    } else if failed {
        state.diff_trace.finish("error");
    }
}

#[cfg(debug_assertions)]
/// Returns one JSON line that describes the program for the Lean checker in
/// `formal/vdbe-lean`. The checker reads `nregs`, the kind of each cursor and
/// the `Debug` text of each instruction.
fn dump_program(
    insns: &[Insn],
    num_registers: usize,
    cursors: &[(Option<CursorKey>, CursorType)],
    sql: &str,
) -> String {
    let mut out = format!(
        "{{\"sql\":{},\"nregs\":{num_registers},\"cursors\":[",
        json_str(sql)
    );
    for (i, (_, cursor_type)) in cursors.iter().enumerate() {
        if i > 0 {
            out.push(',');
        }
        out.push_str(&format!("\"{}\"", cursor_kind(cursor_type)));
    }
    out.push_str("],\"insns\":[");
    for (pc, insn) in insns.iter().enumerate() {
        if pc > 0 {
            out.push(',');
        }
        out.push_str(&format!("{{\"d\":{}}}", json_str(&format!("{insn:?}"))));
    }
    out.push_str("]}\n");
    out
}

#[cfg(debug_assertions)]
/// Returns the name of the `CursorType` variant. A table without a rowid
/// gets its own name, because an insert into it does not read the key
/// register.
fn cursor_kind(cursor_type: &CursorType) -> &'static str {
    match cursor_type {
        CursorType::BTreeTable(table) if !table.has_rowid => "btree_table_without_rowid",
        CursorType::BTreeTable(_) => "btree_table",
        CursorType::BTreeIndex(_) => "btree_index",
        CursorType::IndexMethod(_) => "index_method",
        CursorType::Pseudo(_) => "pseudo",
        CursorType::Sorter => "sorter",
        CursorType::VirtualTable(_) => "virtual_table",
        CursorType::MaterializedView(..) => "materialized_view",
        CursorType::ViewDelta { .. } => "view_delta",
    }
}

#[cfg(debug_assertions)]
fn json_str(s: &str) -> String {
    let mut out = String::with_capacity(s.len() + 2);
    out.push('"');
    for c in s.chars() {
        match c {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            c if (c as u32) < 0x20 => out.push_str(&format!("\\u{:04x}", c as u32)),
            c => out.push(c),
        }
    }
    out.push('"');
    out
}
