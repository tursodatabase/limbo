//! The call of a scalar function.
//!
//! A `Function` instruction reads its arguments from registers that follow
//! each other. [`CallFunction`] is the one place that makes that range, puts
//! each argument in its slot and sets the argument count of the instruction.
//! The paths in the comments are relative to `core/translate/`.

use super::{
    val::{Val, Vals},
    Operation,
};
use crate::{
    ast,
    function::{Func, FuncCtx},
    translate::{
        collate::CollationSeq,
        emitter::Resolver,
        expr::{translate_compared_args, translate_compared_pair, translate_expr},
        plan::TableReferences,
    },
    turso_assert,
    vdbe::{
        builder::ProgramBuilder,
        insn::{to_u32, Insn},
    },
    Result,
};

/// Argument expressions of a call. The lowering makes the range of the
/// arguments and computes each expression into its slot.
pub enum Arguments<'a> {
    /// The expressions of one list of the syntax tree, in the order of the
    /// list.
    Exprs(&'a [Box<ast::Expr>]),
    /// As `Exprs`, for expressions that are not in one list of the syntax
    /// tree. Sites: REGEXP, whose pattern is the first argument
    /// (`expr/functions.rs`).
    ExprRefs(&'a [&'a ast::Expr]),
    /// The expressions, then one text for each name. Sites: an external
    /// function that receives the types of its arguments
    /// (`expr/translator.rs`).
    ExprsThenTexts(&'a [Box<ast::Expr>], Vec<String>),
    /// The expressions, then one integer. Sites: `cardinality`, which gets
    /// the dimensions of its array (`expr/translator.rs`).
    ExprsThenInteger(&'a [Box<ast::Expr>], i64),
    /// The operands of LIKE or GLOB. The function takes the pattern first,
    /// but the value is computed first. A pattern that is a literal is
    /// marked as constant for the function, so the function can keep what it
    /// compiled from the pattern. Sites: `translate_like_base`
    /// (`expr/functions.rs`).
    LikeOperands {
        value: &'a ast::Expr,
        pattern: &'a ast::Expr,
        escape: Option<&'a ast::Expr>,
    },
}

/// Arguments of a call that are already computed.
pub enum Computed {
    /// Values in registers that follow each other. Sites: the operator
    /// functions of custom types (`expr/custom_type_operators.rs`), `setval`
    /// (`expr/functions.rs`), `conn_txn_id` of CDC (`emitter/mod.rs`), the
    /// statistics functions of ANALYZE (`analyze.rs`).
    Values(Vals),
    /// Two values. Their registers can be one shared register or two
    /// registers that do not follow each other. The lowering copies them
    /// into a range then. Sites: the operators `->`, `->>`, `@>`, `<@` and
    /// `&&` (`expr/binary.rs`).
    TwoValues(Val, Val),
    /// No argument.
    None(NoArguments),
}

/// What a call with no argument names as its first argument register. The
/// function does not read the register. The choices differ for no known
/// reason, and each one changes the bytecode.
#[derive(Clone, Copy)]
pub enum NoArguments {
    /// The next register of the program, which stays free. Sites: each call
    /// through `translate_function` (`expr/functions.rs`), for example
    /// `char()` and `printf()`.
    NextFreeRegister,
    /// A new register that nothing writes. Sites: `changes`,
    /// `last_insert_rowid`, `random`, `total_changes`, and with no argument
    /// `date`, `time`, `datetime`, `julianday`, `unixepoch`, `strftime` and
    /// `json_remove` (`expr/translator.rs`).
    FreshRegister,
    /// Register 0. Sites: a math function with no argument, as `pi`
    /// (`expr/translator.rs`); `unixepoch` and `is_autocommit` of CDC
    /// (`emitter/mod.rs`).
    RegisterZero,
    /// The register of the result. Sites: CURRENT_DATE, CURRENT_TIME and
    /// CURRENT_TIMESTAMP (`expr/emission.rs`); `sqlite_version`,
    /// `turso_version` and `sqlite_source_id` (`expr/translator.rs`).
    ResultRegister,
}

/// How the lowering allocates the registers of the arguments.
#[derive(Clone, Copy)]
pub enum Registers {
    /// One range.
    OneRange,
    /// This number of registers, at most 3, each with its own allocation.
    /// The instruction reads a range from the first one, so this is correct
    /// only while separate allocations give registers that follow each
    /// other. The allocator does not promise that: it gives a released
    /// register again. The number can be above the argument count; the
    /// registers after the last argument are not written.
    ///
    /// Sites: `substr` (always 3), `replace` (3), `nullif` and `instr` (2)
    /// (`expr/translator.rs`). These are defects that the migration keeps,
    /// because it must keep the bytecode.
    OneByOne { registers: usize },
}

/// How the lowering reads argument expressions that have no type of their
/// own, as a string literal or a parameter. Only for `Arguments::Exprs`.
#[derive(Clone, Copy)]
pub enum ReadAs {
    /// Each argument as it is written.
    Written,
    /// As the common type of all arguments. Sites: scalar `min` and `max`.
    ValuesOfOneList,
    /// Each of the two arguments as the type of the other one. Sites:
    /// `nullif`.
    ComparedPair,
}

/// Where the instruction puts the result.
#[derive(Clone, Copy)]
pub enum ResultPlace {
    /// In the register of `into`.
    Direct,
    /// In a new register, which one more instruction copies to `into`.
    /// Sites: `sqlite_version`, `turso_version`, `sqlite_source_id`.
    CopiedFromTemporary,
    /// In a register that the lowering allocates in front of the argument
    /// range, as one range with it. One more instruction copies it to
    /// `into`. Sites: `concat_ws`.
    CopiedFromSlotBeforeArguments,
}

/// Calls `func` on argument expressions and puts the result in `into`.
///
/// The lowering sets the argument count of the instruction from `args`.
pub struct CallFunction<'a, 'r, 's> {
    pub func: Func,
    /// The collation that the function compares its arguments with.
    pub collation: CollationSeq,
    pub args: Arguments<'a>,
    pub into: Val,
    /// The tables that the columns of the expressions name.
    pub tables: Option<&'a TableReferences>,
    pub resolver: &'r Resolver<'s>,
    /// Read only when `args` is empty.
    pub no_arguments: NoArguments,
    pub registers: Registers,
    pub read_as: ReadAs,
    pub result: ResultPlace,
}

impl<'a, 'r, 's> CallFunction<'a, 'r, 's> {
    /// A call with the options that most sites use. The argument count in
    /// `func` is not read.
    pub fn new(
        func: FuncCtx,
        args: Arguments<'a>,
        into: Val,
        tables: Option<&'a TableReferences>,
        resolver: &'r Resolver<'s>,
    ) -> Self {
        Self {
            func: func.func,
            collation: func.collation,
            args,
            into,
            tables,
            resolver,
            no_arguments: NoArguments::NextFreeRegister,
            registers: Registers::OneRange,
            read_as: ReadAs::Written,
            result: ResultPlace::Direct,
        }
    }
}

impl Operation for CallFunction<'_, '_, '_> {
    type Output = Result<()>;

    #[inline(never)]
    fn lower(mut self, program: &mut ProgramBuilder) -> Result<()> {
        let count = self.args.count();
        let (slots, dest) = match self.result {
            ResultPlace::Direct => (self.slots(program, count, self.into.reg), self.into.reg),
            ResultPlace::CopiedFromTemporary => {
                let temporary = program.alloc_register();
                (self.slots(program, count, temporary), temporary)
            }
            ResultPlace::CopiedFromSlotBeforeArguments => {
                turso_assert!(count > 0, "the range holds the result and the arguments");
                let block = program.alloc_registers(count + 1);
                (Slots::Range(block + 1), block)
            }
        };
        let constant_mask = self.fill(program, &slots)?;
        program.emit_insn(Insn::Function {
            constant_mask,
            start_reg: to_u32(slots.at(0)),
            dest: to_u32(dest),
            func: FuncCtx {
                func: self.func,
                arg_count: count,
                collation: self.collation,
            },
        });
        if dest != self.into.reg {
            program.emit_insn(Insn::Copy {
                src_reg: dest,
                dst_reg: self.into.reg,
                extra_amount: 0,
            });
        }
        Ok(())
    }
}

impl CallFunction<'_, '_, '_> {
    /// Gives the registers of the arguments. `dest` is the register that the
    /// instruction writes.
    fn slots(&self, program: &mut ProgramBuilder, count: usize, dest: usize) -> Slots {
        if count == 0 {
            return Slots::Range(self.no_arguments.first_register(program, dest));
        }
        match self.registers {
            Registers::OneRange => Slots::Range(program.alloc_registers(count)),
            Registers::OneByOne { registers } => {
                turso_assert!(count <= registers && registers <= 3);
                let mut separate = [0; 3];
                for register in separate.iter_mut().take(registers) {
                    *register = program.alloc_register();
                }
                Slots::Separate(separate)
            }
        }
    }

    /// Computes each argument expression into its slot. Gives the mask of
    /// the arguments that are constant for the function.
    fn fill(&mut self, program: &mut ProgramBuilder, slots: &Slots) -> Result<i32> {
        let exprs = match &mut self.args {
            Arguments::Exprs(exprs)
            | Arguments::ExprsThenTexts(exprs, _)
            | Arguments::ExprsThenInteger(exprs, _) => *exprs,
            Arguments::ExprRefs(_) | Arguments::LikeOperands { .. } => &[],
        };
        let (tables, resolver) = (self.tables, self.resolver);
        match self.read_as {
            ReadAs::Written => {
                for (i, expr) in exprs.iter().enumerate() {
                    translate_expr(program, tables, expr, slots.at(i), resolver)?;
                }
            }
            ReadAs::ValuesOfOneList => {
                let Slots::Range(start) = *slots else {
                    unreachable!("the values of one list are in one range");
                };
                translate_compared_args(program, tables, exprs, start, resolver)?;
            }
            ReadAs::ComparedPair => {
                turso_assert!(exprs.len() == 2);
                translate_compared_pair(
                    program,
                    tables,
                    &exprs[0],
                    &exprs[1],
                    slots.at(0),
                    slots.at(1),
                    resolver,
                )?;
            }
        }
        match &mut self.args {
            Arguments::ExprRefs(refs) => {
                for (i, expr) in refs.iter().enumerate() {
                    translate_expr(program, tables, expr, slots.at(i), resolver)?;
                }
            }
            Arguments::ExprsThenTexts(_, texts) => {
                // The instruction takes the text itself, so no text is copied.
                for (i, text) in std::mem::take(texts).into_iter().enumerate() {
                    program.emit_insn(Insn::String8 {
                        value: text,
                        dest: slots.at(exprs.len() + i),
                    });
                }
            }
            Arguments::ExprsThenInteger(_, value) => {
                program.emit_insn(Insn::Integer {
                    value: *value,
                    dest: slots.at(exprs.len()),
                });
            }
            Arguments::LikeOperands {
                value,
                pattern,
                escape,
            } => {
                translate_expr(program, tables, value, slots.at(1), resolver)?;
                // translate_expr moves a literal pattern to the init block
                // itself.
                translate_expr(program, tables, pattern, slots.at(0), resolver)?;
                if let Some(escape) = escape {
                    translate_expr(program, tables, escape, slots.at(2), resolver)?;
                }
                if matches!(pattern, ast::Expr::Literal(_)) {
                    return Ok(1);
                }
            }
            _ => {}
        }
        Ok(0)
    }
}

impl Arguments<'_> {
    /// The argument count of the instruction.
    fn count(&self) -> usize {
        match self {
            Arguments::Exprs(exprs) => exprs.len(),
            Arguments::ExprRefs(exprs) => exprs.len(),
            Arguments::ExprsThenTexts(exprs, texts) => exprs.len() + texts.len(),
            Arguments::ExprsThenInteger(exprs, _) => exprs.len() + 1,
            Arguments::LikeOperands { escape, .. } => 2 + usize::from(escape.is_some()),
        }
    }
}

impl NoArguments {
    /// `dest` is the register that the instruction writes.
    fn first_register(self, program: &mut ProgramBuilder, dest: usize) -> usize {
        match self {
            NoArguments::NextFreeRegister => program.alloc_registers(0),
            NoArguments::FreshRegister => program.alloc_register(),
            NoArguments::RegisterZero => 0,
            NoArguments::ResultRegister => dest,
        }
    }
}

/// The registers of the arguments of one call.
enum Slots {
    /// A range from this register.
    Range(usize),
    /// Registers of separate allocations (`Registers::OneByOne`).
    Separate([usize; 3]),
}

impl Slots {
    fn at(&self, i: usize) -> usize {
        match self {
            Slots::Range(start) => start + i,
            Slots::Separate(registers) => registers[i],
        }
    }
}

/// Calls `func` on arguments that are already computed and puts the result
/// in `into`.
pub struct CallFunctionOnValues {
    pub func: Func,
    /// The collation that the function compares its arguments with.
    pub collation: CollationSeq,
    pub args: Computed,
    pub into: Val,
}

impl CallFunctionOnValues {
    /// A call of a function that compares nothing with a collation.
    pub fn new(func: Func, args: Computed, into: Val) -> Self {
        Self {
            func,
            collation: CollationSeq::BINARY,
            args,
            into,
        }
    }
}

impl Operation for CallFunctionOnValues {
    type Output = ();

    fn lower(self, program: &mut ProgramBuilder) {
        let (start_reg, arg_count) = match self.args {
            Computed::Values(values) => (values.start, values.count),
            Computed::TwoValues(lhs, rhs) => (contiguous_pair(program, lhs.reg, rhs.reg), 2),
            Computed::None(no_arguments) => {
                (no_arguments.first_register(program, self.into.reg), 0)
            }
        };
        program.emit_insn(Insn::Function {
            constant_mask: 0,
            start_reg: to_u32(start_reg),
            dest: to_u32(self.into.reg),
            func: FuncCtx {
                func: self.func,
                arg_count,
                collation: self.collation,
            },
        });
    }
}

/// Gives the first register of a range of two that holds `lhs` and `rhs`.
fn contiguous_pair(program: &mut ProgramBuilder, lhs: usize, rhs: usize) -> usize {
    if rhs == lhs + 1 {
        return lhs;
    }
    let regs = program.alloc_registers(2);
    program.emit_insn(Insn::Copy {
        src_reg: lhs,
        dst_reg: regs,
        extra_amount: 0,
    });
    program.emit_insn(Insn::Copy {
        src_reg: rhs,
        dst_reg: regs + 1,
        extra_amount: 0,
    });
    regs
}
