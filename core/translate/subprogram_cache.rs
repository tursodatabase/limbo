//! The trigger programs and foreign key action programs that the compilation
//! of one statement makes.
//!
//! A statement compiles each trigger and each foreign key action one time for
//! each key, and all places that fire it call the same program. SQLite does
//! the same with the list `Parse.pTriggerPrg` of the top-level parse (see
//! `getRowTrigger()` in trigger.c). It also makes each foreign key action into
//! a trigger (`fkActionTrigger()` in fkey.c), so that list holds the actions
//! too.
//!
//! Without the cache, a trigger body that fires the same trigger from two
//! statements compiles that trigger two times, and each copy compiles its
//! nested triggers again. Then the number of programs doubles at each level
//! of a chain of triggers.
//!
//! Because a program is reused, it must not depend on the place that calls
//! it. Thus a trigger that fires while its own program executes is skipped
//! when the program executes, not when it compiles (see `op_program`).

use crate::sync::{Arc, OnceLock, Weak};
use crate::translate::fkeys::FkActionKey;
use crate::translate::trigger_exec::{TriggerProgramInfo, TriggerProgramKey};
use crate::vdbe::insn::Subprogram;
use crate::vdbe::PreparedProgram;
use rustc_hash::FxHashMap as HashMap;
use std::cell::{Cell, RefCell};
use std::hash::{Hash, Hasher};
use std::rc::Rc;

/// The trigger programs and foreign key action programs of one statement.
///
/// Forks of a resolver share the cache, because they compile parts of the
/// same statement.
#[derive(Clone)]
pub(crate) struct SubprogramCache {
    pub(crate) triggers: ProgramCache<TriggerProgramKey, TriggerProgramInfo>,
    pub(crate) fk_actions: ProgramCache<FkActionKey, ()>,
    /// Shared with the two caches. See [Self::stop_reuse].
    reuse_stopped: Rc<Cell<bool>>,
}

impl Default for SubprogramCache {
    fn default() -> Self {
        let reuse_stopped = Rc::new(Cell::new(false));
        Self {
            triggers: ProgramCache::new(reuse_stopped.clone()),
            fk_actions: ProgramCache::new(reuse_stopped.clone()),
            reuse_stopped,
        }
    }
}

impl SubprogramCache {
    /// Stops the reuse of finished programs for the remaining compilation of
    /// the statement.
    ///
    /// The compiler calls this when it stops at the trigger depth limit. The
    /// programs that were in compilation then contain the error of the depth
    /// limit at a fixed depth. When another place, nearer to the statement,
    /// calls such a program, the error comes too early. A finished program can
    /// also call one of those programs. Thus no finished program is reused
    /// after this, and no program that finishes after this is kept.
    pub(crate) fn stop_reuse(&self) {
        self.reuse_stopped.set(true);
    }
}

/// The programs of one kind, with the key that decides each program.
pub(crate) struct ProgramCache<K, I> {
    entries: Rc<RefCell<HashMap<K, Entry<I>>>>,
    reuse_stopped: Rc<Cell<bool>>,
}

impl<K, I> Clone for ProgramCache<K, I> {
    fn clone(&self) -> Self {
        Self {
            entries: self.entries.clone(),
            reuse_stopped: self.reuse_stopped.clone(),
        }
    }
}

/// A program in a [ProgramCache], and what the places that call it must know.
enum Entry<I> {
    /// The program is in compilation. A call from inside that compilation,
    /// such as a trigger that fires itself or a foreign key action that
    /// cascades to its own table, reads the program from the slot when it
    /// executes. The slot is filled when the compilation ends.
    Compiling {
        slot: Arc<OnceLock<Weak<PreparedProgram>>>,
        info: I,
    },
    Compiled {
        program: Arc<PreparedProgram>,
        info: I,
    },
}

impl<K: Clone + Eq + Hash, I: Clone> ProgramCache<K, I> {
    fn new(reuse_stopped: Rc<Cell<bool>>) -> Self {
        Self {
            entries: Rc::default(),
            reuse_stopped,
        }
    }

    /// The program for `key`, or None if the statement did not compile it.
    /// It is [Subprogram::Pending] when the program is in compilation.
    pub(crate) fn get(&self, key: &K) -> Option<(Subprogram, I)> {
        match self.entries.borrow().get(key)? {
            Entry::Compiling { slot, info } => {
                Some((Subprogram::Pending(slot.clone()), info.clone()))
            }
            Entry::Compiled { program, info } if !self.reuse_stopped.get() => {
                Some((Subprogram::PreparedProgram(program.clone()), info.clone()))
            }
            Entry::Compiled { .. } => None,
        }
    }

    /// Records that the program for `key` is in compilation, until the
    /// returned value finishes or is dropped.
    #[turso_macros::spec(requires: !self.is_compiling(&key))]
    pub(crate) fn start(&self, key: K, info: I) -> Compilation<K, I> {
        let slot = Arc::new(OnceLock::new());
        self.entries.borrow_mut().insert(
            key.clone(),
            Entry::Compiling {
                slot: slot.clone(),
                info,
            },
        );
        Compilation {
            cache: self.clone(),
            key: Some(key),
            slot,
        }
    }

    #[cfg(anodized_panic)]
    fn is_compiling(&self, key: &K) -> bool {
        matches!(
            self.entries.borrow().get(key),
            Some(Entry::Compiling { .. })
        )
    }
}

/// A program in compilation. See [ProgramCache::start].
pub(crate) struct Compilation<K: Eq + Hash, I> {
    cache: ProgramCache<K, I>,
    /// None after [Self::finish].
    key: Option<K>,
    slot: Arc<OnceLock<Weak<PreparedProgram>>>,
}

impl<K: Eq + Hash, I> Compilation<K, I> {
    /// Records the finished program, and gives it to the calls that read the
    /// slot. The slot keeps a weak reference, so that a program that calls
    /// itself does not own itself.
    pub(crate) fn finish(mut self, program: &Arc<PreparedProgram>, info: I) {
        self.slot
            .set(Arc::downgrade(program))
            .expect("a program finishes its compilation one time");
        let key = self
            .key
            .take()
            .expect("a program finishes its compilation one time");
        let mut entries = self.cache.entries.borrow_mut();
        if self.cache.reuse_stopped.get() {
            entries.remove(&key);
        } else {
            entries.insert(
                key,
                Entry::Compiled {
                    program: program.clone(),
                    info,
                },
            );
        }
    }
}

impl<K: Eq + Hash, I> Drop for Compilation<K, I> {
    fn drop(&mut self) {
        // The compilation returned an error, so no program is in compilation
        // for the key.
        if let Some(key) = self.key.take() {
            self.cache.entries.borrow_mut().remove(&key);
        }
    }
}

/// An [Arc] that is equal only to the same [Arc], and that hashes by
/// address. SQLite compares the address of a trigger to find its program.
pub(crate) struct ByAddress<T>(pub(crate) Arc<T>);

impl<T> Clone for ByAddress<T> {
    fn clone(&self) -> Self {
        Self(self.0.clone())
    }
}

impl<T> PartialEq for ByAddress<T> {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.0, &other.0)
    }
}

impl<T> Eq for ByAddress<T> {}

impl<T> Hash for ByAddress<T> {
    fn hash<H: Hasher>(&self, state: &mut H) {
        Arc::as_ptr(&self.0).hash(state);
    }
}
