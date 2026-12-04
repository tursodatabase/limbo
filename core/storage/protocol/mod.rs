//! Protocol cores. A core holds the state of one durability protocol as a
//! phase enum and a `step` function. It has no bytes, no page references, no
//! completions and no I/O. It emits effect values, and a shell in the pager
//! runs them.

pub mod wal_commit;
