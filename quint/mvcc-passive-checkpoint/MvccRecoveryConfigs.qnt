// Configurations of MvccRecovery.qnt. Each module sets the constants of one
// configuration. The comment above a module gives the result to expect and
// the invariants to check. The Makefile reads these comments.

// Expect no error: the code today with the fix of PR #9770 off. The first
// process runs with the passive flag off. The user can open with the flag
// on or off, read-write or read-only. A checkpoint can fail at each modeled
// step from the pager commit to the WAL truncate. OpenSucceeds and NoLeak
// fail in the code today: see issue7480, issue9749, leadA, leadB, idea2 and
// idea2Passive.
// Invariants: TypeOK RecoveryCorrect
module main {
  import MvccRecovery(
    Keys = Set("a"),
    MaxTs = 3,
    MaxCheckpoints = 2,
    MaxCrashes = 1,
    MaxFails = 1,
    InitFlag = false,
    OpenFlags = Set(false, true),
    OpenReadOnly = Set(false, true),
    CheckpointKinds = Set("blocking", "passive", "truncflag"),
    CrashOnlyWhenIdle = false,
    TornHeaderGarbage = true,
    Fix9770 = false,
    FixBlockingStoreEmpty = false,
    RecoveryOneTs = false,
    FixStampBelowBoundary = false,
    AsyncLogTruncate = false,
    LogTruncateErrors = false
  ).* from "./MvccRecovery"
}
