# #108: [0.12.0] An interrupt or a timeout can leave the table lock held

- Ticket: issuedb #108
- Status: in-progress

## EARS SPEC

- [REQ-01] When a table operation takes the table lock, the operation shall use the one shared lock helper.
- [REQ-02] If a signal arrives while the lock is taken or held, then the helper shall release the lock.
  - Why: `FileLock` lost the descriptor when a signal arrived between `flock` and the assignment.
- [REQ-03] If the lock is not acquired in time, then the lock provider shall raise `LockTimeoutError`.
  - Why: a caller has to tell a lock timeout from an I/O timeout. `LockTimeoutError` is a `TimeoutError`, so existing handlers keep working.
- [REQ-04] When an S3 lock is acquired, the lock provider shall use a new lock id.
- [REQ-05] When another process releases the lock, a waiting helper shall take the lock.
- [REQ-06] If code that runs inside the lock takes the lock again through the same provider, then the helper shall raise `TableLockInUse` and keep the lock.
  - Why: the release of the inner call freed the lock while the outer call was still at work.

## SYNTHESIS

Solution domain: scoped resource ownership; concept: acquire inside `try`, idempotent release in `finally`, one call site for all five users.

## VERIFICATION

- [ ] REQ-01: not verified yet
- [ ] REQ-02: not verified yet
- [ ] REQ-03: not verified yet
- [ ] REQ-04: not verified yet
- [ ] REQ-05: not verified yet
- [ ] REQ-06: not verified yet
