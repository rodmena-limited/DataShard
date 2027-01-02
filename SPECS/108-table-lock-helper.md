# #108: [0.12.0] An interrupt or a timeout can leave the table lock held

- Ticket: issuedb #108
- Status: closed 2027-01-02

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

- [x] REQ-01: `tests/test_lock_release.py::test_each_user_of_the_table_lock_goes_through_the_helper` (source check: one acquire call in the package)
- [x] REQ-02: `tests/test_lock_release.py::test_an_interrupt_at_any_instruction_leaves_the_lock_free`: each bytecode instruction of the helper, the provider and `FileLock`, after success and after an error; the first draft left the lock held at 4 instructions; on S3 `tests/test_s3_lock_faults.py::test_an_interrupted_acquire_leaves_no_lock`
- [x] REQ-03: `tests/test_lock_release.py::test_the_action_does_not_run_without_the_lock`; on S3 `tests/test_s3_lock_faults.py::test_an_acquire_gives_up_at_its_deadline_when_s3_does_not_answer`
- [x] REQ-04: `tests/test_s3_lock_faults.py::test_each_acquire_uses_a_new_id`
- [x] REQ-05: `tests/test_lock_release.py::test_a_waiter_takes_the_lock_when_it_is_released`; `tests/test_lock_release.py::test_the_lock_of_a_killed_process_is_free_at_once`; on S3 `tests/test_s3_lock_faults.py::test_a_waiter_gets_the_lock_when_it_is_released`
- [x] REQ-06: `tests/test_lock_release.py::test_code_that_runs_inside_the_lock_cannot_free_it`; `tests/test_lock_release.py::test_an_append_from_inside_a_commit_of_the_same_table`
