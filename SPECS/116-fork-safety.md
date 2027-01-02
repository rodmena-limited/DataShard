# #116: [0.12.0] A child process can hang after fork

- Ticket: issuedb #116
- Status: closed 2027-01-02

## EARS SPEC

- [REQ-01] When a process forks, datashard shall replace its locks in the child.
  - Why: 5 of 12 children hung in `scan()` when another thread was committing.
- [REQ-02] When a process forks, the child shall give up every descriptor of an inherited lock file without unlocking the file.
  - Why: a fork between the open and the assignment left a descriptor that kept the lock after the parent was killed.
- [REQ-03] When the process id changes, the S3 backend shall create a new S3 client before its next request.
- [REQ-04] While a parent holds the table lock, the forked child shall wait for that lock like any other process.
- [REQ-05] If a transaction was begun before the fork, then the child shall not commit that transaction.
  - Why: parent and child would both append the same files.
- [REQ-06] If a transaction was begun before the fork, then the child shall not delete the files of that transaction.
  - Why: a child that exits inside the `with` block rolled the transaction back and deleted the files of the parent.

## SYNTHESIS

Solution domain: fork in multi-threaded programs; concept: `os.register_at_fork(after_in_child=...)` over a weak registry of live objects.

## VERIFICATION

- [x] REQ-01: `tests/test_fork_safety.py::test_a_child_can_use_a_table_that_another_thread_was_using`; `tests/test_fork_safety.py::test_forks_during_commits`; `probe_v0120_fork_while_committing.py`: 20 of 20 children finish (0.11.3: 10 of 20 hang)
- [x] REQ-02: `tests/test_fork_safety.py::test_the_parent_can_release_while_the_child_lives`; `tests/test_fork_safety.py::test_a_fork_while_a_thread_opens_the_lock_file`
- [x] REQ-03: `tests/test_fork_safety.py::test_s3_clients_are_rebuilt_in_the_child`
- [x] REQ-04: `tests/test_fork_safety.py::test_the_child_waits_for_a_lock_that_the_parent_holds`
- [x] REQ-05: `tests/test_fork_safety.py::test_a_child_cannot_commit_the_transaction_of_its_parent`
- [x] REQ-06: `tests/test_fork_safety.py::test_the_exit_of_a_child_keeps_the_files_of_an_open_transaction`; probe a-child-leaves-the-files (0.11.3: FileNotFoundError)
