# #116: [0.12.0] A child process can hang after fork

- Ticket: issuedb #116
- Status: in-progress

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

- [ ] REQ-01: not verified yet
- [ ] REQ-02: not verified yet
- [ ] REQ-03: not verified yet
- [ ] REQ-04: not verified yet
- [ ] REQ-05: not verified yet
- [ ] REQ-06: not verified yet
