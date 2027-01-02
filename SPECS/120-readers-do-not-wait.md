# #120: [0.13.0] Reads wait behind a writer that waits for the table lock

- Ticket: issuedb #120
- Status: closed 2027-01-02

## EARS SPEC

- [REQ-01] While another thread waits for the table lock on the same `Table`, a scan on that `Table` shall start without waiting.
  - Why: a scan took 3.01 s next to a waiting writer and 0.004 s without one.
- [REQ-02] While a thread commits on a `Table`, a second commit on the same `Table` shall wait for the first.
- [REQ-03] When two threads refresh one `Table`, `current_version` shall never move to a lower version.
- [REQ-04] When a process forks, datashard shall replace the commit lock in the child.
- [REQ-05] When a reader finds the version hint one version behind, datashard shall log that at `INFO`.
  - Why: a reader that does not wait can read between the two writes of a normal commit.

## SYNTHESIS

Solution domain: lock granularity; concept: one lock for committers and a short lock around the shared fields, with no I/O under the short lock.

## VERIFICATION

- [x] REQ-01: `tests/test_readers_do_not_wait.py::test_a_reader_does_not_wait_for_a_writer_that_waits`; `tests/test_readers_do_not_wait.py::test_a_reader_does_not_wait_for_an_attempt_with_the_lock`; `tests/test_readers_do_not_wait.py::test_a_reader_repairs_the_hint_only_when_no_writer_has_the_lock`
- [x] REQ-02: `tests/test_readers_do_not_wait.py::test_commits_of_several_threads_wait_for_each_other`
- [x] REQ-03: `tests/test_readers_do_not_wait.py::test_the_known_version_does_not_move_back`
- [x] REQ-04: `tests/test_fork_safety.py::test_a_child_can_use_a_table_that_another_thread_was_using`; `tests/test_fork_safety.py::test_forks_during_commits`
- [x] REQ-05: `tests/test_readers_do_not_wait.py::test_a_reader_does_not_warn_between_the_two_writes_of_a_commit`
