# #121: [0.13.0] A writer can lose many commit races in a row

- Ticket: issuedb #121
- Status: closed 2027-01-02

## EARS SPEC

- [REQ-01] When an append has lost 3 commit attempts, the transaction shall hold the table lock for one whole attempt.
  - Why: the slowest append took 18 s with 9 writers and 42 s with 16.
- [REQ-02] While a transaction holds the table lock for a whole attempt, the transaction shall start automatic manifest compaction only at 4 times the threshold.
  - Why: compaction can take seconds, and all writers wait. Without any compaction the manifests of a busy table would grow without a limit.
- [REQ-03] If the table lock is not acquired in time, then the transaction shall count the attempt as lost.
  - Why: many waiting writers are no reason to fail an append.
- [REQ-04] If 5 minutes pass without a commit, then the transaction shall raise the error of the last attempt.
- [REQ-05] The transaction shall make at least one attempt with the table lock before it gives up.
- [REQ-06] While 16 processes append to one local table, the slowest append shall take at most 10 s.
  - Why: the source of the limit is the lease of the S3 lock and the 2 s back-off; measured before: 42 s.

## SYNTHESIS

Solution domain: fairness in optimistic concurrency; concept: bounded optimism, then a pessimistic attempt under the existing lock.

## VERIFICATION

- [x] REQ-01: `tests/test_commit_starvation.py::test_an_append_wins_after_three_lost_attempts`; `tests/test_commit_starvation.py::test_a_rewrite_wins_after_three_lost_attempts`; `tests/test_commit_starvation.py::test_an_interrupt_in_an_attempt_with_the_lock_releases_it`
- [x] REQ-02: `tests/test_commit_starvation.py::test_an_attempt_with_the_lock_compacts_manifests_later`
- [x] REQ-03: `tests/test_commit_starvation.py::test_an_append_outlasts_a_lock_that_is_held_longer_than_its_timeout`
- [x] REQ-04: `tests/test_commit_starvation.py::test_an_append_gives_up_when_the_lock_is_never_free`
- [x] REQ-05: `tests/test_commit_starvation.py::test_the_attempt_with_the_lock_is_made_when_the_time_is_over`
- [x] REQ-06: `probe_multiprocess_local_contention.py` with `AUDIT_PROCS=16`: 400 of 400 rows, 0 errors, slowest append 1.9 s, p50 528 ms, p99 1,818 ms (CI run 13535, london); 8 processes on OVH Object Storage: no clear gain over 0.12.0, see docs/s3_storage.rst
