# #121: [0.13.0] A writer can lose many commit races in a row

- Ticket: issuedb #121
- Status: open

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

- [ ] REQ-01: not verified yet
- [ ] REQ-02: not verified yet
- [ ] REQ-03: not verified yet
- [ ] REQ-04: not verified yet
- [ ] REQ-05: not verified yet
- [ ] REQ-06: not verified yet
