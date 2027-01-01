# #120: [0.13.0] Reads wait behind a writer that waits for the table lock

- Ticket: issuedb #120
- Status: open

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

- [ ] REQ-01: not verified yet
- [ ] REQ-02: not verified yet
- [ ] REQ-03: not verified yet
- [ ] REQ-04: not verified yet
- [ ] REQ-05: not verified yet
