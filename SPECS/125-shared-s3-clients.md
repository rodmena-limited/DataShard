# #125: [0.13.0] Each table builds its own S3 client

- Ticket: issuedb #125
- Status: open

## EARS SPEC

- [REQ-01] When two tables use the same endpoint, region and explicit credentials in one process, datashard shall use one S3 client for both.
  - Why: 40 tables took 438 MB.
- [REQ-02] If the credentials come from the AWS default chain, then datashard shall create a separate client for each table.
  - Why: the chain can answer differently later, for example after a role change.
- [REQ-03] When the process id changes, datashard shall not use the client of the parent.
- [REQ-04] When the credentials in the environment change, a table that is opened afterwards shall use the new credentials.
- [REQ-05] When several threads open tables at the same time, datashard shall use one client per endpoint, region and credentials.
  - Why: two threads can each create a client; the second one is dropped.
- [REQ-06] While datashard creates a client, datashard shall hold no lock that another table needs.
  - Why: botocore logs while it creates a client, and a log handler or a signal handler that opened a table waited for ever.
- [REQ-07] While garbage collection deletes files, its time limit shall apply only to the bulk deletes of that collection.
  - Why: tables share a client, and a log handler can write to another table during the deletion.

## SYNTHESIS

Solution domain: resource pooling; concept: a process-wide registry keyed by pid, endpoint, region and credentials, with weak references.

## VERIFICATION

- [ ] REQ-01: not verified yet
- [ ] REQ-02: not verified yet
- [ ] REQ-03: not verified yet
- [ ] REQ-04: not verified yet
- [ ] REQ-05: not verified yet
- [ ] REQ-06: not verified yet
- [ ] REQ-07: not verified yet
