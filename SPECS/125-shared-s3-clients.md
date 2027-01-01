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
- [REQ-05] While two threads open tables, datashard shall create at most one client per endpoint, region and credentials.

## SYNTHESIS

Solution domain: resource pooling; concept: a process-wide registry keyed by pid, endpoint, region and credentials, with weak references.

## VERIFICATION

- [ ] REQ-01: not verified yet
- [ ] REQ-02: not verified yet
- [ ] REQ-03: not verified yet
- [ ] REQ-04: not verified yet
- [ ] REQ-05: not verified yet
