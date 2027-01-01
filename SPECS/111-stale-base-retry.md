# #111: [0.12.0] A long transaction fails when its base snapshot expires

- Ticket: issuedb #111
- Status: in-progress

## EARS SPEC

- [REQ-01] If a base manifest is missing and the current metadata does not name it, then the transaction shall retry on a fresh base.
- [REQ-02] If a base manifest is missing and the current metadata names it, then the transaction shall raise the error.
- [REQ-03] If a base manifest is damaged, then the transaction shall raise the error.

## SYNTHESIS

Solution domain: optimistic concurrency; concept: a removed base is a conflict, and a removed live file is corruption. The current metadata tells them apart.

## VERIFICATION

- [ ] REQ-01: not verified yet
- [ ] REQ-02: not verified yet
- [ ] REQ-03: not verified yet
