# #114: [0.12.0] An interrupted migration leaves two histories, and relocate can lose the table

- Ticket: issuedb #114
- Status: in-progress

## EARS SPEC

- [REQ-01] When `migrate` runs on a migrated table that still has the old hint, `migrate` shall retire the old hint.
  - Why: 0.9 and 0.12 clients wrote two separate histories after an interrupted run.
- [REQ-02] If the version write of `migrate` is refused and the version holds this run's bytes, then `migrate` shall continue.
- [REQ-03] While `relocate` runs, `relocate` shall keep a GC marker for each manifest it writes.
  - Why: GC deleted the new manifests when relocation took longer than the grace period.
- [REQ-04] If another writer commits during `relocate`, then `relocate` shall start again on the new version, at most 5 times.
- [REQ-05] When `relocate` is ready to commit, `relocate` shall first check that each manifest it wrote exists.

## SYNTHESIS

Solution domain: crash recovery of multi-step metadata changes; concept: idempotent steps that a second run completes, and the same marker protocol that transactions use.

## VERIFICATION

- [ ] REQ-01: not verified yet
- [ ] REQ-02: not verified yet
- [ ] REQ-03: not verified yet
- [ ] REQ-04: not verified yet
- [ ] REQ-05: not verified yet
