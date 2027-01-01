# #114: [0.12.0] An interrupted migration leaves two histories, and relocate can lose the table

- Ticket: issuedb #114
- Status: in-progress

## EARS SPEC

- [REQ-01] When `migrate` runs after an interrupted migration that left the old hint, `migrate` shall migrate the current state of the old history again.
  - Why: 0.9 clients commit to the old history until the old hint is gone.
- [REQ-02] If the version write of `migrate` is refused and the version holds this run's bytes, then `migrate` shall continue.
- [REQ-03] While `relocate` runs, `relocate` shall keep a GC marker for each manifest it writes.
  - Why: GC deleted the new manifests when relocation took longer than the grace period.
- [REQ-04] If another writer commits during `relocate`, then `relocate` shall start again on the new version, at most 5 times.
- [REQ-05] When `relocate` is ready to commit, `relocate` shall first check that each manifest of the new version exists.
- [REQ-06] If the new history and the old history both have commits, then `migrate` shall raise `AmbiguousMetadataError` and change nothing.
- [REQ-07] While a migrated table still has the old hint, garbage collection shall raise `GarbageCollectionAborted`.
  - Why: files that an old client added are known to the old history only.
- [REQ-08] If a path holds no table, then `migrate` shall raise `ValueError` without creating a file.

## SYNTHESIS

Solution domain: crash recovery of multi-step metadata changes; concept: idempotent steps that a second run completes, and the same marker protocol that transactions use.

## VERIFICATION

- [ ] REQ-01: not verified yet
- [ ] REQ-02: not verified yet
- [ ] REQ-03: not verified yet
- [ ] REQ-04: not verified yet
- [ ] REQ-05: not verified yet
- [ ] REQ-06: not verified yet
- [ ] REQ-07: not verified yet
- [ ] REQ-08: not verified yet
