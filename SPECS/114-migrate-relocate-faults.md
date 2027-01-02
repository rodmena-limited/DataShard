# #114: [0.12.0] An interrupted migration leaves two histories, and relocate can lose the table

- Ticket: issuedb #114
- Status: closed 2027-01-02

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

- [x] REQ-01: `tests/test_migrate_relocate_faults.py::test_a_migration_that_was_interrupted_before_the_old_hint_was_retired_starts_again`; `tests/test_migrate_relocate_faults.py::test_a_migration_that_was_interrupted_before_the_new_hint_was_written_is_finished`; `tests/test_migrate_relocate_faults.py::test_rows_that_an_old_client_adds_to_an_interrupted_migration_are_migrated`; `probe_v0120_migrate_and_relocate_interrupted.py`, and `probe_v0120_migration_killed_at_each_step.py` kills the process at each change to the disk
- [x] REQ-02: `tests/test_s3_faults.py::test_a_migration_continues_when_its_own_version_is_stored` with 1 and 3 lost answers and 3 refused PUTs
- [x] REQ-03: `tests/test_migrate_relocate_faults.py::test_relocate_marks_every_manifest_it_writes`; `tests/test_migrate_relocate_faults.py::test_a_collection_during_a_long_relocation_keeps_the_new_manifests`; probe a-collection-during-the-relocation (0.11.3: table unreadable)
- [x] REQ-04: `tests/test_migrate_relocate_faults.py::test_relocate_continues_after_commits_of_others`; `tests/test_migrate_relocate_faults.py::test_relocate_gives_up_after_five_conflicts`
- [x] REQ-05: `tests/test_migrate_relocate_faults.py::test_a_missing_manifest_stops_the_relocation`; `tests/test_migrate_relocate_faults.py::test_a_missing_manifest_of_an_expired_snapshot_does_not_stop_the_relocation`
- [x] REQ-06: `tests/test_migrate_relocate_faults.py::test_a_commit_of_an_old_client_after_the_migration_is_reported`
- [x] REQ-07: `tests/test_migrate_relocate_faults.py::test_nothing_is_collected_while_the_old_hint_exists`
- [x] REQ-08: `tests/test_migrate_relocate_faults.py::test_a_path_without_a_table_is_left_alone`
