# #107: [0.12.0] A commit with a lost answer or an interrupt deletes its own files

- Ticket: issuedb #107
- Status: closed 2027-01-02

## EARS SPEC

- [REQ-01] If the exclusive create is refused and the stored version holds this commit's bytes, then the transaction shall report success.
  - Why: S3 stored the version, the answer was lost, the retry got 412, and datashard deleted the manifests of its own commit.
- [REQ-02] If the exclusive create is refused and the stored version holds other bytes, then the transaction shall retry on a fresh base.
- [REQ-03] If the create fails on S3 and the version is absent, then the metadata manager shall send the same PUT again, at most 3 times.
- [REQ-04] If the stored version cannot be read after a failed create, then the transaction shall raise `AmbiguousCommitError` and keep its files.
- [REQ-05] If an exception or a signal arrives after the commit point, then the transaction shall keep the committed data files.
  - Why: Ctrl-C deleted committed data in 3 of 40 runs.
- [REQ-06] If an exception or a signal arrives before the commit point, then the transaction shall delete the files it wrote.
- [REQ-07] If `commit` raises, then the exception shall carry `commit_outcome` with the value `committed`, `not_committed` or `unknown`.
- [REQ-08] If the head is newer than the created version, then the transaction shall decide the outcome from the head's snapshots and `metadata-log`.
  - Why: A writer that stalled for over an hour recreated a version that garbage collection had removed, and reported success.
- [REQ-09] If the head holds another snapshot with this commit's sequence number, then the transaction shall retry on a fresh base.
- [REQ-10] If the head proves neither outcome after an attempt of more than 5 minutes, then the transaction shall raise `AmbiguousCommitError` and keep its files.
  - Why: garbage collection needs at least 5 minutes to delete a version, so a shorter attempt was the first to create it.
- [REQ-11] If files that the new snapshot names were deleted during the attempt, then the transaction shall commit a next version without that snapshot.
  - Why: a process that was suspended for a day between its last check and the create committed rows without files.
- [REQ-14] When that next version is stored, the transaction shall count the attempt as lost.
- [REQ-15] If an interrupt arrives after that next version was stored, then `commit_outcome` shall be `not_committed`.
  - Why: the interrupted commit reported `committed` for rows that the next version had taken out.
- [REQ-16] If another writer has built a snapshot on the version of REQ-11, then the transaction shall raise `AmbiguousCommitError` and keep that snapshot.
- [REQ-12] While `commit` or `rollback` runs, the transaction shall raise `RuntimeError` for every other call.
  - Why: a signal handler that called `rollback` deleted the files of a commit that then reported success.
- [REQ-13] If the version is stored and the sync of its directory fails, then the transaction shall raise `AmbiguousCommitError` and keep its files.
- [REQ-17] If the created version is missing and a newer version names its snapshot, then the transaction shall report success.
  - Why: garbage collection had deleted the superseded version during a pause. An interrupt then reported `not_committed`, and the rollback deleted files that the table used.
- [REQ-18] If the created version is missing and the newest version does not show its owner, then the transaction shall raise `AmbiguousCommitError` and keep its files.
- [REQ-19] If no snapshot names the missing files and no later version went back to an earlier snapshot, then the transaction shall report success.
  - Why: other writers had rewritten the files, expired the snapshot and collected the originals. The transaction reported `unknown` for rows that were in the table.
- [REQ-20] If another writer has expired the snapshot before the version of REQ-11, then the next version shall contain that earlier snapshot again.
  - Why: the only snapshot left was the one without files.
- [REQ-21] If other changes of the transaction stay in the version of REQ-11, then the transaction shall raise `AmbiguousCommitError` and name these changes.
  - Why: a changed property stayed in the table although the transaction reported `not_committed`.
- [REQ-22] If no snapshot names the missing files and the kept versions do not show REQ-19, then the transaction shall raise `AmbiguousCommitError` and keep its files.
  - Why: an operator had deleted the snapshot whose files were missing. The transaction reported success for a row that was not in the table.
- [REQ-23] If the first append brought the schema of the table, then the next version of REQ-11 shall not contain that schema.
  - Why: the schema stayed after the revert, and an append with another schema was refused.
- [REQ-24] The next version of REQ-11 shall not name a parent snapshot that the version does not contain.
- [REQ-25] If the create fails on local storage within 5 minutes and the versions cannot be listed, then the transaction shall report `not_committed`.
  - Why: garbage collection cannot have deleted the version in that time, see REQ-10.
- [REQ-26] If only files that no snapshot names are missing, then the transaction shall report success.
  - Why: a commit can write a manifest and replace it. Its collection made the writer take a good commit back, to a snapshot whose files were gone. Nobody could read the table.
- [REQ-27] If the next version of REQ-11 needs a snapshot that the newest version lacks, then the transaction shall first claim its files.
- [REQ-28] If these files cannot be claimed, then the transaction shall raise `AmbiguousCommitError` and keep the created version.
- [REQ-29] The next version of REQ-11 shall not contain other snapshots that the transaction had expired.
  - Why: garbage collection can have deleted their files.
- [REQ-30] If the files that the stored version names exist, then the transaction shall keep that version as the newest one.
  - Why: a killed collector left an intent that named the files. The writer took a good commit back, and a second long pause in that step could make the table unreadable.
- [REQ-31] If an intent names an existing file of the stored version, then the transaction shall wait until the intent is removed or 11 minutes old.
  - Why: the collector sends no delete request later than 10 minutes after the intent (#109 REQ-09), and one minute is left for the last request.
- [REQ-32] If the intent remains and is less than 1 hour old, then the transaction shall raise `AmbiguousCommitError` and keep its files.
  - Why: the last request of a collector that was suspended or killed can still have an effect. After 1 hour the transaction ignores the intent (#109 REQ-11).
- [REQ-33] If the creation of the version of REQ-11 takes more than 5 minutes, then the transaction shall raise `AmbiguousCommitError`.
  - Why: other writers can have used that version number meanwhile, and garbage collection can have freed it again. The limit is that of REQ-10.
- [REQ-34] If the storage fails while the transaction writes the version of REQ-11, then the transaction shall try again, at most 3 times in all.
- [REQ-35] If a file of the stored version is missing, then the transaction shall commit the version of REQ-11 without the wait of REQ-31.
  - Why: nobody can read the table until then.
- [REQ-36] If an interrupt arrives during the wait of REQ-31, then the transaction shall end the wait and report `unknown`.
- [REQ-37] If a manifest of the stored version exists and cannot be read, then the transaction shall raise `AmbiguousCommitError` and keep that version.
- [REQ-38] If the version after the version of REQ-11 exists, then the transaction shall not delete the version of REQ-11.
  - Why: another writer can have built on it, and the version hint can name it.
- [REQ-39] If the newest version has not changed, then each further try of REQ-34 shall send the same document.
  - Why: an earlier request can arrive late. The writer then recognises the document as its own.

## SYNTHESIS

### Technical Problems

1. A write whose answer is lost has an unknown outcome (REQ-01, REQ-03, REQ-04).
2. Cleanup depends on that outcome (REQ-05, REQ-06).
3. A fixed version number is not unique once old versions are deleted (REQ-08 to REQ-10).

### Solution Domains

1. Idempotent request with read-back: the document carries a random snapshot id, so its bytes identify the writer.
2. Explicit commit state machine: `preparing`, `in_doubt`, `committed`, `lost`.
3. Fencing by history: the head's snapshot list shows which writer owns a sequence number.

### Alternatives

- [CHOSEN: read the version back and compare bytes] one extra read on the failure path only (REQ-01, REQ-02).
- [REJECTED: treat every 412 as a loss] deletes committed data (REQ-01).
- [REJECTED: treat every error as ambiguous] leaves orphans after each lost race (REQ-06).
- [REJECTED: fence with the lock] the lock lease ends during a stall (REQ-08).

## VERIFICATION

- [x] REQ-01: `tests/test_s3_faults.py::test_a_lost_answer_at_the_commit_point_is_a_commit` with 1, 2 and 3 lost answers; `probe_v0120_commit_outcome.py` one-lost-answer: append True, rows [1, 2] (0.11.3: table unreadable)
- [x] REQ-02: `tests/test_s3_faults.py::test_a_refused_create_with_other_bytes_is_retried`: rows [1, 2, 9]
- [x] REQ-03: `tests/test_s3_faults.py::test_a_create_that_was_not_stored_is_sent_again` with 1, 3 and 5 refused PUTs; after 3 attempts `tests/test_s3_faults.py::test_a_create_that_keeps_failing_is_ambiguous_and_keeps_the_files`
- [x] REQ-04: `tests/test_s3_faults.py::test_a_version_that_cannot_be_read_back_is_ambiguous`; `tests/test_commit_outcome.py::test_an_ambiguous_commit_keeps_files_and_markers`
- [x] REQ-05: `tests/test_commit_outcome.py::test_an_interrupt_after_the_commit_point_keeps_the_rows`; `tests/test_commit_outcome.py::test_rollback_after_a_commit_changes_nothing`; `tests/test_commit_outcome.py::test_a_second_interrupt_while_the_first_is_handled_keeps_the_rows`; `probe_v0120_interrupt_at_any_instruction.py` on e23e721: an interrupt at every third instruction of an append, 4,610 runs without and 8,773 runs with a lost race, no row lost or stored twice and no wrong outcome
- [x] REQ-06: `tests/test_commit_outcome.py::test_a_failure_before_the_commit_point_leaves_no_files`; `tests/test_commit_outcome.py::test_an_interrupted_data_write_leaves_no_file`
- [x] REQ-07: asserted for `committed`, `not_committed` and `unknown` in `tests/test_commit_outcome.py` and `tests/test_s3_faults.py`; `tests/test_commit_outcome.py::test_a_lock_timeout_is_reported_as_not_committed`
- [x] REQ-08: `tests/test_suspended_writer.py::test_a_commit_that_others_built_on_is_recognised`; `tests/test_suspended_writer.py::test_a_stalled_writer_notices_that_fewer_versions_are_kept_now`; `tests/test_commit_outcome.py::test_a_hint_that_moved_on_within_the_kept_versions_is_still_a_commit`; `tests/test_commit_outcome.py::test_a_writer_that_is_only_a_few_versions_behind_gets_a_conflict`
- [x] REQ-09: `tests/test_commit_outcome.py::test_a_stalled_writer_that_recreates_a_collected_version_commits_again`
- [x] REQ-10: `tests/test_commit_outcome.py::test_a_stalled_metadata_change_reports_an_unknown_outcome`
- [x] REQ-11: `tests/test_suspended_writer.py::test_a_writer_that_was_suspended_before_the_create`; `tests/test_suspended_writer.py::test_a_writer_that_was_suspended_inside_the_create` after 20 hours (files kept) and 25 hours (files collected); a relocation: `tests/test_commit_repairs.py::test_a_relocation_without_its_manifests_is_taken_back`
- [x] REQ-12: `tests/test_commit_in_progress.py::test_a_running_commit_refuses_other_calls`: four calls at four moments, from a handler and from a thread; `tests/test_commit_in_progress.py::test_a_transaction_can_be_rolled_back_or_used_again_after_a_commit`
- [x] REQ-13: `tests/test_local_durability.py::test_a_commit_whose_directory_cannot_be_synced_is_reported_as_unknown`; `tests/test_local_durability.py::test_the_directory_is_synced_after_an_interrupt_before_the_sync`
- [x] REQ-14: `tests/test_suspended_writer.py::test_a_writer_that_was_suspended_inside_the_create`: the next attempt finds the files gone and raises `FileNotFoundError` with `not_committed`
- [x] REQ-15: `tests/test_suspended_writer.py::test_an_interrupt_after_the_version_was_taken_back`; `tests/test_suspended_writer.py::test_a_lost_answer_while_the_version_is_taken_back`
- [x] REQ-16: `tests/test_suspended_writer.py::test_rows_that_others_added_to_a_version_without_files_are_not_taken_back`; a change of the properties survives: `tests/test_suspended_writer.py::test_a_change_of_the_properties_survives_when_the_version_before_it_is_taken_back`
- [x] REQ-17: `tests/test_suspended_writer.py::test_a_commit_whose_version_was_superseded_and_collected`: Ctrl-C, `SystemExit` and an I/O error, after 0, 2 and 25 hours; control `tests/test_suspended_writer.py::test_a_collected_version_of_another_writer_is_not_claimed`; `probe_v0120_writer_suspended_after_the_commit.py`
- [x] REQ-18: `tests/test_suspended_writer.py::test_a_collected_version_that_nothing_names_any_more_is_reported_as_unknown`
- [x] REQ-19: `tests/test_suspended_writer.py::test_a_commit_whose_files_were_rewritten_and_collected`; `tests/test_commit_repairs.py::test_a_writer_that_is_suspended_while_it_looks_for_its_files`; `tests/test_commit_repairs.py::test_a_relocation_that_is_suspended_during_maintenance`; probe files-were-rewritten
- [x] REQ-20: `tests/test_suspended_writer.py::test_the_snapshot_before_it_was_expired_by_another_writer`
- [x] REQ-21: `tests/test_suspended_writer.py::test_other_changes_of_a_transaction_whose_rows_are_taken_back`
- [x] REQ-22: `tests/test_commit_repairs.py::test_a_snapshot_without_files_that_an_operator_deleted`; `tests/test_commit_repairs.py::test_the_version_that_replaced_the_rows_decides`; `probe_v0120_writer_suspended_in_the_commit.py` files-collected-and-snapshot-removed
- [x] REQ-23: `tests/test_commit_repairs.py::test_the_schema_of_a_first_append_that_is_taken_back`; probe first-append-with-a-schema
- [x] REQ-24: `tests/test_commit_repairs.py::test_a_restored_snapshot_names_no_missing_parent`
- [x] REQ-25: `tests/test_commit_repairs.py::test_a_failed_create_when_the_versions_cannot_be_listed` at once (`not_committed`) and after 2 hours (`unknown`)
- [x] REQ-26: `tests/test_commit_repairs.py::test_a_manifest_that_the_commit_itself_replaced_may_be_gone` with and without an expiry, alone and with another commit
- [x] REQ-27: `tests/test_commit_repairs.py::test_the_snapshot_that_is_needed_again_is_protected`
- [x] REQ-28: `tests/test_commit_repairs.py::test_a_commit_is_not_taken_back_to_a_snapshot_without_files`
- [x] REQ-29: `tests/test_commit_repairs.py::test_the_snapshot_that_is_needed_again_is_protected`: one of two snapshots is left
- [x] REQ-30: `tests/test_commit_taken_back.py::test_a_commit_whose_files_exist_is_not_taken_back`: no version follows, with the error rules of local storage and of S3
- [x] REQ-31: `tests/test_commit_taken_back.py::test_a_writer_waits_for_a_collector_that_is_deleting`; `tests/test_commit_taken_back.py::test_a_writer_does_not_wait_longer_than_a_collector_deletes` with the limit set to 1.5 s; `tests/test_suspended_writer.py::test_a_writer_resumes_while_a_collector_deletes_its_manifests` inside the create
- [x] REQ-32: `tests/test_commit_taken_back.py::test_a_commit_whose_files_exist_is_not_taken_back`: `unknown` with an intent that is 30 minutes old, True with one that is 2 hours old; control `tests/test_commit_taken_back.py::test_an_announcement_does_not_hide_the_owner_of_the_version`
- [x] REQ-33: `tests/test_commit_taken_back.py::test_another_long_pause_before_the_version_that_takes_it_back`: others append, set properties or do nothing
- [x] REQ-34: `tests/test_commit_taken_back.py::test_one_error_of_the_storage_while_a_commit_is_taken_back`: one failure before or after each storage call; the table is readable each time
- [x] REQ-35: `tests/test_commit_taken_back.py::test_a_missing_file_is_noticed_before_the_wait`
- [x] REQ-36: `tests/test_commit_taken_back.py::test_an_interrupt_ends_the_wait`
- [x] REQ-37: `tests/test_commit_taken_back.py::test_manifests_that_cannot_be_read_do_not_start_it`, alone and while a manifest that the commit had replaced is gone
- [x] REQ-38: `tests/test_commit_taken_back.py::test_a_version_that_others_built_on_is_not_deleted`; the version is deleted above a gap: `tests/test_commit_taken_back.py::test_another_long_pause_before_the_version_that_takes_it_back`
- [x] REQ-39: `tests/test_commit_taken_back.py::test_a_late_first_write_is_recognised`
