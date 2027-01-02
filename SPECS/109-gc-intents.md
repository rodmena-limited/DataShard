# #109: [0.12.0] GC deletes a file that a transaction is about to commit

- Ticket: issuedb #109
- Status: closed 2027-01-02

## EARS SPEC

- [REQ-01] When garbage collection finds data files or manifests to delete, the collector shall first write the paths to `metadata/gc-intents/<uuid>.json`, at most 1,000 per intent.
  - Why: a file appended by `append_files` after the marker read was deleted after its commit. A writer that was suspended for a day lost its manifests in the same way.
- [REQ-02] When an intent is written, the collector shall read the markers and the metadata again before it deletes.
- [REQ-03] If a marker or a manifest names a candidate after the intent is written, then the collector shall keep that file.
- [REQ-04] When a transaction commits caller-supplied files or files older than 1 hour, the transaction shall list the intents before the commit point.
- [REQ-05] If an intent names a file of the transaction, then the transaction shall wait up to 30 seconds and then raise `GarbageCollectionConflict`.
- [REQ-06] If a file of the transaction is missing before the commit point, then the transaction shall raise `FileNotFoundError` without committing.
- [REQ-07] When a transaction commits files older than 1 hour, the transaction shall write their markers again.
  - Why: markers older than 24 hours count as abandoned, so a 25-hour transaction lost its files and still reported success.
- [REQ-08] When an intent is older than 1 hour, the collector shall delete that intent.
  - Why: the intent of a killed collector blocked its file names until a collection found each file gone.
- [REQ-09] If 10 minutes have passed since an intent was written, then the collector shall not send another delete request for that intent.
  - Why: a collector that was suspended deleted files that writers had committed meanwhile.
- [REQ-10] When no transaction uses an orphan, the collector shall delete the orphan.
- [REQ-11] If an intent is older than 1 hour, then the transaction shall ignore that intent.
- [REQ-12] If the answer to a delete request is unknown, then the collector shall keep the intent.
- [REQ-13] If a delete request was sent more than once, then the collector shall keep the intent.
  - Why: the first request can arrive after a job has used the name of the file again.
- [REQ-14] The transaction shall measure the age of a marker on the wall clock, the monotonic clock and the storage clock, and use the largest result.
  - Why: both host clocks stand still while a hypervisor pauses the virtual machine.
- [REQ-15] If the storage has no space for an intent, then the collector shall write an intent for a tenth of the paths.
- [REQ-16] If the table directory was removed and created again during the run, then the collector shall keep the files of the new table.
- [REQ-17] When the collector has removed a file on local storage, the collector shall compare the time of the directory with its own clock.
- [REQ-18] If an announced file is already gone, then the collector shall not read the time of its directory.
  - Why: both clocks of a paused virtual machine stand still, and the rest of a batch of 1,000 files was deleted after the pause.
- [REQ-19] While clients of 0.11.3 and 0.12.0 append to one table, the collector of 0.12.0 shall keep the files of each confirmed append.
  - Why: consumers upgrade one process at a time, collectors first.

## SYNTHESIS

### Technical Problems

1. Two parties act on one file without a common lock (REQ-02 to REQ-06).
2. A crashed collector leaves its announcement behind (REQ-08, REQ-09).

### Solution Domains

1. Flag-and-check mutual exclusion (Dekker): each side writes its own flag and then reads the other's.
2. Lease: an intent gives the right to delete for 10 minutes and counts as an announcement for 1 hour. The difference leaves time for a request that was sent at the end.

### Alternatives

- [CHOSEN: intents and markers] works on local files and S3 without a lock (REQ-04).
- [REJECTED: hold the table lock during GC] blocks writers for the whole sweep, and the S3 lease can end during a stall.
- [REJECTED: the next collector finishes the deletes of an old intent] the name can be in use again, and two collectors act on one intent (REQ-08).
- [REJECTED: expire intents by age alone] a stalled collector would delete after its intent is gone (REQ-09).

## VERIFICATION

- [x] REQ-01: `tests/test_gc_intents.py::test_the_intent_exists_before_the_first_delete`; `tests/test_gc_intents.py::test_an_intent_holds_at_most_1000_paths`; `tests/test_gc_intents.py::test_manifests_are_announced_before_they_are_deleted`; `tests/test_suspended_writer.py::test_a_writer_resumes_while_a_collector_deletes_its_manifests`
- [x] REQ-02: `tests/test_gc_interleavings.py::test_leaving_out_a_step_loses_a_file`: without the second look a file is lost
- [x] REQ-03: `tests/test_gc_interleavings.py::test_no_file_is_lost_in_any_interleaving`; `tests/test_gc_interleavings.py::test_no_file_is_lost_with_two_collections`; the CI job `interleavings` on e23e721: 2,832 orders with up to three planned changes of turn, and 3,000 random orders with two collections, lost no file
- [x] REQ-04: `tests/test_gc_intents.py::test_a_short_transaction_reads_no_intents`; `tests/test_gc_intents.py::test_an_intent_does_not_block_rows_written_by_the_transaction`; control `_without_reading_intents` loses a file
- [x] REQ-05: `tests/test_gc_intents.py::test_a_writer_fails_before_the_commit_when_its_file_is_announced`; `tests/test_gc_intents.py::test_a_writer_continues_when_the_intent_is_removed`; `probe_v0120_gc_announces_deletes.py` with the collector stopped inside `os.unlink` (0.11.3: append True, table unreadable)
- [x] REQ-06: `tests/test_gc_intents.py::test_a_missing_file_is_refused_before_the_commit`; `tests/test_gc_intents.py::test_a_transaction_open_for_25_hours_fails_if_its_file_was_collected`
- [x] REQ-07: `tests/test_gc_intents.py::test_a_transaction_open_for_25_hours_commits_if_its_file_is_there`; control `_with_the_old_marker_kept` loses a file
- [x] REQ-08: `tests/test_gc_intents.py::test_the_next_collection_finishes_a_killed_one`; `tests/test_gc_intents.py::test_the_intent_of_a_running_collection_stays`; `tests/test_gc_intents.py::test_a_young_file_with_an_announced_name_is_kept`
- [x] REQ-09: `tests/test_gc_intents.py::test_a_collection_that_was_suspended_after_its_last_look_deletes_nothing`; `tests/test_gc_intents.py::test_a_collection_that_is_suspended_between_two_deletes_stops`; on S3 `tests/test_s3_faults.py::test_no_delete_is_sent_after_the_deletion_window`
- [x] REQ-10: `tests/test_gc_intents.py::test_an_orphan_is_deleted_and_the_intent_is_removed`; `probe_v0120_gc_announces_deletes.py` an-orphan-is-still-deleted; on OVH Object Storage (CI run 13530, the `src/` of the release) `probe_v0120_collection_and_lock_on_s3.py`: 1,106 unneeded data files deleted in two batches, no intent left, and an open transaction committed afterwards
- [x] REQ-11: `tests/test_gc_intents.py::test_a_killed_collection_blocks_its_files_for_an_hour`; `tests/test_gc_intents.py::test_an_unreadable_intent_blocks_existing_files_until_it_expires`
- [x] REQ-12: `tests/test_gc_intents.py::test_an_intent_stays_when_the_answer_to_a_delete_is_unknown`; on S3 `tests/test_s3_faults.py::test_an_intent_stays_when_s3_does_not_answer_the_deletes`
- [x] REQ-13: `tests/test_s3_faults.py::test_an_intent_stays_when_a_delete_had_to_be_repeated` with an answer, with HTTP 503 and with a lost answer; `tests/test_gc_intents.py::test_an_intent_stays_when_a_delete_was_sent_twice`
- [x] REQ-14: `tests/test_suspended_writer.py::test_a_writer_whose_host_was_paused` after 20 hours (files kept) and 25 hours (files collected); on S3 `tests/test_s3_faults.py::test_a_commit_after_the_host_was_paused`
- [x] REQ-15: `tests/test_gc_intents.py::test_a_full_disk_has_room_for_a_shorter_announcement`; `tests/test_gc_intents.py::test_a_collection_that_cannot_announce_deletes_no_data_file`
- [x] REQ-16: `tests/test_gc_intents.py::test_a_collection_keeps_the_files_of_a_table_that_was_created_again`
- [x] REQ-17: `tests/test_gc_intents.py::test_a_collection_that_is_suspended_between_two_deletes_stops` with the time shown by the file server only
- [x] REQ-18: `tests/test_gc_intents.py::test_a_file_that_is_gone_already_does_not_move_the_clock`
- [x] REQ-19: `probe_v0120_old_and_new_clients_on_one_table.py` with 0.11.3 from PyPI: 200 of 200 confirmed appends on local storage while 364 files and manifests were deleted, and 200 of 200 on moto while 309 were deleted; both versions read the same rows
