# #110: [0.12.0] GC deletes files that running readers still use

- Ticket: issuedb #110
- Status: closed 2027-01-02

## EARS SPEC

- [REQ-01] Garbage collection shall keep every file that was reachable at the start of the run minus the grace period.
  - Why: the grace counted from the time a file was written, so a scan failed when its snapshot expired during the scan.
- [REQ-02] Garbage collection shall keep the metadata version that was current at that moment.
- [REQ-03] If a version was committed within the grace period, then garbage collection shall keep files of every manifest list newer than the version of REQ-02.
  - Why: a commit can wait between its manifest list and its version, so the list can be older than the cutoff.
- [REQ-04] If a file of an older version is missing, then garbage collection shall continue without it.
- [REQ-05] If a manifest of the current version cannot be read, then garbage collection shall raise `GarbageCollectionAborted`.
- [REQ-06] When the grace period has passed since an expiry, garbage collection shall delete the files that the expiry released.
- [REQ-07] When the grace period is 0, garbage collection shall keep only files of the current version.
- [REQ-08] Garbage collection shall delete old metadata versions from the lowest number upwards and stop at the first failure.
- [REQ-09] If another collection deletes the version of REQ-02 before it is read, then garbage collection shall choose the version again, at most 5 times.
  - Why: two overlapping collections deleted the files of a running scan.
- [REQ-10] Garbage collection shall keep at least 1 previous metadata version.
- [REQ-11] If no version was committed within the grace period, then garbage collection shall delete the files of a killed transaction whose markers have expired.
  - Why: REQ-03 without its condition kept these files until the next commit.

## SYNTHESIS

### Technical Problems

1. The age of a file says nothing about when it became unreachable (REQ-01, REQ-03).
2. That moment has to be found without new state in the table (REQ-02).

### Solution Domains

1. Epoch-based reclamation: free an object one epoch after the last reader could have seen it.
2. The write time of each metadata version dates the epochs.

### Alternatives

- [CHOSEN: metadata version current at the cutoff] needs no reader registration and no new files (REQ-01).
- [REJECTED: reader leases] every scan would need a write, and read-only users cannot write.
- [REJECTED: record an expiry time per file] 0.11 writers would not record it.

## VERIFICATION

- [x] REQ-01: `tests/test_gc_grace.py::test_a_scan_that_started_before_the_expiry_finishes`; `tests/test_gc_grace.py::test_a_time_travel_reader_keeps_its_manifests`; `probe_v0120_gc_keeps_files_of_readers.py` (0.11.3: the scan fails with FileNotFoundError)
- [x] REQ-02: `tests/test_gc_grace.py::test_the_version_that_was_current_at_the_cutoff_is_kept`
- [x] REQ-03: `tests/test_gc_grace.py::test_an_old_file_that_was_in_the_table_for_a_moment_is_kept`; `tests/test_gc_grace.py::test_a_snapshot_whose_commit_waited_is_kept`
- [x] REQ-04: `tests/test_gc_grace.py::test_a_missing_or_damaged_file_of_an_old_version_does_not_stop_the_collection`; `tests/test_gc_grace.py::test_a_damaged_old_version_document_does_not_stop_the_collection`
- [x] REQ-05: `tests/test_gc_grace.py::test_a_missing_manifest_of_the_current_version_stops_the_collection`
- [x] REQ-06: `tests/test_gc_grace.py::test_the_files_are_deleted_after_the_grace_period`; `tests/test_gc_grace.py::test_a_shorter_grace_period_deletes_earlier`; probe the-space-is-freed-after-the-grace: 3 files collected; on OVH Object Storage (CI run 13530): a collection deleted nothing that was younger than the grace period, and 1,106 data files with a clock two hours later
- [x] REQ-07: `tests/test_gc_grace.py::test_grace_zero_keeps_only_the_current_version`
- [x] REQ-08: `tests/test_gc_grace.py::test_old_versions_go_from_the_lowest_upwards_and_stop_at_a_failure`
- [x] REQ-09: `tests/test_gc_grace.py::test_a_collection_chooses_again_when_another_one_deleted_its_version`; `tests/test_gc_grace.py::test_a_collection_gives_up_when_its_version_is_deleted_every_time`
- [x] REQ-10: `tests/test_gc_grace.py::test_at_least_one_previous_version_is_kept`
- [x] REQ-11: `tests/test_gc_grace.py::test_the_files_of_a_killed_transaction_are_deleted`
