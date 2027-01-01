# #104: [0.11.3] GC and create_table continue after a failed listing or marker read

- Ticket: issuedb #104
- Status: closed 2027-01-01

## EARS SPEC

- [REQ-01] If the marker listing fails, then `Table.garbage_collect` shall raise `GarbageCollectionAborted` without deleting a file.
- [REQ-02] If a marker read fails with an I/O error, then `Table.garbage_collect` shall raise `GarbageCollectionAborted` without deleting a file.
- [REQ-03] If a marker disappears between listing and read, then `Table.garbage_collect` shall continue without that marker.
  - Why: a transaction removes its markers after its commit, and GC reads the metadata afterwards.
- [REQ-04] If a marker has no usable payload, then `Table.garbage_collect` shall keep every file with the name the marker carries.
- [REQ-05] When a marker is older than the abandonment timeout, `Table.garbage_collect` shall delete the marker without reading it.
- [REQ-06] When a marker listing contains a `.tmp.` file, `Table.garbage_collect` shall ignore that file.
  - Why: REQ-05 and REQ-06 stop one killed process from blocking GC forever.
- [REQ-07] If a local directory cannot be read, then the local backend shall raise the error of the operating system.
  - Why: `os.path.exists` returns False on an I/O error, so a failed listing looked like an empty directory.
- [REQ-08] When a local directory does not exist, the local backend shall return an empty listing.
- [REQ-09] If the metadata listing fails, then `create_table` shall raise the error without writing metadata.

## SYNTHESIS

Solution domain: fail-closed safety interlocks; concept: unknown is not empty. Errors propagate from the storage listing to the decision that depends on it.

## VERIFICATION

- [x] REQ-01: `test_gc_aborts_when_the_markers_cannot_be_listed` passed; on S3 `probe_v0113_gc_fails_closed.py` answered 18 listings with HTTP 500: GC aborted and the open transaction committed (0.11.2: its file was deleted)
- [x] REQ-02: `test_gc_aborts_when_a_marker_cannot_be_read` passed; same probe with HTTP 500 on the marker reads
- [x] REQ-03: `test_gc_continues_when_a_marker_disappears` passed
- [x] REQ-04: `test_a_marker_without_a_usable_payload_protects_its_file_name` passed for 5 payloads; an orphan in the same run was deleted
- [x] REQ-05: `test_a_marker_left_by_a_killed_process_does_not_stop_gc` passed
- [x] REQ-06: `test_a_young_temporary_marker_protects_nothing_and_stays` passed
- [x] REQ-07: `test_gc_aborts_when_the_markers_cannot_be_listed[stat]` and `[scandir]` passed with EIO
- [x] REQ-08: `test_a_missing_directory_lists_as_empty` passed
- [x] REQ-09: `test_create_table_does_not_replace_a_table_it_cannot_list` passed for `stat` and `scandir`; the table stayed readable
