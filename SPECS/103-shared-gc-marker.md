# #103: [0.11.3] Two transactions share one GC marker when file names match

- Ticket: issuedb #103
- Status: closed 2027-01-01

## EARS SPEC

- [REQ-01] When a caller queues a file it supplied, the transaction shall write a marker whose name contains a new UUID.
  - Why: `day=1/part-0.parquet` and `day=2/part-0.parquet` shared one marker, and default GC deleted the first file.
- [REQ-02] When a transaction ends, the transaction shall delete only the markers it wrote.
- [REQ-03] When datashard generates the file name, the transaction shall name the marker `<file name>.inflight`.
  - Why: a 0.11.2 GC that cannot read a marker derives the path from that name.
- [REQ-04] While a transaction is open, `Table.garbage_collect` shall keep every file the transaction queued.

## SYNTHESIS

Solution domain: lease and reservation records; concept: one record per holder, never one per resource name.

## VERIFICATION

- [x] REQ-01: `test_two_open_transactions_with_one_file_name_both_keep_their_file` passed: 2 markers for 2 transactions
- [x] REQ-02: `test_a_finished_transaction_leaves_the_marker_of_another_in_place` passed
- [x] REQ-03: `test_a_generated_file_keeps_the_marker_name_an_older_collector_expects` passed
- [x] REQ-04: `probe_v0113_gc_markers_are_per_transaction.py`: both commits succeed and 3 rows are readable (0.11.2: `FileNotFoundError` after two successful commits)
