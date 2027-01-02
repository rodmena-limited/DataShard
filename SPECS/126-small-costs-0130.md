# #126: [0.13.0] Pruning in `scan_batches`, parallel scans, marker fsync and rewrite memory

- Ticket: issuedb #126
- Status: closed 2027-01-02

## EARS SPEC

- [REQ-01] When `scan_batches` gets a filter on a partition column, `scan_batches` shall skip the partitions that cannot match.
- [REQ-02] When a scan gets `parallel=True`, the scan shall use as many workers as the process has CPUs.
  - Why: `True` is the integer 1, so the scan used one worker.
- [REQ-03] When a transaction writes a protection marker on local storage, the transaction shall write the marker without fsync.
  - Why: a marker matters only while its process lives; a one-row append made 16 fsync calls.
- [REQ-04] If a marker is cut off by a power failure, then garbage collection shall still run.
- [REQ-05] When `rewrite_data_files` merges files, the decoded size of the merged files shall stay at or below 1 GiB.
  - Why: a rewrite used 14 times the compressed size in memory.
- [REQ-06] If the table lock file cannot be opened for writing, then the lock provider shall raise `PermissionError` with its path.
  - Why: the caller waited 30 s and got a timeout that blamed another writer.
- [REQ-07] If a partition value makes a directory name longer than 200 bytes, then datashard shall shorten the name with a hash.
  - Why: the append failed with `File name too long`.
- [REQ-08] If a file fits with no other file below 1 GiB, then `rewrite_data_files` shall leave that file unchanged.
- [REQ-09] When `table.sql` returns a query result, `table.sql` shall fetch the result from DuckDB without a second copy of the rows.
  - Why: DuckDB warns that an Arrow result of `execute` copies the rows again.
- [REQ-10] If a statement has no result, then `table.sql` shall return an empty table.

## SYNTHESIS

Solution domain: cost of hot paths; concept: remove work that protects nothing, and bound memory by the decoded size.

## VERIFICATION

- [x] REQ-01: `tests/test_small_costs.py::test_scan_batches_opens_only_the_partitions_that_can_match`
- [x] REQ-02: `tests/test_small_costs.py::test_a_parallel_scan_uses_the_cpus_of_the_process`
- [x] REQ-03: `tests/test_small_costs.py::test_markers_are_not_synced_and_all_other_files_are`
- [x] REQ-04: `tests/test_small_costs.py::test_a_marker_that_was_cut_off_does_not_stop_a_collection`
- [x] REQ-05: `tests/test_small_costs.py::test_a_rewrite_limits_the_decoded_size_of_a_group`
- [x] REQ-06: `tests/test_small_costs.py::test_a_lock_file_that_cannot_be_opened_fails_at_once`
- [x] REQ-07: `tests/test_small_costs.py::test_short_partition_values_keep_their_names`; `tests/test_small_costs.py::test_long_partition_values_get_short_distinct_names`; `tests/test_small_costs.py::test_a_table_with_a_long_partition_value`
- [x] REQ-08: `tests/test_small_costs.py::test_files_that_fit_with_no_other_one_are_left_alone`
- [x] REQ-09: `tests/test_duckdb_bridge.py::test_sql_result_keeps_order_and_repeated_columns_without_a_second_copy`
- [x] REQ-10: `tests/test_duckdb_bridge.py::test_a_statement_without_a_result_gives_an_empty_table`
