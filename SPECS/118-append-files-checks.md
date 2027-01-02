# #118: [0.13.0] `append_files` accepts duplicates, wrong row counts and missing partition values

- Ticket: issuedb #118
- Status: closed 2027-01-02

## EARS SPEC

- [REQ-01] If `append_files` gets a path that the transaction already holds, then the transaction shall raise `ValueError`.
  - Why: the rows were counted and returned twice.
- [REQ-02] If a commit appends a path that the current snapshot already names, then the transaction shall raise `ValueError` without committing.
- [REQ-03] When a table with a schema gets a parquet file through `append_files`, the transaction shall take the row count and size from the file.
  - Why: `row_count()` reported 1000 for a file of 2 rows, and DuckDB and pyiceberg disagreed with datashard.
- [REQ-04] If the caller's row count differs from the parquet footer, then the transaction shall log a warning.
- [REQ-05] If a file for a partitioned table lacks a partition value, then the transaction shall raise `ValueError`.
  - Why: the file went into the null partition, and a filter on that column skipped its rows.
- [REQ-06] When a file for a partitioned table has a null partition value under the field name, the transaction shall accept the file.
  - Why: a null partition is valid in Iceberg.
- [REQ-07] When one transaction deletes a path and appends the same path, the transaction shall commit the file once.
  - Why: a caller can replace the statistics of a file that way.
- [REQ-08] When commits of `append_files` look for paths that the table already names, the transactions of one open `Table` shall read each manifest once.
  - Why: the review found that each commit read all manifests again; a manifest never changes.
- [REQ-09] When a file has a value for each partition field, the transaction shall accept the file under a spec that datashard does not create.
  - Why: 0.11.3 accepted files for a table of another writer that is partitioned by a decimal or a double.

## SYNTHESIS

Solution domain: validation at the trust boundary; concept: facts that the parquet footer states are read from it, and identity is the canonical path.

## VERIFICATION

- [x] REQ-01: `tests/test_append_files_checks.py::test_a_path_given_twice_is_refused`: three spellings of the path, in one call and in two
- [x] REQ-02: `tests/test_append_files_checks.py::test_a_file_that_is_in_the_table_is_refused`; `tests/test_append_files_checks.py::test_a_file_that_another_writer_adds_first_is_refused`
- [x] REQ-03: `tests/test_append_files_checks.py::test_the_row_count_and_the_size_come_from_the_file`; `probe_v0130_append_files_checks.py` the-row-count-is-the-one-in-the-file
- [x] REQ-04: `tests/test_append_files_checks.py::test_the_row_count_and_the_size_come_from_the_file`; `tests/test_append_files_checks.py::test_a_correct_row_count_is_taken_without_a_warning`
- [x] REQ-05: `tests/test_append_files_checks.py::test_a_missing_partition_value_is_refused`
- [x] REQ-06: `tests/test_append_files_checks.py::test_a_null_partition_value_is_accepted`
- [x] REQ-07: `tests/test_append_files_checks.py::test_a_file_can_be_deleted_and_appended_in_one_transaction`
- [x] REQ-08: `tests/test_append_files_checks.py::test_a_manifest_is_read_once_for_all_checks`; `tests/test_append_files_checks.py::test_only_manifests_of_the_newest_snapshot_are_remembered`; `tests/test_append_files_checks.py::test_an_equal_hash_is_not_taken_for_an_equal_path`
- [x] REQ-09: `tests/test_append_files_checks.py::test_files_of_a_spec_that_datashard_does_not_create_are_accepted`
