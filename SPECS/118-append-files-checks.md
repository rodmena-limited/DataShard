# #118: [0.13.0] `append_files` accepts duplicates, wrong row counts and missing partition values

- Ticket: issuedb #118
- Status: in-progress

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

## SYNTHESIS

Solution domain: validation at the trust boundary; concept: facts that the parquet footer states are read from it, and identity is the canonical path.

## VERIFICATION

- [ ] REQ-01: not verified yet
- [ ] REQ-02: not verified yet
- [ ] REQ-03: not verified yet
- [ ] REQ-04: not verified yet
- [ ] REQ-05: not verified yet
- [ ] REQ-06: not verified yet
- [ ] REQ-07: not verified yet
