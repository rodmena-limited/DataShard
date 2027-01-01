# #126: [0.13.0] Pruning in `scan_batches`, parallel scans, marker fsync and rewrite memory

- Ticket: issuedb #126
- Status: open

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

- [ ] REQ-01: not verified yet
- [ ] REQ-02: not verified yet
- [ ] REQ-03: not verified yet
- [ ] REQ-04: not verified yet
- [ ] REQ-05: not verified yet
- [ ] REQ-06: not verified yet
- [ ] REQ-07: not verified yet
- [ ] REQ-08: not verified yet
- [ ] REQ-09: not verified yet
- [ ] REQ-10: not verified yet
