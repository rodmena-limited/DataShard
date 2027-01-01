# #122: [0.13.0] Long strings are copied whole into manifests

- Ticket: issuedb #122
- Status: open

## EARS SPEC

- [REQ-01] When a manifest is written, datashard shall store at most 16 characters of a `string` lower or upper bound.
  - Why: Iceberg's default metrics mode is `truncate(16)`; 52 kB of data made 16 MB of metadata.
- [REQ-02] When a `binary` bound is longer than 16 bytes, datashard shall store at most 16 bytes of the bound.
- [REQ-03] When an upper bound is cut, datashard shall raise its last character, so that the bound is not below any value of the column.
- [REQ-04] If no character of a cut upper bound can be raised, then datashard shall store no upper bound.
- [REQ-05] Datashard shall store `uuid` and `fixed` bounds uncut.
- [REQ-06] When a filter runs on a string column, a scan shall return the same rows with and without pruning.
- [REQ-07] When DuckDB or pyiceberg filters a `string` column, the stored bounds shall not exclude a file with a matching row.

## SYNTHESIS

Solution domain: column statistics; concept: Iceberg truncated metrics with an incremented upper bound.

## VERIFICATION

- [ ] REQ-01: not verified yet
- [ ] REQ-02: not verified yet
- [ ] REQ-03: not verified yet
- [ ] REQ-04: not verified yet
- [ ] REQ-05: not verified yet
- [ ] REQ-06: not verified yet
- [ ] REQ-07: not verified yet
