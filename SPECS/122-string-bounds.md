# #122: [0.13.0] Long strings are copied whole into manifests

- Ticket: issuedb #122
- Status: closed 2027-01-02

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

- [x] REQ-01: `tests/test_string_bounds.py::test_bounds_of_a_string`; `tests/test_string_bounds.py::test_long_values_do_not_make_long_manifests`; `probe_v0130_string_bounds.py`
- [x] REQ-02: `tests/test_string_bounds.py::test_bounds_of_a_binary`
- [x] REQ-03: `tests/test_string_bounds.py::test_bounds_of_a_string`; `tests/test_string_bounds.py::test_bounds_of_a_binary`
- [x] REQ-04: `tests/test_string_bounds.py::test_a_bound_that_cannot_be_shortened_is_left_out`
- [x] REQ-05: `tests/test_string_bounds.py::test_other_bounds_are_stored_whole`
- [x] REQ-06: `tests/test_string_bounds.py::test_filters_return_the_rows_that_python_finds`; `probe_v0130_string_bounds.py` filters return the same rows with and without pruning
- [x] REQ-07: `probe_v0130_cut_bounds_foreign_readers.py`: 78 filters on 13 files, 0 wrong answers in DuckDB and in pyiceberg; the control with bounds that are only cut gives 17 wrong answers in each (CI run 13535)
