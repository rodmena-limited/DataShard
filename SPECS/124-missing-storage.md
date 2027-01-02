# #124: [0.13.0] Storage that has vanished reads as an empty table

- Ticket: issuedb #124
- Status: closed 2027-01-02

## EARS SPEC

- [REQ-01] If the root directory of an open table is missing, then a read shall raise `FileNotFoundError`.
  - Why: an unmounted volume returned 0 rows without an error.
- [REQ-02] If the metadata of an open table is missing, then a read shall raise an error.
- [REQ-03] When a table is opened with a relative path, datashard shall resolve the path once at that moment.
  - Why: a later `os.chdir` pointed the open table at another directory.
- [REQ-04] When a path holds no table, `load_table` shall raise `ValueError` as before.
- [REQ-05] When `create_table` runs on a missing path, datashard shall create the table.
- [REQ-06] When a path passes through a symbolic link and then `..`, datashard shall open the directory that the operating system opens.
  - Why: `os.path.abspath` removes `link/..` as text, and `create_table` made an empty table in another directory.
- [REQ-07] If the working directory no longer exists, then datashard shall still open a table under an absolute path.

## SYNTHESIS

Solution domain: fail-fast storage access; concept: an opened table exists, so its absence is an error and never an empty result.

## VERIFICATION

- [x] REQ-01: `tests/test_missing_storage.py::test_a_read_fails_while_the_volume_is_not_mounted` without the mount point; `tests/test_missing_storage.py::test_an_open_table_works_again_when_the_volume_is_back`
- [x] REQ-02: `tests/test_missing_storage.py::test_a_read_fails_while_the_volume_is_not_mounted` with an empty mount point
- [x] REQ-03: `tests/test_missing_storage.py::test_a_change_of_the_working_directory_does_not_move_an_open_table`
- [x] REQ-04: `tests/test_missing_storage.py::test_a_path_without_a_table_is_reported_as_before`
- [x] REQ-05: `tests/test_missing_storage.py::test_a_path_without_a_table_is_reported_as_before`
- [x] REQ-06: `tests/test_missing_storage.py::test_a_path_through_a_symbolic_link_and_a_parent_is_the_one_of_the_kernel`
- [x] REQ-07: `tests/test_missing_storage.py::test_an_absolute_path_works_when_the_working_directory_is_gone`
