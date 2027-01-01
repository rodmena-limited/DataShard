# #124: [0.13.0] Storage that has vanished reads as an empty table

- Ticket: issuedb #124
- Status: open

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

- [ ] REQ-01: not verified yet
- [ ] REQ-02: not verified yet
- [ ] REQ-03: not verified yet
- [ ] REQ-04: not verified yet
- [ ] REQ-05: not verified yet
- [ ] REQ-06: not verified yet
- [ ] REQ-07: not verified yet
