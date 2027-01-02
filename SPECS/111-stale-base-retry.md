# #111: [0.12.0] A long transaction fails when its base snapshot expires

- Ticket: issuedb #111
- Status: closed 2027-01-02

## EARS SPEC

- [REQ-01] If a base manifest is missing and the current metadata does not name it, then the transaction shall retry on a fresh base.
- [REQ-02] If a base manifest is missing and the current metadata names it, then the transaction shall raise the error.
- [REQ-03] If a base manifest is damaged, then the transaction shall raise the error.

## SYNTHESIS

Solution domain: optimistic concurrency; concept: a removed base is a conflict, and a removed live file is corruption. The current metadata tells them apart.

## VERIFICATION

- [x] REQ-01: `tests/test_commit_outcome.py::test_a_transaction_whose_base_expired_is_built_again`; `probe_v0120_gc_keeps_files_of_readers.py` a-transaction-whose-base-expired: rows [0, 1, 2, 9] (0.11.3: RuntimeError, rows lost)
- [x] REQ-02: `tests/test_commit_outcome.py::test_a_missing_manifest_list_of_the_current_snapshot_is_an_error`
- [x] REQ-03: `tests/test_commit_outcome.py::test_a_damaged_manifest_list_is_an_error`
