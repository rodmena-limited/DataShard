# #105: [0.11.3] Failed local writes leak descriptors, and the metadata warning names a method that does not exist

- Ticket: issuedb #105
- Status: closed 2027-01-01

## EARS SPEC

- [REQ-01] If a local write fails, then the local backend shall close the temporary file descriptor.
- [REQ-02] If a local write fails, then the local backend shall delete the temporary file.
- [REQ-03] When the metadata size warning is logged, the warning shall name only methods that exist.
  - Why: the warning, `README.md` and `docs/operating.rst` name `tx.append_records`, which `Transaction` does not have.
- [REQ-04] The documentation shall state the metadata cost of frequent small commits and the retention setting that limits it.
- [REQ-05] The documentation shall state that garbage collection can remove files a running reader still needs.
  - Why: the fix is planned for 0.12.0; until then the promise in the docs is wrong.

## SYNTHESIS

Solution domain: resource ownership and accurate operator guidance; concept: release in `finally`, and documentation examples that run as tests.

## VERIFICATION

- [x] REQ-01: `probe_v0113_failed_writes_release_descriptors.py`: 50 writes failed with a kernel file size limit, 0 descriptors leaked (0.11.2: 50)
- [x] REQ-02: same probe: no temporary file left; `test_a_failed_write_closes_its_descriptor_and_removes_its_file` passed for an I/O error and for Ctrl-C
- [x] REQ-03: same probe reads the logged warning and finds the 4 methods it names; `test_every_transaction_method_the_documentation_names_exists` passed for README, docs and source
- [x] REQ-04: `docs/operating.rst`, section "What a commit costs"; the property was exercised: 10 commits with a limit of 5 left 5 snapshots
- [x] REQ-05: `docs/operating.rst`, warning under "Keeping a long-running table small", and `README.md`
