# #102: [0.11.3] GC deletes live files whose path was not spelled canonically

- Ticket: issuedb #102
- Status: closed 2027-01-01

## EARS SPEC

- [REQ-01] When a caller queues a file on local storage, the transaction shall store the normalised table-relative path.
  - Why: `data//x.parquet` was committed as written, GC listed it as `data/x.parquet`, and deleted the live file.
- [REQ-02] If a queued path leaves the table directory, then the transaction shall raise `ValueError` before any file is queued.
- [REQ-03] When a committed manifest names a non-canonical local path, `Table.garbage_collect` shall keep the file it resolves to.
  - Why: tables written by 0.11.2 can already hold such paths.
- [REQ-04] When a caller queues a file on S3, the transaction shall store the key unchanged.
  - Why: S3 keys are literal; normalising `data//x.parquet` would name another object.
- [REQ-05] When an orphan file is older than the grace period, `Table.garbage_collect` shall delete the file.

## SYNTHESIS

Solution domain: canonical identifiers at the trust boundary; concept: a `StorageBackend.path_resolver` hook, literal on S3. On local storage it normalises the spelling and resolves symbolic links. The append queue, `delete_files` and GC use it.

## VERIFICATION

- [x] REQ-01: `test_gc_keeps_a_file_however_its_path_was_spelled` (6 spellings) and the two symbolic link cases passed; 6 of these 8 fail on 0.11.2
- [x] REQ-02: `test_a_path_outside_the_table_is_refused_before_anything_is_queued` passed
- [x] REQ-03: `test_gc_keeps_a_file_committed_by_0_11_2_under_another_spelling` passed; the manifest entry was checked to hold `//`
- [x] REQ-04: `test_s3_keys_of_appended_files_stay_literal` and `probe_v0113_gc_keeps_files_however_named.py` against moto: `data//x.parquet` kept, unreferenced `data/x.parquet` deleted
- [x] REQ-05: `test_gc_still_deletes_an_old_orphan_and_keeps_a_young_one` passed; the probe deletes an orphan in each of its 7 cases
