# #123: [0.13.0] Automatic manifest compaction rewrites everything

- Ticket: issuedb #123
- Status: closed 2027-01-02

## EARS SPEC

- [REQ-01] When automatic compaction runs, the transaction shall merge only manifests below 8 MiB.
  - Why: at 100,000 files each 64th append took 7.8 s.
- [REQ-02] When the transaction decides on automatic compaction, it shall not count manifests of 8 MiB or more.
- [REQ-03] When `compact_manifests()` is called, the transaction shall rewrite all manifests.
- [REQ-04] When compaction leaves a manifest untouched, the snapshot shall keep naming that manifest.
- [REQ-05] When automatic compaction runs, the transaction shall merge only neighbouring manifests, so that a scan keeps the order of the rows.
  - Why: an unpartitioned scan returns rows in the order of the appends.
- [REQ-06] When merging would shorten the manifest list by the threshold minus one, the transaction shall start automatic compaction.

## SYNTHESIS

Solution domain: log-structured merge; concept: size-tiered merging as in Iceberg's `commit.manifest.target-size-bytes` of 8 MiB.

## VERIFICATION

- [x] REQ-01: `tests/test_manifest_compaction_size.py::test_a_large_manifest_stays_when_small_ones_are_merged`; `probe_v0130_manifest_compaction_cost.py` with 40,000 files
- [x] REQ-02: `tests/test_manifest_compaction_size.py::test_large_manifests_do_not_count_towards_the_threshold`
- [x] REQ-03: `tests/test_manifest_compaction_size.py::test_an_explicit_compaction_rewrites_all_manifests`
- [x] REQ-04: `tests/test_manifest_compaction_size.py::test_a_large_manifest_stays_when_small_ones_are_merged`; `tests/test_manifest_compaction_size.py::test_files_in_a_large_manifest_can_be_deleted`
- [x] REQ-05: `tests/test_manifest_compaction_size.py::test_automatic_compaction_keeps_the_order_of_the_rows`
- [x] REQ-06: `tests/test_manifest_compaction_size.py::test_automatic_compaction_keeps_the_order_of_the_rows`; `tests/test_manifest_compaction_size.py::test_a_large_manifest_stays_when_small_ones_are_merged`
