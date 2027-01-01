# #123: [0.13.0] Automatic manifest compaction rewrites everything

- Ticket: issuedb #123
- Status: open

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

- [ ] REQ-01: not verified yet
- [ ] REQ-02: not verified yet
- [ ] REQ-03: not verified yet
- [ ] REQ-04: not verified yet
- [ ] REQ-05: not verified yet
- [ ] REQ-06: not verified yet
