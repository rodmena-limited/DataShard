# #109: [0.12.0] GC deletes a file that a transaction is about to commit

- Ticket: issuedb #109
- Status: in-progress

## EARS SPEC

- [REQ-01] When garbage collection finds files to delete, the collector shall first write the paths to `metadata/gc-intents/<uuid>.json`, at most 1,000 per intent.
  - Why: a file appended by `append_files` after the marker read was deleted after its commit.
- [REQ-02] When an intent is written, the collector shall read the markers and the metadata again before it deletes.
- [REQ-03] If a marker or a manifest names a candidate after the intent is written, then the collector shall keep that file.
- [REQ-04] When a transaction commits caller-supplied files or files older than 1 hour, the transaction shall list the intents before the commit point.
- [REQ-05] If an intent names a file of the transaction, then the transaction shall wait up to 30 seconds and then raise `GarbageCollectionConflict`.
- [REQ-06] If a file of the transaction is missing before the commit point, then the transaction shall raise `FileNotFoundError` without committing.
- [REQ-07] When a transaction commits files older than 1 hour, the transaction shall write their markers again.
  - Why: markers older than 24 hours count as abandoned, so a 25-hour transaction lost its files and still reported success.
- [REQ-08] When every path of an old intent is gone or reachable, the collector shall delete that intent.
- [REQ-09] If an intent names an existing unreachable file, then the collector shall finish that deletion and keep the intent until the outcome is known.
  - Why: removing an intent by age would hide a delete that is still in progress.
- [REQ-10] When no transaction uses an orphan, the collector shall delete the orphan.

## SYNTHESIS

### Technical Problems

1. Two parties act on one file without a common lock (REQ-02 to REQ-06).
2. A crashed collector leaves its announcement behind (REQ-08, REQ-09).

### Solution Domains

1. Flag-and-check mutual exclusion (Dekker): each side writes its own flag and then reads the other's.
2. Write-ahead intent: the announced set is finished by the next collector.

### Alternatives

- [CHOSEN: intents and markers] works on local files and S3 without a lock (REQ-04).
- [REJECTED: hold the table lock during GC] blocks writers for the whole sweep, and the S3 lease can end during a stall.
- [REJECTED: expire intents by age] a stalled collector would delete after its intent is gone (REQ-09).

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
