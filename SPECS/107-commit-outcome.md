# #107: [0.12.0] A commit with a lost answer or an interrupt deletes its own files

- Ticket: issuedb #107
- Status: in-progress

## EARS SPEC

- [REQ-01] If the exclusive create is refused and the stored version holds this commit's bytes, then the transaction shall report success.
  - Why: S3 stored the version, the answer was lost, the retry got 412, and datashard deleted the manifests of its own commit.
- [REQ-02] If the exclusive create is refused and the stored version holds other bytes, then the transaction shall retry on a fresh base.
- [REQ-03] If the create fails on S3 and the version is absent, then the metadata manager shall send the same PUT again, at most 3 times.
- [REQ-04] If the stored version cannot be read after a failed create, then the transaction shall raise `AmbiguousCommitError` and keep its files.
- [REQ-05] If an exception or a signal arrives after the commit point, then the transaction shall keep the committed data files.
  - Why: Ctrl-C deleted committed data in 3 of 40 runs.
- [REQ-06] If an exception or a signal arrives before the commit point, then the transaction shall delete the files it wrote.
- [REQ-07] If `commit` raises, then the exception shall carry `commit_outcome` with the value `committed`, `not_committed` or `unknown`.
- [REQ-08] If the head is newer than the created version, then the transaction shall decide the outcome from the head's snapshots and `metadata-log`.
  - Why: A writer that stalled for over an hour recreated a version that garbage collection had removed, and reported success.
- [REQ-09] If the head holds another snapshot with this commit's sequence number, then the transaction shall retry on a fresh base.
- [REQ-10] If the head proves neither outcome after an attempt of more than 5 minutes, then the transaction shall raise `AmbiguousCommitError` and keep its files.
  - Why: garbage collection needs at least 5 minutes to delete a version, so a shorter attempt was the first to create it.
- [REQ-11] If files that the new snapshot names were deleted during the attempt, then the transaction shall commit a next version without that snapshot.
  - Why: a process that was suspended for a day between its last check and the create committed rows without files.
- [REQ-14] When that next version is stored, the transaction shall count the attempt as lost.
- [REQ-15] If an interrupt arrives after that next version was stored, then `commit_outcome` shall be `not_committed`.
  - Why: the interrupted commit reported `committed` for rows that the next version had taken out.
- [REQ-16] If another writer has built a snapshot on the version of REQ-11, then the transaction shall raise `AmbiguousCommitError` and keep that snapshot.
- [REQ-12] While `commit` or `rollback` runs, the transaction shall raise `RuntimeError` for every other call.
  - Why: a signal handler that called `rollback` deleted the files of a commit that then reported success.
- [REQ-13] If the version is stored and the sync of its directory fails, then the transaction shall raise `AmbiguousCommitError` and keep its files.
- [REQ-17] If the created version is missing and a newer version names its snapshot, then the transaction shall report success.
  - Why: garbage collection had deleted the superseded version during a pause. An interrupt then reported `not_committed`, and the rollback deleted files that the table used.
- [REQ-18] If the created version is missing and the newest version does not show its owner, then the transaction shall raise `AmbiguousCommitError` and keep its files.
- [REQ-19] If no snapshot names the missing files and no later version went back to an earlier snapshot, then the transaction shall report success.
  - Why: other writers had rewritten the files, expired the snapshot and collected the originals. The transaction reported `unknown` for rows that were in the table.
- [REQ-20] If another writer has expired the snapshot before the version of REQ-11, then the next version shall contain that earlier snapshot again.
  - Why: the only snapshot left was the one without files.
- [REQ-21] If other changes of the transaction stay in the version of REQ-11, then the transaction shall raise `AmbiguousCommitError` and name these changes.
  - Why: a changed property stayed in the table although the transaction reported `not_committed`.
- [REQ-22] If no snapshot names the missing files and the kept versions do not show REQ-19, then the transaction shall raise `AmbiguousCommitError` and keep its files.
  - Why: an operator had deleted the snapshot whose files were missing. The transaction reported success for a row that was not in the table.
- [REQ-23] If the first append brought the schema of the table, then the next version of REQ-11 shall not contain that schema.
  - Why: the schema stayed after the revert, and an append with another schema was refused.
- [REQ-24] The next version of REQ-11 shall not name a parent snapshot that the version does not contain.
- [REQ-25] If the create fails on local storage within 5 minutes and the versions cannot be listed, then the transaction shall report `not_committed`.
  - Why: garbage collection cannot have deleted the version in that time, see REQ-10.
- [REQ-26] If only files that no snapshot names are missing, then the transaction shall report success.
  - Why: a commit can write a manifest and replace it. Its collection made the writer take a good commit back, to a snapshot whose files were gone. Nobody could read the table.
- [REQ-27] If the next version of REQ-11 needs a snapshot that the newest version lacks, then the transaction shall first claim its files.
- [REQ-28] If these files cannot be claimed, then the transaction shall raise `AmbiguousCommitError` and keep the created version.
- [REQ-29] The next version of REQ-11 shall not contain other snapshots that the transaction had expired.
  - Why: garbage collection can have deleted their files.
- [REQ-30] If the files that the stored version names exist, then the transaction shall keep that version as the newest one.
  - Why: a killed collector left an intent that named the files. The writer took a good commit back, and a second long pause in that step could make the table unreadable.
- [REQ-31] If an intent names an existing file of the stored version, then the transaction shall wait until the intent is removed or 11 minutes old.
  - Why: the collector sends no delete request later than 10 minutes after the intent (#109 REQ-09), and one minute is left for the last request.
- [REQ-32] If the intent remains and is less than 1 hour old, then the transaction shall raise `AmbiguousCommitError` and keep its files.
  - Why: the last request of a collector that was suspended or killed can still have an effect. After 1 hour the transaction ignores the intent (#109 REQ-11).
- [REQ-33] If the creation of the version of REQ-11 takes more than 5 minutes, then the transaction shall raise `AmbiguousCommitError`.
  - Why: other writers can have used that version number meanwhile, and garbage collection can have freed it again. The limit is that of REQ-10.
- [REQ-34] If the storage fails while the transaction writes the version of REQ-11, then the transaction shall try again, at most 3 times in all.
- [REQ-35] If a file of the stored version is missing, then the transaction shall commit the version of REQ-11 without the wait of REQ-31.
  - Why: nobody can read the table until then.
- [REQ-36] If an interrupt arrives during the wait of REQ-31, then the transaction shall end the wait and report `unknown`.
- [REQ-37] If a manifest of the stored version exists and cannot be read, then the transaction shall raise `AmbiguousCommitError` and keep that version.
- [REQ-38] If the version after the version of REQ-11 exists, then the transaction shall not delete the version of REQ-11.
  - Why: another writer can have built on it, and the version hint can name it.
- [REQ-39] If the newest version has not changed, then each further try of REQ-34 shall send the same document.
  - Why: an earlier request can arrive late. The writer then recognises the document as its own.

## SYNTHESIS

### Technical Problems

1. A write whose answer is lost has an unknown outcome (REQ-01, REQ-03, REQ-04).
2. Cleanup depends on that outcome (REQ-05, REQ-06).
3. A fixed version number is not unique once old versions are deleted (REQ-08 to REQ-10).

### Solution Domains

1. Idempotent request with read-back: the document carries a random snapshot id, so its bytes identify the writer.
2. Explicit commit state machine: `preparing`, `in_doubt`, `committed`, `lost`.
3. Fencing by history: the head's snapshot list shows which writer owns a sequence number.

### Alternatives

- [CHOSEN: read the version back and compare bytes] one extra read on the failure path only (REQ-01, REQ-02).
- [REJECTED: treat every 412 as a loss] deletes committed data (REQ-01).
- [REJECTED: treat every error as ambiguous] leaves orphans after each lost race (REQ-06).
- [REJECTED: fence with the lock] the lock lease ends during a stall (REQ-08).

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
- [ ] REQ-11: not verified yet
- [ ] REQ-12: not verified yet
- [ ] REQ-13: not verified yet
- [ ] REQ-14: not verified yet
- [ ] REQ-15: not verified yet
- [ ] REQ-16: not verified yet
- [ ] REQ-17: not verified yet
- [ ] REQ-18: not verified yet
- [ ] REQ-19: not verified yet
- [ ] REQ-20: not verified yet
- [ ] REQ-21: not verified yet
- [ ] REQ-22: not verified yet
- [ ] REQ-23: not verified yet
- [ ] REQ-24: not verified yet
- [ ] REQ-25: not verified yet
- [ ] REQ-26: not verified yet
- [ ] REQ-27: not verified yet
- [ ] REQ-28: not verified yet
- [ ] REQ-29: not verified yet
- [ ] REQ-30: not verified yet
- [ ] REQ-31: not verified yet
- [ ] REQ-32: not verified yet
- [ ] REQ-33: not verified yet
- [ ] REQ-34: not verified yet
- [ ] REQ-35: not verified yet
- [ ] REQ-36: not verified yet
- [ ] REQ-37: not verified yet
- [ ] REQ-38: not verified yet
- [ ] REQ-39: not verified yet
