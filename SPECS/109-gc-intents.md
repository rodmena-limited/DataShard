# #109: [0.12.0] GC deletes a file that a transaction is about to commit

- Ticket: issuedb #109
- Status: in-progress

## EARS SPEC

- [REQ-01] When garbage collection finds data files or manifests to delete, the collector shall first write the paths to `metadata/gc-intents/<uuid>.json`, at most 1,000 per intent.
  - Why: a file appended by `append_files` after the marker read was deleted after its commit. A writer that was suspended for a day lost its manifests in the same way.
- [REQ-02] When an intent is written, the collector shall read the markers and the metadata again before it deletes.
- [REQ-03] If a marker or a manifest names a candidate after the intent is written, then the collector shall keep that file.
- [REQ-04] When a transaction commits caller-supplied files or files older than 1 hour, the transaction shall list the intents before the commit point.
- [REQ-05] If an intent names a file of the transaction, then the transaction shall wait up to 30 seconds and then raise `GarbageCollectionConflict`.
- [REQ-06] If a file of the transaction is missing before the commit point, then the transaction shall raise `FileNotFoundError` without committing.
- [REQ-07] When a transaction commits files older than 1 hour, the transaction shall write their markers again.
  - Why: markers older than 24 hours count as abandoned, so a 25-hour transaction lost its files and still reported success.
- [REQ-08] When an intent is older than 1 hour, the collector shall delete that intent.
  - Why: the intent of a killed collector blocked its file names until a collection found each file gone.
- [REQ-09] If 10 minutes have passed since an intent was written, then the collector shall not send another delete request for that intent.
  - Why: a collector that was suspended deleted files that writers had committed meanwhile.
- [REQ-10] When no transaction uses an orphan, the collector shall delete the orphan.
- [REQ-11] If an intent is older than 1 hour, then the transaction shall ignore that intent.
- [REQ-12] If the answer to a delete request is unknown, then the collector shall keep the intent.
- [REQ-13] If a delete request was sent more than once, then the collector shall keep the intent.
  - Why: the first request can arrive after a job has used the name of the file again.
- [REQ-14] The transaction shall measure the age of a marker on the wall clock, the monotonic clock and the storage clock, and use the largest result.
  - Why: both host clocks stand still while a hypervisor pauses the virtual machine.
- [REQ-15] If the storage has no space for an intent, then the collector shall write an intent for a tenth of the paths.
- [REQ-16] If the table directory was removed and created again during the run, then the collector shall keep the files of the new table.
- [REQ-17] When the collector has removed a file on local storage, the collector shall compare the time of the directory with its own clock.
- [REQ-18] If an announced file is already gone, then the collector shall not read the time of its directory.
  - Why: both clocks of a paused virtual machine stand still, and the rest of a batch of 1,000 files was deleted after the pause.
- [REQ-19] While clients of 0.11.3 and 0.12.0 append to one table, the collector of 0.12.0 shall keep the files of each confirmed append.
  - Why: consumers upgrade one process at a time, collectors first.

## SYNTHESIS

### Technical Problems

1. Two parties act on one file without a common lock (REQ-02 to REQ-06).
2. A crashed collector leaves its announcement behind (REQ-08, REQ-09).

### Solution Domains

1. Flag-and-check mutual exclusion (Dekker): each side writes its own flag and then reads the other's.
2. Lease: an intent gives the right to delete for 10 minutes and counts as an announcement for 1 hour. The difference leaves time for a request that was sent at the end.

### Alternatives

- [CHOSEN: intents and markers] works on local files and S3 without a lock (REQ-04).
- [REJECTED: hold the table lock during GC] blocks writers for the whole sweep, and the S3 lease can end during a stall.
- [REJECTED: the next collector finishes the deletes of an old intent] the name can be in use again, and two collectors act on one intent (REQ-08).
- [REJECTED: expire intents by age alone] a stalled collector would delete after its intent is gone (REQ-09).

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
