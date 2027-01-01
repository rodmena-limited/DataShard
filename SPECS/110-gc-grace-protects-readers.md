# #110: [0.12.0] GC deletes files that running readers still use

- Ticket: issuedb #110
- Status: in-progress

## EARS SPEC

- [REQ-01] Garbage collection shall keep every file that was reachable at the start of the run minus the grace period.
  - Why: the grace counted from the time a file was written, so a scan failed when its snapshot expired during the scan.
- [REQ-02] Garbage collection shall keep the metadata version that was current at that moment.
- [REQ-03] If a version was committed within the grace period, then garbage collection shall keep files of every manifest list newer than the version of REQ-02.
  - Why: a commit can wait between its manifest list and its version, so the list can be older than the cutoff.
- [REQ-04] If a file of an older version is missing, then garbage collection shall continue without it.
- [REQ-05] If a manifest of the current version cannot be read, then garbage collection shall raise `GarbageCollectionAborted`.
- [REQ-06] When the grace period has passed since an expiry, garbage collection shall delete the files that the expiry released.
- [REQ-07] When the grace period is 0, garbage collection shall keep only files of the current version.
- [REQ-08] Garbage collection shall delete old metadata versions from the lowest number upwards and stop at the first failure.
- [REQ-09] If another collection deletes the version of REQ-02 before it is read, then garbage collection shall choose the version again, at most 5 times.
  - Why: two overlapping collections deleted the files of a running scan.
- [REQ-10] Garbage collection shall keep at least 1 previous metadata version.
- [REQ-11] If no version was committed within the grace period, then garbage collection shall delete the files of a killed transaction whose markers have expired.
  - Why: REQ-03 without its condition kept these files until the next commit.

## SYNTHESIS

### Technical Problems

1. The age of a file says nothing about when it became unreachable (REQ-01, REQ-03).
2. That moment has to be found without new state in the table (REQ-02).

### Solution Domains

1. Epoch-based reclamation: free an object one epoch after the last reader could have seen it.
2. The write time of each metadata version dates the epochs.

### Alternatives

- [CHOSEN: metadata version current at the cutoff] needs no reader registration and no new files (REQ-01).
- [REJECTED: reader leases] every scan would need a write, and read-only users cannot write.
- [REJECTED: record an expiry time per file] 0.11 writers would not record it.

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
