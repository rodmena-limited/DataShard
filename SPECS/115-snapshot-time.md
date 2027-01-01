# #115: [0.12.0] Snapshot times follow the clock of each writer

- Ticket: issuedb #115
- Status: in-progress

## EARS SPEC

- [REQ-01] When a snapshot is created, the transaction shall take its time from the storage clock.
  - Why: expiry by age and time travel mix the clocks of several hosts.
- [REQ-02] If the parent snapshot is at most 5 minutes ahead of the storage clock, then the transaction shall use the parent's time plus 1 ms.
- [REQ-03] If the parent snapshot is more than 5 minutes ahead, then the transaction shall use the storage clock and log a warning.
  - Why: one wrong clock would otherwise move all later snapshots into the future.
- [REQ-04] When a snapshot is added, the transaction shall limit the times in `snapshot-log` to the time of the new snapshot.
  - Why: Iceberg's Java library rejects a snapshot log whose times fall by more than one minute.
- [REQ-05] When snapshots are kept by count, the transaction shall keep the snapshots that were committed last.
  - Why: `retain_last` sorted by time, so a snapshot dated in the future replaced a newer one.
- [REQ-06] The local backend shall take the storage clock from the times that the filesystem gives to files.
  - Why: on a shared filesystem the server dates the files, and its clock can differ from the clock of the host.

## SYNTHESIS

Solution domain: hybrid logical clocks; concept: one time source, bounded monotonic correction.

## VERIFICATION

- [ ] REQ-01: not verified yet
- [ ] REQ-02: not verified yet
- [ ] REQ-03: not verified yet
- [ ] REQ-04: not verified yet
- [ ] REQ-05: not verified yet
- [ ] REQ-06: not verified yet
