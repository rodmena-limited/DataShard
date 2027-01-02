# #115: [0.12.0] Snapshot times follow the clock of each writer

- Ticket: issuedb #115
- Status: closed 2027-01-02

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

- [x] REQ-01: `tests/test_snapshot_time.py::test_s3_snapshots_use_the_server_clock`; `tests/test_snapshot_time.py::test_the_server_clock_corrects_only_a_real_difference`; `tests/test_snapshot_time.py::test_an_answer_without_a_date_changes_nothing`; `probe_v0120_snapshot_time.py` with the server clock one hour behind: 0.6 s from the server's time (0.11.3: 3,599.6 s)
- [x] REQ-02: `tests/test_snapshot_time.py::test_a_parent_a_little_ahead_is_followed_by_one_millisecond`
- [x] REQ-03: `tests/test_snapshot_time.py::test_a_parent_far_ahead_does_not_move_later_snapshots`
- [x] REQ-04: `tests/test_snapshot_time.py::test_the_snapshot_log_never_falls`
- [x] REQ-05: `tests/test_snapshot_time.py::test_retention_by_count_keeps_the_latest_commits`; probe retention-by-count (0.11.3 keeps 2 snapshots for `retain_last=1`)
- [x] REQ-06: `tests/test_snapshot_time.py::test_ages_are_measured_on_the_clock_of_the_filesystem`; `tests/test_snapshot_time.py::test_local_snapshots_use_the_clock_of_the_filesystem`
