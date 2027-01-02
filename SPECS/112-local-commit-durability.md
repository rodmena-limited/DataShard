# #112: [0.12.0] Local commit gaps: no hard links, new directories, hint moving backwards

- Ticket: issuedb #112
- Status: closed 2027-01-02

## EARS SPEC

- [REQ-01] While a filesystem has no hard links, the local backend shall publish a version by `os.replace` onto an empty placeholder.
  - Why: a full disk left a partial version file and an unreadable table.
- [REQ-02] When a version file is empty, the version resolver shall treat that version as not committed.
- [REQ-03] If an empty placeholder is older than 60 seconds, then the committer shall delete the temporary files of other committers and replace the placeholder.
  - Why: a suspended owner that still has its temporary file would overwrite the version of its successor.
- [REQ-04] If an empty placeholder is younger than 60 seconds, then the committer shall report a conflict.
- [REQ-05] When the local backend creates a directory, the local backend shall fsync the parent directory.
- [REQ-06] When a reader finds a lagging hint on local storage, the reader shall write the hint only while it holds the table lock.
  - Why: a reader that stalled for an hour moved the hint back to a deleted version.
- [REQ-07] If the table lock is not free at once, then the reader shall leave the hint unchanged and return the newest version.
- [REQ-08] If the hinted version is missing and a newer version exists, then the version resolver shall return the newest version.
- [REQ-09] If the hinted version is missing and no newer version exists, then the version resolver shall raise an error.
  - Why: an older version would hide committed rows.
- [REQ-10] If the sync of a directory fails with an I/O error, then the local backend shall raise the error.
- [REQ-11] If the hint names an empty version on a filesystem without hard links, then the version resolver shall return the newest version that has content.
  - Why: a 0.11 client moves the hint to an empty version, and no client could read the table afterwards.
- [REQ-12] The local backend shall set the time of a version file immediately before it publishes the version.
  - Why: garbage collection takes that time for the moment an older version stopped being current.
- [REQ-13] If another process has reserved version 1 without content for 5 seconds, then `create_table` shall raise `TableExistsError`.
  - Why: `create_table` returned a table without metadata.
- [REQ-14] When the local backend has published a version, the local backend shall set the time of the version file again.
  - Why: a pause between REQ-12 and the publication made the version look old, and garbage collection deleted files that readers used.
- [REQ-15] If a filesystem refuses to set the time of a file, then the local backend shall publish the version without it.
- [REQ-16] If the hint names an empty version file on a filesystem with hard links, then the version resolver shall raise an error.
- [REQ-17] The local backend shall test for hard links with a temporary file of its own.
  - Why: Linux also answers `EPERM` for a link to a file of another user, and a damaged version then counted as not committed.
- [REQ-18] If the current version file is not valid JSON, then the metadata manager shall raise a `ValueError` that names the file.
- [REQ-19] When an operator follows the repair in `docs/operating.rst`, the table shall be readable at the version before the damaged one.
  - Why: such a file is a damaged version. The next commit replaced it, and garbage collection deleted its rows.

## SYNTHESIS

### Technical Problems

1. Publication has to be atomic without `link` (REQ-01 to REQ-04).
2. A directory entry is durable only after the parent is synced (REQ-05).
3. Two writers of one pointer need an order (REQ-06 to REQ-09).

### Solution Domains

1. Reserve, then publish: `O_EXCL` reserves the name and `rename` publishes the complete content.
2. POSIX durability of directory entries.
3. Monotonic register guarded by a lock.

### Alternatives

- [CHOSEN: placeholder and `os.replace`] portable to FreeBSD and FUSE mounts.
- [REJECTED: `renameat2(RENAME_NOREPLACE)`] Linux only.
- [REJECTED: write into the exclusive file] a crash leaves a partial version (REQ-01).

## VERIFICATION

- [x] REQ-01: `tests/test_local_durability.py::test_commits_work_without_hard_links`; `tests/test_local_durability.py::test_only_one_of_many_creators_wins_without_hard_links`; `tests/test_local_durability.py::test_a_full_disk_leaves_no_version_file`; `probe_v0120_local_commit_durability.py` cuts the writes off through RLIMIT_FSIZE in 60 appends, 0 damaged the table (0.11.3: the first one did)
- [x] REQ-02: `tests/test_local_durability.py::test_an_empty_version_file_is_not_a_version`
- [x] REQ-03: `tests/test_local_durability.py::test_an_abandoned_placeholder_is_replaced`; `tests/test_local_durability.py::test_a_suspended_owner_of_a_placeholder_does_not_overwrite_its_successor`; `tests/test_local_durability.py::test_a_placeholder_that_its_owner_fills_at_the_last_moment_is_left_alone`
- [x] REQ-04: `tests/test_local_durability.py::test_a_young_placeholder_is_a_conflict`; `tests/test_local_durability.py::test_a_version_with_content_is_never_replaced`
- [x] REQ-05: `tests/test_local_durability.py::test_create_table_syncs_each_directory_it_creates`; probe parents-of-new-directories-are-synced: 4 of 4 (0.11.3: 0 of 4). A real power loss was not tested
- [x] REQ-06: `tests/test_local_durability.py::test_a_stalled_reader_does_not_move_the_hint_back`; `tests/test_local_durability.py::test_a_reader_moves_a_lagging_hint_forward`; probe a-stalled-reader (0.11.3: hint 4, table unreadable)
- [x] REQ-07: `tests/test_local_durability.py::test_a_reader_leaves_the_hint_alone_while_a_writer_has_the_lock`; `tests/test_local_durability.py::test_a_reader_without_write_permission_sees_the_newest_version`
- [x] REQ-08: `tests/test_local_durability.py::test_a_hint_that_names_a_collected_version_leads_to_the_newest`
- [x] REQ-09: `tests/test_local_durability.py::test_a_missing_current_version_is_an_error`
- [x] REQ-10: `tests/test_local_durability.py::test_an_error_while_a_directory_is_synced`: EIO stops the append, EINVAL and ENOTSUP do not
- [x] REQ-11: `tests/test_local_durability.py::test_a_hint_that_names_an_empty_version_is_ignored`
- [x] REQ-12: `tests/test_local_durability.py::test_a_version_has_the_time_of_its_commit`
- [x] REQ-13: `tests/test_local_durability.py::test_a_table_whose_creator_was_killed`; `tests/test_local_durability.py::test_a_creator_waits_for_the_metadata_of_another_one`
- [x] REQ-14: `tests/test_local_durability.py::test_a_version_has_the_time_of_its_commit_after_a_pause_in_the_publication` with and without hard links
- [x] REQ-15: `tests/test_local_durability.py::test_a_filesystem_that_refuses_to_set_file_times`
- [x] REQ-16: `tests/test_damaged_version.py::test_an_empty_version_is_damage_on_a_filesystem_with_hard_links`
- [x] REQ-17: `tests/test_damaged_version.py::test_a_refused_link_to_a_file_of_another_user_does_not_hide_damage`
- [x] REQ-18: `tests/test_damaged_version.py::test_the_documented_repair_of_a_damaged_version` for an empty and for a cut-off file
- [x] REQ-19: `tests/test_damaged_version.py::test_the_documented_repair_of_a_damaged_version`; `tests/test_damaged_version.py::test_the_documented_repair_when_the_damaged_version_was_an_expiry`
