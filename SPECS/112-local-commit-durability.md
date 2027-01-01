# #112: [0.12.0] Local commit gaps: no hard links, new directories, hint moving backwards

- Ticket: issuedb #112
- Status: in-progress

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
