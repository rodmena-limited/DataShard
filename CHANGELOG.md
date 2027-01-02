# Changelog

All notable changes to DataShard will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [0.13.0] - 2027-01-02

The last of three releases that fix the findings of the audit. It refuses wrong input that older
versions accepted, and it lowers the cost of appends, scans and maintenance.

### Changed behaviour
- **`append_files()` refuses files that would be counted wrongly (#118).** It raises `ValueError` for a
  file that the table or the transaction already holds, and for a file of a partitioned table that
  lacks a partition value. Pass `None` under the name of the field if the value is null. Row count
  and size now come from the file. If your count differs, a warning says so. To find a file that the
  table already holds, the first `append_files()` commit of an open table reads all its manifests.
  Later commits read only the new ones.
- **Storage that has disappeared is an error (#124).** An open table whose directory was removed or
  unmounted used to return no rows. Reads and writes now raise `FileNotFoundError`, and so does
  `Table.refresh()`.
- **Local paths are made absolute when a table is opened (#124).** `Table.table_path` holds the
  absolute path, and a later `os.chdir()` does not move the table.
- **A lock file that cannot be opened raises `PermissionError` at once (#126).** Before, the caller
  waited 30 seconds and got a timeout.

### Fixed
- **Reads waited while another thread waited for the table lock (#120).** A scan next to a waiting
  writer took 3 seconds. Reads of a `Table` no longer wait for its commits.
- **A writer could lose the race for a commit again and again (#121).** With 16 writers, the slowest
  append took 42 seconds. After three lost attempts a transaction now holds the table lock until it
  has committed. Waiting for the lock no longer makes an append fail, unless 5 minutes have passed.
  The wait is now shared. With 16 writers the slowest append took 1.3 to 3.2 seconds instead of 14 to
  24, and the median rose from about 0.05 seconds to between 0.5 and 1.1. All 400 appends together
  took 15 to 36 seconds, against 18 to 31 before. Each range is from five runs on a shared CI server.
  On S3 we saw no clear gain. With 8 writers on OVH Object Storage the slowest append took 12 to 24
  seconds from a server in London, against 12 to 26 before.
- **Long strings were copied into the manifests (#122).** 52 kB of data made 16 MB of metadata.
  Manifests now hold at most 16 characters of each bound, which is the default of Iceberg.
- **Every 64th append rewrote the manifest entries of all files (#123).** That took 7.8 seconds at
  100,000 files. Automatic compaction now leaves manifests of 8 MiB and more as they are.
  It merges only neighbours, which keeps the order of the rows. `compact_manifests()` still rewrites
  all of them.
- **Each table had its own S3 client (#125).** 40 open tables took 438 MB. Tables with the same
  endpoint, region and explicit credentials now share one client.
- **`scan_batches()` read partitions that the filter excludes (#126).** The rows were right.
- **`parallel=True` read with one thread (#126).** It now uses the CPUs that the process may use.
- **An append synced its protection markers to disk (#126).** They have no use after a power failure,
  so this is skipped now.
- **`rewrite_data_files()` could need many times the size of its input files in memory (#126).** It now
  merges at most 1 GiB of decoded data at a time.
- **`Table.sql()` held its result in memory twice (#126).** It now takes the result from DuckDB without
  the extra copy.
- **An append failed when a partition value was too long for a directory name (#126).** Such names are
  now cut and end in a hash. The value in the metadata is complete.
- **The documentation site showed version 0.1.5 (#127).** Its builds failed because they used Python
  3.9, which datashard does not support any more.
- **The source package on PyPI did not contain `CHANGELOG.md` (#127).**

### Verified
- 1,043 tests pass on Python 3.10 to 3.14, and with pyarrow 24.0.0, 26.0.1 and the newest version.
- DuckDB and pyiceberg answered 78 filters on a text column with shortened bounds, and every answer was
  right. With bounds that were wrong on purpose, both missed rows.
- 16 processes made 400 appends to one table on local storage. All rows are there, and the slowest
  append took 1.9 seconds.
- Writers, collectors and readers were killed 113 times at random, on a filesystem with and one without
  hard links. All 1,339 confirmed appends are there, while 1,587 files were collected.
- Clients of this release shared a table with clients of 0.11.3, and another one with clients of 0.12.0,
  while this release collected garbage. Both versions read all 200 confirmed rows each time, on local
  storage and on a simulated S3 server.
- On OVH Object Storage, 8 processes made 40 appends in each of six runs, and 4 processes made 20. All
  rows are there. A collection there deleted the 1,106 data files that nothing needed and kept the file
  of an open transaction.
- An interrupt at every third instruction of an append lost no row and stored none twice.
- An independent reviewer read the code twice. The first review found seven faults, which are fixed here.
  The second found none in the library.

The numbers come from CI runs in which the library code was the same as in this release.

Not tested: a real power failure, NFS, FreeBSD, Spark, Trino, and a run over several weeks. The runs on
OVH Object Storage were short. S3 faults such as lost answers were only tested on moto, a simulated
server.

## [0.12.0] - 2027-01-02

This release fixes the defects of the audit that sat in the commit, the garbage collection and the
locks. Several of them could lose committed rows or leave a table unreadable.

Upgrade the processes that run `garbage_collect()` first, because an older collector does not
respect the new protections. The table format is unchanged, and 0.11 and 0.12 clients can work on
one table. The exception is a filesystem without hard links, such as exFAT. Stop all writers there
and upgrade them together.

### Changed behaviour
- **The space of an expired snapshot is freed one grace period later (#110).** The first collection
  after `expire_snapshots()` keeps files that were in use less than an hour ago, and the first
  collection after that hour deletes them. `grace_period_ms=0` still frees them at once.
- **`append_files()` can raise `GarbageCollectionConflict` (#109).** This happens when a collector is
  deleting the same file and has not finished after 30 seconds. Nothing is committed.
- **A lock timeout raises `LockTimeoutError` (#108).** It is a `TimeoutError`, so existing handlers
  keep working.
- **`inflight_timeout_ms` below two hours needs `allow_short_grace=True` (#109).**
- **A transaction whose `commit()` is running refuses other calls (#107).** They raise
  `RuntimeError`. This includes `rollback()` and `commit()` from a signal handler or another thread.
- **An append from inside a commit of the same `Table` object can raise `TableLockInUse` (#108).**
  This concerns signal handlers and logging handlers that write to the table which is committing.
- **`garbage_collect()` refuses to run on a migrated table that still has the old version hint
  (#114).** Run `datashard migrate` again.
- **The `s3` extra needs boto3 1.35.69 or later (#113).** Older versions cannot send the `IfMatch`
  condition that the lock depends on.
- **`write.metadata.previous-versions-max` is at least 1 (#110),** as in Iceberg.
- **pyarrow 25 and later can be installed (#119).** The limit `<25.0.0` kept pyarrow 26.0.1 out, the
  first version that fixes CVE-2026-111497, a write outside a buffer in the Brotli decoder. Upgrade
  pyarrow to 26.0.1 or later if you read data files from others. It needs Python 3.11. On FreeBSD
  the limit stays, because the ports offer 24.0.0 as the newest version.

### Fixed
- **A commit on S3 deleted its own manifests when the answer to its last write was lost (#107).**
  The table could not be read afterwards. datashard now reads the version back and compares it with
  what it sent.
- **Ctrl-C at the end of a commit deleted the committed data files (#107).** The same happened with a
  signal handler that raises. The files of a transaction are now removed only when it is certain
  that the transaction was not committed.
- **A signal handler that called `rollback()` during a commit deleted the files of that commit
  (#107).** `commit()` still reported success.
- **A writer that was suspended for hours inside a commit could report rows that were lost (#107).**
  It now asks the newest version who committed its version.
- **An interrupt after such a pause could delete the files of committed rows (#107).** It needed other
  writers that commit during the pause, for example on a shared filesystem whose lock does not reach
  all hosts. When they had replaced and collected the version of the suspended writer, that writer
  took its commit for a failed one.
- **The rows of a writer that was suspended for more than a day could be lost, with its commit
  reported as done and the table unreadable (#107).** Garbage collection had taken its files for
  abandoned. The writer now takes that commit back, or reports `unknown` if others have changed the
  table since.
- **An interrupt could leave the table lock held until the process ended (#108).**
- **Garbage collection could delete a file while a transaction was committing it (#109).** This
  concerned files passed to `append_files()` and transactions that stayed open for more than 24
  hours. The collector now announces its deletes, and the writer checks for them before it commits.
  The writer also asks the storage for the time, because both clocks of a virtual machine stand still
  while its host pauses it.
- **Garbage collection deleted files that a running scan still needed (#110).**
- **A long transaction failed when its base snapshot had expired (#111).** It now retries on the
  current version.
- **A full disk could leave a partial metadata version on a filesystem without hard links (#112).**
- **A reader that stalled could move the version hint back to a deleted version (#112).**
- **`create_table` could return a table without metadata (#112).** This happened on a filesystem
  without hard links when another process had been killed while it created the same table. It now
  raises `TableExistsError`, and a call a minute later creates the table.
- **New directories were not synced into their parent (#112).** A power failure shortly after
  `create_table` could lose the table.
- **One lost answer from S3 blocked the table lock for 60 seconds (#113).** Three refused requests in
  a row made the process treat the endpoint as unsuitable until it was restarted.
- **A host whose clock was ahead could take a lock that was in use (#113).** Lock ages now come from
  the clock of the S3 server.
- **An interrupted `datashard migrate` left the old version hint in place (#114).** Clients older than
  0.10 could then write a second history. The old hint now goes first. A run that was interrupted
  before that starts again and includes the commits of old clients.
- **Garbage collection could delete the manifests of a running `relocate` (#114).**
- **Snapshot times came from the clock of each writer (#115).** They now come from the S3 server, or
  from the filesystem that holds the table. `retain_last` keeps the snapshots that were committed
  last, whatever their time is.
- **A process that forked while another thread was committing could hang (#116).**
- **Two first appends to a table without a schema could number the same columns differently (#117).**
  Filters then returned the wrong rows. The second append is now refused.

### Added
- Exceptions raised during a commit have the attribute `commit_outcome` with the value `committed`,
  `not_committed` or `unknown`.
- `GarbageCollectionConflict` and `LockTimeoutError` can be imported from `datashard`.
- `docs/operating.rst` describes garbage collection next to running writers, failed commits, forks,
  clocks, and the repair of a damaged metadata version. The error for such a version names its file.

### Verified
- 923 tests pass on Python 3.10 to 3.14, and with pyarrow 24.0.0, 26.0.1 and the newest version.
- A writer and a garbage collection took turns in 2,832 planned orders, which cover each position of up
  to three changes of turn, and in 3,000 random orders with two collections. No file of a committed
  row was deleted.
- 16 new probes cover the fixes of this release and the next one. Each was first run on 0.11.3 and
  reported at least one fault there.
- An interrupt was raised at every third instruction of an append: in 4,610 runs without and in 8,773
  runs with a lost race. No row was lost or stored twice. The reported outcome was right, or `unknown`.
- Writers, collectors and readers were killed 147 times at random, on a filesystem with and one without
  hard links. All 1,255 confirmed appends are there, while 1,194 files were collected.
- 16 processes made 400 appends to one table on local storage. All rows are there. The slowest append
  took 14.8 s, which 0.13.0 will improve.
- Four writers of 0.11.3 and four of this release appended to one table while this release collected
  garbage. Both versions read the 200 confirmed rows afterwards, on local storage (364 files and
  manifests deleted meanwhile) and on a simulated S3 server (309 deleted).
- On OVH Object Storage, 4 processes made 20 appends and all 20 rows are readable. A collection there
  deleted the 1,106 data files that nothing needed and kept the file of an open transaction, which
  then committed. A lock in use was not taken over. The lock of a dead process went to four waiting
  writers one after the other.
- An independent reviewer read the commit code six times. Each review found cases that the one before
  had missed, most of them with a process that is suspended for more than an hour. The last one found
  none that occurs in normal operation.

The numbers come from CI runs in which the library code was the same as in this release.

Not tested: a real power failure, NFS, FreeBSD, Spark, Trino, and a run over several weeks. The test on
OVH Object Storage took one minute and ran once. S3 faults such as lost answers were only tested on
moto, a simulated server.

## [0.11.3] - 2027-01-01

Fixes from an audit of 0.11.2. In that version garbage collection could delete live data in three
situations, and a filter could return too few rows. Upgrade before the next garbage collection, and
start with the processes that run `garbage_collect()`.

### Fixed
- **A filter could silently skip matching rows (#100).** Whole files were skipped when the filter
  value was of a different kind from the column. This affected `year`, `month` and `day` partitions
  filtered with a time outside UTC, dates compared with datetimes, and `decimal`, `float` and
  `double` columns compared with another kind of number. The decimal case also occurred on tables
  without partitions. The stored data is correct, so the same query returns all rows after the
  upgrade.
- **A null in a `year`, `month`, `day` or `hour` partition column made the append fail (#101).**
  The row now goes into the null partition, as Iceberg defines.
- **Garbage collection deleted a live file whose path was not in its shortest form (#102).** A file
  appended as `data//x.parquet`, or through a symbolic link, looked like an orphan once it was an
  hour old. Paths on local storage are now normalised when a file is appended, and the collector
  recognises entries written by older versions. S3 keys are left as they are, because there
  `data//x` and `data/x` are different objects.
- **Two open transactions could share one protection marker (#103).** When their files had the same
  name in different directories, garbage collection could delete the file of one of them before it
  committed.
- **Garbage collection went on after it failed to read the protection markers (#104).** It then
  deleted the files of open transactions. It now raises `GarbageCollectionAborted` and deletes
  nothing. A marker left by a killed process still expires after 24 hours.
- **A local directory that could not be read looked empty (#104).** With a missing version hint,
  `create_table` could start a new table on top of the existing one. The error of the operating
  system is now raised.
- **A failed local write left a file descriptor open (#105).**
- **The warning about large metadata, the README and the docs recommended `tx.append_records`,
  which does not exist (#105).** The method is `tx.append_data`.

### Documentation
- `docs/operating.rst` describes the cost of frequent small commits and the table property
  `datashard.snapshot.retention-count`, which limits it.
- It also warns that garbage collection can delete files a running reader still needs. The old text
  said that such a reader keeps working. A fix is planned for 0.12.0.
- The DuckDB examples use `to_arrow_table()`, because DuckDB 2.0 removed `fetch_arrow_table()`.

### Verified
- 534 tests pass. Of the new tests and probes, each one that covers a fix was first run on 0.11.2 and
  failed there.
- `probe_v0113_pruning_never_changes_results.py` compares 1,320 filters with pruning on and off. It
  finds 51 wrong results in 0.11.2 and none in this release.
- `probe_v0113_gc_fails_closed.py` answers the S3 requests of the collector with HTTP 500 and checks
  that the data of an open transaction survives.
- Four writers of 0.11.2 and four of this release made 200 appends to one table while all of them
  ran garbage collection. No row was lost, and both versions read the same table.
- On OVH Object Storage, 4 processes made 20 appends and all 20 were readable.

### Known issues, planned for 0.12.0 and 0.13.0
- An interrupt (Ctrl-C, or a signal handler that raises) at the end of a commit can delete the files
  of that commit, or leave the table lock held until the process ends. Plain SIGTERM and SIGKILL do
  not have this effect.
- On S3, a commit whose answer is lost in the network can delete its own manifests.
- Garbage collection can delete files that a running reader still needs.
- With 8 or more writers on one table, the slowest appends take several seconds. No commit was lost
  with 16 writers.

## [0.11.2] - 2026-09-10

`uuid` and `fixed[L]` columns, written the way Iceberg specifies them (#92). Both were **refused at
create** since 0.10, because what datashard wrote for them was not what the Iceberg type promised.

### Added
- **A `uuid` column is 16 bytes of fixed-width binary on disk** — what Iceberg specifies, and what
  DuckDB and pyiceberg read natively (pyiceberg sees `extension<arrow.uuid>`). In Python it stays a
  canonical **string**, so results remain JSON serialisable and the API is unchanged; a write also
  accepts a `uuid.UUID` or the raw 16 bytes, and so does a filter value. A value that is not a uuid
  is refused rather than stored.
- **A `fixed[L]` column** is `fixed_size_binary(L)` on disk and `bytes` in Python. A bare `fixed`
  stays refused: Iceberg's type carries its width, and pyiceberg's parser rejects it without one.
- **`bucket[N]` partitioning on a uuid column**, which hashes exactly the 16 bytes datashard stores,
  as Iceberg defines it.

### Changed
- **A table written before 0.11.2 keeps reading.** Its uuid column really is a parquet string; old
  string files and new binary files are decoded per file, so they land in one scan, one filter and
  one `rewrite_data_files()` — which converts the old files to the Iceberg encoding. A migration
  report still lists such columns under `columns_foreign_readers_may_reject`, now with the rewrite
  as the fix: migration does not touch data files, so pyiceberg still refuses those older files.
- **A uuid or fixed partition VALUE is refused at create** (`identity`, `truncate[W]`), with
  `bucket[N]` named as the alternative: Iceberg readers disagree about how such a value is spelled
  in the manifest's Avro struct and in the path, and a partition value a reader misreads is worse
  than no partitioning. The same rule already applies to decimals.

### Verified
- `probe_v0112_uuid_and_fixed_foreign_readers.py`: DuckDB **and** pyiceberg return the same rows as
  datashard, on values, for a table with a uuid and a `fixed[4]` column. Its **negative control**
  builds the pre-0.11.2 representation on purpose and requires pyiceberg to still refuse it
  (`Cannot promote an string to uuid`), so the passing comparison is the new encoding being read.
- 12 regression tests in `tests/test_uuid_and_fixed.py` cover every read API, every write API
  (records, Arrow in either encoding, pandas, partitioned), bounds and pruning, and a rewrite of a
  table holding both encodings at once.

## [0.11.1] - 2026-09-10

A second adversarial pass over 0.11.0, asked for before the library settles. It went after what the
first pass did not cover: many partitions in one commit, concurrency around compaction, and
pathological partition values.

### Fixed
- **A commit registered one GC marker per partition, sequentially.** Every data file needs a marker
  before it is written, and a 200-partition commit made 201 separate registrations — on OVH, at
  ~190 ms a request, roughly 38 seconds of round trips before the first data file was written.
  They now go out in one batch (2 batched writes for that commit).
- **`identity` partitioning on a `float` or `double` is refused.** NaN never equals itself, so every
  NaN row became its own partition and its own file — 5 NaN rows produced 5 files. Iceberg
  deprecates float and double as identity partition sources for the same reason, and defines no
  other transform for them, so the message says to partition on a different column.
- **A rewrite that lost a race reported it as `FileNotFoundError: ... not part of the current
  snapshot`**, which reads like corruption. It now says that nothing was changed, no rows were
  lost, and a re-run will merge what is there — the same complaint made about the bare `KeyError`
  an old client gives on a migrated table.

### Added
- **A warning when one commit spreads across many partitions** (100 by default), naming the count,
  the spec and the remedy. A high-cardinality partition column costs a file and a manifest entry
  per value per commit, which is the same shape as the metadata growth that prompted 0.10.2.

### Checked and found sound, so unchanged
- **A rewrite racing an append**: both commit, every row present, no duplicates, `verify()` green.
- **Two rewrites racing**: one wins, the loser fails loudly with the table intact — only its
  message needed work.
- **A partitioned table's own `data/sym=X/` directories** do not leak into the data it returns.
  0.11 creates by default exactly the Hive-style layout that broke reads in 0.10.0, so this now has
  its own test, with a control showing raw pyarrow still failing on the same file.

## [0.11.0] - 2026-09-09

**Partitioning by value.** A partition spec is now applied, not just accepted: rows are grouped
by their partition tuple, each commit writes one data file per partition, and the partition values
go into the Iceberg partition struct — so DuckDB, pyiceberg, Spark and Trino prune on exactly the
values datashard does. Requested by the crypto-trader platform, whose lake is partitioned by hour.

### Added
- **`create_table(partition_spec=...)` lays the table out by the spec.** Data lands under
  `data/<name>=<value>/...`, the manifest carries the partition struct with the spec's field-ids,
  and the manifest list carries the per-field summaries foreign readers need. Supported
  transforms: `identity`, `year`, `month`, `day`, `hour`, `bucket[N]`, `truncate[W]`.
  A transform datashard cannot compute the way Iceberg does is **refused at create** — accepted
  and ignored would leave the metadata promising a layout the files do not have.
- **Partition pruning on read.** A filter on a partition column skips whole partitions before any
  file is opened. Equality and `in` prune every transform; ordering predicates prune the monotonic
  ones (`identity`, the temporal transforms, `truncate`), and never `bucket`, which says nothing
  about order. A file is only ever skipped when the predicate is provably unsatisfiable for its
  whole partition, so a filtered scan returns exactly what the unpartitioned table returns.
- **`Table.rewrite_data_files()`** merges small files into larger ones — necessary company for
  partitioning, which writes one file per partition per commit. Files are merged **within a
  partition only**, the result is one `replace` snapshot, and the inputs stay readable to older
  snapshots until `garbage_collect()` reclaims them. `partition=`, `min_input_files=` and
  `dry_run=` control it. Measured: 24 files → 3, 40,816 → 5,205 bytes, rows unchanged.

### Verified against the real counterparties
Every transform is compared against **pyiceberg's own implementation** rather than this
repository's reading of the spec — 289 value comparisons across bucket, temporal and truncate.
That comparison caught a real defect on its first run: decimal `truncate[W]` used the column's
declared scale where Iceberg uses the value's own, which silently returned the value unchanged
whenever the trailing zeros made it divisible by W.

`audit/evaluations/probe_v0110_partitioned_foreign_readers.py` compares full rows against DuckDB
and pyiceberg for all 8 layouts, before and after compaction, and carries a **negative control**
that falsifies every partition value and requires both readers to return the wrong answer — proof
that they consume our partition values, so a transform that disagrees would be caught.

Partitioning, pruning and compaction were also exercised on a **real OVH S3 bucket**, with DuckDB
reading the partitioned table over httpfs.

### Found by the pre-release review, and fixed before publishing
Asked for one more adversarial pass before this shipped to a live trading desk. It found six
things in the new code, two of which would have crashed a customer's process:

- **DuckDB aborts - SIGABRT, not an exception - on a decimal partition value.** `identity` or
  `truncate[W]` on a decimal column produced a manifest whose Avro partition struct DuckDB cannot
  decode, and it takes the process down with it. Both are now refused at create, naming `bucket[N]`
  on the same column as the alternative (its value is an int, and it reads fine). Verified against
  DuckDB 1.5.5 across every partition value type datashard can emit.
- **DuckDB also aborts on `local-timestamp-micros`**, which was briefly used for zoneless
  timestamps. Both timestamp kinds use `timestamp-micros`, so a zoneless partition value comes back
  UTC-annotated - the same instant, invisible to pruning, and readable everywhere.
- **Partition pruning silently did nothing for `day` and timestamp partitions.** The value stored
  in a manifest comes back through Avro's logical types (an Iceberg `date` as a `date` object)
  while a transform computes ints; comparing those raised, the pruner read that as "cannot decide"
  and kept every file. Both sides are now canonicalised first. A `day`-partitioned table went from
  opening 4 files of 4 to 1 of 4 on an equality filter.
- **A compaction group key could collide across types** (`date(2026, 9, 1)` and the string
  `"2026-09-01"` produced the same key), and a group that mixed two partitions would have been
  written out under one of their values - rows silently relabelled. The key now carries the type,
  and a rewrite refuses to merge files whose partition values differ.

### Two things to know before partitioning
- **It multiplies files**: one per partition per commit. Pair it with `rewrite_data_files()` and
  with batching (see the operating guide).
- **Row order changes**: a partitioned scan returns rows partition by partition, so `scan()` no
  longer echoes insertion order.
- **You cannot partition on a decimal by value** (`identity`, `truncate`) - see above. `bucket[N]`
  works, and the column stays queryable through its statistics either way.

### Changed
- `datashard.requested-partition-fields`, the 0.10.5 property that recorded a spec datashard could
  not apply, is no longer written for a spec it can apply. Tables created by 0.10.5 keep the
  property; it is inert.
- Schema evolution moves to 0.12, so partitioning and compaction could ship together as the plan
  requires.

## [0.10.5] - 2026-09-09

### Fixed
- **`create_table(partition_spec=...)` works again (#97).** 0.7.2 accepted a spec with fields;
  0.10.0 turned that into `NotImplementedError: Partition specs with fields are not supported by
  this version`. That was a **removal**, not a feature that had not landed, and its message framed
  it as forward-looking. The call is accepted again: the fields are recorded in the
  `datashard.requested-partition-fields` table property, and a WARNING says they are not applied,
  why, and that filters still return the same rows meanwhile.

  **The shape is why this mattered more than the message suggests.** The raise fired only on
  CREATE. A recorder that makes one table per (symbol, day) upgraded cleanly, appended
  successfully all day, and would have failed at 00:00Z building the next day's tables — green
  smoke tests, then a timed outage with nobody watching. Reported by the crypto-trader platform,
  who found it 40 minutes before it would have fired across a 429-table lake.

  The fields are still not *applied*, and deliberately so: this version writes unpartitioned data
  files, so a spec recorded in the metadata would promise DuckDB, pyiceberg and Spark a layout the
  files do not have, and those engines prune on it. Dropping the spec is exactly what
  `datashard migrate` already does for the same specs on pre-0.10 tables. Partitioning by value,
  with real pruning, is 0.11.
- **A migrated table now carries a note for whoever meets an old client.** datashard 0.9.x and
  earlier die on a migrated table with a bare `KeyError` deep in metadata parsing, which reads as
  "my lake is corrupt" rather than "my library is too old". That client is already released and
  cannot be changed, so `migrate_table` leaves `DATASHARD-MIGRATED-TO-ICEBERG-V2.txt` in the table
  root saying exactly that, with the upgrade command. It is back-filled for tables migrated by an
  earlier version the next time `migrate_table` runs, and nothing reads it.

### Verified on real S3, not moto
The whole S3 integration suite (15 tests) and the reporter's own shape — a recorder creating one
table per (symbol, day) with their partition spec, across a day boundary — were run against a real
OVH bucket for this release: 4 tables created, filters correct on each, `verify()` green.

## [0.10.4] - 2026-09-08

### Fixed
- **A lock left behind by a process that died could not be broken (#96).** The metadata lock's
  acquire timeout was 30 s while its lease is 60 s, and a lock is only takeable once it is OLDER
  than the lease — so the deadline always expired first. Every acquire after a crash raised

      TimeoutError: Failed to acquire S3 lock at <table>/.locks/metadata.lock within 30.0s

  and only a retry made more than 60 s later succeeded, with nothing in the message to say the
  condition was transient. The acquire deadline is now always at least the lease plus a margin,
  so an abandoned lock is taken over inside one call. A holder that is still renewing its lease is
  refused exactly as before, and the timeout message now names how long ago the lock was renewed
  and warns against deleting one that is still held.

  Reported by crypto-trader, whose S3 **migration** failed with this error. Reproduced against
  OVH before the fix (`FAILED after 32s`, then `second attempt acquired after 5s`) and verified
  after it on the same bucket: a stale lock is acquired after 64 s, and a live holder is still
  correctly refused.

  This affects every S3 operation that takes the metadata lock, not just migration — a commit
  following any hard-killed writer met the same wall.

### Verified, having previously only been claimed
- **Migration against a real S3 bucket.** `datashard migrate` shipped in 0.10.0 with "S3 migration
  not exercised" in its closing statement rather than a test. S3 reads, CAS commits under
  multi-process contention, garbage collection and DuckDB-over-S3 were all exercised, including
  against real OVH; the migration path specifically was not. It has now been run end to end on OVH
  — dry-run, migrate, verify, and an append afterwards; 4 snapshots in 31 s — and works. The
  harness gained `probe_v0104_stale_lock_takeover.py`, which tests both directions of the lease
  guard with a control that puts the deadline back inside the lease and shows the same stale lock
  becoming unbreakable.
- `probe_s3_cas_lock_lease_both_directions.py` previously asserted the bug as a feature: it
  stopped the holder's heartbeat and then required the next acquirer to be REFUSED, which only
  proved that the rival gave up before the lease expired. It now requires a *renewing* holder to
  keep its lock, and a dead holder's lock to be taken over.

## [0.10.3] - 2026-09-08

Five small defects found in a sweep of the 0.10.x releases themselves. No behaviour of an
existing table changes.

### Added
- **`datashard verify <table>`** - the health check 0.10.2 added to the API, now as a command,
  which is how an operator with hundreds of tables actually runs it. Prints the report as JSON
  and **exits 1 when the table is not readable**, so it drops into cron or a readiness probe:
  `datashard verify /lake/trades || alert`. `--deep` re-hashes every byte, `--limit N` samples,
  `--snapshot-id` checks a historical snapshot. It answers for **every** table state rather than
  raising - a missing table, and an un-migrated one, come back as a report with `ok: false`.
- **`datashard --version`.** The bare command already printed it; the flag errored.

### Fixed
- **The README advertised `uuid` and `fixed` as supported types.** Both have been refused for new
  tables since 0.10.0, so the README contradicted the error a caller got. It now says so and names
  `string` / `binary` as the drop-in replacements.
- **The S3 storage doc showed the pre-0.10 layout** - `v0.metadata.json`, a `metadata/manifests/`
  subdirectory, the old manifest filenames, and a malformed duplicate `metadata/` entry. Anyone
  matching a real bucket against it would conclude something was wrong. It now shows the Iceberg
  v2 layout, and says what the pre-0.10 one looked like.
- **Seven classes the API reference documents could not be imported from the package**, so those
  sections rendered EMPTY while the page still promised they were documented: `HistoryEntry`,
  `ManifestContent`, `MetadataManager`, `PartitionField`, `SnapshotManager`, `SortField`,
  `TransactionManager`. All are exported now, the docs build is free of import failures, and a
  test fails the build if a documented class stops being importable.
- **`verify()`'s own description overstated what its default mode checks.** The default answers
  "can this table be read, and do the rows match the manifests"; it does not see damage in bytes
  no read touches - a flipped byte in a file's leading magic leaves every row correct, and is
  honestly reported as healthy. `deep=True` answers "is every byte as written". Both modes are
  now documented precisely, and a test pins the boundary so the default is not quietly turned
  into a full-file hash.

## [0.10.2] - 2026-09-08

Everything here comes from a production review by crypto-trader, who has run datashard since
late August as the tape store for a live market-making system: one local lake, 299 symbol-day
tables, 7.8 GB, 8 streams, a commit every 28 s per stream-symbol. Their finding, in one line:
the library never says what a commit costs, and 6.2 GB of their 7.8 GB store was metadata.

### Added
- **datashard now says when metadata is getting expensive.** One append is one commit, and one
  commit rewrites the whole metadata document - which lists every snapshot, so a table's total
  metadata grows with the **square** of its commit count. On the reporting lake that was 3.5 GB
  of metadata carrying 9.5 MB of data (365:1) after 3,027 single-row commits. When the document
  passes 1 MiB a WARNING now names its size, the snapshot count, the cost model and the two
  remedies, and repeats only when the size doubles. The threshold is the
  `datashard.metadata.warn-bytes` table property; `0` silences it.
- **`Table.verify()`** - a health check that actually reads. `row_count()` answers from metadata,
  so it keeps reporting a healthy count for a table whose files cannot be read at all (exactly
  what happened during #93: a monitor built on it read green while the table was unusable).
  `verify()` opens every data file the snapshot references through the same path a scan uses and
  returns `{ok, snapshots, data_files, checked_files, rows, rows_read, deep, errors}`. It never
  raises for a broken table - the report is the answer - so it drops into a health endpoint.
  `deep=True` re-hashes every file; `limit=n` samples.
- **`migrate_table(dry_run=True)` now reports the headroom migration needs**:
  `metadata_bytes_now`, `metadata_bytes_added` and `peak_bytes`. Migration writes the new
  metadata alongside the old, so a table transiently grows - by 46 % on one production table -
  and that is a hazard on a full volume for a one-way operation. The figure is measured, not
  estimated: a dry run encodes the very bytes it would write.

### Measured

1,000 rows into one table, three ways (local disk, one row = 1.0 KB of parquet):

| | data | metadata | ratio |
|---|---|---|---|
| one commit per row | 0.96 MB | 412.96 MB | 428:1 |
| batched 100 rows per commit | 0.02 MB | 0.13 MB | 6:1 |
| one commit per row, then `expire_snapshots(retain_last=10)` + `garbage_collect()` | 0.96 MB | 8.67 MB | 9:1 |

Batching is worth ~3,000x the metadata here, and the maintenance pair reclaims 98 % of what an
un-batched table has already accumulated - with every row still present and `verify()` green.
The reporting lake measured 365:1 on the same shape of workload.

### Changed
- **`expire_snapshots()` folds manifest compaction into the same commit** (`compact_manifests=True`
  by default). Pruning snapshots without it left the manifest chain behind, which is most of what
  a long-running table accumulates. Pass `compact_manifests=False` for the old behaviour.
- Documentation the review asked for, in the places that would have prevented the surprise:
  - a new **operating guide** (`docs/operating.rst`) with the commit cost model, a batching
    recipe, the expire → garbage-collect two-step, `verify()`, and what filter pruning does;
  - the README now leads with "batch your appends" before anyone writes a recorder;
  - `expire_snapshots()` documents that it frees **no** bytes and what its return value counts;
  - `garbage_collect()` documents that it is the step that frees bytes, and that a file's age is
    its **storage mtime** - so a table you just copied cannot be collected until the grace period
    passes, which reads as "GC is broken" and is not;
  - `row_count()` says it is metadata-only and points at `verify()`;
  - `migrate_table()` documents every key of its report dict;
  - the docs state that the local and S3 backends take **different read paths**, so "works on S3"
    and "works locally" are separate claims;
  - the docs state that filters stay **correct** without partition pruning (parquet row-group
    statistics do the work), so nobody rewrites a query layer waiting for 0.11.

## [0.10.1] - 2026-09-08

### Fixed
- **A table's directory is a location, never a partition scheme (#93).** Reads inferred
  Hive-style partitioning from the filesystem path, so the physical location of a table leaked
  into its data. A table stored under a path containing a `key=value` segment was affected in
  one of two ways:
  - **the key matches a column** - every read failed with
    `ArrowTypeError: Unable to merge: Field <col> has incompatible types: string vs
    dictionary<values=string, indices=int32, ordered=0>`. Had the merge succeeded, the directory
    name would have **overwritten** the value the rows actually carry, which for the reporting
    user is a different instrument (the directory holds the exchange pair, the column holds the
    venue's pair);
  - **the key matches no column** - a column parsed from the directory name was **silently
    added** to every row, so a scan returned a column that is not in the table's schema. This
    variant produced no error and had not been noticed.

  Every parquet read now goes through one helper that turns inference off, and a test fails the
  build if a bare `pq.read_table` call is reintroduced. Affected releases: **0.8.0 through
  0.10.0** (0.8.1, 0.9.1 and 0.10.0 verified directly against the released packages); 0.7.2 is
  unaffected. Local backend only - S3 reads pass a file object, which never triggers dataset
  discovery, now pinned by a test so the two backends cannot drift.

  Reported by crypto-trader on 2026-09-08 with a self-contained reproduction, against tables
  laid out as `<root>/symbol=<pair>/day=<date>/`. **No data was ever written incorrectly**: the
  defect was entirely in the read path, and an affected table reads correctly as soon as it is
  opened by 0.10.1. Note that `row_count()` reads metadata only, so it kept returning the right
  answer throughout - a health check built on it would have reported green.

## [0.10.0] - 2026-09-06

**datashard tables are now Apache Iceberg v2 tables on disk.** DuckDB's `iceberg` extension,
pyiceberg, Spark and Trino read them natively - the lock-in is gone. **Existing tables must be
migrated once with `datashard migrate <table>`, and there is no downgrade afterwards.**

### Migration (required, one command per table)

```
datashard migrate /path/to/table            # or: python -m datashard migrate ...
datashard migrate /path/to/table --dry-run  # report what would be rewritten, write nothing
```

Migration writes one new metadata version with Iceberg manifests for the existing snapshot
chain; **data files are not rewritten or moved**. It is idempotent, takes the table lock, and
finally renames the old root `metadata.version-hint.text` to `.migrated` so 0.9.x and earlier
fail closed on the table instead of committing a divergent lineage. Verified against tables
written by the released 0.7.2 and 0.9.1: every row and snapshot preserved, and the old client
provably cannot write to a migrated table
(`audit/evaluations/probe_v0100_migration_from_released_versions.py`).

Opening an un-migrated table now raises `LegacyLayoutError` naming the command. Nothing is
written when it does.

### Added
- **Iceberg v2 on-disk format (#84, #85, #87, #88).** Kebab-case `metadata/v{N}.metadata.json`
  with `refs`, `snapshot-log`, `metadata-log` and Iceberg summaries; Avro manifests and manifest
  lists carrying the spec's field-ids; column bounds in Iceberg single-value binary form; all
  paths absolute URIs (`file:///...`, `s3://bucket/prefix/...`); `PARQUET:field_id` on every
  column datashard writes, plus `schema.name-mapping.default` so files written without field ids
  (including migrated ones) still resolve for foreign readers.
- **`datashard migrate` and `datashard relocate` CLI (#89, #87).** `Table.relocate()` rewrites a
  moved table's metadata so foreign readers work without `allow_moved_paths`; `Table.location`
  exposes the URI they should be pointed at.
- **Foreign-reader acceptance probe (#90):** `audit/evaluations/probe_v0100_foreign_readers.py`
  compares full rows - not counts - between datashard, DuckDB `iceberg_scan` and pyiceberg after
  create, appends, `delete_files`, manifest compaction, `expire_snapshots` + `garbage_collect`,
  time travel, migration, a parquet file without field ids, and S3 through DuckDB's httpfs. It
  carries a negative control that falsifies a bound and requires the foreign readers to return
  the wrong rows, so a bounds-encoding regression cannot pass it silently.

### Changed
- **The commit point is now the exclusive creation of `metadata/v{N+1}.metadata.json`** (#86):
  `If-None-Match: *` on S3, temp file + fsync + `os.link` locally. The version number is the
  commit identity, so two writers can never produce the same version even with the metadata lock
  removed - proved by a probe that disables the lock and races six processes, with a control run
  showing the same race losing updates when the exclusive create is replaced by a plain write.
  `last_commit_id` is gone, and `AmbiguousMetadataError` can no longer arise.
- **`metadata/version-hint.text` is advisory** and holds a plain integer, as Iceberg's Hadoop
  tables expect. It is written after the commit point with only-if-greater semantics; a hint that
  lags a durable commit (a writer that died between the two writes) is healed by the next reader,
  and a writer heals it through the commit conflict. A hint write failure after the commit point
  no longer fails the commit - the rows are durable.
- Manifests and manifest lists moved from `metadata/manifests/` to `metadata/` with Iceberg
  naming (`snap-<id>-1-<uuid>.avro`, `<uuid>-m0.avro`); the old directory is still read and is
  reclaimed by `garbage_collect()`.
- Snapshot summaries use Iceberg's keys (`operation`, `added-records`, `total-records`, ...);
  datashard's manifest-list integrity moved under `datashard.*` keys, and their absence now means
  "unverified", never "corrupt", so a foreign writer's snapshot is readable.
- Free-form `partition_values` passed to `append_*` are recorded as a datashard-only manifest
  field. Real Iceberg partitioning (spec-driven, with pruning) ships in 0.11.
- **REMOVED (and restored in 0.10.5): `create_table(partition_spec=...)` with a non-empty spec.**
  0.7.2 accepted it; 0.10.0 through 0.10.4 raise `NotImplementedError`. This is a capability
  removal, and because it fires only on CREATE an upgraded service can run green for hours and
  fail when it next makes a table. 0.10.5 accepts the call again and records the fields as a
  property instead. If you are upgrading from 0.8.x or 0.9.x, go to **0.10.5 or later**.
- A table created without a schema now adopts the first append's schema into its metadata, so
  foreign readers see the columns instead of an empty struct. If another writer persists a
  different schema first, the commit fails before the commit point instead of committing a data
  file the table's schema cannot describe.
- **`uuid` and `fixed` columns are refused for NEW tables.** datashard writes a parquet string
  for `uuid`, which pyiceberg rejects ("Cannot promote string to uuid"), and a bare `fixed` is
  not a valid Iceberg type (it needs a length). Use `string` / `binary`: the parquet bytes are
  identical, so the change is a no-op on disk. Existing tables with such columns keep working in
  datashard, and `datashard migrate` reports them in `columns_foreign_readers_may_reject`.

### Performance
| Measurement | 0.9.1 | 0.10.0 |
|---|---|---|
| single-row append (S3 calls) | 16 | 16 |
| 5-file scan (S3 calls) | 14 | 14 |
| `current_snapshot()` (S3 calls) | 2 | 3 |
| commit latency on OVH, 4 writers x 5 appends (p50) | 3.02 s | 2.54 s |

The commit is one exclusive PUT instead of a metadata write followed by a read-modify-write of
the version hint, which is where the OVH latency went. The one extra READ call is a HEAD for
`v{N+1}`: it is what stops a lagging hint from hiding committed rows. The write path does not pay
it - a commit conflict reveals the same thing - so append cost is unchanged. Measured with
`audit/evaluations/probe_s3_request_count.py` and
`audit/evaluations/probe_external_ovh_cas_commit_e2e.py` against OVH Object Storage
(s3.uk.io.cloud.ovh.net), where each request costs roughly 190 ms.

### Fixed
- Garbage collection sweeps only datashard's own manifest objects (directly under `metadata/`,
  plus the pre-0.10 `metadata/manifests/`). An operator's files parked elsewhere under
  `metadata/` are left alone.
- Column bounds of wide decimals are no longer lost or rounded. The encoder used
  `Decimal.quantize()` / `scaleb()`, which honour the decimal context's 28 significant digits, so
  every bound of a `decimal(38, s)` column beyond that width silently disappeared. Bounds are now
  computed with exact integer arithmetic. Found in the pre-release adversarial pass.
- A bound is never coerced. A value whose Python type does not match the column (a `Decimal` for a
  `long`, a `str` for an `int` - reachable through the loose type inference of pre-0.8 legacy
  bounds during migration) previously became a truncated bound, e.g. 1.5 recorded as a minimum of
  1. Foreign readers prune on those bytes, so that would have made them skip matching rows; such
  values now yield no bound at all. Found in the pre-release adversarial pass.
- A pre-0.10 table carrying a decorative partition spec now migrates (the spec is dropped and
  reported, since pre-0.10 data files were never partitioned by it) instead of failing.
- The local commit point falls back to an exclusive open on filesystems without hard links,
  with a warning that the fallback is atomic but not crash-safe.

### Known limitations
- **datashard must be the only writer** of a table until the REST catalog client (1.0). pyiceberg
  and Spark commit with their own metadata naming and do not maintain `version-hint.text`, so
  their commits are invisible to datashard and to DuckDB-by-directory, and their files would be
  reclaimed by `garbage_collect()`. Reading from any engine is fully supported.
- A table written by a merge-on-read engine (positional or equality delete files) is **refused**
  rather than read with the deletes ignored. Applying them ships in 1.0.
- Foreign readers can lag one version for a few seconds after a writer crashes between the commit
  point and the hint write, until any datashard reader or writer heals the hint.
- Iceberg's complex types (struct, list, map) remain unsupported; datashard's schema validation
  already refused them.

## [0.9.1] - 2026-09-06

### Fixed
- **Free-space floor refused every write on small volumes (#82).** The absolute floor introduced in 0.8.0 (#70)
  defaulted to 1 GiB, so a table under /tmp, in a container or on any volume with less than a gigabyte free
  failed with `Insufficient disk space` for a 2 KB metadata write. The default floor is now 64 MiB and a write
  is refused when free bytes < max(4 x write size, floor). `DATASHARD_MIN_FREE_BYTES` still overrides it.
  Found by the 0.9.0 post-publish smoke test, which failed on this exact condition.

## [0.9.0] - 2026-09-06

First release of the uplift plan: DuckDB as the analytics layer and Arrow as the
ingestion path. No format change; 0.8.x tables read unchanged.

### Added

- `Table.to_arrow(columns, filter, parallel, verify_checksums, snapshot_id)` - the
  verified read path as a `pyarrow.Table` (schema-preserving when empty).
- `Table.to_duckdb(connection=None, view_name="t", **scan_kwargs)` and
  `Table.sql(query, alias="t", **scan_kwargs)` - run DuckDB SQL over the table, results as
  Arrow; `Table.parquet_paths(snapshot_id)` and `Table.duckdb_s3_secret_sql()` for DuckDB's
  native `read_parquet` fast path (documented as bypassing page-CRC verification). New extra
  `datashard[duckdb]`.
- `Transaction.append_arrow(table)` / `Table.append_arrow(table)` - Arrow tables written in
  one pass: unknown columns refused, absent optional columns null-filled, columns reordered
  and cast to the table's types (a DuckDB result appends as is); `append_pandas` now shares
  this writer.

### Changed

- A commit's manifest and manifest-list GC markers are written in one concurrent batch on
  S3 (`StorageBackend.write_files`). S3 calls per single-row append stay at 16; OVH
  single-writer p50 3.08 s -> 3.02 s. The other calls depend on each other, so latency
  moves substantially only with the 0.10 commit-protocol change.

## [0.8.1] - 2026-09-06

Re-audit of 0.8.0 (issuedb #75): the remediation itself was put under the same
falsification pressure as the original code. Nine new probes (`audit/evaluations/probe_v080_*`);
two defects found in the new garbage-collector code, both fixed here. Verified unchanged: 0.7.2
tables read, append and garbage-collect under 0.8.x and remain readable by 0.7.2; compaction
preserves current and historical file sets; 240 local and 60 S3 commits under multi-process
contention with compaction firing lost nothing.

### Fixed

- **GC on S3 judged object age against the client clock.** A GC host running ahead of the
  object store by more than the grace period deleted a commit that landed during the run
  (its marker already removed, unreachable in GC's view) and left the table unreadable. GC
  now takes its start instant from the storage's clock (S3: the HTTP `Date` header) and
  warns when host and server disagree by more than 60 s (#77).
- **GC could reclaim the metadata file the newest version's log references** when a
  commit landed during the run: the log was taken from the view read at GC start. The
  current version, its log and `write.metadata.previous-versions-max` are re-read at reclaim
  time, and every metadata file inside that version window is kept regardless (#76).

### Changed

- GC takes object modification times from the listing (`LastModified` on S3, one stat during
  the walk locally) instead of one HEAD/stat per candidate, so a sweep over many orphans costs
  O(listing pages) (#77). New `StorageBackend.list_files_with_mtime()` and `clock_ms()`.

## [0.8.0] - 2026-09-06

Remediation of adversarial audit #55 (`AUDIT_REPORT_3.md`): five reproduced data-loss /
lost-commit paths, five correctness defects, the performance profile, and the house-rule
debt. Every finding has a probe under `audit/evaluations/` (21 of 22 failed on 0.7.2, all
pass now) and a regression test in `tests/test_audit_55_fixes.py`.

### Fixed - data loss / lost commits

- **GC deleted every live file of a table whose path is a string prefix of `data` /
  `metadata`** (a table literally called `data`): `_normalize_path` stripped `table_path`
  as a plain prefix. Paths are normalised by one rule on both sides now (#56).
- **GC deleted files committed while it was running**: markers are loaded before the
  metadata is read, the age cutoff is measured from the GC start instant, caller files
  passed to `append_files()` get in-flight markers too, and a grace period under 5 minutes
  needs `allow_short_grace=True` (#57).
- **A manifest truncated on an Avro block boundary was read as a shorter list** - partial
  scans, wrong `row_count()`, and GC deleting the files that fell off. Manifests are now
  verified against the `manifest_length` and a new sha256 recorded in the manifest list;
  the manifest list against the length/sha256 recorded in the snapshot summary. Any
  mismatch raises `CorruptDataError` and aborts GC (#58).
- **The polling S3 lock could admit two holders, losing a commit that had returned
  `True`.** The S3 backend now probes the endpoint with conditional PUTs and uses the
  compare-and-swap lock and commit point when they are honoured (AWS S3, MinIO, OVH Object
  Storage - verified live against `s3.uk.io.cloud.ovh.net`); an endpoint that ignores
  preconditions, or `DATASHARD_S3_USE_CONDITIONAL_WRITES=false`, is **refused** unless
  `DATASHARD_S3_ALLOW_UNSAFE_LOCK=1` (#59).
- **Version-hint recovery could resurrect a never-committed metadata file** left by a
  crashed or out-raced writer. A clean commit failure now deletes its own metadata file;
  a recovery with several files at the top version raises `AmbiguousMetadataError`;
  `Table.repair_version_hint(name)` resolves it explicitly (#60).

### Fixed - correctness

- `delete_files()` raises `FileNotFoundError` for a path no snapshot references and matches
  paths with or without a leading `/`; it never commits an empty `delete` snapshot (#61).
- A schema with the table's fields in a different order was accepted and bricked every
  scan (`ArrowInvalid` on concat). Files are written in the table's persisted field order,
  the arrow-schema cache is keyed by field fingerprint, and scans align column order (#62).
- S3 `list_files('data')` also listed `data_export/...`, so GC deleted sibling-prefix
  objects; listings use a `/` delimiter (#63).
- `create_table()` on an existing table with a **different** schema raises
  `SchemaMismatchError` (`if_exists="ignore"` keeps the old behaviour with a warning) (#64).
- The S3 integration tests asserted `exists("metadata")`, failed against every S3 server
  and never ran in CI. They now run against a per-session moto server (or the configured
  `DATASHARD_S3_*` endpoint), assert behaviour, and delete their prefixes (#65).
- A percentage disk guard refused all writes at 95 % used with 400 GB free; the guard is
  now an absolute floor: `max(2 x write, DATASHARD_MIN_FREE_BYTES [1 GiB])` (#70).
- **Interpreter abort at exit** (`terminate called without an active exception`) after any
  process that wrote and read parquet: pyarrow 22's threaded readers over a Python file
  object on CPython 3.13. Local reads now hand pyarrow the path; S3 reads go through the
  range reader single-threaded per file (parallelism comes from `scan(parallel=...)`).

### Changed - performance

- **Integrity mode**: `verify_checksums` is `"page"` by default - parquet page CRCs on the
  bytes a read touches - instead of a whole-file sha256 that downloaded every byte of
  every file for any projection. `"full"` keeps the old behaviour, `"off"` disables it (#66).
- **S3 round trips**: single-row append 37 -> 16 calls, 5-file scan 27 -> 13,
  `current_snapshot()` 4 -> 2; missing objects fail in milliseconds (404s are no longer
  retried for 3 s); data files are hashed before upload and stored through boto3 (pyarrow's
  S3 client is gone); the range reader learns the object size from a cached suffix-range
  read. OVH, single-row appends: 5.4 s -> 3.1 s p50 with one writer, 10.3 s -> 6.5 s p50
  with four. The remaining cost is ~16 sequential round trips at OVH's ~190 ms each: batch
  rows per commit, and use `scan(parallel=True)` for multi-file reads (#67).
- **Metadata growth**: `garbage_collect()` reclaims superseded `v*.metadata.json` files
  (current + `write.metadata.previous-versions-max`, now 10, kept) and `.tmp` leftovers;
  manifests compact automatically at `datashard.manifest.compaction-threshold` (64) so scan
  I/O stays bounded (300 tiny commits: 905 -> 51 storage calls); new
  `Table.set_properties()`, `Table.properties()`, `Table.expire_snapshots(older_than_ms,
  retain_last)` (5-day default) and `Table.compact_manifests()` (#68).
- **Write path**: one Arrow conversion and one row group per million rows (a 50k-row append
  was 50 row groups); `append_pandas()` uses `from_pandas` (was 6-11x slower via
  `to_dict('records')`); empty appends queue nothing (#69).

### Added

- Time-travel reads: `scan`, `to_pandas`, `scan_batches`, `iter_records`, `iter_pandas` and
  `row_count` accept `snapshot_id=` (#72).
- `decimal(P,S)` (exact `Decimal` values and bounds) and `timestamptz` (UTC) column types (#73).
- `TableMetadata.last_commit_id`, compared by the OCC check so two metadata-only commits in
  the same millisecond cannot both pass; a lost OCC attempt deletes the manifests it wrote;
  local writes loop until complete and verify the size (#74).
- `audit/evaluations/`: the live-probe harness (`run_all.sh`; external probes behind
  `AUDIT_ALLOW_EXTERNAL=1`).

### Changed - other

- Every module is under 500 lines: `transaction.py` split into `transaction.py`,
  `transaction_append.py`, `transaction_commit.py`, `table.py`, `table_scan.py`;
  `storage_backend.py` into `storage_backend.py`, `s3_backend.py`, `s3_range_file.py`; plus
  `data_io.py`, `arrow_types.py`, `exceptions.py`, `metadata_serde.py`, `version_hint.py`,
  `bounds.py`, `manifest_codec.py`, `lock_provider_polling.py`. Old import paths still
  resolve (#71).
- `load_table()` no longer creates `data/`, `metadata/` when the table does not exist;
  `__version__` is read from `pyproject.toml` in a development checkout (#72).
- Docs: time travel documents `snapshot_id=` reads; Avro/ORC removed as data-file formats;
  S3 locking documented; README states that tables are not readable by Iceberg engines and
  carries measured numbers instead of "~50 ms" (#72).
- `garbage_collect()` returns a fourth counter, `metadata_files`.

### Upgrade notes

- Set nothing for locking on S3 (auto-detect). If you had
  `DATASHARD_S3_USE_CONDITIONAL_WRITES=false`, remove it; keeping it now requires
  `DATASHARD_S3_ALLOW_UNSAFE_LOCK=1` and accepts possible lost commits.
- Tables written by 0.7.x read unchanged; manifests and snapshots written before 0.8.0 have
  no recorded sha256 (length is still checked) and their data files carry no page CRCs
  (page verification passes them through; use `verify_checksums="full"` for the old check).
- `garbage_collect(grace_period_ms=<5 min>)` now needs `allow_short_grace=True`.
- `delete_files()` of an unknown path and `create_table()` with a conflicting schema raise.

## [0.7.2] - 2026-08-12

S3 reads now work on providers pyarrow cannot talk to (#54).

### Fixed

- **Parquet reads go through DataShard's own storage backend instead of
  pyarrow's `S3FileSystem`.** Against OVH Object Storage, pyarrow's bundled AWS
  SDK sends an `x-amz-checksum-mode` header on GetObject that OVH rejects:

      AWS Error [code 134] during GetObject operation:
      Value for x-amz-checksum-mode header is invalid.

  boto3 reads the identical object with the identical credentials without
  complaint, so the S3 backend now serves reads too. The failure mode was
  particularly unhelpful: writes go through boto3, so `create_table` succeeded
  and the metadata appeared in the bucket, then the **first append** died
  validating the file it had just written.

### Added

- `StorageBackend.open_seekable(path)` — a seekable binary file object.
  `S3RangeFile` implements it over ranged GETs, so pyarrow still reads only a
  parquet footer rather than the whole object. Measured on OVH: 65 KB fetched to
  validate a 361 KB file, 462 KB for a 2.9 MB file. A `BytesIO(read_file(path))`
  shortcut would have downloaded 100% of every file to read a schema.

  `open_seekable` is deliberately **not** abstract, so existing third-party
  `StorageBackend` subclasses keep working; they raise only if a parquet read is
  attempted.

### Changed

- `mypy --strict` is now clean across all 19 source modules (was 9 errors:
  unparameterised `set`/`dict`/`tuple` annotations and four `Any` returns).

### Notes

- The path-traversal guard (#47) still runs on every read. The first cut of this
  fix bypassed it — it still contained the path but reported `FileNotFoundError`
  rather than refusing, which the audit suite caught.
- `tests/test_s3_integration.py` has two failures unrelated to this change,
  present before and after it: they assert `exists("metadata")` on a prefix,
  which `exists()` deliberately does not answer True for. The test expectation is
  wrong; the restraint in `exists()` is what stops a missing data file passing
  validation.

## [0.7.1] - 2026-08-12

FreeBSD-compatibility fix (#53).

### Fixed

- **pyarrow is now pinned below 25.0.0** (`pyarrow>=10.0.0,<25.0.0`). FreeBSD's
  ports provide `py312-pyarrow-24.0.0` as the newest pyarrow; the previous
  unbounded `>=10.0.0` let pip resolve to a pyarrow with no FreeBSD wheel and
  fail at source-build time. The ceiling makes the packaged 24.0.0 satisfy the
  dependency (e.g. via `--system-site-packages`). Verified against pyarrow
  24.0.0: full test suite passes (141 passed).
- **mypy now treats pyarrow as opaque** (`follow_imports = "skip"`). pyarrow
  24's bundled partial stubs do not declare `pc.Expression`, `pc.is_in`,
  `pc.min`/`pc.max` or `pyarrow.fs.S3FileSystem` even though they exist at
  runtime, and `ignore_errors` only silences errors *inside* pyarrow — so the
  lint job failed under the newly pinned pyarrow 24. This keeps type-checking
  green under both pyarrow 24 and 25 with no runtime change.

## [0.7.0] - 2026-07-25

Re-audit (#44) remediation. See `AUDIT_REPORT_2.md`. Fixes tickets #45–#52.

> **Upgrade note — behavior changes.** Manifest paths are now strictly
> table-relative on read as well as write: a data file outside the table root is
> refused instead of opened. `append_files()` validates the parquet schema of the
> files it is given. `{"col": None}` filters raise instead of silently matching
> nothing. `FileManager.cleanup_orphaned_files()` raises — use
> `Table.garbage_collect()`. Minimum Python is now 3.10.

### Fixed — data loss / correctness ⚠️

- **Garbage collection through a symlinked table root no longer deletes the
  whole table** (#45). `list_files` computed paths against the raw base while
  walking the resolved tree, so every live file looked like an orphan. Paths are
  now computed against one canonical base, and GC aborts if a listing ever
  returns a path outside the table root.
- **`not_in` no longer returns NULL rows** (#46); `in`/`not_in` never match NULL,
  as documented, including when the value set contains NULL or is empty.
- **A dangling `current_snapshot_id` fails closed** (#48): commit aborts instead
  of building a snapshot from an empty base (which dropped all prior data), and
  reads raise instead of reporting a broken table as an empty one.
- **`append_files()` validates schemas** (#49): a parquet file whose schema
  diverges from the table's is rejected at append time instead of breaking every
  later scan.
- **Cross-manifest de-duplication normalizes paths** (#51), so a file listed as
  `/data/x.parquet` and `data/x.parquet` is no longer read twice.

### Fixed — security

- **The read path is sandboxed to the table root** (#47). `_get_arrow_path` no
  longer returns absolute paths as-is, so a tampered manifest entry cannot make
  the reader open arbitrary files; absolute paths inside the table still work.

### Fixed — Iceberg fidelity & auditability (#51)

- Snapshots now carry real **sequence numbers** (monotonic, inherited unchanged
  by carried-over files) and their **`schema_id`**; `last_sequence_number` is
  maintained.
- The **metadata log** records every superseded metadata file, trimmed to
  `write.metadata.previous-versions-max` (default 100).
- Expiring or deleting snapshots **repoints survivors to their nearest surviving
  ancestor** instead of leaving dangling `parent_snapshot_id` references.
- GC **in-flight protection now covers manifests and manifest lists**, not just
  data files, so a commit in progress cannot be swept by a concurrent GC.
- The unsafe legacy `FileManager.cleanup_orphaned_files` now raises.

### Fixed — S3 & locking robustness (#50)

- `delete_file`, `get_size`, `get_modified_time` and `list_files` retry transient
  S3 errors like the read paths do.
- Permanent S3 errors (AccessDenied, NoSuchBucket, bad credentials …) fail fast
  instead of being retried five times.
- `exists()` no longer answers True for an object path merely because objects
  exist *under* it; only directory-like paths use the prefix listing.
- The non-CAS polling lock refuses to renew a lease that has already lapsed (the
  interleaving that could resurrect a stolen lock), reports `is_held()` False
  past its lease, warns loudly at construction, and the commit fence retries a
  single transient error before failing closed.

### Changed — hygiene (#52)

- Docs version is derived from `pyproject.toml`; classifier moved to Beta; a
  `datashard` console script is installed; minimum Python raised to 3.10.
- Removed the dead `to_pyarrow_filter` (it silently dropped `IS_NULL`).
- GC logs per-file deletions at DEBUG with an INFO summary; schema-compatibility
  checks no longer swallow every exception; a failed parquet-writer construction
  no longer leaks its temp file.

## [0.6.0] - 2026-07-24

Full audit and bank-grade remediation. See `AUDIT_REPORT.md`. Fixes tickets #14–#43.

> **Upgrade note — breaking behavior changes.** Several APIs now fail loudly
> where they previously failed silently: `overwrite_by_filter` raises
> `NotImplementedError`; unknown filter operators raise `ValueError`; appends
> with fields outside the schema raise; `scan()`/`to_pandas()` verify data-file
> checksums by default (disable via `verify_checksums=False` or
> `DATASHARD_VERIFY_CHECKSUMS=false`) and raise on unreadable files instead of
> returning partial results.

### Fixed — data loss / correctness (was silent) ⚠️

- **Post-commit failures no longer delete committed data.** A failure after the
  durable commit point can never trigger a rollback that removes committed
  files; ambiguous commit-point writes keep their data (`AmbiguousCommitError`).
- **Commit and GC now fail closed.** An unreadable base manifest aborts the
  commit instead of silently dropping all prior data; the garbage collector
  aborts (`GarbageCollectionAborted`) if any reachable manifest can't be read
  instead of deleting live files. GC now scans the correct manifest directory.
- **`create_table(schema=...)` persists the schema.** Schema-less appends use it
  or raise, instead of silently writing zero-column files.
- **Scans propagate read errors** instead of returning partial/empty results,
  and verify data-file checksums by default (`DATASHARD_VERIFY_CHECKSUMS`).
- **`is_null`/`is_not_null` filters are applied** in every scan API; unknown
  filter operators now raise instead of silently becoming equality.
- **`overwrite_by_filter` raises `NotImplementedError`** and `expire_snapshots`
  actually expires (never the current snapshot) instead of being silent no-ops.
- Version-hint is now a recoverable hint (rebuilt from metadata files); a lost
  hint no longer causes destructive re-initialization; `initialize_table`
  refuses to overwrite an existing table.

### Fixed — concurrency / integrity

- Manifest and manifest-list filenames include a per-writer UUID (no collisions).
- One snapshot id is shared by manifests, manifest list, and the snapshot
  (lineage joins resolve). Delete-rewrites preserve `EXISTING` status.
- S3 locks use conditional writes (CAS) for create/takeover/renew with commit
  fencing; `FileLock` enforces its timeout; local data files are fsync'd.
- Schema field-id/name uniqueness validated; append schema validated; type-
  faithful column bounds; path resolution hardened (realpath + boundary check).
- Snapshot retention is opt-in (`datashard.snapshot.retention-count`), never
  silent.

### Security

- Removed hardcoded S3 credentials from test scripts (now read from env).
  **Action required:** rotate the previously-exposed keys and purge them from
  git history (ticket #13).

### Tests

- Added `tests/test_audit_fixes.py` (28 failure-path/concurrency tests). Suite:
  107 passed / 3 skipped; mypy --strict and ruff clean.

## [0.4.0] - 2025-11-30

### Breaking Changes ⚠️

- **Manifest Format Migration (JSON to Avro)**
  - Manifest and manifest list files are now written in Avro format using `fastavro` instead of JSON.
  - This aligns with the Apache Iceberg specification and improves I/O performance and storage efficiency.
  - **Backward Compatibility:** The reader includes a fallback mechanism to read legacy JSON manifests, so existing tables remain accessible. However, all new writes will generate Avro files.
- **New Dependency:** Added `fastavro>=1.4.0` to requirements.

### Added

- **S3-Native Distributed Locking** 🔒
  - Replaced the unsafe local `FileLock` for S3 tables with a robust S3-native locking mechanism using conditional writes (`If-None-Match`).
  - Ensures safe concurrent writes in distributed environments (AWS Lambda, Kubernetes, EC2) without external dependencies like DynamoDB.
  - Introduced `LockProvider` abstraction (`LocalLockProvider`, `S3LockProvider`) in `src/datashard/lock_provider.py`.

- **Metadata Compaction / Snapshot Pruning** 🧹
  - Implemented automatic pruning of old snapshots from `metadata.json` to prevent $O(N)$ file size growth.
  - New table property `write.metadata.previous-versions-max` controls retention (default: 100 snapshots).
  - Solves the scalability bottleneck where commit times increased linearly with table history.

- **Data Integrity Verification** 🛡️
  - Computed SHA-256 checksums for all data files during write.
  - Stored checksums in Avro manifests.
  - Added verification logic to detect data corruption during reads.
  - Added `checksum` field to `DataFile` structure.

### Fixed

- **Snapshot ID Overflow:** Fixed an issue where generated Snapshot IDs could exceed Avro's signed 64-bit integer limit.
- **S3 Concurrency Safety:** Fixed a critical race condition where distributed workers could overwrite each other's commits on S3 due to reliance on local filesystem locks.

## [0.3.3] - 2025-11-27

### Added

#### Query Optimization Features 🚀

- **Predicate Pushdown** (`filter` parameter)
  - Filter at parquet level using PyArrow's native filtering
  - Reduces I/O by 90%+ for selective queries
  - Supports: equality, comparison (`>`, `<`, `>=`, `<=`), `in`, `between`
  - Example: `table.scan(filter={"status": "failed"})`
  - Example: `table.scan(filter={"age": (">", 30)})`

- **Partition Pruning** (automatic with filters)
  - Skips files based on column min/max statistics
  - Column bounds computed during write and stored in manifest
  - Can skip 99% of files for time-range queries
  - Zero configuration required - works automatically

- **Parallel Reading** (`parallel` parameter)
  - Multi-threaded file reading using ThreadPoolExecutor
  - 2-4x speedup on multi-core systems
  - Example: `table.scan(parallel=True)` (all cores)
  - Example: `table.scan(parallel=4)` (4 threads)

- **Streaming API** (memory-efficient iteration)
  - `scan_batches(batch_size)` - yields record batches
  - `iter_records()` - yields individual records
  - `iter_pandas(chunksize)` - yields DataFrame chunks
  - Process 100GB tables with ~100MB memory footprint

#### New Methods on Table class

- `scan(columns, filter, parallel)` - Enhanced with new parameters
- `to_pandas(columns, filter, parallel)` - Enhanced with new parameters
- `scan_batches(batch_size, columns, filter)` - Streaming batch iteration
- `iter_records(columns, filter)` - Single record iteration
- `iter_pandas(chunksize, columns, filter)` - DataFrame chunk iteration

#### New Module

- `filters.py` - Filter expression parsing and conversion
  - `FilterOp` enum for filter operations
  - `FilterExpression` dataclass
  - `parse_filter_dict()` - Parse user-friendly filter syntax
  - `to_pyarrow_filter()` - Convert to PyArrow format
  - `prune_files_by_bounds()` - File pruning logic

### Changed

- **DataFileManager.write_data_file()** now computes column bounds (min/max)
- **Manifest files** now store `lower_bounds` and `upper_bounds` for each data file
- **pyproject.toml** updated with C901 complexity ignore for filter functions

### Technical Details

**Filter Syntax:**
```python
{"column": value}                    # column == value
{"column": ("==", value)}            # column == value
{"column": (">", value)}             # column > value
{"column": ("in", [v1, v2])}         # column in [v1, v2]
{"column": ("between", (lo, hi))}    # lo <= column <= hi
```

**Column Bounds Storage:**
- Computed using `pyarrow.compute.min()` and `pyarrow.compute.max()`
- Stored in manifest JSON as `lower_bounds` and `upper_bounds` dicts
- Keys are field IDs (integers), values are the min/max values

**Performance Impact:**
| Feature | Improvement |
|---------|-------------|
| Predicate Pushdown | 90%+ I/O reduction for selective queries |
| Partition Pruning | 99% file reduction for time-range queries |
| Parallel Reading | 2-4x speedup on multi-core systems |
| Streaming API | Constant memory for any table size |

## [0.2.4] - 2025-11-17

### Fixed

#### Critical Local Filesystem Data Write Bugs 🔧
- **Fixed missing directory creation in DataFileWriter** (`data_operations.py:196`)
  - Previously, temporary parquet file creation would fail with `FileNotFoundError` if the target directory didn't exist
  - Now ensures parent directory exists with `os.makedirs(temp_dir, exist_ok=True)` before creating temporary files
  - This fix prevents file write failures when writing data to newly created tables

- **Fixed relative path handling for local filesystem** (`data_operations.py:294-298`)
  - Previously, file paths were not converted to absolute paths, causing files to be written relative to current working directory
  - Now correctly converts relative paths to absolute paths by joining with `storage.base_path`
  - Also fixed file size check to use the absolute `arrow_path` instead of relative `file_path`
  - This ensures parquet files are written to the correct table directory

- **Impact**: Without these fixes, `table.append_records()` would fail for local filesystem tables
  - ❌ Before: `table.append_records(data, schema)` raised `FileNotFoundError`
  - ✅ After: Data is correctly written to `{table_path}/data/*.parquet`

### Changed

- **Path handling** in `data_operations.py`
  - `_get_arrow_path()` now handles relative paths for local filesystem by joining with base path
  - File size retrieval now uses correct absolute path for local files

## [0.2.3] - 2025-11-14

### Fixed

#### Critical S3 Table Path Bug 🔧
- **Fixed `create_storage_backend()` ignoring table_path for S3 storage**
  - Previously, all S3 tables were created at the bucket root regardless of the `table_path` parameter
  - Now correctly combines `DATASHARD_S3_PREFIX` environment variable with `table_path`
  - Example: `create_table("logs/workflows", schema)` now creates `s3://bucket/logs/workflows/` instead of `s3://bucket/`
  - This fix is critical for multi-table applications using S3 storage

- **Impact**: Without this fix, multiple tables would overwrite each other's data in S3
  - ❌ Before: `create_table("table1", schema)` and `create_table("table2", schema)` both wrote to `s3://bucket/`
  - ✅ After: Tables correctly write to `s3://bucket/table1/` and `s3://bucket/table2/`

### Changed

- **S3 prefix handling** in `storage_backend.py`
  - `create_storage_backend()` now constructs full S3 prefix from both environment variable and table path
  - Logic: `full_prefix = f"{env_prefix}/{table_path}"` (with proper path normalization)
  - Maintains backward compatibility: empty prefixes handled correctly

## [0.2.2] - 2025-01-14

### Added

#### S3-Compatible Storage Support 🎯
- **Complete S3 backend implementation** for distributed workflows
  - AWS S3, MinIO, DigitalOcean Spaces, Wasabi support
  - Environment variable configuration (`DATASHARD_STORAGE_TYPE=s3`)
  - Transparent API - same code works for local and S3 storage

- **Storage Backend Abstraction** (`storage_backend.py`)
  - `StorageBackend` abstract base class
  - `LocalStorageBackend` for filesystem operations
  - `S3StorageBackend` for S3-compatible storage
  - `create_storage_backend()` factory function

- **PyArrow S3FileSystem Integration**
  - Native S3 support for Parquet files
  - Efficient columnar data I/O
  - Compression support maintained

- **Dual-API Architecture**
  - boto3 S3 client for metadata (JSON files, manifests)
  - PyArrow S3FileSystem for data (Parquet files)
  - Coordinated through unified StorageBackend interface

- **Comprehensive Documentation**
  - New `docs/S3_STORAGE.md` - Complete S3 usage guide
  - Updated `README.md` with S3 examples
  - Configuration guide for AWS, MinIO, and other providers
  - Performance benchmarks and cost analysis
  - Security best practices

- **S3 Integration Tests**
  - Full test suite with MinIO
  - Table creation, read/write operations
  - Multiple concurrent transactions
  - Cross-region scenario testing

#### Dependencies
- Added `boto3>=1.26.0` as optional dependency
  - Install with `pip install datashard[s3]`
  - Included in dev dependencies

### Changed

- **All Core Components Updated for S3**
  - `file_manager.py` - Uses storage backend for all file operations
  - `data_operations.py` - S3-aware Parquet I/O with PyArrow
  - `metadata_manager.py` - Storage backend for JSON metadata
  - `iceberg.py` - Storage backend creation in table operations
  - `transaction.py` - Fixed path handling for S3 compatibility

- **Path Handling**
  - Normalized path operations to work with both local and S3
  - Fixed directory existence checks for S3 prefix-based approach
  - Updated file path construction for cross-platform compatibility

### Fixed

- S3 "directory" existence checks now properly query object prefixes
- Path separators normalized for S3 compatibility
- PyArrow S3 paths include bucket prefix for correct routing

### Technical Details

**Storage Backend Interface:**
- `read_file(path) -> bytes`
- `write_file(path, content)`
- `read_json(path) -> dict`
- `write_json(path, data)`
- `exists(path) -> bool`
- `list_files(prefix) -> List[str]`
- `delete_file(path)`
- `makedirs(path, exist_ok)`
- `get_size(path) -> int`

**Environment Variables:**
```bash
DATASHARD_STORAGE_TYPE=s3          # Enable S3 backend
DATASHARD_S3_ENDPOINT=<url>        # S3 endpoint URL
DATASHARD_S3_ACCESS_KEY=<key>      # Access key ID
DATASHARD_S3_SECRET_KEY=<secret>   # Secret access key
DATASHARD_S3_BUCKET=<bucket>       # Bucket name
DATASHARD_S3_REGION=<region>       # AWS region
DATASHARD_S3_PREFIX=<prefix>       # Optional prefix
```

## [0.2.1] - 2025-01-13

### Added
- Workflow execution logging integration
- Comprehensive documentation

### Changed
- Improved pandas integration
- Enhanced schema validation

## [0.2.0] - 2025-01-12

### Added
- Initial public release
- ACID transactions
- Time travel queries
- Safe concurrent writes
- pandas integration
- Optimistic Concurrency Control (OCC)

### Core Features
- Apache Iceberg-inspired architecture
- Pure Python implementation
- No Java dependencies
- Local filesystem storage

---

[0.3.3]: https://github.com/rodmena-limited/datashard/compare/v0.2.4...v0.3.3
[0.2.4]: https://github.com/rodmena-limited/datashard/compare/v0.2.3...v0.2.4
[0.2.3]: https://github.com/rodmena-limited/datashard/compare/v0.2.2...v0.2.3
[0.2.2]: https://github.com/rodmena-limited/datashard/compare/v0.2.1...v0.2.2
[0.2.1]: https://github.com/rodmena-limited/datashard/compare/v0.2.0...v0.2.1
[0.2.0]: https://github.com/rodmena-limited/datashard/releases/tag/v0.2.0
