Operating a datashard table
===========================

Everything here comes from running datashard in production. Read the first section
before you write a recorder; it is the one that costs real money if you meet it by
surprise.

.. _commit-cost:

What a commit costs
-------------------

**One append is one commit, and one commit rewrites the table's whole metadata
document.** That document lists every snapshot the table has, so it grows with the
number of commits — and because each commit writes a fresh copy, the metadata a table
accumulates grows with the **square** of the commit count.

A production recorder that appended one row every 28 seconds for a day, per symbol,
measured this on a single table::

    *.parquet    3,027 files      9.5 MB   <- the data, mean 3.3 KB per file
    *.avro      12,104 files  1,508.6 MB
    *.json       3,029 files  1,962.0 MB   <- one per commit, mean 648 KB

9.5 MB of data carried by 3.5 GB of metadata. Nothing was wrong with the table; that
is simply what 3,027 commits cost.

Since 0.10.2 datashard tells you while it is happening: when the metadata document
passes 1 MiB, a WARNING names the size, the snapshot count, the cost model and the two
remedies, and repeats only when the size doubles. Set the
``datashard.metadata.warn-bytes`` table property to move the threshold, or ``0`` to
silence it.

**Batch your appends.** The fix is one transaction per batch instead of one per row:

.. code-block:: python

   # one commit per row: 3,027 commits a day, and the cost above
   for row in stream:
       table.append_records([row], schema)

   # one commit per batch: same rows, ~1 % of the metadata
   buffer = []
   for row in stream:
       buffer.append(row)
       if len(buffer) >= 5_000:          # or every N seconds - whichever your latency budget allows
           table.append_records(buffer, schema)
           buffer.clear()

For several operations in one atomic commit — appends plus a delete, or appends across
calls — use a transaction directly:

.. code-block:: python

   with table.new_transaction() as tx:
       tx.append_data(morning, schema)
       tx.append_data(afternoon, schema)
       tx.commit()                        # ONE snapshot, one metadata write

Every row group is written per data file, so a batch also produces bigger, faster-
scanning parquet files. A commit is atomic whatever its size: a batch is not a
durability trade-off.

**If you have to commit often, limit the number of snapshots.** A table that commits once
every 5 seconds makes 17,280 commits a day. We measured its metadata document at 13.5 MB
after the first day and 31 MB after 56 hours, when a single append took 1.58 seconds. The
table property ``datashard.snapshot.retention-count`` stops that growth, because each commit
then drops the snapshots above the limit:

.. code-block:: python

   with table.new_transaction() as tx:
       tx.set_properties({"datashard.snapshot.retention-count": "500"})
       tx.commit()

You can time travel only to the snapshots that are kept. The property frees no disk space,
so the table still needs a regular ``garbage_collect()``.

Keeping a long-running table small
----------------------------------

Two steps, and they do different things. Running only the first frees nothing.

.. code-block:: python

   removed = table.expire_snapshots(retain_last=48)   # 1. shorten the history
   stats   = table.garbage_collect()                  # 2. delete what that made unreachable

:meth:`~datashard.Table.expire_snapshots` drops old snapshots from the metadata
document — which is what stops the quadratic growth — and, since 0.10.2, folds
manifest compaction into the *same* commit, so the manifest chain collapses too. It
returns how many snapshots were **removed from the metadata**; it deletes no files and
frees no bytes.

Appends also merge manifests, but only neighbouring ones below 8 MiB. That keeps the rows in
order. If large and small commits alternate on a table, its manifest list grows until the next
``expire_snapshots()`` or ``compact_manifests()``.

:meth:`~datashard.Table.garbage_collect` is what frees bytes. Two things about it
surprise people:

* a file's age is its **modification time on the storage**, not its logical age. A
  table you just copied, restored or unpacked has fresh mtimes on every file, so
  nothing in it can be collected until the grace period has passed. That is the guard
  that stops a concurrent writer's in-flight files being deleted;
* a file is also kept when it left the table less than one grace period ago. The collection
  that runs right after ``expire_snapshots()`` therefore frees little. The first collection
  after the grace period frees the rest.

The default grace period is an hour. A scan or a time-travel read that takes longer than the
grace period can still lose its files, so set ``grace_period_ms`` above your longest read.
Anything under five minutes is refused unless you pass ``allow_short_grace=True``, which is
safe only when nobody else reads or writes the table. With ``grace_period_ms=0`` the files of
expired snapshots are deleted at once.

.. warning::

   Before 0.12.0 the grace period counted only from the time a file was written. A file older
   than that was deleted as soon as the last snapshot that named it was removed, and a scan
   that had started earlier failed with a missing file.

Garbage collection while others write
-------------------------------------

``garbage_collect()`` can run while other processes append, compact or scan. Writers leave a
marker in ``metadata/inflight/`` for each file they have not committed yet, and the collector
keeps those files. A marker that is older than 24 hours counts as abandoned.

Before it deletes data files or manifests, the collector writes their paths to
``metadata/gc-intents/`` and then checks the markers and the metadata again. A transaction that commits a file which already
existed, for example through ``append_files()``, looks for such an announcement first. If its
file is named there, the transaction waits up to 30 seconds and then raises
:class:`~datashard.GarbageCollectionConflict` without committing. Write the file again under a
new name, or check whether it still exists and repeat the append.

A collector that is killed leaves its announcement behind. Writers ignore an announcement that
is older than one hour, and the next ``garbage_collect()`` after that hour removes it. Until then
the announced names cannot be appended. A collector stops deleting 10 minutes after it wrote an
announcement and leaves the rest to the next run, because a suspended process must not delete
files that have come into use meanwhile. On S3 the announcement also stays for an hour when a
delete request had to be repeated, because the first request can still arrive.

Three cases are not covered:

* On local storage, a collector that is suspended for 50 minutes or more between two deletions can
  delete one more file when it wakes up. Its rows are lost if a writer has committed that file
  meanwhile. This can happen to a transaction that was open for more than 24 hours, and to a file
  name that is used again with ``append_files()``. Commit within a day, and use a new name for each
  file you pass to ``append_files()``.
* Do not remove a table directory and create a new table in its place while maintenance runs.
* datashard has not been tested on NFS, where a client can see an old directory listing for some
  seconds.

.. important::

   A collector older than 0.12.0 does not write announcements. Upgrade the processes that run
   ``garbage_collect()`` first, then the writers. On a filesystem without hard links, such as
   exFAT, stop all of them and upgrade them together, because 0.11 writers publish a version in
   another way there.

A daily maintenance job is usually all a busy table needs:

.. code-block:: python

   t = load_table(path)
   t.expire_snapshots(retain_last=100)       # keep ~a day of time travel
   t.garbage_collect()                       # reclaim what that released

Is this table actually readable?
--------------------------------

:meth:`~datashard.Table.row_count` answers from the manifests without opening a single
data file. That is what makes it fast, and it is also why **it is not a health check**:
it keeps returning the right number for a table whose files cannot be read at all. A
monitor built on it reports green while the table is unusable.

:meth:`~datashard.Table.verify` reads:

.. code-block:: python

   report = table.verify()
   # {"ok": True, "table": "...", "snapshot_id": 123, "snapshots": 4,
   #  "data_files": 12, "checked_files": 12, "rows": 934494, "rows_read": 934494,
   #  "deep": False, "errors": []}

It opens every data file the current snapshot references, through the same code path a
scan uses. It **never raises** for a broken table — the report is the answer, and
``errors`` names each bad file — so it drops straight into a health endpoint, and the
``datashard verify <table>`` command exits 1 when ``ok`` is false:

.. code-block:: console

   $ datashard verify /lake/trades || alert "trades unreadable"

The two modes answer different questions:

* the **default** answers *can this table be read, and do the rows match the
  manifests*. It catches a missing, truncated or unreadable file, a page that fails
  its CRC, and a file whose row count or schema disagrees with the metadata. It does
  not catch damage in bytes that no read touches — a flipped byte in a file's leading
  magic leaves every row correct, and is reported as healthy, because the table
  genuinely is readable;
* ``verify(deep=True)`` (``--deep``) answers *is every byte as it was written*, by
  re-hashing each file against the checksum recorded at write time. It catches the
  case above, and downloads every byte to do it.

``verify(limit=n)`` (``--limit n``) checks a sample of ``n`` files, for a table too
large to read whole on every probe.

Partitioning by value
---------------------

Since 0.11 a table can be laid out by a partition spec, and the layout is the real
Iceberg one: DuckDB, pyiceberg, Spark and Trino prune on the same partition values
datashard does.

.. code-block:: python

   from datashard import create_table, PartitionSpec, PartitionField

   spec = PartitionSpec(spec_id=0, fields=[
       PartitionField(source_id=2, field_id=1000, name="sym", transform="identity"),
       PartitionField(source_id=1, field_id=1001, name="d",   transform="day"),
   ])
   table = create_table("/lake/trades", schema=schema, partition_spec=spec)
   table.append_records(rows, schema)     # one file per (sym, day) present in `rows`

Data then lands under ``data/sym=BTC-USD/d=2026-09-09/``, and a filter on a partition
column skips the other partitions without opening them.

Supported transforms, computed exactly as Iceberg defines them (each is checked against
pyiceberg's own implementation in the test suite):

============================  ===============================================
``identity``                  the value itself
``year`` ``month`` ``day``    from a ``date``, ``timestamp`` or ``timestamptz``
``hour``                      from a ``timestamp`` or ``timestamptz``
``bucket[N]``                 Iceberg's murmur3 hash, modulo N
``truncate[W]``               strings, ints, longs, decimals and binary
============================  ===============================================

A transform datashard cannot compute the way Iceberg does is **refused at create**,
never accepted and ignored — an ignored spec would leave the metadata promising a layout
the files do not have, and foreign readers prune on that metadata.

**A decimal column cannot be partitioned by value.** ``identity`` and ``truncate[W]`` on a
decimal produce a decimal partition value, and DuckDB's Avro reader does not merely fail on
one — it aborts the process. Those two are refused at create; ``bucket[N]`` on the same
column works, because its value is an int, and the decimal stays queryable through its
column statistics either way.

**A uuid or fixed column cannot be partitioned by value** either, for a related reason:
Iceberg readers disagree about how such a partition value is spelled in the manifest's Avro
struct and in the path, and a partition value a reader misreads is worse than none.
``bucket[N]`` is the way to partition on a uuid, and it is exact — Iceberg hashes the same
16 bytes datashard stores.

Two things to know before you partition:

* **partitioning multiplies files.** Each commit writes one file per partition it
  touches, so a table partitioned by hour and appended to every minute produces 24 files
  an hour. Pair it with ``rewrite_data_files()`` (below) and with batching
  (see :ref:`what a commit costs <commit-cost>`);
* **row order changes.** A partitioned scan returns rows partition by partition, so
  ``scan()`` no longer echoes insertion order. Sort if you depend on order.

Merging small files
-------------------

.. code-block:: python

   report = table.rewrite_data_files(target_file_size_bytes=128 * 1024**2,
                                     min_input_files=5)
   # {"rewritten_files": 24, "added_files": 3, "partitions": 3, "rows": 24,
   #  "bytes_before": 40816, "bytes_after": 5205, "committed": True}

Files are merged **within a partition only** — an output file always carries exactly one
partition value — and the result is a single ``replace`` snapshot. The input files stay on
storage and older snapshots keep naming them. After those snapshots expire,
``garbage_collect()`` deletes the files one grace period later.
``partition={"sym": "BTC-USD"}`` rewrites one partition,
``min_input_files`` leaves a partition alone until it has that many small files, and
``dry_run=True`` reports the plan without committing.

A rewrite merges at most 1 GiB of decoded data at a time and needs memory for that, for one more
file and for the output. Files of which two do not fit into 1 GiB are left alone. The dry run
does not read the files and lists them too.

Filters, and what pruning does and does not do
----------------------------------------------

A filter returns the same rows whatever datashard knows about the layout. Pruning only
changes how much is read:

.. code-block:: python

   rows = table.scan(filter={"hour": ("between", (19, 19))})

A filter is applied at three levels now: whole partitions whose value cannot match are
skipped without opening a file, then files whose recorded column bounds cannot match,
then parquet's own row-group statistics inside each remaining file. An **unpartitioned**
table still uses the last two and returns exactly the same rows — one production table
measured 0.09 s slower on a filtered scan without partition pruning — so there is no
need to partition a table just to make filters work.

.. warning::

   Versions 0.11.2 and earlier could skip files that held matching rows. This happened with a
   ``year``, ``month`` or ``day`` partition and a filter time outside UTC, with a date column
   compared with a datetime or the other way round, and with a ``decimal``, ``float`` or
   ``double`` column compared with a different kind of number. The data on disk is correct.
   Upgrade to 0.11.3 and repeat the query.

When a commit raises
--------------------

An exception that is raised during a commit has the attribute ``commit_outcome``. It says
whether the rows are in the table.

* ``"committed"``: the rows are in the table. This happens when Ctrl-C arrives after the commit
  point. Do not repeat the append.
* ``"not_committed"``: the rows are not in the table and the files of the transaction were
  removed. The append can be repeated.
* ``"unknown"``: the storage did not say whether it stored the new version, or a disk error came
  after the version was stored. It also happens when the process was suspended for hours during the
  commit and the table does not show any more what became of it. The files are kept. Read the
  table to see whether the rows arrived before you repeat the append.

An interrupt can also arrive just outside the commit, and the exception then lacks the attribute.
Treat that like ``"unknown"``.

.. code-block:: python

   try:
       table.append_records(rows)
   except Exception as e:
       if getattr(e, "commit_outcome", "unknown") == "not_committed":
           queue_again(rows)
       else:
           raise

While ``commit()`` runs, every other call on the same transaction raises ``RuntimeError``. This
includes a ``rollback()`` from a signal handler. Let the handler set a flag, and look at the flag
after the commit.

A writer that cannot get the table lock raises :class:`~datashard.LockTimeoutError`, which is a
``TimeoutError``. Nothing was committed in that case.

A damaged metadata version
--------------------------

A version file in ``metadata/`` can be damaged from outside, for example by a restore that stopped
halfway. If it is the newest one, opening the table raises a ``ValueError`` that names the file.
Restore that file from a backup.

If you have no copy of it, the table can go back to the version before. The rows of the damaged
version's commit are then no longer in the table.

1. Stop the writers and ``garbage_collect()``.
2. Move the damaged file out of ``metadata/``.
3. Write the number of the version before it into ``metadata/version-hint.text``. If
   ``v8.metadata.json`` was damaged, the content is ``7``.
4. Run ``datashard verify <table>``. It checks the current snapshot only.
5. Copy the data files of that commit from ``data/`` if you need their rows. The next step deletes
   files that no snapshot names.
6. Run ``garbage_collect()``. If it stops because a manifest list is missing, run
   ``expire_snapshots(retain_last=1)`` and then ``garbage_collect()`` again. This happens when the
   damaged version had expired snapshots.

If step 4 reports missing files, the damaged version had also expired the snapshot before it, and a
collection has deleted the files of that snapshot. Only a backup helps then.

Processes that fork
-------------------

A process may fork while its threads use datashard, as ``multiprocessing`` and some web servers
do. The child gets its own locks and its own S3 client, and it can use the ``Table`` objects it
inherited. A transaction that was open at the moment of the fork belongs to the parent. The
child cannot commit it, and its files stay when the child exits.

Clocks
------

On S3, snapshot times and the age of a lock come from the clock of the S3 server. On local
storage they come from the clock that dates the files, which on a shared filesystem is the clock
of the file server. A table on the local disk of one host depends on the clock of that host. If a
snapshot is dated more than five minutes in the future, the next one gets the current time and
datashard logs a warning. Time travel by timestamp is only as exact as those clocks.

File permissions
----------------

On local storage, datashard creates data and metadata files that only the user who wrote
them can read and write (mode 0600), whatever the umask is. Directories follow the umask.
Run the readers, the writers and the garbage collector as the same user.

Local and S3 are two implementations, not one
---------------------------------------------

The two backends take genuinely different code paths on read: local files are opened by
path so pyarrow reads them natively, while S3 objects are read through datashard's own
range reader over a file object (pyarrow's S3 client sends a header some providers
reject). They are pinned against each other by tests, but **"it works on S3" and "it
works locally" are separate claims**, and a report about one should say which it was.
The same holds for the storage guarantees: the S3 commit point is a conditional PUT,
the local one is a hard link. On a filesystem without hard links, such as exFAT, datashard
reserves the version with an empty file and then replaces that file with the complete one.
An empty version file is not a committed version.
