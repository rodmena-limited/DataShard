Migrating to the Iceberg v2 format (0.10.0)
===========================================

Tables written by datashard 0.9.x and earlier use the old datashard layout: a root
``metadata.version-hint.text``, ``v{N}-{hex}.metadata.json`` documents with snake_case keys,
and manifests under ``metadata/manifests/``. Version 0.10.0 reads that layout only to migrate
it.

Opening such a table raises :class:`LegacyLayoutError` and names the command; **nothing is
written when it refuses**::

    LegacyLayoutError: Table /lake/trades uses the pre-0.10 datashard layout
    (root version hint / v{N}-{hex} metadata files). Run 'datashard migrate /lake/trades' once ...

Run it
------

.. code-block:: console

   $ datashard migrate /lake/trades --dry-run
   {"status": "dry-run", "table": "/lake/trades", "from": "v7-a37f3d22.metadata.json",
    "to": "v8.metadata.json", "snapshots": 7, "manifests": 6, "data_files": 8}

   $ datashard migrate /lake/trades
   {"status": "migrated", ...}

or from Python:

.. code-block:: python

   from datashard import migrate_table

   migrate_table("/lake/trades")            # idempotent
   migrate_table("/lake/trades", dry_run=True)

For a table on S3, set the usual ``DATASHARD_S3_*`` environment variables first; the command
uses the same backend as the library.

Make room first
---------------

Migration writes the new metadata **alongside** the old, and the old is reclaimed only
by a later ``garbage_collect()``. The table therefore peaks at its current size plus
the new metadata before it shrinks — on one production table, **+46 %**.

The dry run measures that figure exactly, by encoding the very bytes it would write::

    $ datashard migrate /lake/trades --dry-run
    {"status": "dry-run", ..., "metadata_bytes_now": 2456123904,
     "metadata_bytes_added": 1129447424, "peak_bytes": 3585571328}

``peak_bytes`` is the headroom the volume needs. Check it against ``df`` before
migrating a large table, and run ``garbage_collect()`` afterwards to give the old
metadata back.

What it does
------------

* Rewrites every snapshot's manifest list and manifests into the Iceberg v2 form, preserving
  snapshot ids, parent links, timestamps and sequence numbers.
* **Leaves data files exactly where they are** - nothing is copied or rewritten, so the cost
  is proportional to the number of snapshots, not to the size of the table.
* Writes ``schema.name-mapping.default`` so those existing parquet files (which have no
  ``PARQUET:field_id``) resolve for DuckDB and pyiceberg.
* Converts column bounds only where the Iceberg binary encoding is exact for the type, and
  drops them otherwise. A dropped bound costs pruning; a wrong one would cost correctness.
* Commits one new metadata version through the normal commit point, under the table lock.
* Renames the old root hint to ``metadata.version-hint.text.migrated``.

The report it returns is documented on :func:`datashard.migrate_table`; the keys are
``status``, ``table``, ``location``, ``from``, ``to``, ``snapshots``, ``manifests``,
``data_files``, ``metadata_bytes_now``, ``metadata_bytes_added``, ``peak_bytes``,
``dropped_partition_fields`` and ``columns_foreign_readers_may_reject``. Note that
``data_files`` counts manifest *entries* rewritten — no parquet file is touched.

It is idempotent: running it on a migrated table reports ``already-migrated`` and changes
nothing. If a run is interrupted
before it renames the old hint, run ``migrate`` again. Until then clients older than 0.10 can still
commit to the table, newer clients refuse to open it, and the next run migrates it with everything
the old clients have added.

An interrupted migration by 0.10 or 0.11 can leave both hints in place. Old and new clients
then write two separate histories. ``migrate`` then raises ``AmbiguousMetadataError`` and leaves both as
they are. ``garbage_collect()`` refuses to run while the old hint exists.

There is no downgrade
---------------------

After migration, datashard 0.9.x and earlier cannot read or write the table - they fail
closed rather than committing a divergent lineage. This is verified in the harness against
the released 0.7.2 and 0.9.1 packages: the old client raises, and it writes nothing.

If you need a rollback path, copy the table directory before migrating.

Verify it
---------

.. code-block:: python

   from datashard import load_table

   t = load_table("/lake/trades")
   print(t.row_count(), len(t.snapshots()))

.. code-block:: sql

   -- and from an engine that never knew datashard existed
   SELECT count(*) FROM iceberg_scan('/lake/trades');

If the version hint is missing and several legacy metadata files share the highest version
(one committed, the rest left by failed commits), migration refuses rather than guessing.
Pass the committed one explicitly::

    datashard migrate /lake/trades --metadata-file v7-a37f3d22.metadata.json
