"""
Checks of the data files that a caller hands to append_files() (#118; split out of
transaction_append.py for the 500-line file cap).

Such a file was not written by this transaction. What the parquet footer states is taken
from the footer, and the rest is refused when it would make a later scan wrong.
"""

from collections import Counter
from dataclasses import replace
from typing import TYPE_CHECKING, Any, Iterable, List, Optional, Set

from .data_structures import DataFile, FileFormat, ManifestFile, Schema, TableMetadata
from .file_manager import FileManager
from .logging_config import get_logger

logger = get_logger(__name__)


def _key(path: str) -> str:
    return path.replace("\\", "/").lstrip("/")


def _is_parquet(data_file: DataFile) -> bool:
    fmt = data_file.file_format
    return (fmt.value if isinstance(fmt, FileFormat) else str(fmt)).lower() == FileFormat.PARQUET.value


class _CallerFilesMixin:
    """The checks of append_files(), and the duplicate check at the commit."""

    file_manager: FileManager
    # Canonical paths of the caller's files in this transaction.
    _caller_paths: Set[str]
    # Manifests that were read and name none of them. Manifests never change.
    _manifests_without_caller_paths: Set[str]

    if TYPE_CHECKING:  # provided by the other parts of Transaction

        def _claim_files(self, file_paths: Iterable[str]) -> None: ...

        def _partition_fields(self, schema: Schema) -> Any: ...

        def _raise_if_base_was_removed(self, base_metadata: TableMetadata, error: Exception) -> None: ...

    def _accept_caller_files(self, files: List[DataFile], schema: Optional[Schema]) -> List[DataFile]:
        """The files as they go into the manifest, protected from garbage collection.

        Raises:
            ValueError: a file is given twice, its schema is not the schema of the table, or a
                partition value is missing.
            FileNotFoundError, GarbageCollectionConflict: see _claim_files().
        """
        files = [self._with_canonical_path(data_file) for data_file in files]
        paths = [_key(data_file.file_path) for data_file in files]
        seen = Counter(paths)
        seen.update(self._caller_paths & seen.keys())
        twice = sorted(path for path, count in seen.items() if count > 1)
        if twice:
            raise ValueError(f"append_files: {twice[:5]} would be in the table twice ({len(twice)} file(s))")
        if schema is not None:
            fields = [field.name for field, _type in self._partition_fields(schema)]
            for data_file in files:
                self._require_partition_values(data_file, fields)
        self._claim_files(paths)
        if schema is not None:
            files = [self._with_facts_from_footer(data_file, schema) for data_file in files]
        self._caller_paths.update(paths)
        self._manifests_without_caller_paths.clear()
        return files

    def _with_canonical_path(self, data_file: DataFile) -> DataFile:
        """`data_file` under the one path its file is listed under (#102).

        The collector matches manifest entries with a storage listing, so an entry spelled
        'data//x.parquet' or reached through a symbolic link would look like an orphan.
        """
        relative = self.file_manager.to_relative(data_file.file_path)
        canonical = self.file_manager.storage.path_resolver()(relative)
        if canonical == _key(data_file.file_path):
            return data_file
        return replace(data_file, file_path="/" + canonical)

    @staticmethod
    def _require_partition_values(data_file: DataFile, fields: List[str]) -> None:
        missing = [name for name in fields if name not in (data_file.partition_values or {})]
        if missing:
            raise ValueError(
                f"Data file '{data_file.file_path}' has no partition value for {missing}. The table is "
                f"partitioned by {fields}, and a filter on such a column would skip the rows of this file. "
                f"Set partition_values, with None for a null partition, or let append_arrow() partition the rows."
            )

    def _with_facts_from_footer(self, data_file: DataFile, table_schema: Schema) -> DataFile:
        """Check the stored schema (#49), and take the row count and the size from the file.

        pa.concat_tables requires identical schemas (field names, order, types and
        nullability), so a file with another schema would make every later full scan fail.
        Other formats than parquet have no footer and are taken as they are.
        """
        if not _is_parquet(data_file):
            return data_file

        import pyarrow.parquet as pq

        manager = self.file_manager.data_file_manager
        expected = manager.create_arrow_schema(table_schema)
        try:
            # Read through OUR backend, not pyarrow's S3 client (#54). Seekable,
            # so this fetches the footer only - not the whole data file.
            with manager.open_parquet_source(data_file.file_path) as source:
                size = source.seek(0, 2)
                footer = pq.ParquetFile(source)
                actual, rows = footer.schema_arrow, footer.metadata.num_rows
        except Exception as e:
            raise ValueError(
                f"Cannot read the parquet schema of '{data_file.file_path}': {e}. "
                f"Refusing to append a file whose schema cannot be verified against the "
                f"table schema - an unverifiable file can make every later scan fail."
            ) from e

        if not actual.equals(expected, check_metadata=False):
            raise ValueError(
                f"Data file '{data_file.file_path}' has a schema that does not match the "
                f"table's persisted schema. Appending it would make table scans fail. "
                f"Table schema: {expected}; file schema: {actual}"
            )
        if data_file.record_count != rows:
            logger.warning(
                f"Data file '{data_file.file_path}' has {rows} rows; the given record_count "
                f"{data_file.record_count} is replaced"
            )
        return replace(data_file, record_count=rows, file_size_in_bytes=size)

    def _refuse_files_of_the_table(self, manifests: List[ManifestFile], base_metadata: TableMetadata) -> None:
        """Raise ValueError if `manifests`, which stay in the table, name a file of the caller."""
        if not self._caller_paths:
            return
        resolve = self.file_manager.storage.path_resolver()
        for manifest in manifests:
            if manifest.manifest_path in self._manifests_without_caller_paths:
                continue
            try:
                entries = self.file_manager.read_manifest_file(
                    manifest.manifest_path.lstrip("/"),
                    expected_length=manifest.manifest_length,
                    expected_checksum=manifest.checksum,
                )
            except Exception as e:
                self._raise_if_base_was_removed(base_metadata, e)
                raise
            found = sorted({resolve(entry.file_path) for entry in entries} & self._caller_paths)
            if found:
                raise ValueError(
                    f"append_files: {found[:5]} are in the table already ({len(found)} file(s)). Nothing was "
                    f"committed. To replace the entry of a file, delete it and append it in one transaction."
                )
            self._manifests_without_caller_paths.add(manifest.manifest_path)
