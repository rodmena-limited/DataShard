"""
Which files the garbage collector keeps because the table, or a reader of a recent
version of it, can still need them (#56, #58, #110).

Files of the current version: any file that cannot be read makes the answer unknown, and
the collection aborts.

Files of the grace period: a reader that started before a snapshot expired still uses the
files of that snapshot. Kept are the files of the version that was current one grace period
before the collection started, and the files of every snapshot created since. A file of
this second set that is missing or damaged is skipped, because nobody can read it.

The manifest list of a snapshot is written before the version that commits it, and after
the version that the commit was built on. A snapshot that was committed since the cutoff
therefore has a list that is not older than the version that was current at the cutoff.
If no version is newer than the cutoff, there is no such snapshot.
"""

import json
import re
from typing import Callable, Dict, Iterable, List, Optional, Set, Tuple, TypeVar, cast

from .data_structures import ManifestFile, TableMetadata
from .exceptions import GarbageCollectionAborted
from .file_manager import FileManager
from .logging_config import get_logger
from .metadata_manager import MetadataManager
from .metadata_serde import is_legacy_document
from .s3_consistency import RETRYABLE_EXCEPTIONS
from .version_hint import METADATA_FILE_RE

logger = get_logger(__name__)

T = TypeVar("T")

# How often the version at the cutoff is looked for when another collection deletes it.
MAX_VERSION_CHOICES = 5

_MANIFEST_LIST_RE = re.compile(r"^snap-.*\.avro$")


def normalize_path(path: str) -> str:
    """Table-relative form of a manifest entry or a storage listing.

    Both sources are table-relative already ('/data/x' or 'data/x'). table_path is not
    stripped as a prefix: a table whose name starts like 'data' would lose its files (#56).
    """
    return path.replace("\\", "/").lstrip("/")


class _KnownLocations:
    """The part of MetadataManager that FileManager needs to read manifests whose paths
    are recorded under a location the table had before (#87)."""

    def __init__(self, locations: List[Optional[str]]):
        self._locations = locations

    def known_locations(self) -> List[Optional[str]]:
        return self._locations


def reader_at(file_manager: FileManager, location: Optional[str]) -> FileManager:
    """Reads the manifests of a version that was written when the table was at `location`."""
    locations = file_manager.metadata_manager.known_locations() + [location]
    known = cast(MetadataManager, _KnownLocations(locations))
    return FileManager(file_manager.table_path, known, file_manager.storage)


class Reachability:
    """Manifest lists, manifests and data files to keep, as table-relative paths."""

    def __init__(self, file_manager: FileManager):
        self.file_manager = file_manager
        self.manifest_lists: Set[str] = set()
        self.manifests: Set[str] = set()
        self.data_files: Set[str] = set()
        self._resolve = file_manager.storage.path_resolver()
        self._read: Dict[str, List[ManifestFile]] = {}

    def add_current(self, metadata: TableMetadata) -> None:
        """Keep the files of every snapshot of `metadata`.

        Raises:
            GarbageCollectionAborted: a manifest list or manifest could not be read.
        """
        for snapshot in metadata.snapshots:
            if snapshot.manifest_list:
                length, checksum = FileManager.snapshot_list_integrity(snapshot)
                self._add_list(self.file_manager, snapshot.manifest_list, length, checksum, required=True)

    def add_grace_period(
        self,
        metadata_manager: MetadataManager,
        list_metadata: Callable[[], Iterable[Tuple[str, float]]],
        cutoff_ms: float,
    ) -> Optional[str]:
        """Keep what was reachable at `cutoff_ms` or later. `list_metadata` lists metadata/ with
        modification times. Returns the metadata file that was current at the cutoff.

        Raises:
            GarbageCollectionAborted: that version could not be read, or other collections
                deleted each version that was chosen.
        """
        for _ in range(MAX_VERSION_CHOICES):
            versions, lists = self._versions_and_lists(metadata_manager, list_metadata())
            try:
                metadata, oldest_needed = self._version_at(metadata_manager, versions, cutoff_ms)
                break
            except FileNotFoundError as e:
                logger.info(f"Another collection deleted a version that this one needs, choosing again: {e}")
        else:
            raise GarbageCollectionAborted(
                f"Aborting GC: other collections deleted {MAX_VERSION_CHOICES} versions that this one needs. "
                f"Nothing was deleted."
            )

        needed_since = cutoff_ms
        if any(mtime_ms > cutoff_ms for _version, mtime_ms, _path in versions):
            needed_since = min([cutoff_ms, *(mtime_ms for _v, mtime_ms, path in versions if path == oldest_needed)])
        reader = reader_at(self.file_manager, metadata.location if metadata else None)
        for snapshot in metadata.snapshots if metadata else []:
            if snapshot.manifest_list:
                length, checksum = FileManager.snapshot_list_integrity(snapshot)
                self._add_list(reader, snapshot.manifest_list, length, checksum, required=False)
        for path, mtime_ms in lists:
            if mtime_ms >= needed_since:
                self._add_list(reader, path, None, None, required=False)
        return oldest_needed

    @staticmethod
    def _versions_and_lists(
        metadata_manager: MetadataManager, listing: Iterable[Tuple[str, float]]
    ) -> Tuple[List[Tuple[int, float, str]], List[Tuple[str, float]]]:
        """([(version, mtime in ms, path)], [(manifest list, mtime in ms)]) in a listing."""
        versions: List[Tuple[int, float, str]] = []
        lists: List[Tuple[str, float]] = []
        for listed, mtime in listing:
            path = normalize_path(listed)
            parent, _, name = path.rpartition("/")
            if parent != metadata_manager.metadata_path:
                continue
            match = METADATA_FILE_RE.match(name)
            if match:
                versions.append((int(match.group(1)), mtime * 1000, path))
            elif _MANIFEST_LIST_RE.match(name):
                lists.append((path, mtime * 1000))
        return versions, lists

    def _version_at(
        self, metadata_manager: MetadataManager, versions: List[Tuple[int, float, str]], cutoff_ms: float
    ) -> Tuple[Optional[TableMetadata], Optional[str]]:
        """(metadata, path) of the version that was current at the cutoff, or of the oldest one.

        An empty file is a version that was never committed (#112).

        Raises:
            FileNotFoundError: the version has been deleted since it was listed.
        """
        before = sorted((v for v in versions if v[1] <= cutoff_ms), reverse=True)
        after = sorted(v for v in versions if v[1] > cutoff_ms)
        for _version, _mtime, path in before + after:
            content = self._read_old_version(path)
            if content:
                return self._parse_old_version(metadata_manager, path, content), path
        return None, None

    def _read_old_version(self, path: str) -> bytes:
        try:
            return self.file_manager.storage.read_file(path)
        except FileNotFoundError:
            raise
        except RETRYABLE_EXCEPTIONS as e:
            raise GarbageCollectionAborted(
                f"Aborting GC: cannot read the older version {path}: {e}. Nothing was deleted."
            ) from e

    def _parse_old_version(
        self, metadata_manager: MetadataManager, path: str, content: bytes
    ) -> Optional[TableMetadata]:
        try:
            document = json.loads(content.decode("utf-8"))
            return None if is_legacy_document(document) else metadata_manager._dict_to_metadata(document)
        except Exception as e:  # noqa: BLE001 - a damaged old version serves no reader
            logger.warning(f"Skipping the damaged older version {path}: {e}")
            return None

    def _add_list(
        self,
        reader: FileManager,
        list_path: str,
        length: Optional[int],
        checksum: Optional[str],
        required: bool,
    ) -> None:
        path = normalize_path(reader.to_relative(list_path))
        self.manifest_lists.add(path)
        if path not in self._read:
            manifests = self._load(
                "manifest list", path, required,
                lambda: reader.read_manifest_list_file(
                    path, expected_length=length, expected_checksum=checksum
                ),
            )
            if manifests is None:
                return
            self._read[path] = manifests
        for manifest in self._read[path]:
            if manifest.manifest_path:
                self._add_manifest(reader, manifest, required)

    def _add_manifest(self, reader: FileManager, manifest: ManifestFile, required: bool) -> None:
        path = normalize_path(manifest.manifest_path)
        if path in self.manifests:
            return
        files = self._load(
            "manifest", path, required,
            lambda: reader.read_manifest_file(
                path, expected_length=manifest.manifest_length, expected_checksum=manifest.checksum
            ),
        )
        if files is None:
            return
        self.manifests.add(path)
        for data_file in files:
            self.data_files.add(normalize_path(data_file.file_path))
            self.data_files.add(self._resolve(data_file.file_path))

    @staticmethod
    def _load(kind: str, path: str, required: bool, read: Callable[[], T]) -> Optional[T]:
        try:
            return read()
        except Exception as e:
            if required:
                raise GarbageCollectionAborted(
                    f"Aborting GC: cannot read reachable {kind} {path}: {e}. Nothing was deleted."
                ) from e
            if isinstance(e, RETRYABLE_EXCEPTIONS) and not isinstance(e, FileNotFoundError):
                raise GarbageCollectionAborted(
                    f"Aborting GC: cannot read the {kind} {path} of an older version: {e}. Nothing was deleted."
                ) from e
            logger.debug(f"Skipping the {kind} {path} of an older version: {e}")
            return None
