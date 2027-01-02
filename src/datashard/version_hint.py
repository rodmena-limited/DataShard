"""
Version resolution for MetadataManager (#86): the commit point is the exclusive
creation of metadata/v{N}.metadata.json, so the version number IS the commit
identity and metadata/version-hint.text is a pointer readers start from - never
the truth. A hint that lags (a committer crashed between its metadata write and
the hint write) is healed by the next reader, which probes v{N+1}.

The hint only moves forward: on S3 by conditional PUT, on local storage because each
write happens under the table lock (#112).

Legacy tables (root metadata.version-hint.text, v{N}-{hex} names or snake_case
documents) are detected and refused with the migration instruction (#89).
"""

import logging
import re
import threading
from typing import TYPE_CHECKING, Any, Callable, Dict, List, Optional, Tuple

from .data_structures import TableMetadata
from .exceptions import LegacyLayoutError
from .logging_config import get_logger
from .table_lock import run_if_free

if TYPE_CHECKING:
    from .storage_backend import StorageBackend

logger = get_logger(__name__)

# Iceberg-style metadata file written since 0.10
METADATA_FILE_RE = re.compile(r"^v(\d+)\.metadata\.json$")
# Names written by 0.8.0 - 0.9.x (0.7.x used the plain form with legacy content)
LEGACY_METADATA_FILE_RE = re.compile(r"^v(\d+)-[0-9a-f]{8}\.metadata\.json$")
# Matches both, for garbage collection of superseded versions
_METADATA_FILE_RE = re.compile(r"^v(\d+)(?:-[0-9a-f]{8})?\.metadata\.json$")

LEGACY_HINT_PATH = "metadata.version-hint.text"
MIGRATED_HINT_PATH = "metadata.version-hint.text.migrated"

TABLE_LOCK_PATH = ".locks/metadata.lock"

# Bound on how far past the hint a reader probes (each probe is one request).
_MAX_PROBE_AHEAD = 10_000


# Cap on retained metadata-log entries (Iceberg's property name). Superseded metadata
# files outside the log are reclaimed by garbage_collect() (#68).
PREVIOUS_VERSIONS_MAX_PROPERTY = "write.metadata.previous-versions-max"
DEFAULT_PREVIOUS_VERSIONS_MAX = 10


def metadata_file_name(version: int) -> str:
    return f"v{version}.metadata.json"


def previous_versions_max(properties: Dict[str, str]) -> int:
    """How many superseded metadata versions a table keeps: at least one, as in Iceberg."""
    raw = properties.get(PREVIOUS_VERSIONS_MAX_PROPERTY)
    try:
        return max(int(raw), 1) if raw is not None else DEFAULT_PREVIOUS_VERSIONS_MAX
    except (TypeError, ValueError):
        logger.warning(f"Ignoring invalid {PREVIOUS_VERSIONS_MAX_PROPERTY}={raw!r} (not an integer)")
        return DEFAULT_PREVIOUS_VERSIONS_MAX


class _VersionHintMixin:
    HINT_PATH: str
    table_path: str
    metadata_path: str
    storage: "StorageBackend"
    current_version: int
    _lock: threading.RLock

    if TYPE_CHECKING:  # provided by MetadataManager

        def _read_metadata_file(self, path: str) -> TableMetadata: ...

        def _holds_table_lock(self) -> bool: ...

        def run_exclusively(self, action: Callable[[], None]) -> None: ...

    # ------------------------------------------------------------------ hint I/O

    @staticmethod
    def _parse_hint_content(content: bytes) -> Optional[int]:
        """The version a hint names: a plain integer ('7'), or a metadata file name
        ('v7.metadata.json', as some writers store). None if unparseable."""
        try:
            text = content.decode("utf-8").strip()
        except UnicodeDecodeError:
            return None
        if text.isdigit():
            return int(text)
        m = METADATA_FILE_RE.match(text.rsplit("/", 1)[-1])
        return int(m.group(1)) if m else None

    def _read_version_hint(self) -> Optional[int]:
        try:
            content = self.storage.read_file(self.HINT_PATH)
        except FileNotFoundError:
            return None
        return self._parse_hint_content(content)

    def _advance_hint(
        self,
        version: int,
        known: Optional[Tuple[Optional[int], Optional[str]]] = None,
    ) -> Optional[int]:
        """Point the hint at `version` unless it already names a higher one. Returns the
        version the hint names afterwards, or None when that is not known.

        Best effort and never raises: after the commit point a hint failure must
        not turn a durable commit into a reported failure. On CAS backends the
        write is conditional on the hint's ETag so a slow writer cannot regress it;
        `known` is the (version, etag) a caller has just read, which saves the
        re-read on the commit path (one S3 round trip per commit). Elsewhere the
        caller holds the table lock and the hint is read again.
        """
        content = str(version).encode("utf-8")
        try:
            if not self.storage.supports_cas:
                current = self._read_version_hint()
                if current is not None and current >= version:
                    return current
                self.storage.write_file(self.HINT_PATH, content)
                return version
            from .storage_backend import CASConflictError

            for attempt in range(4):
                if attempt == 0 and known is not None:
                    current, etag = known
                else:
                    try:
                        raw, etag = self.storage.read_file_with_etag(self.HINT_PATH)
                        current = self._parse_hint_content(raw)
                    except FileNotFoundError:
                        current, etag = None, None
                if current is not None and current >= version:
                    return current
                try:
                    self.storage.write_file_cas(self.HINT_PATH, content, etag)
                    return version
                except CASConflictError:
                    continue  # someone else moved it; re-read and re-check
            logger.warning(f"Version hint for {self.table_path} not advanced to {version} after retries")
        except Exception as e:  # noqa: BLE001 - post-commit, must not raise
            logger.warning(
                f"Version hint for {self.table_path} could not be advanced to {version}: {e}. "
                f"datashard readers heal it; foreign readers may lag until the next commit."
            )
        return None

    def _advance_hint_if_free(self, version: int) -> None:
        """Advance the hint from a reader, which must not wait for writers.

        Without conditional writes the lock is needed: a reader that stalled between its
        read and its write would move the hint back to a version that may be deleted. It is
        a lock object of its own, because another thread can be committing with the shared one.
        """
        if self.storage.supports_cas or self._holds_table_lock():
            self._advance_hint(version)
            return
        try:
            run_if_free(self.storage.create_lock(TABLE_LOCK_PATH), lambda: self._advance_hint(version))
        except Exception as e:  # noqa: BLE001 - a reader may lack write permission
            logger.debug(f"Hint for {self.table_path} not healed: {e}")

    def heal_hint(self, from_version: int) -> int:
        """Probe forward from `from_version` and move the hint to the highest version
        that exists. Called when a commit finds its target version already taken -
        the signature of a hint that lags behind a durable commit. A difference of one
        version is normal between the two writes of a commit."""
        latest = self._probe_ahead(from_version)
        if latest != from_version:
            logger.log(
                logging.INFO if latest == from_version + 1 else logging.WARNING,
                f"Version hint for {self.table_path} lagged at {from_version}; "
                f"latest committed version is {latest} (healing)"
            )
            self._advance_hint_if_free(latest)
        return latest

    # ------------------------------------------------------------ resolution

    def _is_reserved(self, version: int) -> bool:
        """Whether `version` has only an empty file, which is no commit (#112).

        A 0.11 client moves the hint to such a version without reading it.
        """
        return self.storage.is_reserved(f"{self.metadata_path}/{metadata_file_name(version)}")

    def _metadata_versions_on_disk(self) -> Tuple[Dict[int, str], bool]:
        """({version: filename} for Iceberg-form names, legacy_names_present).

        A listing error is raised: an empty answer means "no table here" to create_table.
        """
        listed = self.storage.list_files(self.metadata_path)
        versions: Dict[int, str] = {}
        legacy = False
        for rel in listed:
            norm = rel.replace("\\", "/")
            parent, _, base = norm.rpartition("/")
            if parent not in ("", self.metadata_path):
                continue
            m = METADATA_FILE_RE.match(base)
            if m:
                versions[int(m.group(1))] = base
            elif LEGACY_METADATA_FILE_RE.match(base):
                legacy = True
        return versions, legacy

    def _probe_ahead(self, version: int) -> int:
        """Highest version whose metadata file exists, starting from `version`."""
        v = version
        for _ in range(_MAX_PROBE_AHEAD):
            if not self.storage.has_content(f"{self.metadata_path}/{metadata_file_name(v + 1)}"):
                return v
            v += 1
        return v

    def _newest_version_after(self, version: int) -> int:
        """The newest committed version above `version`, whose file is missing.

        Garbage collection deletes versions from the lowest upwards, so a missing version
        means a stale hint or a stalled reader. Versions below it are older states of the
        table and are never used.
        """
        versions, _legacy = self._metadata_versions_on_disk()
        for candidate in sorted((v for v in versions if v > version), reverse=True):
            if self.storage.has_content(f"{self.metadata_path}/{versions[candidate]}"):
                return candidate
        raise FileNotFoundError(
            f"Table {self.table_path}: the version hint names version {version}, its metadata file is "
            f"missing, and there is no newer version"
        )

    def _legacy_layout_present(self) -> bool:
        if self.storage.exists(LEGACY_HINT_PATH):
            return True
        _versions, legacy = self._metadata_versions_on_disk()
        return legacy

    def _raise_legacy(self, detail: str) -> None:
        raise LegacyLayoutError(
            f"Table {self.table_path} uses the pre-0.10 datashard layout ({detail}). "
            f"Run 'datashard migrate {self.table_path}' once (or "
            f"datashard.migrate_table(path)); the table then becomes an Iceberg v2 table "
            f"readable by DuckDB, pyiceberg, Spark and Trino. There is no downgrade."
        )

    def _current_version_info(self, probe: bool = True) -> Optional[Tuple[int, str]]:
        """(version, filename) of the current metadata, or None for no table.

        Hint first (one read). READERS then probe for v{N+1} (one existence check)
        so a hint that lags a durable commit - a writer that died between its
        metadata write and its hint write - can never hide committed rows; the
        healed hint is written back best effort.

        The WRITE path passes probe=False: its own exclusive create of v{N+1} fails
        when the hint lags, and that conflict heals the hint before the retry, so
        the check would only add a round trip to every commit (#86).

        Without a hint, or with one that names an empty file, the directory is listed.
        Versions are unique by construction (the commit point is an exclusive create), so
        nothing is ever ambiguous.
        """
        hinted = self._read_version_hint()
        if hinted is not None and not self._is_reserved(hinted):
            latest = self.heal_hint(hinted) if probe else hinted
            return latest, metadata_file_name(latest)
        versions, legacy = self._metadata_versions_on_disk()
        top = max(versions, default=0)
        while versions and not self.storage.has_content(f"{self.metadata_path}/{versions[top]}"):
            del versions[top]
            top = max(versions, default=0)
        if versions:
            # A pre-0.8 table used these same filenames with snake_case CONTENT. Check
            # before touching the hint: refusing a legacy table must write nothing into it.
            from .metadata_serde import is_legacy_document

            try:
                if is_legacy_document(self.storage.read_json(f"{self.metadata_path}/{versions[top]}")):
                    self._raise_legacy(f"snake_case document {versions[top]}")
            except (FileNotFoundError, ValueError) as e:
                if isinstance(e, LegacyLayoutError):
                    raise
            logger.warning(
                f"The version hint of {self.table_path} is missing or names a version that was never "
                f"committed; using v{top} from the listing"
            )
            if self.storage.exists(LEGACY_HINT_PATH):
                raise LegacyLayoutError(
                    f"The migration of {self.table_path} was interrupted: {LEGACY_HINT_PATH} is still there, and "
                    f"clients older than 0.10 may use it. Run 'datashard migrate {self.table_path}' again to "
                    f"finish the migration."
                )
            self._advance_hint_if_free(top)
            return top, versions[top]
        if legacy or self.storage.exists(LEGACY_HINT_PATH):
            self._raise_legacy("root version hint / v{N}-{hex} metadata files")
        return None

    def repair_version_hint(self, metadata_file: str) -> TableMetadata:
        """Operator action: point the hint at `metadata_file` ('v7.metadata.json' or
        '7'). Kept from 0.8 for operators; with the exclusive-create commit point the
        hint can no longer be ambiguous, only stale - and readers heal that alone."""
        version = self._parse_hint_content(metadata_file.encode("utf-8"))
        if version is None:
            raise ValueError(f"{metadata_file!r} is not a version or a vN.metadata.json name")
        metadata = self._read_metadata_file(f"{self.metadata_path}/{metadata_file_name(version)}")
        target = version

        def point() -> None:
            self.storage.write_file(self.HINT_PATH, str(target).encode("utf-8"))
            with self._lock:
                self.current_version = target

        self.run_exclusively(point)
        logger.warning(f"Version hint for {self.table_path} set by operator to {version}")
        return metadata


__all__: List[Any] = [
    "_VersionHintMixin",
    "METADATA_FILE_RE",
    "LEGACY_METADATA_FILE_RE",
    "_METADATA_FILE_RE",
    "LEGACY_HINT_PATH",
    "MIGRATED_HINT_PATH",
    "metadata_file_name",
]
