"""
Local filesystem storage backend (split out of storage_backend.py for the 500-line
file cap). Every path is resolved and boundary-checked against the table root (#45,
#47); writes are temp file + fsync + atomic rename, and the commit point is a hard
link that fails with EEXIST when another committer won the version (#86), or a reserved
name on a filesystem without hard links (#112).
"""

import errno
import json
import os
import posixpath
import tempfile
import time
from typing import TYPE_CHECKING, Any, Callable, Dict, Iterator, List, Optional, Tuple

from .disk_utils import (
    STORAGE_FULL,
    check_disk_space,
    estimate_write_size,
    fsync_directory,
    make_directories,
)
from .elapsed import Stopwatch
from .logging_config import get_logger
from .storage_backend import TEMP_PREFIX, CASConflictError, StorageBackend
from .storage_clock import StorageClock

if TYPE_CHECKING:
    from .lock_provider import LockProvider

logger = get_logger(__name__)


# What os.link() answers where hard links do not exist; EOPNOTSUPP is FreeBSD's answer. EACCES
# is also the answer in a directory that this process may not write to.
_NO_HARD_LINKS = frozenset({
    errno.EPERM, errno.EACCES, errno.ENOSYS, errno.EXDEV, errno.EMLINK, errno.EINVAL, errno.EOPNOTSUPP,
    errno.ENOTSUP,
})

# Another committer may replace an empty version file that is older than the first limit.
# The process that created it removes it after a failure only within the second one.
ABANDONED_PLACEHOLDER_SECONDS = 60.0
OWN_PLACEHOLDER_SECONDS = 30.0


def _raise_unless_missing(error: OSError) -> None:
    if not isinstance(error, FileNotFoundError):
        raise error


def _remove_quietly(path: str) -> None:
    try:
        os.remove(path)
    except OSError:
        pass


def _set_time_to_now(path: str) -> None:
    """Some filesystems refuse this. The file then keeps the time at which it was written."""
    try:
        os.utime(path)
    except OSError as e:
        logger.debug(f"Cannot set the time of {path}: {e}")


def _size_or_none(path: str) -> Optional[int]:
    try:
        return os.stat(path).st_size
    except (FileNotFoundError, NotADirectoryError):
        return None


def _is_own_placeholder(path: str, created: os.stat_result, age: Stopwatch) -> bool:
    """Whether `path` is still the empty file that this process created, and only this one."""
    if age.seconds() > OWN_PLACEHOLDER_SECONDS:
        return False
    try:
        now = os.stat(path)
    except FileNotFoundError:
        return False
    return now.st_size == 0 and (now.st_dev, now.st_ino) == (created.st_dev, created.st_ino)


class LocalStorageBackend(StorageBackend):
    """Local filesystem storage backend"""

    def __init__(self, base_path: str):
        # os.chdir() must not move an open table (#124), and abspath() would drop 'link/..'.
        self.base_path = base_path if os.path.isabs(base_path) else os.path.join(os.getcwd(), base_path)
        self._clock = StorageClock()

    def _real_base_path(self) -> str:
        """Canonical (symlink-resolved) table root.

        EVERY path computation - containment checks and the table-relative
        paths returned by list_files - must agree on one canonical base.
        Mixing the raw base with a realpath-resolved tree yields '../' paths
        that no reachability set can match, which is how GC once classified
        live files as orphans (#45). Resolved on each call so a base directory
        created (or re-pointed) after construction is still handled correctly.
        """
        return os.path.realpath(self.base_path)

    def _resolve_path(self, path: str) -> str:
        """Resolve path relative to base_path, rejecting escapes from the table root.

        Uses realpath (resolving symlinks) plus a true path-boundary check, so
        neither '..' components, sibling directories sharing the base as a
        string prefix (/data/wh vs /data/wh2), nor symlinks pointing outside
        the table can escape the base directory.
        """
        if path.startswith("/"):
            # Iceberg-style absolute path relative to table
            joined_path = os.path.join(self.base_path, path.lstrip("/"))
        elif os.path.isabs(path):
            # True system absolute path - treat as relative to base for security
            # This handles cases where a user might provide "/etc/passwd"
            joined_path = os.path.join(self.base_path, path.lstrip("/"))
        else:
            # Relative path
            joined_path = os.path.join(self.base_path, path)

        # Canonicalize: resolve '..' AND symlinks
        full_path = os.path.realpath(joined_path)
        base_path = self._real_base_path()

        # Ensure the resolved path is within the base directory (true boundary
        # check, not a string prefix check)
        try:
            inside = os.path.commonpath([base_path, full_path]) == base_path
        except ValueError:
            # Different drives (Windows) or mixed abs/rel - definitely outside
            inside = False
        if not inside:
            raise ValueError(f"Security Error: Path traversal attempt detected. Resolved path '{full_path}' is outside base directory '{base_path}'")

        return full_path

    def read_file(self, path: str) -> bytes:
        full_path = self._resolve_path(path)
        with open(full_path, "rb") as f:
            return f.read()

    def open_file(self, path: str) -> Any:
        """Open local file for reading as a stream."""
        full_path = self._resolve_path(path)
        return open(full_path, "rb")

    def open_seekable(self, path: str) -> Any:
        """Local files are already seekable; nothing to wrap."""
        return open(self._resolve_path(path), "rb")

    def write_file(self, path: str, content: bytes) -> None:
        """Atomically replace a file: temporary file, fsync, rename, fsync of the directory.

        No partial write is visible to readers, and the content is on disk before this
        returns. Refuses to start when the disk is almost full (disk_utils.py).
        """
        self._write(path, content, reserve=True)

    def write_control_file(self, path: str, content: bytes) -> None:
        self._write(path, content, reserve=False)

    def write_markers(self, items: List[Tuple[str, bytes]]) -> None:
        for path, content in items:
            self._write(path, content, reserve=True, sync=False)

    def _write(self, path: str, content: bytes, reserve: bool, sync: bool = True) -> None:
        full_path = self._resolve_path(path)
        temp_path = self._write_temporary(full_path, content, reserve, sync)
        try:
            os.replace(temp_path, full_path)
        except BaseException:
            _remove_quietly(temp_path)
            raise
        if sync:
            fsync_directory(os.path.dirname(full_path))

    def _write_temporary(self, full_path: str, content: bytes, reserve: bool = True, sync: bool = True) -> str:
        """Write `content` to a temporary file beside `full_path` and return its path."""
        dir_path = os.path.dirname(full_path)
        make_directories(dir_path)
        if reserve:
            check_disk_space(dir_path, estimate_write_size(content))
        fd, temp_path = tempfile.mkstemp(dir=dir_path, prefix=TEMP_PREFIX, suffix=f".{os.path.basename(full_path)}")
        complete = False
        try:
            self._write_content(fd, content, sync)
            if os.fstat(fd).st_size != len(content):
                raise IOError(f"Short write to {temp_path}: {os.fstat(fd).st_size} of {len(content)} bytes")
            closing, fd = fd, -1
            os.close(closing)
            complete = True
            return temp_path
        finally:
            if fd >= 0:
                os.close(fd)
            if not complete:
                _remove_quietly(temp_path)

    def _write_content(self, fd: int, content: bytes, sync: bool = True) -> None:
        """Write `content`, and compare the clock that dates the file with ours."""
        earliest = time.time()
        # A single os.write() may write fewer bytes than asked (#74).
        view = memoryview(content)
        while view:
            view = view[os.write(fd, view):]
        if sync:
            os.fsync(fd)
        self._clock.observe(os.fstat(fd).st_mtime, earliest, time.time())

    def _read_clock(self) -> None:
        """Compare the clocks with a file that is written for that and removed again.

        Nothing is compared where no table exists, and on a full disk, where a garbage
        collection is needed most.
        """
        try:
            fd, path = tempfile.mkstemp(dir=self._resolve_path("metadata"), prefix=f"{TEMP_PREFIX}clock.")
        except FileNotFoundError:
            return
        except OSError as e:
            if e.errno not in STORAGE_FULL:
                raise
            logger.warning(f"Disk full: the clock of {self.base_path} is taken to be this host's clock")
            return
        try:
            self._write_content(fd, b"0")
        except OSError as e:
            if e.errno not in STORAGE_FULL:
                raise
            logger.warning(f"Disk full: the clock of {self.base_path} is taken to be this host's clock")
        finally:
            os.close(fd)
            _remove_quietly(path)

    def clock_ms(self) -> float:
        """The clock that dates the files of this table. On a shared filesystem that is the
        server's clock, which can differ from this host's."""
        self._read_clock()
        return self._clock.now() * 1000

    def now_ms(self) -> int:
        if not self._clock.observed:
            self._read_clock()
        return int(self._clock.now() * 1000)

    def known_clock_ms(self) -> float:
        return self._clock.now() * 1000

    def create_exclusive(self, path: str, content: bytes) -> None:
        """Create-if-absent: a complete temporary file gets the final name in one step.

        Where the filesystem has hard links, os.link() does that and fails when another
        committer has the name (#86). Elsewhere an empty file reserves the name and
        os.replace() puts the content there, so a crash leaves at most an empty file, which
        readers take for a version that was not committed (#112).
        """
        full_path = self._resolve_path(path)
        temp_path = self._write_temporary(full_path, content)
        try:
            # Garbage collection takes the time of a version for the moment it became current.
            # It is set again below, because this process can be suspended in between.
            _set_time_to_now(temp_path)
            try:
                os.link(temp_path, full_path)
            except FileExistsError as e:
                self._replace_abandoned_placeholder(temp_path, full_path, e)
            except OSError as e:
                if e.errno not in _NO_HARD_LINKS:
                    raise
                self._publish_without_link(temp_path, full_path)
        except FileNotFoundError as e:
            raise CASConflictError(f"The temporary file for {full_path} is gone; this process was suspended") from e
        else:
            _set_time_to_now(full_path)
            fsync_directory(os.path.dirname(full_path))
        finally:
            _remove_quietly(temp_path)

    def sync_parent(self, path: str) -> None:
        fsync_directory(os.path.dirname(self._resolve_path(path)))

    def _publish_without_link(self, temp_path: str, full_path: str) -> None:
        """Reserve the name with an empty file and replace that file with the content.

        A committer that takes the name over removes our temporary file first. If this
        process was suspended, os.replace() therefore fails and changes nothing.
        """
        age = Stopwatch.start()
        try:
            placeholder = os.open(full_path, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
        except FileExistsError as e:
            self._replace_abandoned_placeholder(temp_path, full_path, e)
            return
        created = None
        try:
            try:
                created = os.fstat(placeholder)
            finally:
                os.close(placeholder)
            os.replace(temp_path, full_path)
        except BaseException:
            if created is not None and _is_own_placeholder(full_path, created, age):
                _remove_quietly(full_path)
            raise

    @staticmethod
    def _replace_abandoned_placeholder(temp_path: str, full_path: str, error: OSError) -> None:
        """Take over a name that a stopped committer reserved and never filled.

        Each committer needs its own temporary file to fill the name. Removing the files of
        the others and then looking at the name again leaves one committer that can fill it,
        also where the table lock does not reach other hosts. Both times in the age come from
        the filesystem.
        """
        try:
            existing = os.stat(full_path)
            age = os.stat(temp_path).st_mtime - existing.st_mtime
            if existing.st_size > 0 or age < ABANDONED_PLACEHOLDER_SECONDS:
                raise CASConflictError(f"{full_path} already exists") from error
            directory, name = os.path.split(full_path)
            for other in os.listdir(directory):
                path = os.path.join(directory, other)
                if other.startswith(TEMP_PREFIX) and other.endswith(f".{name}") and path != temp_path:
                    _remove_quietly(path)
            if os.stat(full_path).st_size > 0:
                raise CASConflictError(f"{full_path} was filled by its committer") from error
            logger.warning(f"{full_path} is empty and {age:.0f} s old: its committer stopped; replacing it")
            os.replace(temp_path, full_path)
        except FileNotFoundError:
            raise CASConflictError(f"Another committer is taking over {full_path}") from error

    def has_content(self, path: str) -> bool:
        return bool(_size_or_none(self._resolve_path(path)))

    def is_reserved(self, path: str) -> bool:
        full_path = self._resolve_path(path)
        return _size_or_none(full_path) == 0 and self._lacks_hard_links(os.path.dirname(full_path))

    @staticmethod
    def _lacks_hard_links(directory: str) -> bool:
        """Whether the filesystem of `directory` refuses hard links. Not known, and False, where
        this process may not write.

        Asked with a file of its own: Linux can refuse a link to a file of another user.
        """
        try:
            descriptor, own = tempfile.mkstemp(dir=directory, prefix=TEMP_PREFIX, suffix=".link")
        except OSError:
            return False
        os.close(descriptor)
        second = f"{own}.2"
        try:
            os.link(own, second)
        except OSError as e:
            return e.errno in _NO_HARD_LINKS and e.errno != errno.EACCES
        finally:
            _remove_quietly(own)
            _remove_quietly(second)
        return False

    @property
    def atomic_write_failures(self) -> bool:
        """Local writes go through temp file + os.replace: an exception means the
        rename never happened, so a failed write is guaranteed not visible."""
        return True

    def read_json(self, path: str) -> Dict[str, Any]:
        content = self.read_file(path)
        parsed: Dict[str, Any] = json.loads(content.decode("utf-8"))
        return parsed

    def write_json(self, path: str, data: Dict[str, Any]) -> None:
        """Atomically write JSON file with fsync.

        JSON serialization happens before any file I/O to minimize
        time spent with file handles open.
        """
        content = json.dumps(data, indent=2).encode("utf-8")
        self.write_file(path, content)  # Uses atomic write

    def exists(self, path: str) -> bool:
        full_path = self._resolve_path(path)
        return os.path.exists(full_path)

    def _walk(self, prefix: str) -> Iterator[Tuple[str, str]]:
        """(path relative to the table root, full path) of every file under `prefix`.

        The walk starts from the CANONICAL (symlink-resolved) prefix, so the
        returned paths must be computed against the CANONICAL base as well.
        Using the raw base here made every path under a symlinked table root
        come back as '../real_table/...', which never matches the reachability
        set the garbage collector compares against - so GC deleted the entire
        live table (#45).

        A directory that does not exist is empty. Any other error is raised: callers
        decide what to delete, or whether a table exists, from this listing (#104).
        """
        full_prefix = self._resolve_path(prefix)
        try:
            os.stat(full_prefix)
        except FileNotFoundError:
            return
        base_path = self._real_base_path()
        for root, _dirs, files in os.walk(full_prefix, onerror=_raise_unless_missing):
            for file in files:
                full_path = os.path.join(root, file)
                rel_path = os.path.relpath(full_path, base_path)
                if rel_path == os.pardir or rel_path.startswith(os.pardir + os.sep):
                    raise ValueError(
                        f"Security Error: listing under '{prefix}' produced a path outside "
                        f"the table root: '{rel_path}' (resolved '{full_path}', base '{base_path}')"
                    )
                yield rel_path, full_path

    def list_files(self, prefix: str) -> List[str]:
        """List files under `prefix`, as paths relative to the table root."""
        return [rel_path for rel_path, _full_path in self._walk(prefix)]

    def list_files_with_mtime(self, prefix: str) -> List[Tuple[str, float]]:
        """Walk once and stat each file in place (no second resolve per file, #77)."""
        result: List[Tuple[str, float]] = []
        for rel_path, full_path in self._walk(prefix):
            try:
                result.append((rel_path, os.path.getmtime(full_path)))
            except FileNotFoundError:
                continue  # removed between walk and stat (a concurrent GC or rollback)
        return result

    def path_resolver(self) -> Callable[[str], str]:
        """Resolves spelling and symbolic links; a path outside the table is only normalised."""
        base = self._real_base_path()
        inside = base.rstrip(os.sep) + os.sep
        parents: Dict[str, str] = {}

        def resolve(path: str) -> str:
            relative = path.replace("\\", "/").lstrip("/")
            normal = posixpath.normpath(relative)
            if ".." in relative.split("/"):
                full = os.path.realpath(os.path.join(base, relative))
            else:
                parent, _, name = normal.rpartition("/")
                if parent not in parents:
                    parents[parent] = os.path.realpath(os.path.join(base, parent))
                full = os.path.join(parents[parent], name)
                if os.path.islink(full):
                    full = os.path.realpath(full)
            return full[len(inside):].replace(os.sep, "/") if full.startswith(inside) else normal

        return resolve

    def delete_file(self, path: str) -> None:
        full_path = self._resolve_path(path)
        if os.path.exists(full_path):
            os.remove(full_path)

    def delete_files(self, paths: List[str], guard: Optional[Callable[[], None]] = None) -> bool:
        for path in paths:
            if guard is not None:
                guard()
            full_path = self._resolve_path(path)
            existed = os.path.exists(full_path)
            self.delete_file(path)
            if existed and guard is not None:
                self._notice_a_pause(os.path.dirname(full_path))
        return True

    def _notice_a_pause(self, directory: str) -> None:
        """Follow the clock of a file server if `directory`, which has just been changed, shows
        that it is ahead. The clocks of a paused virtual machine stand still."""
        try:
            changed, now = os.stat(directory).st_mtime, time.time()
        except OSError:
            return
        if changed > now:
            self._clock.observe(changed, now, now)

    def makedirs(self, path: str, exist_ok: bool = True) -> None:
        full_path = self._resolve_path(path)
        if not exist_ok and os.path.exists(full_path):
            raise FileExistsError(full_path)
        make_directories(full_path)

    def get_size(self, path: str) -> int:
        full_path = self._resolve_path(path)
        return os.path.getsize(full_path)

    def get_modified_time(self, path: str) -> float:
        full_path = self._resolve_path(path)
        return os.path.getmtime(full_path)

    def create_lock(self, path: str, timeout: float = 30.0) -> "LockProvider":
        from .lock_provider import LocalLockProvider
        full_path = self._resolve_path(path)
        return LocalLockProvider(full_path, timeout)
