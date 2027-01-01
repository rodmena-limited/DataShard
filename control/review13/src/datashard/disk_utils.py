"""
Disk utilities for datashard: free-space checks and durable directories.
"""

import errno
import os
import shutil
from typing import NamedTuple

from .logging_config import get_logger

logger = get_logger(__name__)

STORAGE_FULL = frozenset({errno.ENOSPC, errno.EDQUOT})


class DiskSpace(NamedTuple):
    """Disk space information."""

    total: int  # Total bytes
    used: int  # Used bytes
    free: int  # Free bytes
    percent_used: float  # Percentage used (0-100)


def get_disk_space(path: str) -> DiskSpace:
    """Get disk space information for a path.

    Args:
        path: Path to check (file or directory)

    Returns:
        DiskSpace information
    """
    # Get directory path
    if os.path.isfile(path):
        path = os.path.dirname(path)
    elif not os.path.exists(path):
        # Use parent directory
        path = os.path.dirname(path) or "."

    # Get disk usage
    stat = shutil.disk_usage(path)

    percent_used = (stat.used / stat.total * 100) if stat.total > 0 else 0

    return DiskSpace(
        total=stat.total,
        used=stat.used,
        free=stat.free,
        percent_used=percent_used,
    )


DEFAULT_MIN_FREE_BYTES = 64 << 20  # 64 MiB: sized for datashard's own writes, not for 'a healthy server' (#82)


def check_disk_space(
    path: str,
    required_bytes: int,
    warn_threshold: float = 90.0,
    error_threshold: float = 95.0,
    min_free_bytes: int | None = None,
) -> None:
    """Refuse a write only when the volume is genuinely short of space.

    A write is refused when free bytes < max(4 x required_bytes, min_free_bytes);
    min_free_bytes defaults to DATASHARD_MIN_FREE_BYTES or 64 MiB. The percentage
    thresholds only WARN: a 95 %-full 10 TB volume still has 500 GB free, and
    refusing every write there - including the commit-point hint - turned the
    whole lake read-only (#70). A 1 GiB floor in turn refused 2 KB metadata writes
    on /tmp and in containers with less than a gigabyte free (#82).

    Raises:
        IOError: If free space is below the absolute floor.
    """
    if min_free_bytes is None:
        raw = os.getenv("DATASHARD_MIN_FREE_BYTES", "").strip()
        try:
            min_free_bytes = int(raw) if raw else DEFAULT_MIN_FREE_BYTES
        except ValueError:
            logger.warning(f"Ignoring invalid DATASHARD_MIN_FREE_BYTES={raw!r}")
            min_free_bytes = DEFAULT_MIN_FREE_BYTES

    space = get_disk_space(path)
    needed = max(4 * required_bytes, min_free_bytes)

    logger.debug(
        f"Disk space check for {path}: "
        f"{space.free / (1024**3):.2f} GB free "
        f"({100 - space.percent_used:.1f}% available)"
    )

    if space.free < needed:
        msg = (
            f"Insufficient disk space: {space.free / (1024**3):.2f} GB free, "
            f"need at least {needed / (1024**2):.1f} MB (4 x write size or the "
            f"{min_free_bytes / (1024**2):.0f} MB floor; DATASHARD_MIN_FREE_BYTES)"
        )
        logger.error(msg)
        raise IOError(msg)

    if space.percent_used >= error_threshold:
        logger.warning(
            f"Disk nearly full: {space.percent_used:.1f}% used "
            f"({space.free / (1024**3):.2f} GB free); writes continue above the free-space floor"
        )
    elif space.percent_used >= warn_threshold:
        logger.warning(
            f"Disk space low: {space.percent_used:.1f}% used (threshold: {warn_threshold}%)"
        )


def estimate_write_size(data: bytes, overhead_factor: float = 1.2) -> int:
    """Estimate disk space required for writing data.

    Args:
        data: Data to write
        overhead_factor: Overhead multiplier (for filesystem overhead, temp files, etc.)

    Returns:
        Estimated bytes required
    """
    return int(len(data) * overhead_factor)


# What a platform or filesystem answers that cannot sync a directory.
_NO_DIRECTORY_SYNC = frozenset({
    errno.EINVAL, errno.ENOTSUP, errno.EOPNOTSUPP, errno.ENOSYS, errno.EACCES, errno.EPERM, errno.EBADF,
    errno.EISDIR,
})


def fsync_directory(path: str) -> None:
    """Make the entries of a directory durable, where the platform can do that.

    Raises:
        OSError: the storage failed (EIO, for example), so the entries may not be durable.
    """
    try:
        fd = os.open(path, os.O_RDONLY)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)
    except OSError as e:
        if e.errno not in _NO_DIRECTORY_SYNC:
            raise


def make_directories(path: str) -> None:
    """Create `path` and its missing parents, and make the new entries durable (#112)."""
    created = []
    current = path
    while current and not os.path.isdir(current):
        created.append(current)
        parent = os.path.dirname(current)
        if parent == current:
            break
        current = parent
    if not created:
        return
    os.makedirs(path, exist_ok=True)
    for directory in reversed(created):
        fsync_directory(os.path.dirname(directory) or ".")
