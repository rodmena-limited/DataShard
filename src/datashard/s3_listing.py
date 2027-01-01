"""
Listings, sizes, ages and deletions on S3 (split out of s3_backend.py for the 500-line
file cap). Garbage collection decides from these answers what to delete, so an error is
retried and then raised, and never turned into a shorter listing.
"""

from typing import (
    TYPE_CHECKING,
    Any,
    Callable,
    ContextManager,
    Dict,
    List,
    Optional,
    Tuple,
)

from .logging_config import get_logger
from .s3_consistency import is_not_found_error, with_s3_retry
from .storage_backend import StorageBackend
from .storage_clock import http_date

logger = get_logger(__name__)

_PARALLEL_REQUESTS = 8


class _S3ListingMixin(StorageBackend):
    s3: Any
    bucket: str
    prefix: str

    if TYPE_CHECKING:  # provided by _S3ClientMixin

        def _guarded(self, guard: Optional[Callable[[], None]]) -> ContextManager[None]: ...

    def _get_s3_key(self, path: str) -> str:
        """Convert path to S3 key"""
        path = path.lstrip("/")
        return f"{self.prefix}/{path}" if self.prefix else path

    def list_files(self, prefix: str) -> List[str]:
        return [path for path, _mtime in self.list_files_with_mtime(prefix)]

    def list_files_with_mtime(self, prefix: str) -> List[Tuple[str, float]]:
        """Listing with LastModified per key: no HEAD per object (#77)."""
        # Directory semantics: '<table>/data' must list '<table>/data/...' only,
        # never the sibling '<table>/data_export/...' (#63: GC deleted those).
        s3_prefix = self._get_s3_key(prefix).rstrip("/")
        if s3_prefix:
            s3_prefix += "/"

        def list_op() -> List[Tuple[str, float]]:
            result: List[Tuple[str, float]] = []
            paginator = self.s3.get_paginator("list_objects_v2")
            for page in paginator.paginate(Bucket=self.bucket, Prefix=s3_prefix):
                for obj in page.get("Contents", []):
                    key = obj["Key"]
                    if self.prefix and key.startswith(self.prefix + "/"):
                        key = key[len(self.prefix) + 1 :]
                    result.append((key, float(obj["LastModified"].timestamp())))
            return result

        return with_s3_retry(list_op, f"S3 list+mtime: {s3_prefix}")

    def missing_files(self, paths: List[str]) -> List[str]:
        if len(paths) <= 1:
            return super().missing_files(paths)
        from concurrent.futures import ThreadPoolExecutor

        with ThreadPoolExecutor(max_workers=min(_PARALLEL_REQUESTS, len(paths))) as pool:
            return [path for path, exists in zip(paths, pool.map(self.exists, paths), strict=True) if not exists]

    def delete_file(self, path: str) -> None:
        """Delete an object, retrying transient errors.

        Without a retry a blip leaves an orphan behind on every GC pass.
        """
        key = self._get_s3_key(path)
        with_s3_retry(lambda: self.s3.delete_object(Bucket=self.bucket, Key=key), f"S3 delete: {key}")

    def delete_files(self, paths: List[str], guard: Optional[Callable[[], None]] = None) -> bool:
        """Bulk delete (DeleteObjects, 1000 keys per request), retried (#67)."""
        keys = [self._get_s3_key(p) for p in paths]
        requests = retries_in_botocore = 0
        for i in range(0, len(keys), 1000):
            chunk = keys[i : i + 1000]

            def delete_op(chunk: List[str] = chunk) -> None:
                nonlocal requests, retries_in_botocore
                if guard is not None:
                    guard()
                requests += 1
                resp = self.s3.delete_objects(
                    Bucket=self.bucket,
                    Delete={"Objects": [{"Key": k} for k in chunk], "Quiet": True},
                )
                retries_in_botocore += resp.get("ResponseMetadata", {}).get("RetryAttempts", 0)
                errors = resp.get("Errors") or []
                if errors:
                    raise IOError(f"S3 DeleteObjects reported {len(errors)} error(s): {errors[:3]}")

            with self._guarded(guard):
                with_s3_retry(delete_op, f"S3 bulk delete: {len(chunk)} keys")
        return retries_in_botocore == 0 and requests == len(range(0, len(keys), 1000))

    def _head(self, path: str, purpose: str) -> Dict[str, Any]:
        key = self._get_s3_key(path)

        def head_op() -> Dict[str, Any]:
            try:
                return dict(self.s3.head_object(Bucket=self.bucket, Key=key))
            except Exception as e:
                if is_not_found_error(e) and not isinstance(e, FileNotFoundError):
                    raise FileNotFoundError(f"S3 object not found: s3://{self.bucket}/{key}") from e
                raise

        return with_s3_retry(head_op, f"S3 {purpose}: {key}")

    def get_size(self, path: str) -> int:
        return int(self._head(path, "size")["ContentLength"])

    def get_modified_time(self, path: str) -> float:
        """Object mtime, retried: GC compares it against the grace period, and
        a failure there is treated as 'cannot classify'."""
        return float(self._head(path, "mtime")["LastModified"].timestamp())

    def clock_ms(self) -> float:
        """The S3 server's clock, from the HTTP Date header of a HEAD request (#77).

        Falls back to the local clock (with a warning) only if the provider sends
        no Date header - HTTP/1.1 requires one, so that should not happen.
        """
        key = self._get_s3_key("metadata/version-hint.text")

        def head_op() -> Dict[str, Any]:
            try:
                return dict(self.s3.head_object(Bucket=self.bucket, Key=key))
            except Exception as e:
                if is_not_found_error(e):
                    return dict(getattr(e, "response", {}))  # the headers travel with the error
                raise

        resp = with_s3_retry(head_op, "S3 clock (HEAD)")
        date = http_date(resp.get("ResponseMetadata", {}).get("HTTPHeaders", {}))
        if date is not None:
            return date.timestamp() * 1000
        logger.warning("S3 response carried no usable Date header; using the local clock for GC age decisions")
        return super().clock_ms()
