"""
Does this S3 endpoint honour conditional PUTs? Ask it, never assume (#59). Split out of
s3_backend.py for the 500-line file cap (#71).
"""

from typing import Any, Callable, Dict, Optional, Tuple

from .logging_config import get_logger
from .s3_consistency import (
    is_permanent_s3_error,
    is_precondition_failure,
    is_transient_s3_error,
    with_s3_retry,
)

logger = get_logger(__name__)

# Providers found to honour / ignore conditional PUTs, keyed by (endpoint, bucket).
# One probe per process per bucket, not one per Table.
_CAS_SUPPORT_CACHE: Dict[Tuple[Optional[str], str], bool] = {}


def _refuses(s3: Any, bucket: str, key: str, **condition: str) -> bool:
    """Whether a PUT whose condition cannot hold is refused with 412.

    Any other final answer means the provider does not support the condition. A transient
    error is no answer: it is retried and then raised (#113).
    """

    def put() -> bool:
        try:
            s3.put_object(Bucket=bucket, Key=key, Body=b"overwrite", **condition)
            return False
        except Exception as e:
            if is_precondition_failure(e):
                return True
            if is_transient_s3_error(e) or not hasattr(e, "response"):
                raise
            if is_permanent_s3_error(e):
                logger.warning(f"S3 refused a conditional write probe: {e}")
            return False

    return with_s3_retry(put, f"S3 conditional write probe: {key}")


def detect_conditional_writes(
    s3: Any, bucket: str, key_for: Callable[[str], str], endpoint_url: Optional[str]
) -> bool:
    """Ask the provider, don't believe a comment (#59).

    Writes a small probe object, then re-PUTs it with If-None-Match:* and with a
    stale If-Match. A provider that honours preconditions answers 412 to both;
    one that silently overwrites (or rejects the header) is treated as having
    NO conditional-write support - enabling CAS there would be unsafe. The
    result is cached per (endpoint, bucket) for the process lifetime. A probe that
    ends in a transient error raises it and caches nothing (#113).
    """
    import uuid

    cache_key = (endpoint_url, bucket)
    if cache_key in _CAS_SUPPORT_CACHE:
        return _CAS_SUPPORT_CACHE[cache_key]

    key = key_for(f".locks/.cas-probe-{uuid.uuid4().hex}")
    try:
        with_s3_retry(lambda: s3.put_object(Bucket=bucket, Key=key, Body=b"probe"), f"S3 write: {key}")
        supported = _refuses(s3, bucket, key, IfNoneMatch="*") and _refuses(
            s3, bucket, key, IfMatch='"00000000000000000000000000000000"'
        )
    finally:
        try:
            s3.delete_object(Bucket=bucket, Key=key)
        except Exception:  # noqa: BLE001 - best-effort cleanup of the probe object
            pass

    if supported:
        logger.info(f"S3 endpoint {endpoint_url or 'aws'} honours conditional writes: using CAS locking")
    else:
        logger.error(
            f"S3 endpoint {endpoint_url or 'aws'} does NOT honour conditional writes "
            f"(If-None-Match / If-Match); only the unsafe polling lock is available"
        )
    _CAS_SUPPORT_CACHE[cache_key] = supported
    return supported
