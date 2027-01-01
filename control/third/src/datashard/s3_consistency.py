"""
S3 eventual consistency handling for datashard.

Provides retry logic and consistency checks for S3 operations.
"""

import time
from datetime import datetime, timezone
from typing import Any, Callable, Dict, Optional, TypeVar

from .logging_config import get_logger
from .storage_clock import http_date

logger = get_logger(__name__)

T = TypeVar("T")


try:
    from botocore.exceptions import BotoCoreError, ClientError
    # Catch specific S3 errors + generic IO errors
    RETRYABLE_EXCEPTIONS: Any = (ClientError, BotoCoreError, IOError, OSError)
except ImportError:
    # Fallback if boto3 not installed (though unlikely if using S3)
    RETRYABLE_EXCEPTIONS = (IOError, OSError)


# S3 error codes that can never succeed on retry: retrying them only turns a
# fast, clear failure into a slow one (and hammers a service that already said
# no). 404/NoSuchKey are deliberately NOT here - under eventual consistency a
# just-written object can briefly read as missing.
PERMANENT_S3_ERROR_CODES = frozenset({
    "AccessDenied",
    "AllAccessDisabled",
    "AccountProblem",
    "AuthorizationHeaderMalformed",
    "InvalidAccessKeyId",
    "InvalidBucketName",
    "InvalidObjectState",
    "InvalidToken",
    "NoSuchBucket",
    "PermanentRedirect",
    "SignatureDoesNotMatch",
    "TokenRefreshRequired",
    "UnauthorizedAccess",
    "403",
    "401",
})


def is_permanent_s3_error(exc: BaseException) -> bool:
    """True when an exception is an S3 error that retrying cannot fix."""
    response = getattr(exc, "response", None)
    if not isinstance(response, dict):
        return False
    code = response.get("Error", {}).get("Code", "")
    return code in PERMANENT_S3_ERROR_CODES


# S3 has been strongly consistent (read-after-write for new objects AND overwrites)
# since December 2020, and every S3-compatible provider datashard targets is too.
# A missing object is therefore a definitive answer: retrying it five times with
# backoff only turned every "not found" into a 3-second stall (#67).
NOT_FOUND_S3_ERROR_CODES = frozenset({"404", "NoSuchKey", "NotFound"})


def is_not_found_error(exc: BaseException) -> bool:
    """True for a missing object: FileNotFoundError or an S3 404 / NoSuchKey."""
    if isinstance(exc, FileNotFoundError):
        return True
    response = getattr(exc, "response", None)
    if not isinstance(response, dict):
        return False
    return response.get("Error", {}).get("Code", "") in NOT_FOUND_S3_ERROR_CODES


PRECONDITION_S3_ERROR_CODES = frozenset({"PreconditionFailed", "412", "ConditionalRequestConflict"})

_TRANSIENT_S3_ERROR_CODES = frozenset({
    "InternalError",
    "RequestTimeout",
    "RequestTimeoutException",
    "ServiceUnavailable",
    "SlowDown",
    "Throttling",
    "ThrottlingException",
    "TooManyRequests",
})


def _s3_error(exc: BaseException) -> Dict[str, Any]:
    response = getattr(exc, "response", None)
    return response if isinstance(response, dict) else {}


def is_precondition_failure(exc: BaseException) -> bool:
    """True when S3 refused a conditional write because its condition did not hold."""
    return _s3_error(exc).get("Error", {}).get("Code", "") in PRECONDITION_S3_ERROR_CODES


def is_transient_s3_error(exc: BaseException) -> bool:
    """True for an S3 or network error that the same request may not meet again."""
    response = _s3_error(exc)
    if response:
        code = response.get("Error", {}).get("Code", "")
        status = response.get("ResponseMetadata", {}).get("HTTPStatusCode") or 0
        if code == "NotImplemented" or status == 501:
            return False
        return code in _TRANSIENT_S3_ERROR_CODES or str(code) in ("429", "500", "502", "503", "504") or (
            status == 429 or status >= 500
        )
    try:
        from botocore.exceptions import (
            ConnectionError as BotoConnectionError,
            HTTPClientError,
        )
    except ImportError:
        return isinstance(exc, (ConnectionError, TimeoutError))
    return isinstance(exc, (BotoConnectionError, HTTPClientError, ConnectionError, TimeoutError))


def server_time(answer: Dict[str, Any]) -> datetime:
    """The time in the `Date` header of an S3 answer, or this host's time without one."""
    headers = answer.get("ResponseMetadata", {}).get("HTTPHeaders", {})
    return http_date(headers) or datetime.now(timezone.utc)


class S3ConsistencyHandler:
    """Handles S3 eventual consistency with retry logic."""

    def __init__(
        self,
        max_retries: int = 5,
        initial_delay: float = 0.1,
        max_delay: float = 5.0,
        backoff_factor: float = 2.0,
        retryable_exceptions: tuple[type[BaseException], ...] = RETRYABLE_EXCEPTIONS,
    ):
        """Initialize S3 consistency handler.

        Args:
            max_retries: Maximum number of retries
            initial_delay: Initial delay in seconds
            max_delay: Maximum delay in seconds
            backoff_factor: Exponential backoff multiplier
            retryable_exceptions: Tuple of exceptions to retry
        """
        self.max_retries = max_retries
        self.initial_delay = initial_delay
        self.max_delay = max_delay
        self.backoff_factor = backoff_factor
        self.retryable_exceptions = retryable_exceptions

    def retry_with_backoff(
        self,
        operation: Callable[[], T],
        operation_name: str = "S3 operation",
        expected_value: Optional[Any] = None,
    ) -> T:
        """Retry operation with exponential backoff.

        Args:
            operation: Operation to retry
            operation_name: Description for logging
            expected_value: If provided, retry until result equals this

        Returns:
            Result of operation

        Raises:
            Exception: If all retries exhausted or non-retryable exception occurs
        """
        delay = self.initial_delay
        last_exception = None

        for attempt in range(self.max_retries + 1):
            try:
                logger.debug(
                    f"{operation_name} - attempt {attempt + 1}/{self.max_retries + 1}"
                )
                result = operation()

                # If expected value specified, check if we got it
                if expected_value is not None and result != expected_value:
                    if attempt < self.max_retries:
                        logger.warning(
                            f"{operation_name} returned unexpected value, "
                            f"retrying in {delay:.2f}s..."
                        )
                        time.sleep(delay)
                        delay = min(delay * self.backoff_factor, self.max_delay)
                        continue
                    else:
                        logger.error(
                            f"{operation_name} - max retries exhausted, "
                            f"got unexpected value"
                        )
                        return result

                logger.debug(f"{operation_name} succeeded")
                return result

            except self.retryable_exceptions as e:
                last_exception = e
                if is_permanent_s3_error(e):
                    # Credentials, permissions or a missing bucket: no number of
                    # retries changes the answer.
                    logger.error(f"{operation_name} failed permanently: {e}")
                    raise
                if is_not_found_error(e):
                    # Strongly consistent store: missing is missing (#67).
                    raise
                if attempt < self.max_retries:
                    logger.warning(
                        f"{operation_name} failed: {e}, retrying in {delay:.2f}s..."
                    )
                    time.sleep(delay)
                    delay = min(delay * self.backoff_factor, self.max_delay)
                else:
                    logger.error(f"{operation_name} - max retries exhausted: {e}")
                    raise
            except Exception as e:
                # Non-retryable exception (e.g. ValueError, TypeError)
                logger.error(f"{operation_name} failed with non-retryable error: {e}")
                raise

        # Should not reach here, but just in case
        if last_exception:
            raise last_exception
        raise RuntimeError(f"{operation_name} failed after all retries")

    def read_after_write(
        self,
        write_op: Callable[[], None],
        read_op: Callable[[], T],
        operation_name: str = "S3 write-then-read",
    ) -> T:
        """Perform write then ensure read sees the write (handles eventual consistency).

        Args:
            write_op: Write operation
            read_op: Read operation
            operation_name: Description for logging

        Returns:
            Result of read operation
        """
        logger.debug(f"{operation_name} - performing write")
        write_op()

        # Wait a bit for S3 eventual consistency
        logger.debug(f"{operation_name} - waiting for consistency")
        time.sleep(self.initial_delay)

        # Retry read with backoff to handle consistency delay
        logger.debug(f"{operation_name} - performing read with retry")
        return self.retry_with_backoff(read_op, f"{operation_name} (read)")


# Global instance for easy use
default_handler = S3ConsistencyHandler()


def with_s3_retry(operation: Callable[[], T], operation_name: str = "S3 operation") -> T:
    """Convenience function to retry S3 operations.

    Args:
        operation: Operation to retry
        operation_name: Description for logging

    Returns:
        Result of operation
    """
    return default_handler.retry_with_backoff(operation, operation_name)
