"""
S3 locks: the shared lease logic and the conditional-write provider (split out of
lock_provider.py, #113).
"""

import logging
import os
import random
import threading
import time
import uuid
from typing import Any, Callable, Dict, Optional, Set

from .exceptions import LockTimeoutError
from .fork_safety import reset_after_fork
from .lock_provider import LockProvider
from .s3_consistency import is_precondition_failure, is_transient_s3_error, server_time

logger = logging.getLogger(__name__)


class S3LockProviderBase(LockProvider):
    """Base class for S3-based distributed locks."""

    # How far past the lease an acquire waits before giving up. A lock can only be
    # taken over once it is OLDER than the lease, so a deadline inside the lease can
    # never break an abandoned one (#96).
    TAKEOVER_MARGIN_SECONDS = 15

    def __init__(
        self,
        s3_client: Any,
        bucket: str,
        key: str,
        timeout: float = 30.0,
        lease_seconds: int = 60,
        takeover_margin_seconds: Optional[float] = None,
        client_source: Optional[Callable[[], Any]] = None,
    ):
        """`client_source` returns the client to use now; it replaces `s3_client` for a
        backend that changes its client, which happens after a fork (#116)."""
        self.s3 = s3_client
        self._client_source = client_source
        self._client_pid = os.getpid()
        self.bucket = bucket
        self.key = key
        self.timeout = timeout
        self.lease_seconds = lease_seconds
        self.takeover_margin_seconds = (
            self.TAKEOVER_MARGIN_SECONDS if takeover_margin_seconds is None else takeover_margin_seconds
        )
        self.lock_id = str(uuid.uuid4())
        self.is_locked = False
        # True from the first request of an acquire until the release: the lock object may
        # be ours although no answer said so.
        self._may_hold = False
        # Ids of our own locks whose release got no answer. Nobody renews those.
        self._unreleased: Set[str] = set()
        # Monotonic deadline of our own lease (polling provider; None = unset).
        self._lease_deadline: Optional[float] = None
        self._heartbeat_thread: Optional[threading.Thread] = None
        self._stop_heartbeat = threading.Event()
        # ETag of the lock object as last written by us (CAS providers only).
        # Guarded by _state_lock: accessed from both the owner and heartbeat threads.
        self._etag: Optional[str] = None
        self._renewals = 0
        self._state_lock = threading.Lock()
        reset_after_fork(self)

    def _after_fork_in_child(self) -> None:
        """Forget the lock without deleting it: it belongs to the parent, whose heartbeat
        thread does not exist here."""
        self.is_locked = False
        self._may_hold = False
        self._unreleased = set()
        self._lease_deadline = None
        self._heartbeat_thread = None
        self._stop_heartbeat = threading.Event()
        self._state_lock = threading.Lock()
        self._etag = None

    def _owns(self, content: str) -> bool:
        """Whether a lock body carries this acquire's id. Renewals add ':<count>'."""
        return content.split(":", 1)[0] == self.lock_id

    def _is_unreleased(self, content: str) -> bool:
        """Whether a lock body carries the id of an earlier acquire that could not release it."""
        return content.split(":", 1)[0] in self._unreleased

    def _age(self, answer: Dict[str, Any]) -> Optional[float]:
        """Seconds since the lock was written, on the clock of the S3 server, which also set
        LastModified. None if the answer does not say when that was."""
        written = answer.get("LastModified")
        return None if written is None else float((server_time(answer) - written).total_seconds())

    def _read_lock(self) -> Any:
        """(body, answer) of the lock object."""
        answer = self.s3.get_object(Bucket=self.bucket, Key=self.key)
        return answer["Body"].read().decode("utf-8"), answer

    def acquire(self) -> bool:
        """Acquire the lock, breaking one whose holder is gone.

        The deadline is at least `lease_seconds` plus a margin, WHATEVER timeout the
        caller asked for. A lock is only takeable once it is older than the lease, so a
        shorter deadline can never break a lock left behind by a killed process: the
        call fails, and only a retry made after the lease has run down succeeds. That
        is exactly what a 30 s timeout against a 60 s lease did - every first attempt
        after a crash raised TimeoutError, with nothing to say it was transient (#96).

        Transient S3 errors are retried until the same deadline (#113). Each call uses a
        new lock id, so a delayed write of an earlier call cannot pass for this one.
        """
        if self._client_source is not None and self._client_pid != os.getpid():
            self.s3, self._client_pid = self._client_source(), os.getpid()
        start_time = time.monotonic()
        deadline = start_time + max(self.timeout, self.lease_seconds + self.takeover_margin_seconds)
        self.lock_id = str(uuid.uuid4())
        self._renewals = 0
        self._may_hold = True
        failure: Optional[Exception] = None
        while True:
            try:
                if self._try_acquire():
                    self.is_locked = True
                    self._start_heartbeat()
                    return True
                failure = None
                self._check_and_break_expired_lock()
            except Exception as e:
                if not is_transient_s3_error(e):
                    raise
                failure = e
                logger.warning(f"S3 lock request for {self.key} failed, trying again: {e}")

            if time.monotonic() >= deadline:
                waited = time.monotonic() - start_time
                if failure is not None:
                    raise LockTimeoutError(
                        f"Failed to acquire the lock at {self.key} after {waited:.0f}s: S3 did not "
                        f"answer the last request ({failure})"
                    ) from failure
                raise LockTimeoutError(
                    f"Failed to acquire the lock at {self.key} after {waited:.0f}s. "
                    f"{self._holder_description()} A lock is broken automatically once it is "
                    f"older than its {self.lease_seconds}s lease, so this means the holder is "
                    f"alive and renewing it - another writer, a maintenance job, or a migration "
                    f"still running. Wait for it rather than deleting the lock object: deleting "
                    f"one that is still held lets two writers commit at once."
                )

            # Wait with randomized jitter before retrying. random.uniform
            # de-correlates contending processes; the previous time-based
            # jitter gave all waiters nearly identical sleeps.
            time.sleep(random.uniform(0.3, 0.9))

    def _try_acquire(self) -> bool:
        """Subclasses must implement the actual lock acquisition logic."""
        raise NotImplementedError

    def _holder_description(self) -> str:
        """One sentence about the lock that is in the way, for the timeout message."""
        try:
            resp = self.s3.head_object(Bucket=self.bucket, Key=self.key)
        except Exception:  # noqa: BLE001 - a diagnostic must never mask the timeout
            return "The lock could not be inspected."
        age = self._age(resp)
        if age is None:
            return "S3 does not say when it was last renewed, so it cannot expire."
        return f"It was last renewed {age:.0f}s ago (lease {self.lease_seconds}s)."

    def _check_and_break_expired_lock(self) -> bool:
        """Subclasses handle expired locks; CAS providers take over atomically in _try_acquire."""
        return False

    def is_held(self) -> bool:
        """Verify ownership by reading the lock object content.

        A content mismatch is decisive (someone else owns it). A transport
        error is not: it is retried once. If the retry also fails, ownership is
        unknown and we report False (fail closed).
        """
        if not self.is_locked:
            return False
        import botocore.exceptions

        for attempt in range(2):
            try:
                content, _answer = self._read_lock()
                if not self._owns(content):
                    self.is_locked = False
                    return False
                return True
            except botocore.exceptions.ClientError as e:
                from .s3_consistency import is_permanent_s3_error

                if is_permanent_s3_error(e) or attempt == 1:
                    return False
                time.sleep(0.2)
            except Exception:
                return False
        return False

    def _start_heartbeat(self) -> None:
        """Start the heartbeat thread to renew lock lease.

        Each thread has its own stop event: one that is still waiting for an answer when
        the lock is released must not resume with the next acquire.
        """
        self._stop_heartbeat = threading.Event()
        self._heartbeat_thread = threading.Thread(
            target=self._heartbeat_loop,
            args=(self._stop_heartbeat,),
            name=f"S3Lock-Heartbeat-{self.lock_id[:8]}",
            daemon=True
        )
        self._heartbeat_thread.start()

    def _stop_heartbeat_thread(self) -> None:
        """Stop the heartbeat thread."""
        self._stop_heartbeat.set()
        if self._heartbeat_thread and self._heartbeat_thread.is_alive():
            self._heartbeat_thread.join(timeout=2.0)
        self._heartbeat_thread = None

    def _renew_once(self) -> bool:
        """Renew the lease. True when it was renewed, False when a retry should come soon.
        A provider that finds the lock lost sets `is_locked` to False."""
        raise NotImplementedError

    def _heartbeat_loop(self, stop: threading.Event) -> None:
        """Renew every third of the lease, and sooner after a renewal that failed."""
        interval = self.lease_seconds / 3.0
        wait = interval

        while not stop.wait(wait):
            if not self.is_locked:
                break
            renewed: Optional[bool] = False
            try:
                renewed = self._renew_once()
            except Exception as e:
                logger.error(f"Unexpected error in lock heartbeat: {e}")
            wait = interval if renewed is not False else min(interval, 2.0)

    def release(self) -> None:
        """Delete the lock object if it is ours. Safe to call again after an interrupt.

        Also covers an acquire that ended without an answer: the object can carry our id
        although acquire() did not return.
        """
        if not (self.is_locked or self._may_hold):
            return
        self._stop_heartbeat_thread()

        from .s3_consistency import is_not_found_error

        try:
            content, _answer = self._read_lock()
            if self._owns(content):
                self.s3.delete_object(Bucket=self.bucket, Key=self.key)
            elif self.is_locked:
                logger.warning(
                    f"Skipping release of S3 lock at {self.key}: Lock owner changed "
                    f"(expected {self.lock_id}, got {content})"
                )
        except Exception as e:
            if not is_not_found_error(e):
                self._unreleased.add(self.lock_id)
                logger.warning(f"Error releasing S3 lock: {e}")

        self.is_locked = False
        self._may_hold = False
        self._lease_deadline = None
        with self._state_lock:
            self._etag = None


class S3LockProvider(S3LockProviderBase):
    """S3-based distributed lock using conditional writes (If-None-Match / If-Match).

    Requires S3 provider support for conditional PUT operations - AWS S3, OVH
    Object Storage (verified 2026-09-06), MinIO and most others honour them.
    S3StorageBackend probes the provider rather than trusting a list (#59).

    All lock-object mutations are compare-and-swap:
    - create: PUT If-None-Match:* (only one creator wins)
    - stale takeover: PUT If-Match:<observed etag> (only one breaker wins, and
      taking over IS acquiring - there is no delete window for a third party)
    - renewal: PUT If-Match:<our last etag> (a renewal after theft fails
      instead of silently resurrecting our lock)

    The body is the lock id, followed by a count from the first renewal on. The ETag is a
    hash of the body, so each renewal changes it and a takeover that was prepared before
    the renewal fails. A refused write is checked against the stored body, because the
    answer to our own write can get lost (#113).
    """

    def _set_etag(self, etag: Optional[str]) -> None:
        with self._state_lock:
            self._etag = etag

    def _try_acquire(self) -> bool:
        try:
            resp = self.s3.put_object(
                Bucket=self.bucket,
                Key=self.key,
                Body=self.lock_id.encode("utf-8"),
                IfNoneMatch="*",
            )
        except Exception as e:
            if not is_precondition_failure(e):
                raise
            return self._try_takeover_expired()
        self._set_etag(resp.get("ETag"))
        return True

    def _try_takeover_expired(self) -> bool:
        """Take the existing lock if it is ours already or has expired.

        Unlike delete-then-recreate, this leaves no window in which a third
        process can slip in between our decision and our write: if anything
        about the lock object changed (renewal, another breaker), our If-Match
        precondition fails and we simply retry the outer loop.

        A lock that this provider could not release is taken over at once.
        """
        from .s3_consistency import is_not_found_error

        try:
            content, resp = self._read_lock()
        except Exception as e:
            if is_not_found_error(e):
                return False
            raise

        if self._owns(content):
            logger.warning(f"The answer to an S3 lock write at {self.key} was lost; the lock is held")
            self._set_etag(resp.get("ETag"))
            return True

        if self._is_unreleased(content):
            logger.warning(f"Taking over the S3 lock at {self.key} that an earlier commit could not release")
        else:
            age = self._age(resp)
            if age is None or age <= self.lease_seconds:
                return False
            logger.warning(
                f"Taking over expired S3 lock at {self.key} (age {age:.0f}s > lease {self.lease_seconds}s)"
            )
        try:
            put_resp = self.s3.put_object(
                Bucket=self.bucket,
                Key=self.key,
                Body=self.lock_id.encode("utf-8"),
                IfMatch=resp.get("ETag"),
            )
        except Exception as e:
            if is_precondition_failure(e) or is_not_found_error(e):
                return False
            raise
        self._set_etag(put_resp.get("ETag"))
        self._unreleased.clear()
        return True

    def _renew_once(self) -> bool:
        """Renew the lease with a conditional PUT keyed to our last-known ETag."""
        from .s3_consistency import is_not_found_error

        with self._state_lock:
            etag = self._etag
        if etag is None:
            return True
        self._renewals += 1
        try:
            resp = self.s3.put_object(
                Bucket=self.bucket,
                Key=self.key,
                Body=f"{self.lock_id}:{self._renewals}".encode(),
                IfMatch=etag,
            )
            self._set_etag(resp.get("ETag"))
            logger.debug(f"Renewed S3 lock at {self.key}")
            return True
        except Exception as e:
            if not (is_precondition_failure(e) or is_not_found_error(e)):
                logger.warning(f"Failed to renew S3 lock, trying again soon: {e}")
                return False
        try:
            content, resp = self._read_lock()
        except Exception as e:
            if not is_not_found_error(e):
                logger.warning(f"Failed to check S3 lock after a refused renewal: {e}")
                return False
            content = ""
        if self._owns(content):
            self._set_etag(resp.get("ETag"))
            return content == f"{self.lock_id}:{self._renewals}"
        logger.warning(f"Lost S3 lock at {self.key} (stolen or expired). Stopping heartbeat.")
        self.is_locked = False
        return True
