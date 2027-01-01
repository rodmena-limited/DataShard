"""
The S3 client of a storage backend, and what it does around each request (split out of
s3_backend.py for the 500-line file cap).

A client is not used across a fork: parent and child would read each other's answers from
one connection (#116).
"""

import os
import threading
from contextlib import contextmanager
from typing import Any, Callable, Dict, Generator, Optional, Tuple

from .storage_clock import StorageClock


class _S3ClientMixin:
    """Provides `s3`, a boto3 client that belongs to the current process."""

    endpoint_url: Optional[str]
    access_key: Optional[str]
    secret_key: Optional[str]
    region: str
    _clock: StorageClock
    _guards: threading.local
    _client_of_pid: Tuple[int, Any] = (0, None)

    @property
    def s3(self) -> Any:
        pid, client = self._client_of_pid
        if client is None or pid != os.getpid():
            client = self._new_client()
            self._client_of_pid = (os.getpid(), client)
        return client

    @s3.setter
    def s3(self, client: Any) -> None:
        self._client_of_pid = (os.getpid(), client)

    def _new_client(self) -> Any:
        import boto3
        from botocore.config import Config

        settings: Dict[str, Any] = {
            "region_name": self.region,
            # botocore's own retries multiply datashard's with_s3_retry layer; one
            # low-level retry for connection blips is enough (#74). The pool size
            # serves parallel scans without 'connection pool is full' churn.
            "config": Config(retries={"max_attempts": 2, "mode": "standard"}, max_pool_connections=32),
        }
        if self.endpoint_url:
            settings["endpoint_url"] = self.endpoint_url
        if self.access_key and self.secret_key:
            settings["aws_access_key_id"] = self.access_key
            settings["aws_secret_access_key"] = self.secret_key
        client = boto3.session.Session().client("s3", **settings)
        client.meta.events.register("after-call.s3", self._clock.observe_answer)
        client.meta.events.register("before-send.s3", self._check_guard)
        return client

    @contextmanager
    def _guarded(self, guard: Optional[Callable[[], None]]) -> Generator[None, None, None]:
        """Call `guard` before every HTTP request that this thread sends, which includes the
        retries inside botocore. If it raises, the request is not sent."""
        self._guards.current = guard
        try:
            yield
        finally:
            self._guards.current = None

    def _check_guard(self, **_event: Any) -> None:
        """botocore `before-send` handler."""
        guard = getattr(self._guards, "current", None)
        if guard is not None:
            guard()

    def now_ms(self) -> int:
        """Time for new snapshots and metadata, on the clock of the S3 server (#115)."""
        return int(self._clock.now() * 1000)

    def known_clock_ms(self) -> float:
        return self._clock.now() * 1000
