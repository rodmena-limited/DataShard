"""
The S3 client of a storage backend, and what it does around each request (split out of
s3_backend.py for the 500-line file cap).

Tables with the same endpoint, region and explicit credentials share one client, because each
client holds about 10 MB (#125). A client is not used across a fork: parent and child would read
each other's answers from one connection (#116).
"""

import os
import threading
import weakref
from contextlib import contextmanager
from typing import Any, Callable, Dict, Generator, Optional, Tuple

from .fork_safety import reset_after_fork
from .storage_clock import StorageClock

_Key = Tuple[Optional[str], Optional[str], str, str]


class S3Connection:
    """A boto3 client, the clock of its server, and the guards of the threads that use it."""

    def __init__(self, client: Any):
        self.client = client
        self.pid = os.getpid()
        self.clock = StorageClock()
        self.guards = threading.local()

    def register_handlers(self) -> None:
        # Bound methods would be references from the client back to this object, which would
        # then live until the next run of the garbage collector of Python.
        clock, guards = self.clock, self.guards

        def check_guard(**_request: Any) -> None:
            guard = getattr(guards, "current", None)
            if guard is not None:
                guard()

        self.client.meta.events.register("after-call.s3", clock.observe_answer)
        self.client.meta.events.register("before-send.s3.DeleteObjects", check_guard)


class _SharedConnections:
    """One connection for each endpoint, region and explicit credentials, while a table uses it.

    The lock is not held while a client is created. botocore logs during that, and the handler
    of the log record, or of a signal, can open a table of its own.
    """

    def __init__(self) -> None:
        self._after_fork_in_child()
        reset_after_fork(self)

    def _after_fork_in_child(self) -> None:
        self._lock = threading.RLock()
        self._connections: "weakref.WeakValueDictionary[_Key, S3Connection]" = weakref.WeakValueDictionary()

    def get(self, key: _Key, create: Callable[[], S3Connection]) -> S3Connection:
        created = None
        while True:
            with self._lock:
                connection = self._connections.get(key)
                if connection is not None and connection.pid == os.getpid():
                    return connection
                if created is not None:
                    self._connections[key] = created
                    return created
            created = create()


_shared = _SharedConnections()


class _S3ClientMixin:
    """Provides `s3`, a boto3 client that belongs to the current process."""

    endpoint_url: Optional[str]
    access_key: Optional[str]
    secret_key: Optional[str]
    region: str
    _own_connection: Optional[S3Connection] = None

    @property
    def _connection(self) -> S3Connection:
        connection = self._own_connection
        if connection is None or connection.pid != os.getpid():
            connection = self._new_connection()
            self._own_connection = connection
        return connection

    def _new_connection(self) -> S3Connection:
        if self.access_key and self.secret_key:
            key = (self.endpoint_url, self.region, self.access_key, self.secret_key)
            return _shared.get(key, self._connect)
        # The default chain of AWS can give other credentials later, such as those of another role.
        return self._connect()

    def _connect(self) -> S3Connection:
        connection = S3Connection(self._new_client())
        connection.register_handlers()
        return connection

    @property
    def s3(self) -> Any:
        return self._connection.client

    @s3.setter
    def s3(self, client: Any) -> None:
        self._own_connection = S3Connection(client)

    def _new_client(self) -> Any:
        import boto3
        from botocore.config import Config

        settings: Dict[str, Any] = {
            "region_name": self.region,
            # botocore's own retries multiply datashard's with_s3_retry layer; one
            # low-level retry for connection blips is enough (#74). Connections are
            # opened when needed, and parallel scans of several tables share them (#125).
            "config": Config(retries={"max_attempts": 2, "mode": "standard"}, max_pool_connections=128),
        }
        if self.endpoint_url:
            settings["endpoint_url"] = self.endpoint_url
        if self.access_key and self.secret_key:
            settings["aws_access_key_id"] = self.access_key
            settings["aws_secret_access_key"] = self.secret_key
        return boto3.session.Session().client("s3", **settings)

    @contextmanager
    def _guarded(self, guard: Optional[Callable[[], None]]) -> Generator[None, None, None]:
        """Call `guard` before every bulk delete that this thread sends, which includes the
        retries inside botocore. If it raises, the request is not sent."""
        guards = self._connection.guards
        outer = getattr(guards, "current", None)
        guards.current = guard
        try:
            yield
        finally:
            guards.current = outer

    def now_ms(self) -> int:
        """Time for new snapshots and metadata, on the clock of the S3 server (#115)."""
        return int(self._connection.clock.now() * 1000)

    def known_clock_ms(self) -> float:
        return self._connection.clock.now() * 1000
