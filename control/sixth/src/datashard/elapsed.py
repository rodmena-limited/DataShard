"""
Elapsed time for decisions that must also hold after the host was suspended.
"""

import time
from typing import Callable, NamedTuple, Optional


class Stopwatch(NamedTuple):
    """Time since a moment, on up to three clocks. The largest answer counts.

    The wall clock can be set back, and the monotonic clock can stop while the host is
    suspended. Both stand still while a hypervisor pauses a virtual machine. `storage_ms`
    reads the clock of the storage, as far as this process knows it from earlier answers.
    """

    wall: float
    monotonic: float
    storage_ms: Optional[Callable[[], float]] = None
    storage_start_ms: float = 0.0

    @classmethod
    def start(cls, storage_ms: Optional[Callable[[], float]] = None) -> "Stopwatch":
        return cls(time.time(), time.monotonic(), storage_ms, storage_ms() if storage_ms else 0.0)

    def seconds(self) -> float:
        passed = max(time.time() - self.wall, time.monotonic() - self.monotonic)
        if self.storage_ms is None:
            return passed
        return max(passed, (self.storage_ms() - self.storage_start_ms) / 1000)

    def corrected(self) -> "Stopwatch":
        """The same start, after an answer of the storage that can have shown its clock to be
        behind what this process assumed."""
        if self.storage_ms is None:
            return self
        return self._replace(storage_start_ms=min(self.storage_start_ms, self.storage_ms()))
