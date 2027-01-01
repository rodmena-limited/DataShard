"""
Elapsed time for decisions that must also hold after the host was suspended.
"""

import time
from typing import NamedTuple


class Stopwatch(NamedTuple):
    """Time since a moment, on two clocks: the wall clock can be set back, and the
    monotonic clock can stop while the host is suspended. The larger answer counts."""

    wall: float
    monotonic: float

    @classmethod
    def start(cls) -> "Stopwatch":
        return cls(time.time(), time.monotonic())

    def seconds(self) -> float:
        return max(time.time() - self.wall, time.monotonic() - self.monotonic)
