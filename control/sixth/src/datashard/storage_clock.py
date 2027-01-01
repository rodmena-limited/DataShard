"""
The clock that dates the files of a storage, followed without extra requests (#77, #115).

Ages and snapshot times must be on one clock for all hosts that use a table. An object
store reports its clock in each answer. A shared filesystem dates files with the clock of
its server, which is visible on every file that this host writes.
"""

import time
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime
from typing import Any, Mapping, Optional

# A difference below this is not corrected: the Date header has a resolution of one second.
CLOCK_TOLERANCE_SECONDS = 5.0


def http_date(headers: Mapping[str, Any]) -> Optional[datetime]:
    """The `Date` header of an answer, or None. A time without a zone is in UTC (RFC 9110)."""
    value = headers.get("date") or headers.get("Date")
    if not value:
        return None
    try:
        parsed = parsedate_to_datetime(value)
    except (TypeError, ValueError):
        return None
    return parsed if parsed.tzinfo is not None else parsed.replace(tzinfo=timezone.utc)


class StorageClock:
    """This host's time, corrected if the storage's clock differs by more than the tolerance."""

    def __init__(self) -> None:
        self._ahead = 0.0
        self.observed = False

    def observe(self, storage_time: float, earliest: float, latest: float) -> None:
        """Record that the storage's clock said `storage_time` at a moment between `earliest`
        and `latest` on this host's clock."""
        if storage_time > latest:
            self._ahead = storage_time - latest
        elif storage_time < earliest:
            self._ahead = storage_time - earliest
        else:
            self._ahead = 0.0
        self.observed = True

    def observe_answer(self, http_response: Any = None, **_event: Any) -> None:
        """botocore `after-call` handler."""
        date = http_date(getattr(http_response, "headers", None) or {})
        if date is not None:
            now = time.time()
            self.observe(date.timestamp() + 0.5, now, now)

    def now(self) -> float:
        """Seconds since the epoch."""
        ahead = self._ahead if abs(self._ahead) > CLOCK_TOLERANCE_SECONDS else 0.0
        return time.time() + ahead
