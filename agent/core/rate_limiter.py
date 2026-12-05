"""Caps how often an output may produce events."""

import time


class RateLimiter:
    """Allows at most ``max_rate_hz`` calls per second; excess calls are
    rejected, not delayed.
    """

    def __init__(self, max_rate_hz: float):
        self._interval = 1.0 / max_rate_hz

        # -inf guarantees that the first call is allowed.
        self._last_allowed = float("-inf")

    def allow(self) -> bool:
        """Return True if enough time has passed since the last allowed call."""

        # Monotonic time cannot jump backwards when the system clock is set.
        now = time.monotonic()

        if now - self._last_allowed >= self._interval:
            self._last_allowed = now
            return True

        return False
