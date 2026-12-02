import time


class RateLimiter:

    def __init__(self, max_rate_hz: float):
        self._interval = 1.0 / max_rate_hz
        self._last_allowed = float("-inf")

    def allow(self) -> bool:

        now = time.monotonic()

        if now - self._last_allowed >= self._interval:
            self._last_allowed = now
            return True

        return False