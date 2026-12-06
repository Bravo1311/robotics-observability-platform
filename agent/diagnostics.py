"""Read-only diagnostics that the ground station can request from the agent.

Strictly read-only by design: collectors only read process and operating
system information or values the agent has already observed. Nothing here
runs shell commands, changes state, or reads arbitrary files or
environment variables.

Supported categories (see contracts/payloads/diagnostic_request.schema.json):

* ``system``:   operating system, CPU load, memory, agent uptime
* ``battery``:  the most recent battery observation and its age
* ``sensors``:  how long ago each configured event type was last observed
* ``software``: Python and ROS versions, agent schema version, converters

The ``record`` method is called from the ROS thread and ``run`` from the
network thread, so the shared observation cache is protected by a lock.
"""

import os
import platform
import threading
import time
from typing import Iterable

from agent.converters.registry import list_converters


SCHEMA_VERSION = 1


class DiagnosticUnavailable(Exception):
    """The requested information does not exist yet (e.g. no battery data)."""


class Diagnostics:
    """Collects diagnostic data and remembers recent observations."""

    def __init__(self, expected_event_types: Iterable[str]):
        """
        Args:
            expected_event_types: Event types the configuration enables;
                the ``sensors`` report lists every one of them, including
                those never observed.
        """

        self._expected = sorted(set(expected_event_types))
        self._started = time.monotonic()

        # event_type -> (monotonic time of observation, payload)
        self._observations = {}
        self._lock = threading.Lock()

        self._collectors = {
            "system": self._system,
            "battery": self._battery,
            "sensors": self._sensors,
            "software": self._software,
        }

    def uptime_s(self) -> float:
        """Seconds since the agent started."""

        return round(time.monotonic() - self._started, 3)

    def record(self, event_type: str, payload: dict) -> None:
        """Remember the latest payload of an event type the agent sent."""

        with self._lock:
            self._observations[event_type] = (time.monotonic(), payload)

    def run(self, diagnostic_type: str) -> dict:
        """Run one diagnostic and return a ``responses.diagnostics`` payload.

        Never raises for expected problems; they are reported in the
        payload with status "error" or "unsupported".
        """

        collector = self._collectors.get(diagnostic_type)

        if collector is None:
            return {
                "diagnostic_type": diagnostic_type,
                "status": "unsupported",
                "error": f"Unsupported diagnostic type: {diagnostic_type}",
            }

        try:
            data = collector()

        # OSError: a /proc file could not be read on this platform.
        except (DiagnosticUnavailable, OSError) as exc:
            return {
                "diagnostic_type": diagnostic_type,
                "status": "error",
                "error": str(exc) or type(exc).__name__,
            }

        return {
            "diagnostic_type": diagnostic_type,
            "status": "success",
            "data": data,
        }

    # --------------------------------------------------
    # Collectors
    # --------------------------------------------------

    def _system(self) -> dict:

        uname = os.uname()
        load_1, load_5, load_15 = os.getloadavg()
        memory = _read_meminfo_kb()

        return {
            "os": uname.sysname,
            "kernel": uname.release,
            "machine": uname.machine,
            "cpu_count": os.cpu_count(),
            "load_average": [load_1, load_5, load_15],
            "memory_total_mb": round(memory["MemTotal"] / 1024, 1),
            "memory_available_mb": round(memory["MemAvailable"] / 1024, 1),
            "agent_uptime_s": self.uptime_s(),
        }

    def _battery(self) -> dict:

        with self._lock:
            observation = self._observations.get("health.battery")

        if observation is None:
            raise DiagnosticUnavailable("No battery data received yet")

        observed_at, payload = observation

        return {
            "age_s": round(time.monotonic() - observed_at, 3),
            "last_reading": payload,
        }

    def _sensors(self) -> dict:

        now = time.monotonic()

        with self._lock:
            seen = {
                event_type: observed_at
                for event_type, (observed_at, _) in self._observations.items()
            }

        # None marks a configured stream that has produced nothing yet.
        return {
            event_type: {
                "age_s": (
                    round(now - seen[event_type], 3)
                    if event_type in seen else None
                ),
            }
            for event_type in self._expected
        }

    def _software(self) -> dict:

        return {
            "python_version": platform.python_version(),
            # Only this one, non-sensitive variable is read.
            "ros_distro": os.environ.get("ROS_DISTRO"),
            "schema_version": SCHEMA_VERSION,
            "converters": list_converters(),
        }


def _read_meminfo_kb() -> dict[str, int]:
    """Parse /proc/meminfo (Linux) into {field: kilobytes}."""

    values = {}

    with open("/proc/meminfo", encoding="ascii") as file:
        for line in file:
            name, _, rest = line.partition(":")
            values[name] = int(rest.split()[0])

    return values
