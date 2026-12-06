"""Runs the WebSocketClient on its own asyncio event loop, in a background
thread, so that ROS (which blocks in ``rclpy.spin``) and the network can
run side by side.

The ROS thread interacts with the network thread in only three ways:
``start()``, ``stop()``, and ``WebSocketClient.notify()``.
"""

import asyncio
import logging
import threading
from typing import Callable

from agent.transport.websocket_client import WebSocketClient


logger = logging.getLogger(__name__)


class NetworkThread:
    """Owns the network thread and its event loop."""

    def __init__(
        self,
        client: WebSocketClient,
        on_crash: Callable[[], None],
    ):
        """
        Args:
            client: The client to run.
            on_crash: Called (on the network thread) if the client stops
                because of an unexpected exception, so the owner can shut
                the whole agent down instead of running without a network.
        """

        self._client = client
        self._on_crash = on_crash
        self._crashed = False

        self._loop = asyncio.new_event_loop()
        self._task = None

        # daemon=True: a thread that ignores stop() cannot keep the process
        # alive forever after the main thread has finished.
        self._thread = threading.Thread(
            target=self._run,
            name="network",
            daemon=True,
        )

    @property
    def crashed(self) -> bool:
        """True if the client stopped because of an unexpected exception."""

        return self._crashed

    def start(self) -> None:
        """Start the thread; returns immediately."""

        self._thread.start()

    def stop(self, timeout: float = 5.0) -> None:
        """Cancel the client and wait up to ``timeout`` seconds for the
        thread to finish. Events still in the buffer are not sent.
        """

        if self._thread.is_alive():
            try:
                # The task belongs to the loop's thread, so cancellation is
                # handed over the same way notify() hands over a wake-up.
                self._loop.call_soon_threadsafe(self._cancel)

            # The loop closed between the check and the call.
            except RuntimeError:
                pass

            self._thread.join(timeout)

            if self._thread.is_alive():
                logger.warning("Network thread did not stop within %.0f s",
                               timeout)

    def _cancel(self) -> None:
        """Runs on the network thread."""

        if self._task is not None:
            self._task.cancel()

    def _run(self) -> None:
        """Body of the network thread."""

        asyncio.set_event_loop(self._loop)

        # Created before the loop starts, so any _cancel() callback (which
        # can only run once the loop is running) always finds the task.
        self._task = self._loop.create_task(self._client.run())

        try:
            self._loop.run_until_complete(self._task)

        # The normal way out: stop() cancelled the client.
        except asyncio.CancelledError:
            pass

        # client.run() only ends this way on a bug; see WebSocketClient.run.
        except Exception:
            logger.exception("Network thread crashed")
            self._crashed = True
            self._on_crash()

        finally:
            self._loop.run_until_complete(self._loop.shutdown_asyncgens())
            self._loop.close()
