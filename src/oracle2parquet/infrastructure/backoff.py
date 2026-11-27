"""Backoff sleep implementation for retry control."""

from __future__ import annotations

import threading


class SleepBackoff:
    """BackoffPort implementation using an interruptible Event wait."""

    def __init__(self, stop_event: threading.Event | None = None) -> None:
        self._stop_event = stop_event

    def sleep(self, seconds: float) -> None:
        """Wait for up to `seconds`, waking early if stop_event is set."""
        if seconds <= 0:
            return
        if self._stop_event is not None:
            self._stop_event.wait(timeout=seconds)
            return
        threading.Event().wait(timeout=seconds)
