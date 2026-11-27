"""Coordinated graceful stop, signal handling, and active connection cancellation."""

from __future__ import annotations

import signal
import threading
from collections.abc import Callable
from typing import Literal, Protocol

StopReason = Literal["none", "signal", "disk_guard"]


class CancelableConnection(Protocol):
    """Minimal DB connection interface required for coordinated cancellation."""

    def cancel(self) -> None:
        """Cancel any currently executing database call."""

    def close(self) -> None:
        """Close the database connection."""


class StopCoordinator:
    """Coordinates SIGTERM/SIGINT and disk-guard stop with disk_guard > signal priority."""

    def __init__(self, cancel_timeout_seconds: float = 5.0) -> None:
        self._cancel_timeout_seconds = cancel_timeout_seconds
        self._stop_event = threading.Event()
        self._lock = threading.Lock()
        self._reason: StopReason = "none"
        self._error_message: str | None = None
        self._active_connections: set[CancelableConnection] = set()

    @property
    def stop_event(self) -> threading.Event:
        """Return underlying threading.Event for interruptible waits."""
        return self._stop_event

    @property
    def reason(self) -> StopReason:
        """Return highest-priority stop reason ('disk_guard' > 'signal' > 'none')."""
        with self._lock:
            return self._reason

    @property
    def error_message(self) -> str | None:
        """Return error message associated with the stop reason, if any."""
        with self._lock:
            return self._error_message

    def is_stopped(self) -> bool:
        """Return True if a coordinated stop has been requested."""
        return self._stop_event.is_set()

    def request_stop(
        self,
        reason: Literal["signal", "disk_guard"],
        message: str | None = None,
    ) -> None:
        """Set stop event, preserving disk_guard > signal priority."""
        with self._lock:
            if reason == "disk_guard":
                self._reason = "disk_guard"
                if message is not None:
                    self._error_message = message
            elif self._reason == "none":
                self._reason = "signal"
                if message is not None:
                    self._error_message = message
            self._stop_event.set()

    def register_connection(self, conn: CancelableConnection) -> None:
        """Track an active connection so it can be cancelled on coordinated stop."""
        with self._lock:
            self._active_connections.add(conn)

    def unregister_connection(self, conn: CancelableConnection) -> None:
        """Remove a connection once its query completes or closes."""
        with self._lock:
            self._active_connections.discard(conn)

    def cancel_active_connections(self) -> None:
        """Cancel all active connections, force-closing any that exceed cancel timeout."""
        with self._lock:
            connections = list(self._active_connections)
        for conn in connections:
            self._cancel_one(conn)

    def _cancel_one(self, conn: CancelableConnection) -> None:
        def _do_cancel() -> None:
            try:
                conn.cancel()
            except Exception:
                return

        worker = threading.Thread(target=_do_cancel, daemon=True)
        worker.start()
        worker.join(timeout=self._cancel_timeout_seconds)
        if worker.is_alive():
            try:
                conn.close()
            except Exception:
                return

    def install_signal_handlers(self) -> Callable[[], None]:
        """Install SIGTERM and SIGINT handlers and return a restore callback."""
        prev_sigint = signal.getsignal(signal.SIGINT)
        prev_sigterm = signal.getsignal(signal.SIGTERM)

        def _handler(signum: int, _frame: object) -> None:
            self.request_stop("signal", f"received signal {signum}")

        signal.signal(signal.SIGINT, _handler)
        signal.signal(signal.SIGTERM, _handler)

        def _restore() -> None:
            signal.signal(signal.SIGINT, prev_sigint)
            signal.signal(signal.SIGTERM, prev_sigterm)

        return _restore
