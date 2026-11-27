"""Behavior tests for StopCoordinator and signal handler installation."""

from __future__ import annotations

import signal
import threading

from oracle2parquet.infrastructure.signals import StopCoordinator


class _FakeConnection:
    def __init__(
        self,
        *,
        cancel_error: Exception | None = None,
        close_error: Exception | None = None,
        block_cancel: threading.Event | None = None,
    ) -> None:
        self._cancel_error = cancel_error
        self._close_error = close_error
        self._block_cancel = block_cancel
        self.cancel_calls = 0
        self.close_calls = 0

    def cancel(self) -> None:
        self.cancel_calls += 1
        if self._block_cancel is not None:
            self._block_cancel.wait(timeout=1.0)
        if self._cancel_error is not None:
            raise self._cancel_error

    def close(self) -> None:
        self.close_calls += 1
        if self._close_error is not None:
            raise self._close_error


def test_initial_state_is_not_stopped() -> None:
    coordinator = StopCoordinator()

    assert not coordinator.is_stopped()
    assert not coordinator.stop_event.is_set()
    assert coordinator.reason == "none"
    assert coordinator.error_message is None


def test_request_stop_signal_sets_reason_and_message() -> None:
    coordinator = StopCoordinator()

    coordinator.request_stop("signal", "received SIGTERM")

    assert coordinator.is_stopped()
    assert coordinator.reason == "signal"
    assert coordinator.error_message == "received SIGTERM"


def test_request_stop_disk_guard_overrides_signal_and_is_sticky() -> None:
    coordinator = StopCoordinator()

    coordinator.request_stop("signal", "received SIGTERM")
    coordinator.request_stop("disk_guard", "free space low")
    coordinator.request_stop("signal", "received SIGINT")

    assert coordinator.is_stopped()
    assert coordinator.reason == "disk_guard"
    assert coordinator.error_message == "free space low"


def test_register_and_unregister_connection_controls_cancellation() -> None:
    coordinator = StopCoordinator()
    active = _FakeConnection()
    finished = _FakeConnection()

    coordinator.register_connection(active)
    coordinator.register_connection(finished)
    coordinator.unregister_connection(finished)
    coordinator.cancel_active_connections()

    assert active.cancel_calls == 1
    assert active.close_calls == 0
    assert finished.cancel_calls == 0


def test_cancel_active_connections_suppresses_cancel_errors() -> None:
    coordinator = StopCoordinator()
    failing = _FakeConnection(cancel_error=RuntimeError("cancel failed"))
    healthy = _FakeConnection()

    coordinator.register_connection(failing)
    coordinator.register_connection(healthy)
    coordinator.cancel_active_connections()

    assert failing.cancel_calls == 1
    assert healthy.cancel_calls == 1


def test_cancel_active_connections_force_closes_on_timeout_and_suppresses_close_error() -> None:
    coordinator = StopCoordinator(cancel_timeout_seconds=0.02)
    blocker = threading.Event()
    stuck = _FakeConnection(block_cancel=blocker, close_error=RuntimeError("close failed"))

    coordinator.register_connection(stuck)
    try:
        coordinator.cancel_active_connections()
    finally:
        blocker.set()

    assert stuck.cancel_calls == 1
    assert stuck.close_calls == 1


def test_install_signal_handlers_requests_signal_stop_and_restores_previous() -> None:
    coordinator = StopCoordinator()
    prev_int = signal.getsignal(signal.SIGINT)
    prev_term = signal.getsignal(signal.SIGTERM)

    restore = coordinator.install_signal_handlers()
    try:
        installed = signal.getsignal(signal.SIGTERM)
        assert callable(installed)
        installed(signal.SIGTERM, None)
        assert coordinator.is_stopped()
        assert coordinator.reason == "signal"
    finally:
        restore()

    assert signal.getsignal(signal.SIGINT) == prev_int
    assert signal.getsignal(signal.SIGTERM) == prev_term
