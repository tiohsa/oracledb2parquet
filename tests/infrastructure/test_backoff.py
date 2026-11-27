"""Behavior tests for interruptible SleepBackoff."""

from __future__ import annotations

import threading
import time

import pytest

from oracle2parquet.infrastructure.backoff import SleepBackoff


@pytest.mark.parametrize("seconds", [0.0, -1.5])
def test_sleep_returns_immediately_for_non_positive_duration(seconds: float) -> None:
    backoff = SleepBackoff()
    start = time.monotonic()

    backoff.sleep(seconds)

    assert time.monotonic() - start < 0.2


def test_sleep_without_stop_event_completes_short_wait() -> None:
    backoff = SleepBackoff(stop_event=None)
    start = time.monotonic()

    backoff.sleep(0.01)

    assert time.monotonic() - start >= 0.005


def test_sleep_wakes_early_when_stop_event_is_already_set() -> None:
    stop_event = threading.Event()
    stop_event.set()
    backoff = SleepBackoff(stop_event=stop_event)
    start = time.monotonic()

    backoff.sleep(5.0)

    assert time.monotonic() - start < 0.2


def test_sleep_wakes_early_when_stop_event_is_set_during_wait() -> None:
    stop_event = threading.Event()
    backoff = SleepBackoff(stop_event=stop_event)
    timer = threading.Timer(0.02, stop_event.set)
    start = time.monotonic()
    timer.start()
    try:
        backoff.sleep(5.0)
    finally:
        timer.cancel()

    assert time.monotonic() - start < 0.5
