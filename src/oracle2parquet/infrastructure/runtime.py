"""Runtime helpers wrapping low-level OS/clock operations."""

import time


def monotonic_ms() -> int:
    """Return monotonic clock in milliseconds."""
    return int(time.monotonic() * 1000)
