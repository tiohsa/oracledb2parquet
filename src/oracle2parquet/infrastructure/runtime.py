"""Runtime helpers wrapping low-level OS/clock operations."""

import os
import time

DEFAULT_FALLBACK_MEMORY_BYTES = 16 * 1024 * 1024 * 1024


def monotonic_ms() -> int:
    """Return monotonic clock in milliseconds."""
    return int(time.monotonic() * 1000)


def get_cpu_count() -> int:
    """Return logical CPU count (minimum 1)."""
    return max(1, os.cpu_count() or 1)


def get_total_memory_bytes() -> int:
    """Return physical RAM size in bytes via sysconf, or a 16 GiB fallback."""
    try:
        page_size = os.sysconf("SC_PAGE_SIZE")
        phys_pages = os.sysconf("SC_PHYS_PAGES")
        total = int(page_size) * int(phys_pages)
        return total if total > 0 else DEFAULT_FALLBACK_MEMORY_BYTES
    except (ValueError, OSError, AttributeError):
        return DEFAULT_FALLBACK_MEMORY_BYTES
