"""Shared utility functions for the undercover game server."""

import time


def now_ms() -> int:
    """Return current time in milliseconds since epoch."""
    return int(time.time() * 1000)
