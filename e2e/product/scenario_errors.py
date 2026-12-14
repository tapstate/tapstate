"""Classify missing prerequisites, transient reads, and observed violations."""


class Blocked(Exception):
    """Unavailable or unsafe prerequisites, or missing execution evidence."""


class ObservationUnavailable(Blocked):
    """A transient HTTP response from a read-only observation."""

    def __init__(self, status):
        self.status = status


class Failed(Exception):
    """An observed product response or destination violates the scenario."""
