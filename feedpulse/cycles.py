"""Turns a poller's log lines into poll cycles.

A cycle runs from a line matching cycle.start to a line matching cycle.end. It failed if
any line in between matches cycle.error; the first such line decides the cause.
"""
from __future__ import annotations

from collections import Counter, deque
from dataclasses import dataclass

from .config import CycleSpec, ErrorRule


@dataclass
class Cycle:
    start: float
    end: float | None = None
    cause: str = "ok"
    error: str | None = None
    fetched: int | None = None
    sent: int | None = None


def classify(line: str, rules: list[ErrorRule]) -> str:
    for rule in rules:
        if rule.pattern.search(line):
            return rule.cause
    return "other"


class CycleTracker:
    INTERRUPTED = "cycle interrupted: a new cycle started before this one finished (process restarted?)"

    def __init__(self, spec: CycleSpec, rules: list[ErrorRule], keep_seconds: float = 86400.0):
        self.spec = spec
        self.rules = rules
        self.keep = keep_seconds
        self.open: Cycle | None = None
        self.closed: deque[Cycle] = deque()
        self.last_error: tuple[float, str] | None = None
        self.last_ok_end: float | None = None

    def feed(self, ts: float, line: str) -> None:
        spec = self.spec
        if spec.start.search(line):
            if self.open is not None:
                self._close(ts, interrupted=True)
            self.open = Cycle(start=ts)
            return
        if spec.error.search(line):
            self.last_error = (ts, line)
            if self.open is not None and self.open.error is None:
                self.open.error = line
        if self.open is None:
            return  # joined mid-cycle, or noise between cycles
        for attr, rx in (("fetched", spec.fetched), ("sent", spec.sent)):
            if rx is not None:
                m = rx.search(line)
                if m:
                    setattr(self.open, attr, int(m.group("n")))
        if spec.end.search(line):
            self._close(ts)

    def _close(self, ts: float, interrupted: bool = False) -> None:
        cycle, self.open = self.open, None
        assert cycle is not None
        cycle.end = ts
        if cycle.error:
            cycle.cause = classify(cycle.error, self.rules)
        elif interrupted:
            cycle.cause, cycle.error = "other", self.INTERRUPTED
        if cycle.cause == "ok":
            self.last_ok_end = ts
        self.closed.append(cycle)
        self.prune(ts)

    def prune(self, now: float) -> None:
        while self.closed and (self.closed[0].end or 0) < now - self.keep:
            self.closed.popleft()

    @property
    def last(self) -> Cycle | None:
        return self.closed[-1] if self.closed else None

    def count(self, now: float, window: float, failed: bool = False) -> int:
        return sum(1 for c in self.closed if (c.end or 0) >= now - window and (not failed or c.cause != "ok"))

    def failed_by_cause(self, now: float, window: float) -> Counter:
        return Counter(c.cause for c in self.closed if (c.end or 0) >= now - window and c.cause != "ok")
