"""Virtual clock for object replay, with stable ordering at equal timestamps."""

import heapq
import itertools

from .storage.state import Restore


class Clock:
    def __init__(self):
        self.now = 0
        self.events = []
        self._sequence = itertools.count()
        self.on_advance = None

    def at(self, when, callback, *args):
        if when < self.now:
            raise ValueError("Cannot enqueue in the past")
        heapq.heappush(self.events, (when, next(self._sequence), callback, args))

    def advance(self, until):
        if isinstance(until, Restore):
            while until.complete_ns is None:
                if not self.events:
                    raise RuntimeError("Restore stalled without a scheduled completion")
                self.advance(self.events[0][0])
            return
        if until < self.now:
            raise ValueError("Clock moved backwards")
        while self.now < until or (self.events and self.events[0][0] <= until):
            when = min(until, self.events[0][0]) if self.events else until
            if when > self.now:
                self._move(when)
            # Native maintenance can wake a file owner before the old head of
            # the heap. Recheck after moving the clock, including at equal time.
            if self.events and self.events[0][0] == self.now:
                _, _, callback, args = heapq.heappop(self.events)
                callback(*args)

    def _move(self, when):
        reached = self.on_advance(when) if self.on_advance else None
        self.now = when if reached is None else reached
