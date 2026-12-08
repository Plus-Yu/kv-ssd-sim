"""Source memory ports and TP rank H2D ports scheduled on the virtual clock."""

import heapq
import itertools
import math
from collections import deque

from .device import MIB


class TransferPorts:
    def __init__(self, clock, config, record, received):
        self.clock = clock
        self.config = config
        self.record = record
        self.received = received
        self.h2d_waiters = [deque() for _ in range(8)]
        self.ready_order = itertools.count()
        self.busy_ranks = set()
        self.busy_memory_ports = set()
        self.store_writes = {}
        self.copy_lane_ends = [0] * (config.host_copy_lanes or 0)

    def reserve_copy(self, size, rate_mib_s):
        """Reserve at readiness, in clock order, for either transfer direction."""
        start = self.clock.now
        if not size:
            return start, start
        if self.copy_lane_ends:
            start = max(start, self.copy_lane_ends[0])
        end = start + math.ceil(size * 1e9 / (rate_mib_s * MIB))
        if self.copy_lane_ends:
            heapq.heapreplace(self.copy_lane_ends, end)
        return start, end

    def busy(self):
        return any(self.h2d_waiters) or bool(
            self.busy_ranks or self.busy_memory_ports or self.store_writes
        )

    def write_store(self, owner, size, start, done):
        self.store_writes.setdefault(owner, deque()).append(
            (next(self.ready_order), size, start, done)
        )
        self._dispatch_h2d()

    def _write_complete(self, owner, done):
        self.busy_memory_ports.remove(owner)
        done()
        self._dispatch_h2d()

    def submit(self, transfer):
        self.record("h2d_ready", transfer.obj, transfer.origin, tier=transfer.tier)
        self.h2d_waiters[transfer.origin["rank"]].append((next(self.ready_order), transfer))
        self._dispatch_h2d()

    def _dispatch_h2d(self):
        # FIFO among ready copies for each rank. A busy source port need not idle other ranks.
        heads = [
            (q[0][0], rank, None)
            for rank, q in enumerate(self.h2d_waiters)
            if q and rank not in self.busy_ranks
        ]
        heads.extend((q[0][0], None, owner) for owner, q in self.store_writes.items())
        for _, rank, target in sorted(heads):
            if target is not None:
                if target in self.busy_memory_ports:
                    continue
                q = self.store_writes[target]
                _, size, start, done = q.popleft()
                if not q:
                    del self.store_writes[target]
                self.busy_memory_ports.add(target)
                start()
                rate = self.config.promotion_copy_mib_s or self.config.memory_mib_s
                self.clock.at(
                    self.clock.now + math.ceil(size * 1e9 / (rate * MIB)),
                    self._write_complete,
                    target,
                    done,
                )
                continue
            queue = self.h2d_waiters[rank]
            transfer = queue[0][1]
            owner = transfer.origin.get("owner", transfer.obj.owner)
            memory = transfer.tier == "memory"
            if memory and owner in self.busy_memory_ports:
                continue
            queue.popleft()
            self.busy_ranks.add(rank)
            rate = self.config.h2d_mib_s
            if memory:
                self.busy_memory_ports.add(owner)
                rate = min(rate, self.config.memory_mib_s)
            start, end = self.reserve_copy(transfer.obj.size, rate)
            if start == self.clock.now:
                self._start_h2d(transfer)
            else:
                self.clock.at(start, self._start_h2d, transfer)
            self.clock.at(end, self._complete_h2d, transfer)

    def _start_h2d(self, transfer):
        self.record("h2d_start", transfer.obj, transfer.origin, tier=transfer.tier)

    def _complete_h2d(self, transfer):
        obj, origin = transfer.obj, transfer.origin
        self.busy_ranks.remove(origin["rank"])
        self.record("h2d_complete", obj, origin, tier=transfer.tier)
        if transfer.tier == "memory":
            self.busy_memory_ports.remove(origin.get("owner", obj.owner))
        self.received(transfer)
        self._dispatch_h2d()
        if transfer.done:
            transfer.done()
