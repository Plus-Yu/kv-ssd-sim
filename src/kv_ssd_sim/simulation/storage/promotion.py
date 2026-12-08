"""Execute the native disk holder's promotion tasks on the shared virtual resources."""

from collections import deque
from dataclasses import dataclass
from itertools import batched, count

from ...adapters.mooncake import read_key, wire_key
from .state import Replica


@dataclass
class Promotion:
    obj: Replica
    origin: dict
    target: int
    reserved: bool = True


class PromotionService:
    def __init__(self, store):
        self.store = store
        self.clock = store.clock
        self.ids = count(1)
        self.active = {}

    def poll(self, owner, finished):
        rows = self.store._call("promotion_poll", owner)
        tasks = deque(batched(rows, 2, strict=True))

        def next_task():
            if not tasks:
                finished()
                return
            encoded, size = tasks.popleft()
            self._start(owner, read_key(encoded), int(size), next_task)

        next_task()

    def _start(self, owner, key, size, done):
        store = self.store
        live = store.objects.get(key)
        # Expiry or explicit bucket removal can leave a stale client mailbox entry.
        obj = live or Replica(key, size, owner, owner, memory=False)
        origin = {
            "purpose": "promotion",
            "promotion_id": next(self.ids),
            "owner": owner,
            "group": obj.group,
            "request": None,
            "rank": None,
        }
        store.record("promotion_task_delivered", obj, origin)
        code, *allocation = map(int, store._call("promotion_alloc", owner, size, wire_key(key)))
        if code:
            self._fail(obj, origin, "allocation", code)
            self.clock.at(self.clock.now, done)
            return
        if not (
            live and obj.disk and not obj.memory and obj.disk_owner == owner and obj.size == size
        ):
            raise RuntimeError(f"Native promotion source does not match holder inventory for {key}")
        (target,) = allocation
        origin["target_owner"] = target
        task = Promotion(obj, origin, target)
        self.active[key] = task
        client = store.clients[target]
        client.memory_bytes += size
        client.peak_memory_bytes = max(client.peak_memory_bytes, client.memory_bytes)
        store.record("promotion_allocated", obj, origin)
        staging = store.restores.staging
        if not staging.try_promotion(obj, origin):
            self._fail(obj, origin, "staging")
            self._release_memory(task)
            del self.active[key]
            self.clock.at(self.clock.now, done)
            return
        io = store.device.submit("read", size, self.clock.now)
        fields = {"staging_client": owner, "io_id": io.io_id, "bucket_id": obj.bucket_id}
        store.record("disk_read_submit", obj, origin, **fields)
        self.clock.at(io.start_ns, lambda: store.record("disk_read_start", obj, origin, **fields))

        def read_complete():
            store.record("disk_read_complete", obj, origin, **fields)
            store.restores.ports.write_store(
                target, size, lambda: store.record("promotion_copy_start", obj, origin), publish
            )

        def publish():
            store.record("promotion_copy_complete", obj, origin)
            (code,) = map(int, store._call("promotion_publish", owner, wire_key(key)))
            if code:
                self._fail(obj, origin, "publish", code)
                self._release_memory(task)
            else:
                if not task.reserved:
                    raise RuntimeError(f"Published an expired allocation for {key}")
                obj.memory = True
                obj.owner = target
                store.record("promotion_published", obj, origin)
                # If the disk file is subsequently reclaimed, a later eviction of
                # this memory residency has background provenance of its own.
                if store.config.offload_on_evict:
                    store.clients[target].pending[key] = (
                        obj,
                        {
                            "request": None,
                            "rank": None,
                            "job": None,
                            "group": obj.group,
                            "purpose": "promotion_reoffload",
                            "promotion_id": origin["promotion_id"],
                            "residency_time_ns": self.clock.now,
                        },
                    )
            staging.release_at(obj, origin, owner, "promotion_staging_release")
            del self.active[key]
            done()

        self.clock.at(io.complete_ns, read_complete)

    def _fail(self, obj, origin, phase, code=None):
        (ack,) = map(int, self.store._call("promotion_fail", origin["owner"], wire_key(obj.key)))
        self.store.record("promotion_failed", obj, origin, phase=phase, code=code, notify_code=ack)

    def _release_memory(self, task):
        if task.reserved:
            self.store.clients[task.target].memory_bytes -= task.obj.size
            task.reserved = False

    def expired(self, key):
        task = self.active[key]
        self._release_memory(task)
        self.store.record("promotion_allocation_expired", task.obj, task.origin)

    def stats(self):
        fields = (
            "in_flight",
            "candidates",
            "admitted",
            "completed",
            "completed_bytes",
            "failed",
            "expired",
            "cancelled",
            "frequency_rejections",
            "watermark_rejections",
            "cap_rejections",
            "retry_admitted",
            "candidate_expired_evaluated",
            "candidate_expired_unevaluated",
        )
        return dict(zip(fields, map(int, self.store._call("promotion_stats")), strict=True))
