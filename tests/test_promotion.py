import json
from dataclasses import asdict

import pytest

from kv_ssd_sim.simulation.clock import Clock
from kv_ssd_sim.simulation.storage.config import StoreConfig
from kv_ssd_sim.simulation.storage.device import MIB
from kv_ssd_sim.simulation.storage.store import ObjectStore


def pressure_fixture(staging=32, **overrides):
    clock, log = Clock(), []
    cfg = StoreConfig(
        8,
        8 * MIB,
        staging * MIB,
        64 * MIB,
        offload_on_evict=True,
        promotion_on_hit=True,
        offload_delay_ms=100,
        first_offload_ms=0,
        high_watermark=0.4,
        eviction_ratio=0.15,
        **overrides,
    )
    store = ObjectStore(
        clock, cfg, lambda name, **row: log.append(dict(event=name, t=clock.now, **row))
    )
    for i in range(8):
        assert store.put(str(i), 4 * MIB, {"rank": i, "request": "put", "group": 3}) == 0
    clock.advance(300_000_000)
    hot = next(o for o in store.objects.values() if o.disk and not o.memory)
    return store, clock, log, hot


def record_gate(folder, store, events):
    report = {
        "config": asdict(store.config),
        "native": store.promotion.stats(),
        "counts": dict(store.counts),
        "bytes": dict(store.bytes),
        "events": [
            r
            for r in events
            if r.get("purpose") == "promotion" or r["event"] in ("get_disk", "get_memory")
        ],
    }
    (folder / "gate.json").write_text(json.dumps(report, indent=2) + "\n")


def test_native_threshold_duplicate_hits_and_cross_client_publication(tmp_path):
    store, clock, records, obj = pressure_fixture()
    with store:

        def get():
            return store.get(obj.key, obj.size, {"rank": 6, "request": "same-request", "group": 3})

        get()
        assert store.promotion.stats()["admitted"] == 0
        get()
        get()
        assert store.promotion.stats()["admitted"] == 1
        while not any(r["event"] == "promotion_allocated" for r in records):
            clock.advance(clock.events[0][0])
        assert store._call("inspect", obj.key.encode().hex()) == ["2"]
        get()
        while not obj.memory:
            clock.advance(clock.events[0][0])
        assert store._call("inspect", obj.key.encode().hex()) == ["3"]
        assert obj.owner != obj.disk_owner
        get()
        store.finish_maintenance()
        stats = store.summary()["promotion"]
        assert stats["admitted"] == stats["completed"] == 1
        assert stats["in_flight"] == stats["candidates"] == 0
        disk = [r for r in records if r["event"] == "disk_read_submit"]
        assert len(disk) == 5 and sum(r.get("purpose") == "promotion" for r in disk) == 1
        assert all(r["owner"] == obj.disk_owner for r in disk)
        hits = [r for r in records if r["event"] == "get_memory"]
        assert len(hits) == 1 and hits[0]["owner"] == obj.owner
        assert store.bytes["h2d_complete"] == 5 * obj.size
        record_gate(tmp_path, store, records)


def test_native_retry_after_shared_staging_failure_and_idle_heartbeat(tmp_path):
    store, _clock, records, obj = pressure_fixture(staging=8)
    with store:
        for rank in (0, 1):
            store.get(obj.key, obj.size, {"rank": rank})
        store.finish_maintenance()
        stats = store.summary()["promotion"]
        assert stats["failed"] == stats["retry_admitted"] == stats["completed"] == 1
        assert stats["in_flight"] == stats["candidates"] == 0
        assert [r["phase"] for r in records if r["event"] == "promotion_failed"] == ["staging"]
        assert store.bytes["disk_read_submit"] == 3 * obj.size
        assert store.clients[obj.disk_owner].peak_restore_staging_bytes == 8 * MIB
        record_gate(tmp_path, store, records)


def test_watermark_retry_without_another_lookup(tmp_path):
    store, clock, records, obj = pressure_fixture()
    with store:
        assert store.put("pressure", 2 * MIB, {"rank": 0, "group": 3}) == 0
        for rank in (0, 1):
            store.get(obj.key, obj.size, {"rank": rank})
        before = store.promotion.stats()
        assert (
            before["watermark_rejections"] and before["candidates"] == 1 and before["admitted"] == 0
        )
        clock.advance(clock.now + 1_000_000_000)
        store.finish_maintenance()
        after = store.summary()["promotion"]
        assert after["retry_admitted"] == after["completed"] == 1
        assert after["in_flight"] == after["candidates"] == 0
        record_gate(tmp_path, store, records)


def test_expired_active_transfer_counts_disk_read_and_releases_reservation(tmp_path):
    store, _clock, records, obj = pressure_fixture(promotion_copy_mib_s=0.002)
    with store:
        for rank in (0, 1):
            store.get(obj.key, obj.size, {"rank": rank})
        store.finish_maintenance()
        stats = store.summary()["promotion"]
        assert stats["expired"] == 1 and stats["completed"] == 0
        assert stats["in_flight"] == stats["candidates"] == 0
        assert [r["phase"] for r in records if r["event"] == "promotion_failed"] == ["publish"]
        assert store.counts["promotion_allocation_expired"] == 1
        assert store.bytes["disk_read_submit"] == 3 * obj.size
        assert all(c.restore_staging_bytes == 0 for c in store.clients)
        record_gate(tmp_path, store, records)
        assert sum(c.memory_bytes for c in store.clients) == sum(
            o.size for o in store.objects.values() if o.memory
        )


@pytest.mark.parametrize("heartbeat_ms,expired", [(100, False), (700_000, True)])
def test_one_task_per_heartbeat_and_stale_mailbox(tmp_path, heartbeat_ms, expired):
    clock, events = Clock(), []
    cfg = StoreConfig(
        1,
        16 * MIB,
        16 * MIB,
        128 * MIB,
        offload_delay_ms=heartbeat_ms,
        first_offload_ms=0,
        promotion_on_hit=True,
    )
    with ObjectStore(
        clock, cfg, lambda name, **row: events.append(dict(event=name, t=clock.now, **row))
    ) as store:
        for key in ("A", "B"):
            assert store.put(key, MIB, {"rank": 0}) == 0
        clock.advance(10_000_000)
        store.drop_published_memory({})
        for key in ("A", "A", "B", "B", "A"):
            store.get(key, MIB, {"rank": 0})
        store.finish_maintenance()
        stats = store.summary()["promotion"]
        delivered = [r for r in events if r["event"] == "promotion_task_delivered"]
        assert [r["key"] for r in delivered] == ["A", "B"]
        assert delivered[1]["t"] - delivered[0]["t"] >= heartbeat_ms * 10**6
        assert stats["in_flight"] == stats["candidates"] == 0
        assert stats["admitted"] == 2
        assert stats["expired"] == (2 if expired else 0)
        assert stats["completed"] == (0 if expired else 2)
        assert store.counts["disk_read_submit"] == (5 if expired else 7)
        record_gate(tmp_path, store, events)


def test_reoffload_uses_new_memory_owner_after_old_file_is_reclaimed():
    store, clock, records, obj = pressure_fixture()
    with store:
        for rank in (0, 1):
            store.get(obj.key, obj.size, {"rank": rank})
        while not obj.memory:
            clock.advance(clock.events[0][0])
        old_holder, target = obj.disk_owner, obj.owner
        assert old_holder != target
        assert store.offload._reclaim_to(old_holder, 0, lambda: None)
        assert obj.memory and not obj.disk
        for i in range(100):
            store.put(
                f"pressure-{i}",
                2 * MIB,
                {"rank": (i + 2) % 8, "request": "pressure", "job": i, "group": 3},
            )
            clock.advance(clock.now + 20_000_000)
            if obj.disk:
                break
        store.finish_maintenance()
        store.summary()
        published = [r for r in records if r["event"] == "disk_publish" and r["key"] == obj.key]
        assert [r["owner"] for r in published] == [old_holder, target]
        assert published[1]["purpose"] == "promotion_reoffload"
        assert published[1]["request"] is None and published[1]["rank"] is None
