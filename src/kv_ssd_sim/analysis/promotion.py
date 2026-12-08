"""Audit the asynchronous SSD-to-Store copy, including its shared staging and memory ports."""

import math


class PromotionAudit:
    def __init__(self, launch):
        cfg = launch["store"]
        self.enabled = cfg.get("promotion_on_hit", False)
        self.capacity = cfg["staging_bytes"]
        self.read_rate = cfg["device_read_mib_s"] or cfg["device_mib_s"]
        self.copy_rate = launch.get("promotion_policy", {}).get("copy_mib_s_per_target")
        self.tasks, self.ports = {}, {}
        self.read_bytes = self.published_bytes = self.failed = 0

    def accept(self, row, used, peaks, busy_source):
        event, now = row["event"], row["time_ns"]
        if not self.enabled or row["request"] is not None or row["rank"] is not None:
            raise ValueError(f"Invalid background attribution: {row}")
        pid, key, owner, size = (row[k] for k in ("promotion_id", "key", "owner", "bytes"))
        if event == "promotion_task_delivered":
            if pid in self.tasks:
                raise ValueError(f"Duplicate promotion: {row}")
            self.tasks[pid] = {"identity": (key, owner, size), "phase": event}
            return
        task = self.tasks[pid]
        if task["identity"] != (key, owner, size):
            raise ValueError(f"Promotion identity changed: {row}")
        phase = task["phase"]
        if event == "promotion_allocation_expired":
            task["expired"] = True
            return
        if event == "promotion_failed":
            if phase not in (
                "promotion_task_delivered",
                "promotion_allocated",
                "promotion_copy_complete",
            ):
                raise ValueError(f"Unexpected promotion failure: {row}")
            self.failed += 1
            if phase != "promotion_copy_complete":
                del self.tasks[pid]
                return
        elif event == "promotion_staging_release":
            if phase not in ("promotion_published", "promotion_failed"):
                raise ValueError(f"Premature staging release: {row}")
        else:
            expected = {
                "promotion_task_delivered": "promotion_allocated",
                "promotion_allocated": "promotion_staging_reserve",
                "promotion_staging_reserve": "disk_read_submit",
                "disk_read_submit": "disk_read_start",
                "disk_read_start": "disk_read_complete",
                "disk_read_complete": "promotion_copy_start",
                "promotion_copy_start": "promotion_copy_complete",
                "promotion_copy_complete": "promotion_published",
            }
            if expected.get(phase) != event:
                raise ValueError(f"Unexpected promotion phase after {phase}: {row}")
        if event == "promotion_allocated":
            task["target"] = row["target_owner"]
        elif row.get("target_owner") != task.get("target"):
            raise ValueError(f"Promotion target changed: {row}")
        if event in ("promotion_staging_reserve", "promotion_staging_release"):
            used[owner] += size if event.endswith("reserve") else -size
            peaks[owner] = max(peaks[owner], used[owner])
            if (
                row["staging_client"] != owner
                or used[owner] != row["used_bytes"]
                or not 0 <= used[owner] <= self.capacity
            ):
                raise ValueError(f"Promotion exceeds shared staging: {row}")
        if event == "disk_read_submit":
            task["io"] = (row["io_id"], row["bucket_id"])
        if event.startswith("disk_read_") and (
            row["staging_client"] != owner or task["io"] != (row["io_id"], row["bucket_id"])
        ):
            raise ValueError(f"Wrong promotion read: {row}")
        if event == "disk_read_complete":
            rate = self.read_rate
            if now - task["time_ns"] != math.ceil(size * 1e9 / (rate * 2**20)):
                raise ValueError(f"Incorrect promotion SSD service: {row}")
            self.read_bytes += size
        if event == "promotion_copy_start":
            target = task["target"]
            if target in busy_source or target in self.ports:
                raise ValueError(f"Double-booked Store port: {row}")
            self.ports[target] = pid
        if event == "promotion_copy_complete":
            rate = self.copy_rate
            if self.ports.pop(task["target"]) != pid or now - task["time_ns"] != math.ceil(
                size * 1e9 / (rate * 2**20)
            ):
                raise ValueError(f"Invalid promotion Store copy: {row}")
        if event == "promotion_published":
            if task.get("expired") or now != task["time_ns"]:
                raise ValueError(f"Invalid promotion publication: {row}")
            self.published_bytes += size
        task.update(phase=event, time_ns=now)
        if event == "promotion_staging_release":
            del self.tasks[pid]
