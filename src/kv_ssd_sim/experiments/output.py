"""Place large replay ledgers on their destination filesystem before the writer opens."""

import json
import os
import pwd
import re
import shutil
import tempfile
from pathlib import Path


def prepare_output(output, trace_ids, data_root=None, min_free_gib=None):
    # The day compiler includes both source bounds in the trace ID. The old
    # and compact short-window formats include only the start bound.
    daily = any(re.fullmatch(r"kvlab/[0-9]+/[0-9]+", str(name)) for name in trace_ids)
    data_root = data_root or os.environ.get("KV_SSD_REPLAY_DATA_ROOT") or None
    if not daily and data_root is None and min_free_gib is None:
        output.mkdir(parents=True, exist_ok=False)
        return
    if min_free_gib is None:
        min_free_gib = 300 if daily else 0
    if min_free_gib < 0:
        raise ValueError("--min-free-gib must be nonnegative")
    if data_root is None:
        if not os.path.ismount("/data"):
            raise ValueError("The /data volume is not mounted. Select a mounted --data-root.")
        data_root = Path("/data") / pwd.getpwuid(os.getuid()).pw_name
    root = Path(data_root).resolve(strict=True)
    if not root.is_dir():
        raise NotADirectoryError(root)
    free = shutil.disk_usage(root).free
    if free < min_free_gib * 2**30:
        raise ValueError(f"{root} has {free / 2**30:.1f} GiB free, need {min_free_gib} GiB")
    if os.path.lexists(output):
        raise FileExistsError(output)
    output.parent.mkdir(parents=True, exist_ok=True)
    direct = (
        output.resolve().is_relative_to(root) and output.parent.stat().st_dev == root.stat().st_dev
    )
    if direct:
        output.mkdir()
        physical = output.resolve()
    else:
        physical = Path(tempfile.mkdtemp(prefix=f"{output.name}-", dir=root))
    placement = {
        "daily_input": daily,
        "requested_output": str(output.absolute()),
        "physical_output": str(physical),
        "events_path": str(physical / "events.jsonl"),
        "data_root": str(root),
        "filesystem_device": physical.stat().st_dev,
        "free_bytes_at_start": free,
        "required_free_gib": min_free_gib,
    }
    receipt = physical / "output-storage.json"
    try:
        receipt.write_text(json.dumps(placement, indent=2) + "\n")
        if not direct:
            output.symlink_to(physical, target_is_directory=True)
    except OSError:
        receipt.unlink(missing_ok=True)
        physical.rmdir()
        raise
