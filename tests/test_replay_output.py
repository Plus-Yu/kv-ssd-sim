import json
from pathlib import Path

import pytest

from kv_ssd_sim.experiments.output import prepare_output


def test_daily_output_lives_on_selected_volume_from_first_open(tmp_path, monkeypatch):
    volume = tmp_path / "data"
    volume.mkdir()
    monkeypatch.setenv("KV_SSD_REPLAY_DATA_ROOT", str(volume))
    visible = tmp_path / "project" / "trial"
    prepare_output(visible, {"kvlab/10/30"}, min_free_gib=0)
    receipt = json.loads((visible / "output-storage.json").read_bytes())
    ledger = visible / "events.jsonl"
    ledger.write_bytes(b"first event\n")
    assert receipt["daily_input"] and receipt["filesystem_device"] == volume.stat().st_dev
    assert ledger.resolve() == Path(receipt["events_path"])
    assert visible.is_symlink() and ledger.resolve().is_relative_to(volume)
    with pytest.raises(FileExistsError):
        prepare_output(visible, {"kvlab/10/30"}, min_free_gib=0)
    assert ledger.read_bytes() == b"first event\n" and len(list(volume.iterdir())) == 1


def test_daily_space_check_precedes_creation_and_short_output_stays_local(tmp_path, monkeypatch):
    monkeypatch.delenv("KV_SSD_REPLAY_DATA_ROOT", raising=False)
    output = tmp_path / "local" / "run"
    with pytest.raises(ValueError, match="GiB free"):
        prepare_output(output, {"kvlab/10/30"}, tmp_path, 10**12)
    assert not output.parent.exists()
    prepare_output(output, {"kvlab/10", 42})
    assert output.is_dir() and not output.is_symlink() and not list(output.iterdir())
    direct = tmp_path / "direct"
    prepare_output(direct, {"kvlab/10/30"}, tmp_path, 0)
    assert not direct.is_symlink()
    assert json.loads((direct / "output-storage.json").read_bytes())["physical_output"] == str(
        direct
    )
