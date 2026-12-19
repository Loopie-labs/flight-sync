from __future__ import annotations

import json
import struct
from pathlib import Path

import pytest

from fa_sync.cli import main
from fa_sync.config import ConfigError, load_config
from fa_sync.metadata import ULOG_MAGIC


def test_config_env_override_and_validation(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    cfg_path = tmp_path / "config.toml"
    px4_dir = tmp_path / "px4"
    px4_dir.mkdir()
    cfg_path.write_text(
        f"""
[agent]
state_db = "{tmp_path / "q.db"}"

[sink]
mode = "api"
base_url = "https://example.com/"
api_key_env = "TEST_FA_KEY"

[watch]
px4_dirs = ["{px4_dir}"]
""",
        encoding="utf-8",
    )
    monkeypatch.setenv("TEST_FA_KEY", "fi_secret_123")
    cfg = load_config(cfg_path)
    assert cfg.sink.api_key == "fi_secret_123"
    assert cfg.sink.base_url == "https://example.com"
    assert cfg.watch.companion_dirs == ()

    bad_cfg = tmp_path / "bad.toml"
    bad_cfg.write_text("[sink]\nmode = 'nope'\n", encoding="utf-8")
    with pytest.raises(ConfigError):
        load_config(bad_cfg)


def test_cli_end_to_end_dry_run(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    px4_dir = tmp_path / "px4"
    px4_dir.mkdir()
    ulg = px4_dir / "f1.ulg"
    ulg.write_bytes(ULOG_MAGIC + b"\x01" + struct.pack("<Q", 1000) + b"\x00" * 5000)
    dry_dir = tmp_path / "dry"
    db = tmp_path / "q.db"
    cfg_path = tmp_path / "config.toml"
    cfg_path.write_text(
        f"""
[agent]
vehicle_id = "cli-quad"
state_db = "{db}"

[sink]
mode = "dry_run"
dry_run_dir = "{dry_dir}"

[watch]
px4_dirs = ["{px4_dir}"]
settle_sec = 0.0

[notify]
print_report_url = false
""",
        encoding="utf-8",
    )

    assert main(["validate-config", "--config", str(cfg_path)]) == 0
    assert "mode=ulog_only" in capsys.readouterr().out

    assert main(["inspect", "--config", str(cfg_path)]) == 0
    inspected = json.loads(capsys.readouterr().out)
    assert inspected["mode"] == "ulog_only"
    assert len(inspected["pairs"]) == 1
    assert inspected["pairs"][0]["status"] == "disabled"

    assert main(["once", "--config", str(cfg_path)]) == 0
    summary = json.loads(capsys.readouterr().out)
    assert summary["completed"] == 1

    assert main(["status", "--config", str(cfg_path), "--json"]) == 0
    st = json.loads(capsys.readouterr().out)
    assert st["stats"]["done"] == 1

    assert main(["retry", "--config", str(cfg_path)]) == 0
    assert "Requeued 0" in capsys.readouterr().out
