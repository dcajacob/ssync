from __future__ import annotations

import json
from pathlib import Path

import pytest

from ssync.space_sync import cli


def test_bench_reports_every_measurement(capsys: pytest.CaptureFixture[str]) -> None:
    assert cli.main(["bench", "--seconds", "0.05", "--loopback-mb", "1", "--json"]) == 0
    report = json.loads(capsys.readouterr().out)
    assert set(report["hash_bytes_per_second"]) == {"sha256", "crc32"}
    assert all(rate > 0 for rate in report["hash_bytes_per_second"].values())
    assert report["receive_packets_per_second"] > 0
    assert report["loopback"]["bytes_per_second"] > 0


def test_bench_text_output_and_argument_checks(capsys: pytest.CaptureFixture[str]) -> None:
    assert cli.main(["bench", "--seconds", "0.05", "--loopback-mb", "0"]) == 0
    out = capsys.readouterr().out
    assert "hash sha256" in out and "receiver DATA work" in out and "loopback" not in out
    with pytest.raises(SystemExit):
        cli.main(["bench", "--chunk-size", "0"])


def test_receive_measurement_stays_within_its_scratch_allowance(tmp_path: Path) -> None:
    from ssync.space_sync import bench

    # A 64 kB allowance is used up many times over in the time given.
    rate = bench.receive_rate(1000, 0.3, scratch_dir=tmp_path, scratch_bytes=64_000)
    assert rate * 0.3 * 1000 > 10 * 64_000
    assert list(tmp_path.iterdir()) == []  # every round cleaned up after itself


def test_bench_rejects_a_missing_scratch_directory(tmp_path: Path) -> None:
    with pytest.raises(SystemExit):
        cli.main(["bench", "--scratch-dir", str(tmp_path / "absent")])
