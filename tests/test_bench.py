from __future__ import annotations

import json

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
