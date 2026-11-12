from __future__ import annotations

import pytest

from ssync.space_sync.lab_link import merge_options, parse_change


def test_partial_live_update_preserves_other_link_settings() -> None:
    direction, changes = parse_change("down rate 2mbit delay 100ms")
    assert direction == "down"
    options = [
        "delay",
        "120ms",
        "10ms",
        "distribution",
        "normal",
        "loss",
        "2%",
        "corrupt",
        "0.01%",
        "rate",
        "50mbit",
    ]
    updated = merge_options(options, changes)
    assert updated == [
        "delay",
        "100ms",
        "10ms",
        "distribution",
        "normal",
        "loss",
        "2%",
        "corrupt",
        "0.01%",
        "rate",
        "2mbit",
    ]
    assert options[1] == "120ms"


def test_live_loss_replaces_advanced_model_and_normalizes_units() -> None:
    direction, changes = parse_change("UP rate 128KBIT delay 0 loss 5")
    assert direction == "up"
    assert changes == {"rate": "128kbit", "delay": "0ms", "loss": "5%"}
    options = ["loss", "gemodel", "1%", "50%", "80%", "0.1%", "rate", "5mbit"]
    assert merge_options(options, {"loss": "2%"}) == ["loss", "2%", "rate", "5mbit"]


def test_clear_errors_removes_jitter_correlation_and_distribution() -> None:
    _, changes = parse_change("down jitter 0 loss 0 corrupt 0")
    options = [
        "rate",
        "50mbit",
        "delay",
        "120ms",
        "10ms",
        "25%",
        "distribution",
        "normal",
        "loss",
        "0.2%",
        "corrupt",
        "0.01%",
        "50%",
    ]
    assert merge_options(options, changes) == [
        "rate",
        "50mbit",
        "delay",
        "120ms",
        "loss",
        "0%",
        "corrupt",
        "0%",
    ]
    assert "distribution" in options


def test_jitter_update_handles_absent_delay_and_keeps_nonzero_distribution() -> None:
    _, changes = parse_change("up jitter 5ms delay 220ms")
    assert merge_options(["rate", "256kbit"], changes) == [
        "rate",
        "256kbit",
        "delay",
        "220ms",
        "5ms",
    ]
    assert merge_options(["rate", "256kbit"], {"jitter": "5ms"}) == [
        "rate",
        "256kbit",
        "delay",
        "0ms",
        "5ms",
    ]
    options = ["delay", "120ms", "10ms", "25%", "distribution", "normal"]
    assert merge_options(options, {"jitter": "20ms"}) == [
        "delay",
        "120ms",
        "20ms",
        "25%",
        "distribution",
        "normal",
    ]


def test_disabling_delay_jitter_preserves_slot_distribution() -> None:
    options = [
        "slot",
        "distribution",
        "normal",
        "1ms",
        "2ms",
        "delay",
        "120ms",
        "10ms",
        "distribution",
        "pareto",
    ]
    assert merge_options(options, {"jitter": "0ms"}) == [
        "slot",
        "distribution",
        "normal",
        "1ms",
        "2ms",
        "delay",
        "120ms",
    ]


@pytest.mark.parametrize(
    "line",
    [
        "down rate 0mbit",
        "down delay -5ms",
        "down loss 101%",
        "up rate 5",
        "both loss 5%",
        "down delay nanms",
        "down jitter -1ms",
        "down jitter infms",
        "up corrupt 101%",
        "up corrupt -1%",
        "down rate 5mbit rate 2mbit",
        "down rate",
    ],
)
def test_invalid_live_settings_are_rejected(line: str) -> None:
    with pytest.raises(ValueError):
        parse_change(line)
