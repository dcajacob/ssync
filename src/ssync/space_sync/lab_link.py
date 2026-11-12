"""Validation and option merging for the lab's live link controls."""

from __future__ import annotations

import math
import re
import shlex

_NUMBER = r"(?:\d+(?:\.\d*)?|\.\d+)"
_PARAMETERS = {"rate", "delay", "jitter", "loss", "corrupt"}
_CLAUSES = {
    "limit",
    "delay",
    "loss",
    "corrupt",
    "duplicate",
    "reorder",
    "gap",
    "rate",
    "slot",
    "seed",
    "distribution",
    "ecn",
}


def validate_change(direction: object, changes: object) -> tuple[str, dict[str, str]]:
    if not isinstance(direction, str) or direction not in {"down", "up"}:
        raise ValueError("Choose down (sender to receiver) or up (return path)")
    if not isinstance(changes, dict) or not changes or set(changes) - _PARAMETERS:
        raise ValueError(
            "Change rate, delay, jitter, loss, or corrupt; e.g. down loss 0% corrupt 0%"
        )
    result: dict[str, str] = {}
    for key, value in changes.items():
        if not isinstance(value, str):
            raise ValueError(f"{key} must have a value with units")
        value = value.lower()
        if key == "rate":
            match = re.fullmatch(f"({_NUMBER})([kmgt]?bit)", value)
            if match is None or not math.isfinite(float(match[1])) or float(match[1]) <= 0:
                raise ValueError("Rate must be positive, e.g. 128kbit, 5mbit, or 1gbit")
        elif key in {"delay", "jitter"}:
            if value == "0":
                value = "0ms"
            match = re.fullmatch(f"({_NUMBER})(?:ns|us|ms|s)", value)
            if match is None or not math.isfinite(float(match[1])):
                raise ValueError(f"{key.title()} must be nonnegative with units, e.g. 10ms or 0ms")
        else:
            match = re.fullmatch(f"({_NUMBER})%?", value)
            if match is None or not 0 <= float(match[1]) <= 100:
                label = "Loss" if key == "loss" else "Corruption"
                raise ValueError(f"{label} must be a percentage from 0% to 100%")
            value = match[1] + "%"
        result[key] = value
    return str(direction), result


def parse_change(line: str) -> tuple[str, dict[str, str]]:
    words = shlex.split(line)
    if len(words) < 3 or len(words) % 2 != 1:
        raise ValueError(
            "Use: down|up rate 5mbit delay 100ms jitter 0ms loss 0% corrupt 0% (any subset)"
        )
    changes: dict[str, str] = {}
    for key, value in zip(words[1::2], words[2::2], strict=True):
        key = key.lower()
        if key in changes:
            raise ValueError(f"Specify {key} only once")
        changes[key] = value
    return validate_change(words[0].lower(), changes)


def merge_options(options: list[str], changes: dict[str, str]) -> list[str]:
    result = list(options)
    for key, value in changes.items():
        if key == "jitter":
            continue  # Jitter is an argument of delay, not a separate netem clause.
        if key not in result:
            result.extend((key, value))
            continue
        index = result.index(key) + 1
        end = index + 1
        if key in {"loss", "corrupt"}:
            # Explicit percentages replace a previous model or correlation.
            end = next((i for i in range(index, len(result)) if result[i] in _CLAUSES), len(result))
        result[index:end] = [value]
    if "jitter" in changes:
        jitter = changes["jitter"]
        if "delay" not in result:
            result.extend(("delay", "0ms"))
        index = result.index("delay") + 2
        end = next((i for i in range(index, len(result)) if result[i] in _CLAUSES), len(result))
        match = re.match(_NUMBER, jitter)
        assert match is not None  # Validated by validate_change.
        if float(match[0]) == 0:
            result[index:end] = []
            distribution = next(
                (
                    i
                    for i, option in enumerate(result)
                    if option == "distribution" and (i == 0 or result[i - 1] != "slot")
                ),
                None,
            )
            if distribution is not None:
                del result[distribution : distribution + 2]
        else:
            # Keep a custom distribution/correlation when changing nonzero jitter.
            result[index:end] = [jitter, *result[index + 1 : end]]
    return result
