"""Prepared payloads and stable identities for open-loop cycle repetitions."""

from __future__ import annotations

import copy
import uuid
from collections.abc import Iterable
from pathlib import Path
from typing import Any

from .lab_payloads import select_payload, source_identity


def entries(source: dict[str, Any]) -> list[dict[str, Any]]:
    return source["files"] if source.get("kind") == "directory" else [source]


def receiver_target(root: Path, source: dict[str, Any], trial: int) -> Path:
    return (
        root
        / "received"
        / str(source.get("receiver_prefix", f"trial-{trial:03d}"))
        / Path(source["path"]).name
    )


def receiver_payload_ready(root: Path, source: dict[str, Any], trial: int) -> bool:
    target = receiver_target(root, source, trial)
    if source.get("kind") == "directory":
        return all((target / item["relative_path"]).is_file() for item in entries(source))
    return target.is_file()


class PayloadCache:
    """Used by one preparation worker; unchanged cached files need no rehash."""

    def __init__(self, root: Path, startup: Path) -> None:
        self.root, self.startup = root, startup
        self.prepared: dict[str, dict[str, Any]] = {}

    def get(self, payload: str) -> dict[str, Any]:
        previous = self.prepared.get(payload)
        if previous is not None and all(
            tuple(item["source_identity"]) == source_identity(Path(item["path"]))
            for item in entries(previous)
        ):
            return copy.deepcopy(previous)
        source = select_payload(self.root, self.startup, payload)
        for item in entries(source):
            item.setdefault("source_identity", source_identity(Path(item["path"])))
        self.prepared[payload] = copy.deepcopy(source)
        return source


class CycleTransfers:
    def __init__(self) -> None:
        self.retained: dict[str, dict[str, Any]] = {}
        self.run = 0
        self._verified_prefixes: set[str] = set()

    def assign(
        self, source: dict[str, Any], trial: int, chunk_size: int, feedback: bool
    ) -> dict[str, Any]:
        run = source["cycle"]["run"]
        if run != self.run:
            self.retained.clear()
            self.run = run
        key = str(source["payload"])
        previous = self.retained.get(key)
        version = [
            (item["path"], item["sha256"], item["size"], tuple(item["source_identity"]), chunk_size)
            for item in entries(source)
        ]
        if previous is not None and previous["version"] == version:
            source["receiver_prefix"] = previous["prefix"]
            for item, transfer_id in zip(entries(source), previous["ids"], strict=True):
                item["transfer_id"] = transfer_id
                item["previously_sent_chunks"] = (int(item["size"]) + chunk_size - 1) // chunk_size
            if feedback:
                # Heal the retained transaction once; later feedback trials can
                # exercise fresh transfers while this one's repairs drain.
                del self.retained[key]
        elif not feedback:
            source["receiver_prefix"] = f"trial-{trial:03d}"
            ids = []
            for item in entries(source):
                item["transfer_id"] = uuid.uuid4().hex
                ids.append(item["transfer_id"])
            self.retained[key] = {
                "version": version,
                "prefix": source["receiver_prefix"],
                "ids": ids,
            }
        return source

    def reset(self) -> None:
        self.retained.clear()
        self._verified_prefixes.clear()
        self.run = 0

    def discard(self, prefix: str) -> None:
        self.retained = {
            key: state for key, state in self.retained.items() if state["prefix"] != prefix
        }

    def prefixes(self) -> list[str]:
        return [state["prefix"] for state in self.retained.values()]

    def classify_verification(self, result: dict[str, Any]) -> None:
        """Credit one verified receipt for a transaction shared by repeat passes."""
        prefix = result["source"].get("receiver_prefix")
        if prefix is None or not (result["success"] or result.get("already_received")):
            return
        already_received = prefix in self._verified_prefixes
        self._verified_prefixes.add(prefix)
        result.update(success=not already_received, already_received=already_received)

    def prune_verifications(self, pending_sources: Iterable[dict[str, Any]]) -> None:
        prefixes = set(self.prefixes())
        prefixes.update(
            source["receiver_prefix"] for source in pending_sources if "receiver_prefix" in source
        )
        self._verified_prefixes.intersection_update(prefixes)
