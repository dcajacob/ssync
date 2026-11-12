from __future__ import annotations

import importlib.util
import subprocess
import sys
from pathlib import Path
from types import ModuleType

import pytest


@pytest.fixture
def installer() -> ModuleType:
    source = Path(__file__).resolve().parents[1] / "scripts" / "install_lab_apparmor.py"
    spec = importlib.util.spec_from_file_location("ssync_lab_setup", source)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_setup_preserves_unrelated_file(installer: ModuleType, tmp_path: Path) -> None:
    target = tmp_path / "unrelated"
    target.write_bytes(b"existing system configuration\n")
    with pytest.raises(ValueError, match="unrelated file"):
        installer._existing(target)
    assert target.read_bytes() == b"existing system configuration\n"


def test_setup_refuses_symlink(installer: ModuleType, tmp_path: Path) -> None:
    target = tmp_path / "target"
    target.write_bytes(b"keep me")
    link = tmp_path / "link"
    link.symlink_to(target)
    with pytest.raises(ValueError, match="symlink"):
        installer._existing(link)
    assert target.read_bytes() == b"keep me"


@pytest.mark.parametrize("previous_install", [False, True])
def test_failed_policy_load_rolls_back_files(
    installer: ModuleType,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    previous_install: bool,
) -> None:
    helper, profile = tmp_path / "libexec" / "helper", tmp_path / "apparmor.d" / "profile"
    old_helper = b"#!/bin/sh\n" + installer.MARKER + b"# previous helper\n"
    old_profile = installer.MARKER + b"# previous profile\n"
    if previous_install:
        helper.parent.mkdir()
        profile.parent.mkdir()
        helper.write_bytes(old_helper)
        profile.write_bytes(old_profile)
    monkeypatch.setattr(installer, "HELPER", helper)
    monkeypatch.setattr(installer, "PROFILE", profile)
    monkeypatch.setattr(installer.os, "geteuid", lambda: 0)
    monkeypatch.setattr(installer.os, "fchown", lambda *_: None)
    monkeypatch.setattr(installer.shutil, "which", lambda _: "/fake/apparmor_parser")
    monkeypatch.setattr(sys, "argv", ["install_lab_apparmor.py"])
    calls: list[list[str]] = []

    def load(command: list[str], **kwargs: object) -> subprocess.CompletedProcess[str]:
        calls.append(command)
        if len(calls) == 1:
            raise subprocess.CalledProcessError(1, command)
        return subprocess.CompletedProcess(command, 0, "", "")

    monkeypatch.setattr(installer.subprocess, "run", load)
    with pytest.raises(subprocess.CalledProcessError):
        installer.main()
    if previous_install:
        assert helper.read_bytes() == old_helper
        assert profile.read_bytes() == old_profile
        assert calls[-1][1] == "-r"  # Previous policy is restored as well as its file.
    else:
        assert not helper.exists()
        assert not profile.exists()
        assert calls[-1][1] == "-R"  # No newly loaded permission can survive rollback.
