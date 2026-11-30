#!/usr/bin/env python3
"""Install/remove Ubuntu's one-time, app-specific ssync lab namespace permission.

Run with sudo. The installed helper is a normal root-owned executable, NOT setuid.
It can grant capabilities only in a new user namespace, never in the host's.
No sysctl, Python/terminal profile, or existing unrelated policy is changed.
"""

from __future__ import annotations

import argparse
import os
import shutil
import subprocess
import tempfile
from pathlib import Path

MARKER = b"# Managed by ssync install_lab_apparmor.py\n"
HELPER = Path("/usr/local/libexec/ssync-lab-netns")
PROFILE = Path("/etc/apparmor.d/ssync-lab-netns")
HELPER_CONTENT = (
    b"#!/bin/sh\n"
    + MARKER
    + (
        b"# Only create a private user/network namespace; do not elevate host privileges.\n"
        b'exec /usr/bin/unshare --user --map-root-user --net -- "$@"\n'
    )
)
PROFILE_CONTENT = (
    MARKER
    + b"""# App-specific user namespace permission, following Ubuntu's documented model.
abi <abi/4.0>,
include <tunables/global>

profile ssync-lab-netns /usr/local/libexec/ssync-lab-netns flags=(unconfined) {
  userns,
}
"""
)


def _existing(path: Path) -> bytes | None:
    if path.is_symlink():
        raise ValueError(f"Refusing symlink: {path}")
    if not path.exists():
        return None
    value = path.read_bytes()
    if MARKER not in value.splitlines(keepends=True)[:2]:
        raise ValueError(f"Refusing to overwrite an unrelated file: {path}")
    return value


def _write(path: Path, content: bytes, mode: int, gid: int = 0) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.NamedTemporaryFile(dir=path.parent, prefix=".ssync-", delete=False) as stream:
        temporary = Path(stream.name)
        try:
            stream.write(content)
            stream.flush()
            os.fchown(stream.fileno(), 0, gid)
            os.fchmod(stream.fileno(), mode)
            temporary.replace(path)
        finally:
            temporary.unlink(missing_ok=True)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--remove", action="store_true", help="Remove only this lab's permission")
    parser.add_argument("--check", action="store_true", help="Compile policy without installing it")
    parser.add_argument(
        "--group",
        help="Restrict helper execution (mode 0750) to members of this group on multi-user hosts",
    )
    args = parser.parse_args()
    compiler = shutil.which("apparmor_parser")
    if compiler is None:
        raise ValueError("apparmor_parser is not installed")
    if args.check:
        with tempfile.TemporaryDirectory(prefix="ssync-apparmor-check-") as directory:
            candidate = Path(directory) / PROFILE.name
            candidate.write_bytes(PROFILE_CONTENT)
            subprocess.run(
                [compiler, "-Q", "-T", "-I", "/etc/apparmor.d", str(candidate)], check=True
            )
        print("AppArmor policy syntax verified; no system changes.")
        return 0
    if os.geteuid() != 0:
        raise ValueError("One-time system setup requires sudo; normal lab runs do not")
    gid = 0
    helper_mode = 0o755
    if args.group:
        import grp

        try:
            gid = grp.getgrnam(args.group).gr_gid
        except KeyError:
            raise ValueError(f"Unknown group: {args.group}") from None
        helper_mode = 0o750
    old_helper, old_profile = _existing(HELPER), _existing(PROFILE)
    if args.remove:
        if old_profile is not None:
            subprocess.run([compiler, "-R", "-T", str(PROFILE)], check=True)
            PROFILE.unlink()
        if old_helper is not None:
            HELPER.unlink()
        print("Removed the ssync lab helper and its AppArmor permission.")
        return 0
    try:
        _write(HELPER, HELPER_CONTENT, helper_mode, gid=gid)
        _write(PROFILE, PROFILE_CONTENT, 0o644)
        subprocess.run([compiler, "-r", "-T", str(PROFILE)], check=True)
    except BaseException:
        # Restore the previous files/policy if installation or loading fails.
        if old_profile is not None:
            _write(PROFILE, old_profile, 0o644)
            subprocess.run([compiler, "-r", "-T", str(PROFILE)], check=False)
        else:
            if PROFILE.exists():
                subprocess.run(
                    [compiler, "-R", "-T", str(PROFILE)], capture_output=True, check=False
                )
                PROFILE.unlink()
        if old_helper is not None:
            _write(HELPER, old_helper, 0o755)
        else:
            HELPER.unlink(missing_ok=True)
        raise
    print(f"Installed normal (non-setuid) launcher: {HELPER}")
    print(f"Loaded app-specific AppArmor profile: {PROFILE}")
    if args.group:
        print(f"Execution is restricted to root and group {args.group} (mode 0750).")
    else:
        print(
            "Note: any local user who can execute this helper can create an unprivileged "
            "user/network namespace; pass --group GROUP on shared hosts to restrict it."
        )
    print("Run: uv run ssync lab")
    return 0


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except (OSError, ValueError, subprocess.CalledProcessError) as exc:
        raise SystemExit(f"ssync lab setup: {exc}") from exc
