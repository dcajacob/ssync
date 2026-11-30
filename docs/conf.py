"""Sphinx configuration for the Space Sync documentation site."""

from __future__ import annotations

from pathlib import Path

import tomllib

_project = tomllib.loads((Path(__file__).parent.parent / "pyproject.toml").read_text())["project"]

project = "Space Sync"
author = "Dan CaJacob"
copyright = "2026, Dan CaJacob"
release = version = _project["version"]

extensions = ["myst_parser"]
source_suffix = {".md": "markdown"}
root_doc = "index"
exclude_patterns = [
    "_build",
    "requirements.txt",
    # Historical design and review records kept in git, omitted from the user manual.
    "space-sync-design.md",
    "architecture-evaluation-roadmap.md",
    "announcement-readiness-2026-09-28.md",
    "announcement-implementation.md",
    "release-checklist.md",
]

# Links between pages use GitHub-style heading anchors (page.md#some-heading).
myst_heading_anchors = 3

html_theme = "furo"
html_title = f"Space Sync {release}"
