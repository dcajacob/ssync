"""Sphinx configuration for the Space Sync documentation site."""

from __future__ import annotations

import tomllib
from pathlib import Path

_project = tomllib.loads((Path(__file__).parent.parent / "pyproject.toml").read_text())["project"]

project = "Space Sync"
author = "Dan CaJacob"
copyright = "2026, Dan CaJacob"
release = version = _project["version"]

extensions = ["myst_parser"]
source_suffix = {".md": "markdown"}
root_doc = "index"
exclude_patterns = ["_build", "requirements.txt"]

# Links between pages use GitHub-style heading anchors (page.md#some-heading).
myst_heading_anchors = 3
# One historical page has a Mermaid diagram, shown as plain text here.
suppress_warnings = ["misc.highlighting_failure"]

html_theme = "furo"
html_title = f"Space Sync {release}"
