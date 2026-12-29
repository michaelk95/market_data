from __future__ import annotations

import json
import subprocess
from importlib.metadata import distribution
from pathlib import Path

_REPO_ROOT = Path(__file__).resolve().parents[2]


def _commit() -> str:
    """The commit this package was installed from, or "unknown"; never another repo's."""
    record = json.loads(distribution("market_data").read_text("direct_url.json") or "{}")
    if commit := record.get("vcs_info", {}).get("commit_id"):
        return commit
    if not (_REPO_ROOT / ".git").exists():  # not a checkout of this repo
        return "unknown"
    try:
        return subprocess.check_output(
            ["git", "rev-parse", "HEAD"], cwd=_REPO_ROOT, stderr=subprocess.DEVNULL, text=True
        ).strip()
    except (subprocess.CalledProcessError, OSError):
        return "unknown"


def version() -> dict:
    """Return the package version and the commit it was installed from."""
    return {"version": distribution("market_data").version, "sha": _commit()}
