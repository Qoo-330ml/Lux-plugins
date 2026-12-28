#!/usr/bin/env python3
"""Select Hexgate vfs.v1 plugin releases from hexgate/plugins.json version changes."""
import argparse
import json
import re
import subprocess
from pathlib import Path
from typing import Any, Optional

from release_plan import plan_release, select_plugins

ZERO_SHA = "0" * 40


def load_previous_hexgate_catalog(base_ref: str, catalog_git_path: str = "hexgate/plugins.json") -> list[dict[str, Any]]:
    """Read previous hexgate/plugins.json from git history, treating missing file as empty []."""
    cleaned = base_ref.strip()
    if not cleaned or cleaned == ZERO_SHA:
        return []
    if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._/-]{0,254}(?:[~^][0-9]*)*", cleaned):
        raise ValueError("base revision contains unsupported characters")
    base_commit = subprocess.run(
        ["git", "rev-parse", "--verify", "--end-of-options", f"{cleaned}^{{commit}}"],
        check=True,
        capture_output=True,
        text=True,
    ).stdout.strip()
    show = subprocess.run(
        ["git", "show", f"{base_commit}:{catalog_git_path}"],
        check=False,
        capture_output=True,
        text=True,
    )
    if show.returncode != 0:
        # First-time addition of hexgate/plugins.json on this branch.
        return []
    data = json.loads(show.stdout)
    if not isinstance(data, list):
        raise ValueError(f"previous {catalog_git_path} must be a JSON array")
    return data


def plan_hexgate_release(
    previous_catalog: Any,
    current_catalog: Any,
    force_all: bool = False,
) -> dict[str, Any]:
    if force_all:
        if not isinstance(current_catalog, list):
            raise ValueError("current Hexgate plugin catalog must be a JSON array")
        plugin_ids = sorted(
            str(item["id"])
            for item in current_catalog
            if isinstance(item, dict) and isinstance(item.get("id"), str) and item["id"]
        )
        return {
            "releasePluginIds": plugin_ids,
            "removedPluginIds": [],
            "hasWork": bool(plugin_ids),
        }
    return plan_release(previous_catalog, current_catalog)


def select_hexgate_plugins(
    catalog: list[dict[str, Any]], plugin_ids: Optional[list[str]]
) -> list[dict[str, Any]]:
    return select_plugins(catalog, plugin_ids)


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Select Hexgate vfs.v1 plugin releases from hexgate/plugins.json version changes."
    )
    parser.add_argument(
        "--base-ref",
        default="",
        help="Git revision containing the previous hexgate/plugins.json (missing file => release all)",
    )
    parser.add_argument("--current", type=Path, default=Path("hexgate/plugins.json"))
    parser.add_argument("--force-all", action="store_true", help="Select all Hexgate plugins")
    parser.add_argument("--output", type=Path)
    args = parser.parse_args()

    try:
        current = json.loads(args.current.read_text(encoding="utf-8"))
        previous = [] if args.force_all else load_previous_hexgate_catalog(args.base_ref)
        plan = plan_hexgate_release(previous, current, force_all=args.force_all)
    except (subprocess.CalledProcessError, OSError, json.JSONDecodeError, ValueError) as error:
        raise SystemExit(f"could not plan Hexgate plugin releases: {error}") from error

    serialized = json.dumps(plan, separators=(",", ":")) + "\n"
    if args.output:
        args.output.write_text(serialized, encoding="utf-8")
    else:
        print(serialized, end="")


if __name__ == "__main__":
    main()
