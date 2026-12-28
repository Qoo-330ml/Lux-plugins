#!/usr/bin/env python3
"""Generate hexgate/<id>/manifest.json files and hexgate/registry.json."""
import argparse
import datetime
import json
from collections import defaultdict
from pathlib import Path
from typing import Any, Optional

HEXGATE_EDITION_TAG = "lux-hexgate"


def _utc_now_rfc3339() -> str:
    return datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def load_packaged_artifacts(artifacts_dir: Optional[Path]) -> dict[str, list[dict[str, Any]]]:
    by_plugin: dict[str, list[dict[str, Any]]] = defaultdict(list)
    if artifacts_dir is None or not artifacts_dir.exists():
        return by_plugin
    for meta_path in sorted(artifacts_dir.rglob("*.meta.json")):
        meta = json.loads(meta_path.read_text(encoding="utf-8"))
        plugin_id = meta.get("id")
        if not isinstance(plugin_id, str) or not plugin_id:
            raise ValueError(f"artifact metadata missing plugin id: {meta_path}")
        by_plugin[plugin_id].append(meta)
    return by_plugin


def generate_hexgate_registry(
    catalog: list[dict[str, Any]],
    hexgate_dir: Path,
    repository: str,
    branch: str = "main",
    artifacts_dir: Optional[Path] = None,
    removed_plugin_ids: Optional[list[str]] = None,
    released_at: Optional[str] = None,
) -> dict[str, Any]:
    """Update per-plugin manifests and write hexgate/registry.json."""
    timestamp = released_at or _utc_now_rfc3339()
    packaged = load_packaged_artifacts(artifacts_dir)
    removed_set = set(removed_plugin_ids or [])

    for removed_id in sorted(removed_set):
        manifest_file = hexgate_dir / removed_id / "manifest.json"
        if manifest_file.exists():
            manifest_file.unlink()

    registry_plugins: list[dict[str, Any]] = []
    for entry in catalog:
        plugin_id = entry["id"]
        if plugin_id in removed_set:
            continue

        manifest_path = hexgate_dir / plugin_id / "manifest.json"
        existing_manifest: dict[str, Any] = {}
        if manifest_path.is_file():
            existing_manifest = json.loads(manifest_path.read_text(encoding="utf-8"))

        version = entry["version"]
        compatible_editions = entry.get("compatibleEditions") or [HEXGATE_EDITION_TAG]
        release_tag = f"hexgate.{plugin_id}"

        # Preserve existing artifacts when this plugin wasn't rebuilt in the current run.
        existing_artifacts = (
            existing_manifest.get("artifacts")
            if isinstance(existing_manifest.get("artifacts"), dict)
            and existing_manifest.get("version") == version
            else {}
        )
        artifacts: dict[str, Any] = dict(existing_artifacts)

        for meta in packaged.get(plugin_id, []):
            if meta.get("version") != version:
                raise ValueError(
                    f"artifact version mismatch for {plugin_id}: "
                    f"catalog={version} artifact={meta.get('version')}"
                )
            platform = meta["platform"]
            archive_name = meta["archive"]
            artifacts[platform] = {
                "url": f"https://github.com/{repository}/releases/download/{release_tag}/{archive_name}",
                "sha256": meta["sha256"],
                "size": meta["size"],
                "released_at": timestamp,
            }

        ordered_artifacts = {k: artifacts[k] for k in sorted(artifacts.keys())}
        manifest_doc = {
            "schema": "hexgate.plugin.v1",
            "id": plugin_id,
            "unified_id": f"org.hexgate.{plugin_id}",
            "category": entry["category"],
            "display_name": entry["display_name"],
            "description": entry["description"],
            "version": version,
            "protocol": "lux-uds.v1",
            "api_version": "vfs.v1",
            "transport": "uds-http",
            "binary": entry["binary"],
            "compatibleEditions": compatible_editions,
            "artifacts": ordered_artifacts,
        }
        manifest_path.parent.mkdir(parents=True, exist_ok=True)
        manifest_path.write_text(
            json.dumps(manifest_doc, ensure_ascii=False, indent=2) + "\n",
            encoding="utf-8",
        )

        registry_plugins.append(
            {
                "id": plugin_id,
                "unified_id": f"org.hexgate.{plugin_id}",
                "category": entry["category"],
                "display_name": entry["display_name"],
                "description": entry["description"],
                "latest_version": version,
                "protocol": "lux-uds.v1",
                "api_version": "vfs.v1",
                "transport": "uds-http",
                "compatibleEditions": compatible_editions,
                "manifest_url": (
                    f"https://raw.githubusercontent.com/{repository}/{branch}/"
                    f"hexgate/{plugin_id}/manifest.json"
                ),
                "platforms": sorted(ordered_artifacts.keys()),
            }
        )

    registry_doc = {
        "schema": "hexgate.registry.v1",
        "name": "Lux Official Hexgate Plugins",
        "description": "Official pure-Rust vfs.v1 plugins for Hexgate-merged Lux (lux-hexgate edition).",
        "updated_at": timestamp,
        "plugins": registry_plugins,
    }
    registry_path = hexgate_dir / "registry.json"
    registry_path.write_text(
        json.dumps(registry_doc, ensure_ascii=False, indent=2) + "\n",
        encoding="utf-8",
    )
    return registry_doc


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Generate hexgate/<id>/manifest.json files and hexgate/registry.json."
    )
    parser.add_argument("--catalog", type=Path, default=Path("hexgate/plugins.json"))
    parser.add_argument("--hexgate-dir", type=Path, default=Path("hexgate"))
    parser.add_argument("--artifacts", type=Path)
    parser.add_argument("--repository", default="Qoo-330ml/Lux-plugins")
    parser.add_argument("--branch", default="main")
    parser.add_argument("--remove-plugin-ids-json", default="[]")
    parser.add_argument("--released-at")
    args = parser.parse_args()

    catalog = json.loads(args.catalog.read_text(encoding="utf-8"))
    removed_ids = json.loads(args.remove_plugin_ids_json)
    try:
        registry = generate_hexgate_registry(
            catalog=catalog,
            hexgate_dir=args.hexgate_dir,
            repository=args.repository,
            branch=args.branch,
            artifacts_dir=args.artifacts,
            removed_plugin_ids=removed_ids,
            released_at=args.released_at,
        )
    except (OSError, ValueError, json.JSONDecodeError) as error:
        raise SystemExit(f"could not generate Hexgate registry: {error}") from error

    print(
        f"Generated Hexgate registry with {len(registry['plugins'])} plugin(s) at "
        f"{args.hexgate_dir / 'registry.json'}"
    )


if __name__ == "__main__":
    main()
