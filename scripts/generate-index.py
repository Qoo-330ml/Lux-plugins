#!/usr/bin/env python3
import argparse
import hashlib
import json
import re
from pathlib import Path
from typing import Any, Optional
from zipfile import ZipFile

HEXGATE_CATEGORY_META = {
    "storage": ("STORAGE", "vfs_storage", "vfs.storage"),
    "source": ("SOURCE", "vfs_source", "vfs.source"),
    "downloader": ("DOWNLOADER", "vfs_downloader", "vfs.downloader"),
}

PLATFORM_ARCH_TO_LUX_ARCH = {
    "amd64": "x86_64",
    "arm64": "aarch64",
}


def merge_hexgate_registry_into_grouped(
    grouped: dict[str, dict[str, Any]],
    hexgate_dir: Path,
    repository: str,
    branch: str = "main",
) -> None:
    """Sync all Hexgate plugins from hexgate/registry.json + hexgate/*/manifest.json into index.json."""
    registry_path = hexgate_dir / "registry.json"
    if not registry_path.is_file():
        return
    registry = json.loads(registry_path.read_text(encoding="utf-8"))
    plugins = registry.get("plugins")
    if not isinstance(plugins, list):
        return

    # Drop stale org.hexgate.* entries before re-adding the authoritative registry set.
    for stale_id in [pid for pid in list(grouped.keys()) if pid.startswith("org.hexgate.")]:
        grouped.pop(stale_id, None)

    for reg_entry in plugins:
        if not isinstance(reg_entry, dict):
            continue
        short_id = str(reg_entry.get("id") or "").strip()
        if not short_id:
            continue
        unified_id = str(reg_entry.get("unified_id") or f"org.hexgate.{short_id}").strip()
        raw_cat = str(reg_entry.get("category") or "storage").lower()
        upper_cat, plugin_type, capability = HEXGATE_CATEGORY_META.get(
            raw_cat, ("STORAGE", "vfs_storage", "vfs.storage")
        )
        manifest_path = hexgate_dir / short_id / "manifest.json"
        packages: list[dict[str, Any]] = []
        if manifest_path.is_file():
            manifest_doc = json.loads(manifest_path.read_text(encoding="utf-8"))
            artifacts = manifest_doc.get("artifacts", {})
            if isinstance(artifacts, dict):
                for platform_key, art in sorted(artifacts.items()):
                    if not isinstance(art, dict):
                        continue
                    url = str(art.get("url") or "").strip()
                    sha256 = str(art.get("sha256") or "").strip()
                    if not url:
                        continue
                    parts = str(platform_key).split("/", 1)
                    os_name = parts[0] if parts else "linux"
                    raw_arch = parts[1] if len(parts) > 1 else ""
                    lux_arch = PLATFORM_ARCH_TO_LUX_ARCH.get(raw_arch, raw_arch)
                    packages.append(
                        {
                            "platform": os_name,
                            "arch": lux_arch,
                            "url": url,
                            "sha256": sha256,
                        }
                    )

        manifest_url = str(
            reg_entry.get("manifest_url")
            or f"https://raw.githubusercontent.com/{repository}/{branch}/hexgate/{short_id}/manifest.json"
        )
        grouped[unified_id] = {
            "id": unified_id,
            "name": str(reg_entry.get("display_name") or short_id),
            "description": str(reg_entry.get("description") or ""),
            "type": plugin_type,
            "category": upper_cat,
            "version": str(reg_entry.get("latest_version") or reg_entry.get("version") or "0.1.0"),
            "runtime": "process",
            "transport": str(reg_entry.get("transport") or "uds-http"),
            "providerKey": None,
            "aliases": [short_id],
            "compatibleEditions": reg_entry.get("compatibleEditions") or ["lux-hexgate"],
            "capabilities": [capability],
            "manifestUrl": manifest_url,
            "packages": packages,
        }


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--artifacts", type=Path, required=True)
    parser.add_argument("--repository", required=True)
    parser.add_argument("--branch", default="main")
    parser.add_argument("--existing", type=Path)
    parser.add_argument("--hexgate-dir", type=Path)
    parser.add_argument("--remove-plugin-ids-json", default="[]")
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()

    try:
        removed_ids = json.loads(args.remove_plugin_ids_json)
    except json.JSONDecodeError as error:
        raise SystemExit(f"invalid removed plugin ID list: {error}") from error
    if not isinstance(removed_ids, list) or any(not isinstance(plugin_id, str) for plugin_id in removed_ids):
        raise SystemExit("removed plugin IDs must be a JSON array of strings")

    if args.existing and args.existing.exists():
        result = json.loads(args.existing.read_text(encoding="utf-8"))
        grouped = {
            plugin["id"]: plugin
            for plugin in result.get("plugins", [])
            if isinstance(plugin, dict) and isinstance(plugin.get("id"), str)
        }
    else:
        result = {
            "formatVersion": 1,
            "name": "Lux Plugins",
            "description": "Lux 官方插件目录",
            "hexgateRegistry": "hexgate/registry.json",
        }
        grouped = {}
    result.setdefault("hexgateRegistry", "hexgate/registry.json")
    for plugin_id in removed_ids:
        grouped.pop(plugin_id, None)

    for package in sorted(args.artifacts.rglob("*.zip")):
        with ZipFile(package) as archive:
            manifest = json.loads(archive.read("manifest.json"))
        match = re.search(r"-linux-(x86_64|aarch64)\.zip$", package.name)
        if not match:
            raise SystemExit(f"package name does not contain a supported architecture: {package.name}")
        arch = match.group(1)
        runtime_obj = manifest.get("runtime") if isinstance(manifest.get("runtime"), dict) else {}
        transport = runtime_obj.get("transport") or (
            "uds-http" if manifest.get("apiVersion", 1) >= 3 else "stdio-jsonrpc"
        )
        entry = {
            "id": manifest["id"],
            "name": manifest["name"],
            "description": manifest.get("description", ""),
            "type": manifest.get("type", ""),
            "category": manifest["category"],
            "version": manifest["version"],
            "runtime": runtime_obj.get("kind", "process"),
            "transport": transport,
            "providerKey": manifest.get("providerKey"),
            "aliases": manifest.get("aliases", []),
            "compatibleEditions": manifest.get("compatibleEditions", ["lux", "lux-hexgate"]),
            "capabilities": manifest.get("capabilities", []),
            "packages": [],
        }
        if manifest["id"] in grouped and grouped[manifest["id"]]["version"] == manifest["version"]:
            existing_packages = grouped[manifest["id"]].get("packages", [])
            entry["packages"] = list(existing_packages)
        elif manifest["id"] in grouped and grouped[manifest["id"]]["version"] != manifest["version"]:
            entry["packages"] = []
        digest = hashlib.sha256(package.read_bytes()).hexdigest()
        asset = package.name
        package_entry = {
            "platform": "linux",
            "arch": arch,
            "url": f"https://github.com/{args.repository}/releases/download/{manifest['id']}/{asset}",
            "sha256": digest,
        }
        entry["packages"] = [
            existing
            for existing in entry["packages"]
            if not (existing.get("platform") == "linux" and existing.get("arch") == arch)
        ]
        entry["packages"].append(package_entry)
        grouped[manifest["id"]] = entry

    if args.hexgate_dir is not None:
        merge_hexgate_registry_into_grouped(
            grouped=grouped,
            hexgate_dir=args.hexgate_dir,
            repository=args.repository,
            branch=args.branch,
        )

    result["plugins"] = sorted(grouped.values(), key=lambda item: item["id"])
    args.output.write_text(json.dumps(result, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")


if __name__ == "__main__":
    main()
