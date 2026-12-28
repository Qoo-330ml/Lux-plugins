#!/usr/bin/env python3
"""Package built Hexgate lux-uds.v1/vfs.v1 Rust plugin binaries into deterministic unified .zip archives."""
import argparse
import hashlib
import json
from pathlib import Path
from typing import Any, Optional
from zipfile import ZIP_DEFLATED, ZipFile, ZipInfo

from hexgate_release_plan import select_hexgate_plugins

HEXGATE_EDITION_TAG = "lux-hexgate"
FIXED_ZIP_TIME = (1980, 1, 1, 0, 0, 0)

CATEGORY_METADATA = {
    "storage": ("STORAGE", "vfs_storage", "vfs.storage"),
    "source": ("SOURCE", "vfs_source", "vfs.source"),
    "downloader": ("DOWNLOADER", "vfs_downloader", "vfs.downloader"),
}

ARCH_TO_LUX_ARCH = {
    "amd64": "x86_64",
    "arm64": "aarch64",
}


def build_unified_hexgate_manifest(
    plugin: dict[str, Any],
    binary_name: str,
    binary_sha256: str,
) -> dict[str, Any]:
    """Build the unified formatVersion 2 / apiVersion 3 manifest embedded in the .zip package."""
    plugin_id = plugin["id"]
    raw_category = str(plugin.get("category") or "storage").lower()
    upper_category, plugin_type, capability = CATEGORY_METADATA.get(
        raw_category, ("STORAGE", "vfs_storage", "vfs.storage")
    )
    entrypoint = f"bin/{binary_name}"
    compatible_editions = plugin.get("compatibleEditions") or [HEXGATE_EDITION_TAG]
    return {
        "formatVersion": 2,
        "id": f"org.hexgate.{plugin_id}",
        "aliases": [plugin_id],
        "name": plugin["display_name"],
        "version": plugin["version"],
        "apiVersion": 3,
        "description": plugin["description"],
        "runtime": {
            "kind": "process",
            "transport": "uds-http",
            "entrypoint": entrypoint,
        },
        "type": plugin_type,
        "category": upper_category,
        "compatibleEditions": compatible_editions,
        "capabilities": [capability],
        "files": [
            {
                "path": entrypoint,
                "sha256": binary_sha256,
            }
        ],
    }


def _zip_info(name: str, mode: int) -> ZipInfo:
    info = ZipInfo(name, date_time=FIXED_ZIP_TIME)
    info.compress_type = ZIP_DEFLATED
    info.create_system = 3  # Unix
    info.external_attr = (mode & 0xFFFF) << 16
    return info


def build_deterministic_zip(
    binary_path: Path,
    plugin: dict[str, Any],
    output_path: Path,
) -> tuple[str, int]:
    """Create a reproducible unified .zip containing manifest.json (0644) and bin/<binary> (0755)."""
    binary_bytes = binary_path.read_bytes()
    binary_sha256 = hashlib.sha256(binary_bytes).hexdigest()
    binary_name = plugin["binary"]
    manifest = build_unified_hexgate_manifest(plugin, binary_name, binary_sha256)
    manifest_bytes = (json.dumps(manifest, ensure_ascii=False, indent=2) + "\n").encode("utf-8")

    output_path.parent.mkdir(parents=True, exist_ok=True)
    with ZipFile(output_path, "w", compression=ZIP_DEFLATED) as archive:
        archive.writestr(_zip_info(f"bin/{binary_name}", 0o100755), binary_bytes)
        archive.writestr(_zip_info("manifest.json", 0o100644), manifest_bytes)

    archive_bytes = output_path.read_bytes()
    return hashlib.sha256(archive_bytes).hexdigest(), len(archive_bytes)


def package_hexgate_plugins(
    catalog: list[dict[str, Any]],
    plugin_ids: Optional[list[str]],
    binary_dir: Path,
    os_name: str,
    arch: str,
    output_dir: Path,
) -> list[dict[str, Any]]:
    """Package selected Hexgate plugins into unified .zip archives with sidecar .meta.json files."""
    selected = select_hexgate_plugins(catalog, plugin_ids)
    output_dir.mkdir(parents=True, exist_ok=True)
    platform = f"{os_name}/{arch}"
    lux_arch = ARCH_TO_LUX_ARCH.get(arch, arch)
    results: list[dict[str, Any]] = []

    for plugin in selected:
        plugin_id = plugin["id"]
        version = plugin["version"]
        binary_name = plugin["binary"]
        binary_path = binary_dir / binary_name
        if not binary_path.is_file():
            raise FileNotFoundError(f"missing Hexgate plugin binary: {binary_path}")

        archive_name = f"org.hexgate.{plugin_id}-{version}-{os_name}-{lux_arch}.zip"
        archive_path = output_dir / archive_name
        sha256, size = build_deterministic_zip(binary_path, plugin, archive_path)

        compatible_editions = plugin.get("compatibleEditions") or [HEXGATE_EDITION_TAG]
        meta = {
            "id": plugin_id,
            "unified_id": f"org.hexgate.{plugin_id}",
            "category": plugin["category"],
            "display_name": plugin["display_name"],
            "description": plugin["description"],
            "version": version,
            "protocol": "lux-uds.v1",
            "api_version": "vfs.v1",
            "transport": "uds-http",
            "binary": binary_name,
            "platform": platform,
            "os": os_name,
            "arch": lux_arch,
            "archive": archive_name,
            "sha256": sha256,
            "size": size,
            "release_tag": f"hexgate.{plugin_id}",
            "compatibleEditions": compatible_editions,
        }
        meta_path = output_dir / f"{archive_name}.meta.json"
        meta_path.write_text(json.dumps(meta, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
        results.append(meta)

    return results


def main() -> None:
    parser = argparse.ArgumentParser(description="Package Hexgate lux-uds.v1/vfs.v1 Rust plugin binaries.")
    parser.add_argument("--catalog", type=Path, default=Path("hexgate/plugins.json"))
    parser.add_argument("--target", required=True, help="Rust target triple, e.g. x86_64-unknown-linux-gnu")
    parser.add_argument("--os", dest="os_name", default="linux", help="Target OS key, e.g. linux")
    parser.add_argument("--arch", required=True, help="Hexgate arch key, e.g. amd64 or arm64")
    parser.add_argument("--target-dir", type=Path, default=Path("hexgate/target"))
    parser.add_argument("--output", type=Path, default=Path("dist-hexgate"))
    parser.add_argument("--plugin-ids-json", help="JSON array of Hexgate plugin IDs to package")
    args = parser.parse_args()

    catalog = json.loads(args.catalog.read_text(encoding="utf-8"))
    plugin_ids = json.loads(args.plugin_ids_json) if args.plugin_ids_json is not None else None
    binary_dir = args.target_dir / args.target / "release"

    try:
        packaged = package_hexgate_plugins(
            catalog=catalog,
            plugin_ids=plugin_ids,
            binary_dir=binary_dir,
            os_name=args.os_name,
            arch=args.arch,
            output_dir=args.output,
        )
    except (OSError, ValueError) as error:
        raise SystemExit(f"could not package Hexgate plugins: {error}") from error

    print(f"Packaged {len(packaged)} Hexgate plugin(s) for {args.os_name}/{args.arch} into {args.output}")


if __name__ == "__main__":
    main()
