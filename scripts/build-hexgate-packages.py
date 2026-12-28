#!/usr/bin/env python3
"""Package built Hexgate vfs.v1 Rust plugin binaries into deterministic .tar.gz archives."""
import argparse
import gzip
import hashlib
import io
import json
import tarfile
from pathlib import Path
from typing import Any, Optional

from hexgate_release_plan import select_hexgate_plugins

HEXGATE_EDITION_TAG = "lux-hexgate"


def build_deterministic_tar_gz(binary_path: Path, archive_member_name: str, output_path: Path) -> tuple[str, int]:
    """Create a reproducible .tar.gz containing a single executable binary (mode 0755, mtime 0)."""
    payload = binary_path.read_bytes()
    tar_buffer = io.BytesIO()
    with tarfile.open(fileobj=tar_buffer, mode="w", format=tarfile.USTAR_FORMAT) as tar:
        info = tarfile.TarInfo(name=archive_member_name)
        info.size = len(payload)
        info.mode = 0o755
        info.mtime = 0
        info.uid = 0
        info.gid = 0
        info.uname = ""
        info.gname = ""
        tar.addfile(info, io.BytesIO(payload))

    gz_buffer = io.BytesIO()
    with gzip.GzipFile(filename="", mode="wb", fileobj=gz_buffer, mtime=0) as gz:
        gz.write(tar_buffer.getvalue())

    compressed = gz_buffer.getvalue()
    output_path.parent.mkdir(parents=True, exist_ok=True)
    output_path.write_bytes(compressed)
    sha256 = hashlib.sha256(compressed).hexdigest()
    return sha256, len(compressed)


def package_hexgate_plugins(
    catalog: list[dict[str, Any]],
    plugin_ids: Optional[list[str]],
    binary_dir: Path,
    os_name: str,
    arch: str,
    output_dir: Path,
) -> list[dict[str, Any]]:
    """Package selected Hexgate plugins and write sidecar .meta.json files."""
    selected = select_hexgate_plugins(catalog, plugin_ids)
    output_dir.mkdir(parents=True, exist_ok=True)
    platform = f"{os_name}/{arch}"
    results: list[dict[str, Any]] = []

    for plugin in selected:
        plugin_id = plugin["id"]
        version = plugin["version"]
        binary_name = plugin["binary"]
        binary_path = binary_dir / binary_name
        if not binary_path.is_file():
            raise FileNotFoundError(f"missing Hexgate plugin binary: {binary_path}")

        archive_name = f"{binary_name}-{version}-{os_name}-{arch}.tar.gz"
        archive_path = output_dir / archive_name
        sha256, size = build_deterministic_tar_gz(binary_path, binary_name, archive_path)

        compatible_editions = plugin.get("compatibleEditions") or [HEXGATE_EDITION_TAG]
        meta = {
            "id": plugin_id,
            "category": plugin["category"],
            "display_name": plugin["display_name"],
            "description": plugin["description"],
            "version": version,
            "api_version": "vfs.v1",
            "binary": binary_name,
            "platform": platform,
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
    parser = argparse.ArgumentParser(description="Package Hexgate vfs.v1 Rust plugin binaries.")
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
