#!/usr/bin/env python3
"""Publish Hexgate vfs.v1 .tar.gz plugin packages to per-plugin GitHub Releases (tag: hexgate.<id>)."""
import argparse
import hashlib
import json
import subprocess
from collections import defaultdict
from pathlib import Path
from typing import Optional


def load_existing_manifest_hashes(hexgate_dir: Optional[Path]) -> dict[str, str]:
    """Load existing {asset_url: sha256} from hexgate/*/manifest.json to enforce immutability."""
    hashes: dict[str, str] = {}
    if hexgate_dir is None or not hexgate_dir.exists():
        return hashes
    for manifest_path in sorted(hexgate_dir.glob("*/manifest.json")):
        try:
            doc = json.loads(manifest_path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError) as error:
            raise SystemExit(f"could not read existing manifest {manifest_path}: {error}") from error
        artifacts = doc.get("artifacts", {})
        if not isinstance(artifacts, dict):
            continue
        for item in artifacts.values():
            if not isinstance(item, dict):
                continue
            url = item.get("url")
            sha256 = item.get("sha256")
            if isinstance(url, str) and isinstance(sha256, str):
                hashes[url] = sha256
    return hashes


def select_assets_to_upload(
    packages: list[Path],
    repository: str,
    release_tag: str,
    existing_hashes: dict[str, str],
) -> tuple[list[Path], bool]:
    """Return (packages_to_upload, has_cataloged_asset), failing on immutable hash mismatch."""
    to_upload: list[Path] = []
    has_cataloged = False
    for package in packages:
        asset_url = f"https://github.com/{repository}/releases/download/{release_tag}/{package.name}"
        package_hash = hashlib.sha256(package.read_bytes()).hexdigest()
        existing_hash = existing_hashes.get(asset_url)
        if existing_hash is not None:
            has_cataloged = True
            if existing_hash != package_hash:
                raise ValueError(
                    f"refusing to replace published Hexgate asset {package.name}; "
                    "bump the plugin version in hexgate/plugins.json before publishing changed content"
                )
            continue
        to_upload.append(package)
    return to_upload, has_cataloged


def run_gh(arguments: list[str]) -> None:
    subprocess.run(["gh", *arguments], check=True)


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Publish Hexgate vfs.v1 .tar.gz plugin packages to GitHub Releases."
    )
    parser.add_argument("--artifacts", type=Path, required=True)
    parser.add_argument("--repository", required=True)
    parser.add_argument("--target", required=True)
    parser.add_argument("--hexgate-dir", type=Path, default=Path("hexgate"))
    args = parser.parse_args()

    existing_hashes = load_existing_manifest_hashes(args.hexgate_dir)

    packages_by_tag: dict[str, list[Path]] = defaultdict(list)
    plugin_meta_by_tag: dict[str, dict] = {}
    for meta_path in sorted(args.artifacts.rglob("*.meta.json")):
        meta = json.loads(meta_path.read_text(encoding="utf-8"))
        plugin_id = meta.get("id")
        archive_name = meta.get("archive")
        release_tag = meta.get("release_tag") or f"hexgate.{plugin_id}"
        if not plugin_id or not archive_name:
            raise SystemExit(f"invalid Hexgate artifact metadata: {meta_path}")
        archive_path = meta_path.parent / archive_name
        if not archive_path.is_file():
            raise SystemExit(f"missing archive referenced by {meta_path}: {archive_path}")
        packages_by_tag[release_tag].append(archive_path)
        plugin_meta_by_tag[release_tag] = meta

    if not packages_by_tag:
        raise SystemExit(f"no Hexgate plugin packages found under {args.artifacts}")

    for release_tag, packages in sorted(packages_by_tag.items()):
        try:
            to_upload, has_cataloged = select_assets_to_upload(
                packages=packages,
                repository=args.repository,
                release_tag=release_tag,
                existing_hashes=existing_hashes,
            )
        except ValueError as error:
            raise SystemExit(str(error)) from error

        release_exists = (
            subprocess.run(
                ["gh", "release", "view", "--repo", args.repository, release_tag],
                check=False,
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
            ).returncode
            == 0
        )

        plugin_id = plugin_meta_by_tag[release_tag]["id"]
        if release_exists:
            if to_upload:
                run_gh(
                    [
                        "release",
                        "upload",
                        "--repo",
                        args.repository,
                        release_tag,
                        *(str(package) for package in to_upload),
                    ]
                )
        else:
            if has_cataloged:
                raise SystemExit(
                    f"manifest references packages for {release_tag}, but its GitHub release is missing"
                )
            run_gh(
                [
                    "release",
                    "create",
                    "--repo",
                    args.repository,
                    release_tag,
                    *(str(package) for package in to_upload),
                    "--target",
                    args.target,
                    "--title",
                    f"Hexgate plugin {plugin_id}",
                    "--notes",
                    f"Automated pure-Rust vfs.v1 release for Hexgate-merged Lux plugin `{plugin_id}`.",
                ]
            )


if __name__ == "__main__":
    main()
