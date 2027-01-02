import hashlib
import importlib.util
import json
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from zipfile import ZipFile

ROOT = Path(__file__).resolve().parent.parent
SCRIPTS_DIR = ROOT / "scripts"
if str(SCRIPTS_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPTS_DIR))


def load_script_module(name: str, filename: str):
    spec = importlib.util.spec_from_file_location(name, SCRIPTS_DIR / filename)
    module = importlib.util.module_from_spec(spec)
    assert spec and spec.loader
    spec.loader.exec_module(module)
    return module


hexgate_plan = load_script_module("hexgate_release_plan", "hexgate_release_plan.py")
hexgate_build = load_script_module("build_hexgate_packages", "build-hexgate-packages.py")
hexgate_registry = load_script_module("generate_hexgate_registry", "generate-hexgate-registry.py")
hexgate_publish = load_script_module("publish_hexgate_releases", "publish-hexgate-releases.py")


class HexgateReleasePipelineTest(unittest.TestCase):
    def test_catalog_contains_all_11_non_core_plugins_and_excludes_private_relay_plugins(self):
        catalog = json.loads((ROOT / "hexgate" / "plugins.json").read_text(encoding="utf-8"))
        ids = [entry["id"] for entry in catalog]
        expected = {
            "webdav",
            "openlist",
            "alipan",
            "123pan",
            "cloud189",
            "guangyapan",
            "pansou",
            "dian115",
            "anime",
            "pt",
            "transmission",
        }
        self.assertEqual(set(ids), expected)
        self.assertNotIn("hdhive", ids)
        self.assertNotIn("hdhaven", ids)
        self.assertNotIn("115", ids)
        self.assertNotIn("tg", ids)
        self.assertNotIn("qbittorrent", ids)
        for entry in catalog:
            self.assertEqual(entry.get("compatibleEditions"), ["lux-hexgate"])

    def test_plan_hexgate_release_handles_initial_and_incremental_changes(self):
        current = [
            {"id": "webdav", "version": "0.1.0"},
            {"id": "pt", "version": "0.2.0"},
        ]
        # Initial push (empty previous catalog) releases all
        initial = hexgate_plan.plan_hexgate_release([], current)
        self.assertEqual(initial["releasePluginIds"], ["pt", "webdav"])
        self.assertEqual(initial["removedPluginIds"], [])
        self.assertTrue(initial["hasWork"])

        # Incremental bump only selects bumped plugin and detects removed
        previous = [
            {"id": "webdav", "version": "0.1.0"},
            {"id": "pt", "version": "0.1.0"},
            {"id": "legacy", "version": "0.1.0"},
        ]
        inc = hexgate_plan.plan_hexgate_release(previous, current)
        self.assertEqual(inc["releasePluginIds"], ["pt"])
        self.assertEqual(inc["removedPluginIds"], ["legacy"])
        self.assertTrue(inc["hasWork"])

    def test_deterministic_unified_zip_packaging_registry_and_single_index_merge(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            bin_dir_amd64 = root / "bin-amd64"
            bin_dir_arm64 = root / "bin-arm64"
            bin_dir_amd64.mkdir()
            bin_dir_arm64.mkdir()
            amd64_payload = b"\x7fELFfake-amd64-binary"
            (bin_dir_amd64 / "hexgate-driver-webdav").write_bytes(amd64_payload)
            (bin_dir_arm64 / "hexgate-driver-webdav").write_bytes(b"\x7fELFfake-arm64-binary")

            catalog = [
                {
                    "id": "webdav",
                    "category": "storage",
                    "display_name": "WebDAV",
                    "description": "WebDAV driver",
                    "binary": "hexgate-driver-webdav",
                    "version": "0.2.0",
                    "compatibleEditions": ["lux-hexgate"],
                },
                {
                    "id": "transmission",
                    "category": "downloader",
                    "display_name": "Transmission",
                    "description": "Transmission client",
                    "binary": "hexgate-downloader-transmission",
                    "version": "0.2.0",
                    "compatibleEditions": ["lux-hexgate"],
                },
            ]

            out1 = root / "dist1"
            out2 = root / "dist2"
            meta1 = hexgate_build.package_hexgate_plugins(
                catalog, ["webdav"], bin_dir_amd64, "linux", "amd64", out1 / "amd64"
            )
            meta2 = hexgate_build.package_hexgate_plugins(
                catalog, ["webdav"], bin_dir_amd64, "linux", "amd64", out2 / "amd64"
            )
            self.assertEqual(meta1[0]["sha256"], meta2[0]["sha256"])
            self.assertEqual(meta1[0]["archive"], "org.hexgate.webdav-0.2.0-linux-x86_64.zip")
            self.assertEqual(meta1[0]["protocol"], "lux-uds.v1")
            self.assertEqual(meta1[0]["transport"], "uds-http")

            # Verify unified .zip structure: manifest.json (v2/api3/uds-http) + bin/<binary> (0755)
            archive_path = out1 / "amd64" / meta1[0]["archive"]
            with ZipFile(archive_path, "r") as zf:
                names = set(zf.namelist())
                self.assertEqual(names, {"manifest.json", "bin/hexgate-driver-webdav"})
                bin_info = zf.getinfo("bin/hexgate-driver-webdav")
                self.assertEqual((bin_info.external_attr >> 16) & 0o777, 0o755)
                manifest = json.loads(zf.read("manifest.json").decode("utf-8"))
                self.assertEqual(manifest["formatVersion"], 2)
                self.assertEqual(manifest["apiVersion"], 3)
                self.assertEqual(manifest["id"], "org.hexgate.webdav")
                self.assertEqual(manifest["aliases"], ["webdav"])
                self.assertEqual(manifest["type"], "vfs_storage")
                self.assertEqual(manifest["category"], "STORAGE")
                self.assertEqual(manifest["runtime"]["transport"], "uds-http")
                self.assertEqual(manifest["runtime"]["entrypoint"], "bin/hexgate-driver-webdav")
                self.assertEqual(
                    manifest["files"][0]["sha256"],
                    hashlib.sha256(amd64_payload).hexdigest(),
                )

            hexgate_build.package_hexgate_plugins(
                catalog, ["webdav"], bin_dir_arm64, "linux", "arm64", out1 / "arm64"
            )

            # Pre-seed an existing transmission manifest to verify preservation
            hexgate_dir = root / "hexgate"
            tr_manifest = hexgate_dir / "transmission" / "manifest.json"
            tr_manifest.parent.mkdir(parents=True)
            tr_manifest.write_text(
                json.dumps(
                    {
                        "schema": "hexgate.plugin.v1",
                        "id": "transmission",
                        "version": "0.2.0",
                        "artifacts": {
                            "linux/amd64": {
                                "url": "https://example.com/org.hexgate.transmission-0.2.0-linux-x86_64.zip",
                                "sha256": "deadbeef",
                                "size": 42,
                                "released_at": "2026-01-01T00:00:00Z",
                            }
                        },
                    }
                ),
                encoding="utf-8",
            )

            reg = hexgate_registry.generate_hexgate_registry(
                catalog=catalog,
                hexgate_dir=hexgate_dir,
                repository="Qoo-330ml/Lux-plugins",
                branch="main",
                artifacts_dir=out1,
                released_at="2026-12-28T00:00:00Z",
            )
            self.assertEqual(reg["schema"], "hexgate.registry.v1")
            self.assertEqual(len(reg["plugins"]), 2)

            webdav_entry = next(p for p in reg["plugins"] if p["id"] == "webdav")
            self.assertEqual(webdav_entry["compatibleEditions"], ["lux-hexgate"])
            self.assertEqual(webdav_entry["platforms"], ["linux/amd64", "linux/arm64"])
            self.assertEqual(webdav_entry["transport"], "uds-http")
            self.assertEqual(
                webdav_entry["manifest_url"],
                "https://raw.githubusercontent.com/Qoo-330ml/Lux-plugins/main/hexgate/webdav/manifest.json",
            )

            # Transmission existing artifact was preserved
            tr_entry = next(p for p in reg["plugins"] if p["id"] == "transmission")
            self.assertEqual(tr_entry["platforms"], ["linux/amd64"])

            # Verify merging hexgate registry into unified index.json
            empty_artifacts = root / "empty"
            empty_artifacts.mkdir()
            existing_index = root / "existing-index.json"
            existing_index.write_text(
                json.dumps(
                    {
                        "formatVersion": 1,
                        "name": "Lux Plugins",
                        "plugins": [
                            {
                                "id": "org.lux.tmdb",
                                "name": "TMDb",
                                "category": "METADATA",
                                "version": "0.1.15",
                                "runtime": "process",
                                "transport": "uds-http",
                                "packages": [],
                            }
                        ],
                    }
                ),
                encoding="utf-8",
            )
            unified_out = root / "index.json"
            subprocess.run(
                [
                    sys.executable,
                    str(SCRIPTS_DIR / "generate-index.py"),
                    "--artifacts",
                    str(empty_artifacts),
                    "--repository",
                    "Qoo-330ml/Lux-plugins",
                    "--existing",
                    str(existing_index),
                    "--hexgate-dir",
                    str(hexgate_dir),
                    "--output",
                    str(unified_out),
                ],
                check=True,
            )
            unified = json.loads(unified_out.read_text(encoding="utf-8"))
            by_id = {p["id"]: p for p in unified["plugins"]}
            self.assertEqual(
                set(by_id.keys()),
                {"org.lux.tmdb", "org.hexgate.webdav", "org.hexgate.transmission"},
            )
            self.assertEqual(by_id["org.hexgate.webdav"]["type"], "vfs_storage")
            self.assertEqual(by_id["org.hexgate.webdav"]["transport"], "uds-http")
            self.assertEqual(by_id["org.hexgate.webdav"]["aliases"], ["webdav"])
            self.assertEqual(len(by_id["org.hexgate.webdav"]["packages"]), 2)
            self.assertEqual(by_id["org.hexgate.transmission"]["type"], "vfs_downloader")

            # Verify immutable publish guard
            existing_hashes = hexgate_publish.load_existing_manifest_hashes(hexgate_dir)
            to_upload, has_cataloged = hexgate_publish.select_assets_to_upload(
                [archive_path],
                "Qoo-330ml/Lux-plugins",
                "hexgate.webdav",
                existing_hashes,
            )
            self.assertEqual(to_upload, [])
            self.assertTrue(has_cataloged)

            # Mutating the archive without bumping version MUST be rejected
            archive_path.write_bytes(b"mutated-content")
            with self.assertRaises(ValueError):
                hexgate_publish.select_assets_to_upload(
                    [archive_path],
                    "Qoo-330ml/Lux-plugins",
                    "hexgate.webdav",
                    existing_hashes,
                )


if __name__ == "__main__":
    unittest.main()
