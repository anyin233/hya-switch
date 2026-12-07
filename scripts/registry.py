#!/usr/bin/env python3
"""Add a published release to the static hya registry (Registry v2) under registry/.

Usage: scripts/registry.py VERSION
Downloads the release archive, records its size and sha256, and rewrites
registry/v2/index.json and registry/v2/bundles/anyin233/switch.json.
"""
import datetime, hashlib, json, pathlib, re, subprocess, sys, tempfile

REPO = "anyin233/hya-switch"
ID, PUBLISHER, NAME = "anyin233/switch", "anyin233", "switch"
TARGET = "x86_64-unknown-linux-gnu"
HYA_VERSION_REQ = ">=0.60.0"
SUMMARY = "Multi-account provider pool, automatic 429/401 failover, cooldown tracking, CLI, HTTP API and TUI panel."

root = pathlib.Path(__file__).resolve().parent.parent
version = sys.argv[1]
manifest = (root / "bundle/bundle.yaml").read_text()
if f'version: "{version}"' not in manifest:
    sys.exit(f"bundle/bundle.yaml is not at version {version}")
interfaces = [
    {"interface_id": int(i), "min_revision": int(r)}
    for i, r in re.findall(r"\{ interface_id: (\d+), min_revision: (\d+) \}", manifest)
]
# The host requires these to equal the archive's runtime block exactly, absent fields included.
abi = {"abi_major": 3, "required_interfaces": interfaces}
if m := re.search(r"^  encoding: (\w+)$", manifest, re.M):
    abi["encoding"] = m.group(1)
filename = f"anyin233-switch-{version}-{TARGET}.hyabundle"
with tempfile.TemporaryDirectory() as tmp:
    subprocess.run(["gh", "release", "download", f"v{version}", "-R", REPO, "-D", tmp, "-p", filename], check=True)
    data = (pathlib.Path(tmp) / filename).read_bytes()

now = datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
bundle_path = root / "registry/v2/bundles" / PUBLISHER / f"{NAME}.json"
bundle = json.loads(bundle_path.read_text()) if bundle_path.exists() else {
    "schema_version": 2, "id": ID, "publisher": PUBLISHER, "trust_tier": "local",
    "homepage": f"https://github.com/{REPO}", "versions": [],
}
bundle["versions"] = [v for v in bundle["versions"] if v["version"] != version] + [{
    "version": version,
    "published_at": now,
    "hya_version_req": HYA_VERSION_REQ,
    "requires": [],
    "runtime_kind": "native",
    "artifacts": [{
        "target": TARGET,
        "filename": filename,
        "download_url": f"https://github.com/{REPO}/releases/download/v{version}/{filename}",
        "sha256": hashlib.sha256(data).hexdigest(),
        "size_bytes": len(data),
        **abi,
    }],
}]
index = {
    "schema_version": 2,
    "generated_at": now,
    "profiles": [],
    "bundles": [{
        "id": ID, "publisher": PUBLISHER, "name": NAME, "summary": SUMMARY,
        "runtime_kind": "native", "has_tui": True, "trust_tier": "local",
        "capabilities": ["services", "hooks", "apis"], "latest_version": version,
        "tags": ["accounts", "provider", "failover", "multi-account", "switch"],
        "supported_targets": [TARGET], "supports_source_build": False,
    }],
}
discovery = {
    "protocol_version": 2, "name": PUBLISHER, "display_name": "anyin233 hya bundles",
    "index_url": "v2/index.json", "bundle_url_template": "v2/bundles/{publisher}/{name}.json",
}
for path, doc in [(bundle_path, bundle), (root / "registry/v2/index.json", index),
                  (root / "registry/.well-known/hya-registry-v2.json", discovery)]:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(doc, indent=2) + "\n")
print(f"registry updated for {ID} {version}")
