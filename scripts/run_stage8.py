"""Collect the preregistered loopback series into a new dataset."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import platform
import subprocess
import tempfile
import zipfile


ROOT = Path(__file__).resolve().parents[1]


def version(*args):
    return subprocess.check_output(args, cwd=ROOT, text=True).strip()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory", type=Path)
    parser.add_argument("--nodes", type=int, choices=[15,21], default=15)
    args = parser.parse_args()
    size = args.nodes
    schemes = ["star","ring"] if size == 15 else ["star","ring","tree","multi-seed"]
    dest = args.directory.resolve()
    dest.mkdir(parents=True, exist_ok=False)
    sources = [ROOT / name for name in ("go.mod", "go.sum", "Dockerfile", "README.md")]
    for package, extensions in {"internal": (".go", ".yaml"), "cmd": (".go",),
                                "tests": (".go",), "scripts": (".go", ".py", ".ps1", ".sh"),
                                "docs": (".md",)}.items():
        sources.extend(p for p in (ROOT / package).rglob("*") if p.suffix in extensions)
    with zipfile.ZipFile(dest / "source.zip", "x", zipfile.ZIP_DEFLATED) as snapshot:
        for path in sorted(sources):
            snapshot.write(path, path.relative_to(ROOT))
    manifest = {
        "base_commit": version("git", "rev-parse", "HEAD"), "go": version("go", "version"),
        "source_archive_sha256": hashlib.sha256((dest / "source.zip").read_bytes()).hexdigest(),
        "admission": "allowlist (identities of the scenario only)",
        "comparison_order": "rotate scheme order by repetition; same identities within N and repetition",
        "host": platform.platform(),
        "N": size, "k": 3 if size==15 else 4, "ALPHA": 3, "R": 3, "schemes": schemes,
        "repetitions": 5, "underlay": "TCP loopback, one Go process", "netem": None,
        "transport": "TLS 1.3 mTLS", "codec": "msgpack", "relays": 3, "pool": 3,
        "ttl_s": 180, "refresh_s": 2, "republish_s": 60,
        "timeout_s": {"read": 5, "write": 5, "lookup": 4, "convergence": 50,
                      "candidate": 8, "get_record": 8, "store": 10, "build": 20,
                      "first_message": 20, "warm_message": 10, "recovery": 25},
        "time_base": "RFC3339 with offset for events; Go monotonic elapsed milliseconds",
        "seed_scope": "ControlSeed sets ControlOffset for convergence pairs only",
        "bootstrap_graph": {"star": "i>0 -> 0", "ring": "i -> (i+1) mod N", "tree":"i>0 -> floor((i-1)/2)", "multi-seed":"1,2 -> 0; i>=3 -> 0,1,2"},
        "runs": [],
    }
    with zipfile.ZipFile(dest / "source.zip") as snapshot:
        manifest["source_sha256"] = {name: hashlib.sha256(snapshot.read(name)).hexdigest()
                                     for name in snapshot.namelist()}
    work = dest / "collection"
    work.mkdir()
    env = {k: v for k, v in os.environ.items() if not k.startswith("P2P_ACCEPTANCE")}
    env.update(P2P_ACCEPTANCE="1", P2P_ACCEPTANCE_N=str(size), P2P_ACCEPTANCE_OUT=str(work))
    with tempfile.TemporaryDirectory(prefix="p2p-stage8-source-") as source_dir:
        with zipfile.ZipFile(dest / "source.zip") as snapshot:
            snapshot.extractall(source_dir)
        with (work / "test.log").open("wb") as log:
            result = subprocess.run(["go", "test", "./tests", "-run", "^TestAcceptanceMatrix$",
                                     "-count=1", "-timeout", "15m"], env=env, cwd=source_dir,
                                    stdout=log, stderr=subprocess.STDOUT)
    for path in sorted(work.glob("*/scenario.json")):
        data = json.loads(path.read_bytes())
        manifest["runs"].append({"id": path.parent.name, "start": data["Started"],
                                 "seed": data["ControlSeed"], "scheme": data["Scheme"]})
    result.check_returncode()
    if len(manifest["runs"]) != 5*len(schemes):
        raise ValueError("incomplete matrix")
    with zipfile.ZipFile(dest / "raw.zip", "x", zipfile.ZIP_DEFLATED) as archive:
        for path in sorted(work.glob("*/*.json")):
            archive.write(path, path.relative_to(work))
    manifest["raw_sha256"] = hashlib.sha256((dest / "raw.zip").read_bytes()).hexdigest()
    (dest / "manifest.json").write_text(json.dumps(manifest, indent=2), encoding="utf-8")
    print(dest)


if __name__ == "__main__":
    main()
