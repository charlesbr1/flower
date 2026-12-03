#!/usr/bin/env python3
"""Build equivalent release drivers and write alternating, per-pass observations as JSONL."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess
import tempfile

ROOT = Path(__file__).resolve().parents[3]
BASE = "978a5045a5da6bf218e42e1293faeace8bbc689b"


def build(tree, target, binary, dest):
    command = [
        "cargo", "test", "--locked", "--release", "-p", "flower-engine", "--test",
        binary, "--no-run", "--message-format=json-render-diagnostics",
    ]
    completed = subprocess.run(command, cwd=tree, env={**os.environ, "CARGO_TARGET_DIR": str(target)},
                               check=True, stdout=subprocess.PIPE, text=True)
    records = map(json.loads, completed.stdout.splitlines())
    executable = next(r["executable"] for r in records
                      if r.get("executable") and r["target"]["name"] == binary)
    # Cargo can reuse an executable path for the next checkout.
    shutil.copy2(executable, dest)
    return dest


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--passes", type=int, default=3)
    parser.add_argument("--target", type=Path, default=Path(os.environ.get("CARGO_TARGET_DIR",ROOT/"target")))
    parser.add_argument("--binaries", type=Path, nargs=4, metavar=("BASE","CANDIDATE","GUARD","LAYOUT"),
                        help="Measure previously built optimized executables.")
    args = parser.parse_args()
    if args.passes < 2:
        parser.error("Use at least two passes to estimate repeatability")
    with tempfile.TemporaryDirectory(prefix="flower-edit-bench-") as directory:
        tmp = Path(directory)
        if args.binaries:
            base, candidate, guard, layout = [p.resolve(strict=True) for p in args.binaries]
        else:
            tree = tmp/"baseline"
            subprocess.run(["git","clone","--quiet","--shared","--no-checkout",str(ROOT),str(tree)],check=True)
            subprocess.run(["git","checkout","--quiet","--detach",BASE],cwd=tree,check=True)
            tests = Path("crates/flower-engine/tests")
            shutil.copytree(ROOT/tests/"entity_bench",tree/tests/"entity_bench")
            shutil.copy2(ROOT/tests/"entity_edit_bench.rs",tree/tests)
            target = args.target.resolve()
            base = build(tree,target,"entity_edit_bench",tmp/"base")
            candidate = build(ROOT,target,"entity_edit_bench",tmp/"candidate")
            guard = build(ROOT,target,"entity_guard_bench",tmp/"guard")
            layout = build(ROOT,target,"entity_layout_bench",tmp/"layout")
        binaries = {}
        for executable in [base, candidate, guard, layout]:
            with executable.open("rb") as binary:
                binaries[executable] = hashlib.file_digest(binary,"sha256").hexdigest()
        with args.out.open("w") as out:
            for index in range(args.passes):
                drivers = [("base",base),("candidate",candidate),("candidate",guard),("layout",layout)]
                if index % 2:
                    drivers.reverse()
                for label,binary in drivers:
                    run = subprocess.run([binary, "--ignored", "--nocapture", "--test-threads=1"],
                                         check=True,stdout=subprocess.PIPE,text=True)
                    found = 0
                    for line in run.stdout.splitlines():
                        if "ENTITY_BENCH " in line:
                            sample = json.loads(line.split("ENTITY_BENCH ",1)[1])
                            out.write(json.dumps(dict(build=label,run=index,binary_sha256=binaries[binary],**sample),separators=(",",":"))+"\n")
                            found += 1
                    if not found:
                        raise ValueError(f"No measurements from {binary}")
                    out.flush()
                    print(f"Pass {index+1}: {label} {found} workloads",flush=True)


if __name__ == "__main__":
    main()
