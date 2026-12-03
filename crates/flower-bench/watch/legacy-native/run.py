"""Run an unmodified native watch client against a separately built Flower release node."""
import argparse
import json
import os
from pathlib import Path
import shutil
import subprocess
import tempfile

here = Path(__file__).resolve().parent
repo = here.parents[3]
parser = argparse.ArgumentParser(description=__doc__)
parser.add_argument("checkout", type=Path, help="clean checkout of the legacy client")
parser.add_argument("--cli", type=Path, required=True, help="candidate release cargo-flower binary")
parser.add_argument("--archive", type=Path, help="use this prebuilt SDK archive for the loopback harness")
args = parser.parse_args()
source = args.checkout.resolve()
subprocess.run(["git", "diff", "--quiet", "HEAD", "--", "crates/flower-client", "crates/flower-protocol"],
               cwd=source, check=True)
revision = subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=source, text=True).strip()
print("Legacy client source:", revision, flush=True)

with tempfile.TemporaryDirectory(prefix="flower-native-watch-") as directory:
    scratch = Path(directory)
    (scratch / "src").mkdir()
    shutil.copyfile(here / "main.rs", scratch / "src/main.rs")
    shutil.copyfile(source / "Cargo.lock", scratch / "Cargo.lock")
    client = json.dumps(str(source / "crates/flower-client"))
    (scratch / "Cargo.toml").write_text(f"""
[package]
name = "old-native-watch-probe"
version = "0.1.0"
edition = "2024"
publish = false

[dependencies]
flower-client = {{ path = {client} }}
serde = {{ version = "1", features = ["derive"] }}
serde_json = "1"
tokio = {{ version = "1", features = ["rt", "macros", "time"] }}
""")
    target = Path(os.environ.get("CARGO_TARGET_DIR", repo / "target")).resolve()
    env = dict(os.environ, CARGO_TARGET_DIR=str(target))
    subprocess.run(["cargo", "build", "--release", "--manifest-path", str(scratch / "Cargo.toml")],
                   cwd=repo, env=env, check=True)
    env.update(FLOWER_TEST_CLI=str(args.cli.resolve()),
               FLOWER_LEGACY_CLIENT=str(target / "release/old-native-watch-probe"),
               FLOWER_BENCH_FILE=str(here / "wire.test.mjs"),
               FLOWER_TEST_TOKEN_TTL_SECONDS="18")
    if args.archive:
        env["FLOWER_TEST_ARCHIVE"] = str(args.archive.resolve())
    subprocess.run(["bash", "sdk/typescript/integration/run.sh"], cwd=repo, env=env, check=True)
