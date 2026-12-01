#!/usr/bin/env bash
# Build the release asset from the compiled documentation example.
set -euo pipefail
out=${1:?usage: package-tasks-demo.sh OUTPUT.tar.gz}
mkdir -p "$(dirname "$out")"
out="$(cd "$(dirname "$out")" && pwd)/$(basename "$out")"
root=$(cd "$(dirname "$0")/.." && pwd)
cd "$root"
version=$(python3 -c 'import tomllib; print(tomllib.load(open("crates/cargo-flower/Cargo.toml", "rb"))["package"]["version"])')
target=${CARGO_TARGET_DIR:-"$root/web/docs/examples/target"}
cargo build --locked --manifest-path web/docs/examples/Cargo.toml --package tasks \
  --lib --release --target wasm32-unknown-unknown --target-dir "$target"

stage=$(mktemp -d "$(dirname "$out")/.flower-tasks.XXXXXXXX")
trap 'rm -rf "$stage"' EXIT
demo="$stage/flower-tasks-demo"
mkdir -p "$demo/module/src"
cp -R examples/tasks-compose/public "$demo/"
cp examples/tasks-compose/{Caddyfile,README.md} LICENSE "$demo/"
sed "s/@VERSION@/$version/g" examples/tasks-compose/compose.yaml > "$demo/compose.yaml"
cp "$target/wasm32-unknown-unknown/release/tasks.wasm" "$demo/"
cp web/docs/examples/quickstart/src/lib.rs "$demo/module/src/"
cat > "$demo/module/Cargo.toml" <<EOF
[package]
name = "tasks"
version = "0.1.0"
edition = "2024"
publish = false

[lib]
crate-type = ["cdylib"]

[dependencies]
flower-sdk = "=$version"
EOF
# Keep local timestamps, ownership and the output filename out of the release asset.
python3 - "$demo" "$stage/bundle.tar.gz" <<'PY'
import gzip
import sys
import tarfile
from pathlib import Path

def release_metadata(member):
    member.uid = member.gid = member.mtime = 0
    member.uname = member.gname = ""
    member.mode = 0o755 if member.isdir() else 0o644
    return member

source = Path(sys.argv[1])
with (
    open(sys.argv[2], "wb") as target,
    gzip.GzipFile(filename="", fileobj=target, mode="wb", mtime=0, compresslevel=9) as compressed,
    tarfile.open(fileobj=compressed, mode="w", format=tarfile.USTAR_FORMAT) as archive,
):
    archive.add(source, arcname=source.name, filter=release_metadata)
PY
mv "$stage/bundle.tar.gz" "$out"
printf 'Tasks demo bundle: %s\n' "$out"
