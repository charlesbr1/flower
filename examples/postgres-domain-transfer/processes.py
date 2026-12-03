"""Private PostgreSQL and Flower processes for the integration rehearsal."""

from contextlib import contextmanager
import json
import os
from pathlib import Path
import secrets
import shutil
import socket
import subprocess
import tempfile
import time
from urllib.request import urlopen


def pg_bin():
    bindir = os.getenv("PG_BINDIR")
    if not bindir:
        config = shutil.which("pg_config")
        if config:
            bindir = subprocess.check_output([config, "--bindir"], text=True).strip()
        elif Path("/opt/homebrew/opt/postgresql@17/bin/postgres").is_file():
            bindir = "/opt/homebrew/opt/postgresql@17/bin"
        else:
            raise RuntimeError("Set PG_BINDIR to the PostgreSQL 17.12 bin directory")
    version = subprocess.check_output([f"{bindir}/postgres", "--version"], text=True)
    if version.split()[2] != "17.12":
        raise RuntimeError(f"Expected PostgreSQL 17.12; found {version.strip()}")
    return Path(bindir)


@contextmanager
def postgres(logs):
    bin_dir = pg_bin()
    with tempfile.TemporaryDirectory(prefix="flower-pg-", dir="/tmp") as tmp:
        data = Path(tmp) / "data"
        with (logs / "initdb.log").open("w") as log:
            subprocess.run([bin_dir / "initdb", "-D", data, "-U", "rehearsal", "-E", "UTF8",
                            "--no-locale", "-A", "trust"], stdout=log, stderr=log, check=True)
        with (data / "postgresql.conf").open("a") as conf:
            conf.write(f"\nlisten_addresses = ''\nunix_socket_directories = '{tmp}'\n"
                       "wal_level = logical\nmax_slot_wal_keep_size = '64MB'\n")
        ctl = [bin_dir / "pg_ctl", "-D", data, "-w"]
        subprocess.run(ctl + ["-l", logs / "postgres.log", "start"], check=True,
                       stdout=subprocess.DEVNULL)
        try:
            yield f"host={tmp} user=rehearsal dbname=postgres"
        finally:
            subprocess.run(ctl + ["-m", "fast", "stop"], check=True, stdout=subprocess.DEVNULL)


def unused_port():
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def stop(process):
    if process.poll() is None:
        process.terminate()
        try:
            process.wait(15)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait()


@contextmanager
def flower_node(binary, wasm, logs):
    with tempfile.TemporaryDirectory(prefix="flower-node-") as data:
        port = unused_port()
        raft = unused_port()
        while raft == port:
            raft = unused_port()
        endpoint = f"http://127.0.0.1:{port}"
        os.environ.update(FLOWER_URL=endpoint, FLOWER_TOKEN=secrets.token_urlsafe(),
                          FLOWER_DB="deliveries", FLOWER_MODULE="delivery",
                          FLOWER_WORKER_TOKEN=secrets.token_urlsafe())
        env = dict(os.environ, FLOWER_ADMIN_TOKEN=os.environ["FLOWER_TOKEN"],
                   FLOWER_ENDPOINT=endpoint)
        with (logs / "flower.log").open("wb") as log:
            node = subprocess.Popen([binary, "serve", "--dir", data, "--bootstrap", "1",
                                     "--id", "1", "--http", f"127.0.0.1:{port}",
                                     "--raft", f"127.0.0.1:{raft}"], env=env, stdout=log, stderr=log)
            try:
                deadline = time.monotonic() + 40
                while time.monotonic() < deadline and node.poll() is None:
                    try:
                        with urlopen(endpoint + "/health/ready", timeout=1) as response:
                            if json.load(response)["ok"]:
                                break
                    except OSError:
                        pass
                    time.sleep(.05)
                else:
                    raise RuntimeError(f"Flower failed to become ready; see {logs}/flower.log")
                subprocess.run([binary, "deploy", "--db", "deliveries", "--module", "delivery",
                                "--wasm", wasm], env=env, check=True, stdout=log, stderr=log)
                yield node
            finally:
                stop(node)
