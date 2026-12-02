#!/usr/bin/env python3
"""Remove real archive components after source loss and check CLI reachability."""
import argparse
import json
from pathlib import Path
import secrets
import shutil
import tempfile

from drill import Archive, rejected
from exercise import Members, until


def exercise(server, guest, root):
    source = Members(server, root / "source", 1)
    archive = Archive(server, root, source.env)
    source.options += ["--multi-group-recovery", "--backup-dir", archive.objects,
                       "--keystore", archive.key, "--kek-file", archive.kek]
    view_dir = archive.objects / "flower-recovery" / "v1" / "view"
    sealed = []
    views = []
    try:
        source.start()
        source.create(0, guest)
        for i in range(3):
            previous = set(view_dir.glob("*"))
            source.mutate("bank0", "add", {"name": "balance", "by": 1}, f"deposit-{i}")
            point = secrets.token_hex(16)
            sealed.append(archive.run("create", "--endpoint", source.url(0), "--point", point))
            created = set(view_dir.glob("*")) - previous
            assert created
            views.append(next(iter(created)))
    finally:
        source.stop()
    shutil.rmtree(source.root)

    first, middle, last = (record["token"] for record in sealed)
    peers = root / "members.json"
    peers.write_text(json.dumps(source.peers()))
    receipt = root / "restore.json"
    plan = lambda *selection: archive.argv("plan", *selection, "--peers", peers, "--out", receipt)
    intact = views[2].read_bytes()
    views[2].write_bytes(intact[:-1])
    status = archive.run("status")
    assert status["admissible"] == [first, middle], status
    assert status["latest"]["token"] == middle
    assert any(g.get("slot") == 3 and views[2].name in g["reason"] for g in status["gaps"])
    detail = rejected(plan("--token", last), archive.env, "corrupt latest target")
    assert views[2].name in detail and not receipt.exists()
    selected = archive.run("plan", "--latest", "--peers", peers, "--out", receipt)
    assert selected["resolved"]["token"] == middle
    archive.run("verify", "--plan", receipt)

    # Restore the view and remove the middle publication itself. The first
    # and last have independently recoverable coordinated bases.
    views[2].write_bytes(intact)
    directory = archive.objects / "flower-recovery" / "v1" / "global" / archive.generation
    second = directory / f"{2:020}"
    assert second.is_file()
    second.unlink()
    status = archive.run("status")
    assert status["admissible"] == [first, last] and status["latest"]["token"] == last
    assert {"missing_slots": [2, 2]} in status["gaps"], status
    receipt.unlink()
    rejected(plan("--token", middle), archive.env, "missing publication")
    assert not receipt.exists()
    return {"truncated_view": "detected", "latest_fallback": 2,
            "missing_publication": 2, "independent_points_available": [1, 3]}


def mixed_rollout(server, legacy, guest, root):
    root.mkdir()
    source = Members(server, root / "source", 3)
    archive = Archive(server, root, source.env)
    shared = ["--backup-dir", archive.objects, "--keystore", archive.key, "--kek-file", archive.kek]
    enabled = [*shared, "--multi-group-recovery"]
    point = secrets.token_hex(16)
    try:
        # Keep a historical voter live on exactly the same peer channel and
        # shared store as the new majority. No compatibility mock is involved.
        source.binary, source.options = str(server), enabled
        source.launch(0)
        source.launch(1)
        source.binary, source.options = str(legacy), shared
        source.launch(2)
        source.binary, source.options = str(server), enabled
        for member in range(3):
            until("mixed member ready", lambda: source.api("/health/ready", member=member))
        source.create(0, guest)
        if source.api("/v1/status")["leader"] == 3:
            source.api("/v1/admin/leadership", {"to": 1})
        until("updated leader", lambda: source.api("/v1/status")["leader"] in [1, 2])
        source.api("/v1/admin/recovery/probe", {})
        detail = rejected(archive.argv("create", "--endpoint", source.url(0), "--point", point),
                          archive.env, "generation on mixed fleet")
        assert "member 3" in detail and "--multi-group-recovery" in detail, detail
        assert source.api("/v1/admin/backup", {}, member=2)["backup_id"]
        put = source.mutate("bank0", "add", {"name": "balance", "by": 3}, "mixed-write", member=2)
        assert put["value"] == 3
        assert not list((archive.objects / "flower-recovery" / "v1" / "global").rglob("*"))
        old = source.children[2]
        old.kill()
        old.wait()
        source.launch(2)
        until("upgraded voter ready", lambda: source.api("/health/ready", member=2))
        ready = until("new point after rollout", lambda: archive.run(
            "create", "--endpoint", source.url(0), "--point", point))
    finally:
        source.stop()
    assert archive.run("status")["latest"]["token"] == ready["token"]
    return {"old_voter": 3, "refused_generation": True, "legacy_backup": True,
            "upgraded_generation": True}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--server", required=True, type=Path)
    parser.add_argument("--guest", required=True, type=Path)
    parser.add_argument("--legacy-server", type=Path, help="also exercise a live mixed-version fleet")
    args = parser.parse_args()
    with tempfile.TemporaryDirectory(prefix="flower-coverage-") as tmp:
        server, guest = args.server.resolve(strict=True), args.guest.resolve(strict=True)
        result = exercise(server, guest, Path(tmp))
        if args.legacy_server:
            result["mixed_rollout"] = mixed_rollout(server, args.legacy_server.resolve(strict=True),
                                                   guest, Path(tmp) / "rollout")
    print(json.dumps(result))


if __name__ == "__main__":
    main()
