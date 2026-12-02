#!/usr/bin/env python3
"""Remove real archive components after source loss and check CLI reachability."""
import argparse
import json
import os
from pathlib import Path
import secrets
import shutil
import tempfile
import subprocess
import time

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
        # A warm collector may authenticate the old bytes once and then use
        # version checks, but cannot extend a broken base. Use the same
        # length for the first corruption so a length check cannot pass it.
        old = views[-1].read_bytes()
        damaged = bytearray(old)
        damaged[len(old) // 2] ^= 1
        views[-1].write_bytes(damaged)
        source.mutate("bank0", "add", {"name": "balance", "by": 1}, "after-corruption")
        detail = rejected(archive.argv("tick", "--endpoint", source.url(0)), archive.env,
                          "advanced coverage after an existing object changed")
        assert views[-1].name in detail, detail
        views[-1].unlink()
        detail = rejected(archive.argv("tick", "--endpoint", source.url(0)), archive.env,
                          "advanced coverage after an inherited view disappeared")
        assert views[-1].name in detail, detail
        slots = archive.objects / "flower-recovery" / "v1" / "global" / archive.generation
        assert len(list(slots.iterdir())) == 3
        views[-1].write_bytes(old)

    finally:
        source.stop()
    shutil.rmtree(source.root)

    first, middle, last = (record["token"] for record in sealed)
    peers = root / "members.json"
    peers.write_text(json.dumps(source.peers()))
    receipt = root / "restore.json"
    plan = lambda *selection: archive.argv("plan", *selection, "--peers", peers, "--out", receipt)
    current_plan = root / "current.plan"
    fallback_plan = root / "fallback.plan"
    archive.run("plan", "--token", last, "--peers", peers, "--out", current_plan)
    intact = views[2].read_bytes()
    views[2].write_bytes(intact[:-1])
    status = archive.run("status")
    assert status["admissible"] == [first, middle, last], status
    assert status["latest"]["token"] == last
    assert any(g["slot"] == 3 and views[2].name in g["reason"]
               for g in status["degraded_routes"]), status
    repeated = archive.run("create", "--endpoint", source.url(0), "--point", sealed[-1]["point"])
    assert repeated["token"] == last
    rejected(archive.argv("verify", "--plan", current_plan), archive.env, "missing sealed primary")
    fallback = archive.run("plan", "--latest", "--peers", peers, "--out", fallback_plan)
    assert fallback["resolved"]["token"] == last and fallback["route"] == "previous_base", fallback
    archive.run("verify", "--plan", fallback_plan)

    # Reversing which base is readable must never switch a previously issued plan.
    previous = views[1].read_bytes()
    views[2].write_bytes(intact)
    views[1].unlink()
    archive.run("verify", "--plan", current_plan)
    timeline = archive.run("timeline", "--token", last, "--group", "root")
    assert timeline["route"] == "current_base" and views[1].name in timeline["previous_route_error"]
    assert timeline["from"] == sealed[-1]["base_indices"]["root"]
    rejected(archive.argv("verify", "--plan", fallback_plan), archive.env, "missing sealed predecessor")
    # Break both routes to the last token. The middle token still has its own predecessor.
    views[2].write_bytes(intact[:-1])
    status = archive.run("status")
    assert status["admissible"] == [first, middle], status
    assert status["latest"]["token"] == middle
    assert any(g.get("slot") == 3 and views[2].name in g["reason"] for g in status["gaps"])
    detail = rejected(plan("--token", last), archive.env, "both latest routes corrupt")
    assert views[2].name in detail and views[1].name in detail and not receipt.exists(), detail
    selected = archive.run("plan", "--latest", "--peers", peers, "--out", receipt)
    assert selected["resolved"]["token"] == middle
    assert selected["oldest"] == first and selected["latest"] == middle, selected
    archive.run("verify", "--plan", receipt)

    # Restore the views and remove the middle publication itself.
    views[1].write_bytes(previous)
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
    return {"changed_old_view_blocks_tick": True, "missing_old_view_blocks_tick": True,
            "latest_via_previous_base": 3, "sealed_routes_did_not_switch": True,
            "named_retry_survived_primary_loss": True, "timeline_reported_shorter_route": True,
            "both_routes_damaged_fallback": 2,
            "missing_publication": 2, "independent_points_available": [1, 3]}


def warm_collector(server, guest, root):
    root.mkdir()
    source = Members(server, root / "source", 1)
    archive = Archive(server, root, source.env)
    source.options += ["--multi-group-recovery", "--backup-dir", archive.objects,
                       "--keystore", archive.key, "--kek-file", archive.kek]
    global_dir = archive.objects / "flower-recovery" / "v1" / "global" / archive.generation
    views = archive.objects / "flower-recovery" / "v1" / "view"
    watcher = None
    with tempfile.TemporaryFile() as output, tempfile.TemporaryFile() as errors:
        try:
            source.start()
            source.create(0, guest)
            point = archive.run("create", "--endpoint", source.url(0), "--point", secrets.token_hex(16))
            watcher = subprocess.Popen(archive.argv("watch", "--endpoint", source.url(0),
                                       "--interval-ms", "1200"), stdout=output, stderr=errors, env=archive.env)
            until("first healthy incremental target", lambda: len(list(global_dir.iterdir())) >= 2)
            view = next(views.iterdir())
            healthy = view.read_bytes()
            # Flip a byte while preserving the original object length.
            view.write_bytes(bytes([healthy[0] ^ 1]) + healthy[1:])
            source.mutate("bank0", "add", {"name": "balance", "by": 1}, "while-corrupt")
            def reported():
                # Read through a separate file descriptor to keep the child's
                # shared file offset at the end on append.
                return view.name.encode() in os.pread(errors.fileno(), 65536, 0)
            until("warm collector reports changed old view", reported)
            n = len(list(global_dir.iterdir()))
            time.sleep(2.5)
            assert len(list(global_dir.iterdir())) == n and watcher.poll() is None
            view.write_bytes(healthy)
            until("same collector catches up", lambda: len(list(global_dir.iterdir())) > n)
            assert archive.run("status")["latest"]["positions"]["root"] > point["positions"]["root"]
            return {"blocked": True, "resumed_same_process": True}
        finally:
            if watcher is not None:
                watcher.kill()
                watcher.wait()
            source.stop()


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
        result["warm_collector"] = warm_collector(server, guest, Path(tmp) / "warm")
        if args.legacy_server:
            result["mixed_rollout"] = mixed_rollout(server, args.legacy_server.resolve(strict=True),
                                                   guest, Path(tmp) / "rollout")
    print(json.dumps(result))


if __name__ == "__main__":
    main()
