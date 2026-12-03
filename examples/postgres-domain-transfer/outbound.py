"""Delivery authority, recipient and handback commands for PostgreSQL 17."""

import argparse
import hashlib
import json
import os
import time
import uuid
from contextlib import closing, contextmanager
from pathlib import Path

import psycopg2
from psycopg2 import sql
from psycopg2.extras import Json, execute_values

import inbound
import logical
from flower import Flower

QUEUE = "delivery_events"
PAGE = 64
ROOT = Path(__file__).resolve().parent


@contextmanager
def transaction(dsn):
    with closing(psycopg2.connect(dsn)) as conn, conn, conn.cursor() as cur:
        yield cur


def setup(dsn):
    with transaction(dsn) as cur:
        for name in ("setup.sql", "inbound_schema.sql"):
            cur.execute((ROOT / name).read_text())
    return {"setup": "ready"}


def control(dsn):
    with transaction(dsn) as cur:
        cur.execute("""SELECT phase, proof, slot_released, EXTRACT(epoch FROM opened_at-fenced_at)::float8
                       FROM delivery_bridge.control WHERE singleton""")
        phase, proof, released, window = cur.fetchone()
        return {"phase": phase, "proof": proof, "slot_released": released, "interruption_seconds": window}


def pg_deliver(dsn, command_id, id):
    logical.string(command_id, 256)
    logical.string(id, 100)
    with transaction(dsn) as cur:
        cur.execute("SELECT * FROM delivery_bridge.mark(%s,%s)", (command_id, id))
        return dict(zip(("command_id", "id", "version"), cur.fetchone()))


def adopt(dsn, flower):
    with inbound.exclusive(dsn) as owner:
        state = flower.query("status")
        if state["phase"] != "current":
            raise ValueError("Bootstrap or rebuild a complete planning generation before adoption")
        phase = control(dsn)["phase"]
        if phase == "flower" and state["authority"] == "flower":
            return {"phase": phase}
        if phase not in ("postgres", "adopting"):
            raise ValueError(f"Cannot adopt from PostgreSQL phase {phase}")
        with transaction(dsn) as cur:
            cur.execute("UPDATE delivery_bridge.control SET phase='adopting' WHERE phase='postgres'")
        if state["authority"] == "postgres":
            after = None
            with owner.cursor() as cur:
                while True:
                    query = "SELECT id,version,command_id FROM delivery_bridge.receipts"
                    if after is not None:
                        query += " WHERE (id,version)>(%s,%s)"
                    cur.execute(query + " ORDER BY id,version LIMIT 64", after)
                    rows = cur.fetchall()
                    if not rows:
                        break
                    after = rows[-1][:2]
                    flower.mutate("import_receipts", {"receipts": [
                        {"id": k, "version": v, "command_id": cmd} for k, v, cmd in rows]})
            inbound.resume(dsn, flower, owner=owner)
            flower.mutate("enable", {k: state[k] for k in ("generation", "epoch")})
        elif state["authority"] != "flower":
            raise ValueError("Flower delivery authority is already closed")
        with transaction(dsn) as cur:
            cur.execute("UPDATE delivery_bridge.control SET phase='flower' WHERE phase='adopting'")
        return {"phase": "flower"}


def apply_batch(cur, rows):
    return execute_values(cur, """SELECT n,delivery_bridge.apply_event(cmd,k,v)
        FROM (VALUES %s) AS batch(n,cmd,k,v) ORDER BY n""",
                          [(n, *row) for n, row in enumerate(rows)], fetch=True)


def worker_once(dsn, flower, owner=None, lease_ms=30000):
    owner = owner or f"delivery-{uuid.uuid4()}"
    items = flower.poll(QUEUE, owner, PAGE, lease_ms)
    summary = {"claimed": len(items), "applied": 0, "duplicates": 0, "deferred": 0}
    if not items:
        return summary
    ordered = sorted(items, key=lambda it: (it["payload"]["id"], it["payload"]["version"]))
    rows = [logical.receipt(it["payload"]) for it in ordered]
    with transaction(dsn) as cur:
        # Use a parameterized batch. A blocked predecessor is released for a later poll.
        statuses = apply_batch(cur, rows)
    if os.getenv("FLOWER_TRANSFER_FAILPOINT") == "after_recipient_commit":
        os._exit(86)
    for index, result in statuses:
        claim = ordered[index]
        if result == "deferred":
            flower.release(QUEUE, claim["id"], claim["token"], delay_ms=250)
        else:
            flower.complete(QUEUE, claim["id"], claim["token"])
        summary[{"duplicate": "duplicates", "applied": "applied", "deferred": "deferred"}[result]] += 1
    return summary


def pages(flower, state, name):
    args = {k: state[k] for k in ("generation", "position", "serial")}
    args.update(after=None, limit=PAGE)
    while True:
        page = flower.query(name, args)
        yield from page["items"]
        cursor = page["next"]
        if cursor is None:
            break
        if cursor == args["after"]:
            raise ValueError("Flower export cursor did not advance")
        args["after"] = cursor


def export(flower, path, state=None):
    state = state or flower.query("status")
    return logical.write_snapshot(path, state, pages(flower, state, "rows"), pages(flower, state, "receipts"))


def hash_plans(conn, table):
    """Stream ordered typed rows through a logically independent PG read path."""
    digest = hashlib.sha256()
    count = 0
    with conn.cursor(name="domain_hash") as cur:
        cur.itersize = PAGE
        cur.execute(sql.SQL("SELECT id,route,stops FROM {} ORDER BY id COLLATE \"C\"").format(
            sql.Identifier(*table.split("."))))
        for key, route, stops in cur:
            digest.update(logical.record([key, route, str(stops)]))
            count += 1
    return {"rows": count, "sha256": digest.hexdigest()}


def reference(dsn, flower, owner):
    # The lock orders the marker with respect to published route changes only.
    # After SET TRANSACTION SNAPSHOT the reader has its own MVCC view; route
    # writers run freely during the hash scan, catch-up, export and rebuild.
    with closing(psycopg2.connect(dsn)) as reader:
        reader.set_session(isolation_level="REPEATABLE READ", readonly=True)
        with transaction(dsn) as cur, reader.cursor() as snap:
            cur.execute("LOCK TABLE public.route_plan IN SHARE MODE")
            cur.execute("SELECT pg_export_snapshot()")
            snap.execute("SET TRANSACTION SNAPSHOT %s", (cur.fetchone()[0],))
            # TRUNCATE and table rewrites are not MVCC-safe for an older snapshot.
            snap.execute("LOCK TABLE ONLY public.route_plan IN ACCESS SHARE MODE")
            token = inbound.emit_marker(cur)
        expected = hash_plans(reader, "public.route_plan")
    caught = inbound.resume(dsn, flower, marker=token, owner=owner)
    return {**expected, "marker": token, "position": caught["position"],
            "generation": caught["generation"]}


def verify_stage(cur, bound, digest):
    cur.execute("SELECT pg_advisory_xact_lock(800719, 2)")
    cur.execute("SELECT boundary,serial,digest FROM delivery_stage.control WHERE ready")
    row = cur.fetchone()
    if not row or row != (logical.boundary(bound), bound["serial"], digest):
        raise ValueError("The complete imported generation differs from the frozen boundary")


def compare_plans(dsn, state, proof, digest):
    with transaction(dsn) as cur:
        verify_stage(cur, state, digest)
        actual = hash_plans(cur.connection, "delivery_stage.plans")
        if actual != {k: proof[k] for k in ("rows", "sha256")}:
            raise ValueError(f"Planning keys or values differ at {state['position']}: {actual}")
        return actual


def reconcile_frozen(dsn, state, proof, digest):
    """Apply any outstanding immutable receipts in per-delivery order, then seal the recipient."""
    compare_plans(dsn, state, proof, digest)
    after = ("", 0)
    outstanding = 0
    while True:
        with transaction(dsn) as cur:
            verify_stage(cur, state, digest)
            cur.execute("""SELECT s.command_id,s.id,s.version FROM delivery_stage.receipts s
                WHERE (s.id,s.version)>(%s,%s) AND NOT EXISTS (SELECT FROM delivery_bridge.receipts b
                    WHERE b.command_id=s.command_id)
                ORDER BY s.id,s.version LIMIT 64""", after)
            missing = cur.fetchall()
            if not missing:
                break
            results = apply_batch(cur, missing)
            if any(result == "deferred" for _, result in results):
                raise ValueError("Cannot reconcile a missing predecessor")
            outstanding += sum(result == "applied" for _, result in results)
            after = missing[-1][1:]
    with transaction(dsn) as cur:
        verify_stage(cur, state, digest)
        # Seal under a short local write fence. A transaction already inside the
        # recipient commits before these comparisons; later claims see 'verified'.
        cur.execute("SELECT phase FROM delivery_bridge.control WHERE singleton FOR UPDATE")
        phase = cur.fetchone()[0]
        if phase not in ("exiting", "verified"):
            raise ValueError(f"Cannot verify receipts in phase {phase}")
        cur.execute("""SELECT 1 FROM delivery_stage.receipts s FULL JOIN delivery_bridge.receipts b USING (command_id)
            WHERE (s.command_id,s.id,s.version) IS DISTINCT FROM (b.command_id,b.id,b.version) LIMIT 1""")
        if cur.fetchone():
            raise ValueError("Recipient command identities or values differ from Flower")
        cur.execute("""SELECT 1 FROM (SELECT DISTINCT ON (id) id,command_id,version FROM
            delivery_stage.receipts ORDER BY id,version DESC) s FULL JOIN delivery_bridge.effects b USING(id)
            WHERE (s.id,s.command_id,s.version) IS DISTINCT FROM (b.id,b.command_id,b.version) LIMIT 1""")
        if cur.fetchone():
            raise ValueError("Recipient effects differ from the final decisions")
        cur.execute("UPDATE delivery_bridge.control SET phase='verified' WHERE phase='exiting'")
    return outstanding


def install(dsn, state, digest):
    with transaction(dsn) as cur:
        source = inbound.validate_exit_source(dsn, cur, state)
        verify_stage(cur, state, digest)
        # No client has read/write authority in exit until this transaction commits.
        cur.execute("TRUNCATE delivery_exit.route_plan,delivery_exit.receipts,delivery_exit.effects")
        cur.execute("INSERT INTO delivery_exit.route_plan SELECT id,route,stops FROM delivery_stage.plans")
        cur.execute("INSERT INTO delivery_exit.receipts SELECT * FROM delivery_stage.receipts")
        cur.execute("""INSERT INTO delivery_exit.effects SELECT DISTINCT ON (id) id,command_id,version
                       FROM delivery_stage.receipts ORDER BY id,version DESC""")
        inbound.lock_exit_plans(cur, source)
        cur.execute("SELECT phase FROM delivery_bridge.control WHERE singleton FOR UPDATE")
        if cur.fetchone()[0] != "verified":
            raise ValueError("Exit requires a verified recipient")
        cur.execute("""DELETE FROM delivery_exit.route_plan e WHERE NOT EXISTS
                       (SELECT FROM public.route_plan p WHERE p.id=e.id)""")
        removed = cur.rowcount
        cur.execute("""INSERT INTO delivery_exit.route_plan AS e SELECT * FROM public.route_plan
                ON CONFLICT(id) DO UPDATE SET route=EXCLUDED.route,stops=EXCLUDED.stops
                WHERE (e.route,e.stops) IS DISTINCT FROM (EXCLUDED.route,EXCLUDED.stops)""")
        changed = cur.rowcount
        cur.execute("""SELECT 1 FROM public.route_plan p FULL JOIN delivery_exit.route_plan e USING(id)
            WHERE (p.id,p.route,p.stops) IS DISTINCT FROM (e.id,e.route,e.stops) LIMIT 1""")
        if cur.fetchone():
            raise ValueError("Final PostgreSQL plans diverge from live planning")
        cur.execute("""UPDATE delivery_bridge.control SET phase='postgres_exit',opened_at=clock_timestamp()
                       WHERE singleton""")
    return {"live_plans_removed": removed, "live_plans_updated_or_added": changed}


def release_slot(dsn, flower, owner):
    inbound.cleanup(dsn, flower, owner=owner)
    with transaction(dsn) as cur:
        cur.execute("UPDATE delivery_bridge.control SET slot_released=true WHERE phase='postgres_exit'")


def cutover(dsn, flower, path, after_fence=None):
    with inbound.exclusive(dsn) as owner:
        gate = control(dsn)
        if gate["phase"] == "postgres_exit":
            if not gate["slot_released"]:
                release_slot(dsn, flower, owner)
            return control(dsn)
        if gate["phase"] not in ("flower", "exiting", "verified"):
            raise ValueError(f"Cannot cut over in PostgreSQL phase {gate['phase']}")
        state = flower.query("status")
        proof = gate["proof"]
        if state["authority"] == "flower":
            proof = reference(dsn, flower, owner)
            with transaction(dsn) as cur:
                cur.execute("""UPDATE delivery_bridge.control SET phase='exiting',proof=%s,
                    fenced_at=clock_timestamp() WHERE phase IN ('flower','exiting')""", (Json(proof),))
                if not cur.rowcount:
                    raise ValueError("PostgreSQL authority changed during cutover")
            flower.mutate("fence", {"generation": proof["generation"], "position": proof["position"],
                                     "epoch": state["epoch"]})
            state = flower.query("status")
        if (state["authority"] not in ("fenced", "retired") or not proof or
                (proof["generation"], proof["position"]) != (state["generation"], state["position"])):
            raise ValueError("Frozen generation and independent planning proof must match")
        callback = time.monotonic()
        if after_fence:
            after_fence()
        hook_seconds = time.monotonic() - callback
        started = time.monotonic()
        digest = export(flower, path, state)
        loaded = logical.load(dsn, path)
        if loaded["sha256"] != digest:
            raise ValueError("Artifact changed after export")
        outstanding = reconcile_frozen(dsn, state, proof, digest)
        reconciliation = time.monotonic() - started
        if state["authority"] == "fenced":
            flower.mutate("retire", {k: state[k] for k in ("epoch", "generation")})
        installed = install(dsn, state, digest)
        release_slot(dsn, flower, owner)
        return {**control(dsn), **installed, "reconciled_receipts": outstanding,
                "hook_seconds": hook_seconds, "reconciliation_seconds": reconciliation,
                "artifact": loaded}


def reconcile(dsn, flower, path):
    with inbound.exclusive(dsn) as owner:
        state = flower.query("status")
        if state["authority"] in ("fenced", "retired"):
            proof = control(dsn)["proof"]
        else:
            proof = reference(dsn, flower, owner)
            state = flower.query("status")
        digest = export(flower, path, state)
        loaded = logical.load(dsn, path)
        actual = compare_plans(dsn, state, proof, digest)
        with transaction(dsn) as cur:
            verify_stage(cur, state, digest)
            cur.execute("""SELECT count(*) FROM delivery_stage.receipts s LEFT JOIN delivery_bridge.receipts b
                         USING(command_id) WHERE (s.id,s.version) IS DISTINCT FROM (b.id,b.version)""")
            pending = cur.fetchone()[0]
        return {**loaded, "verified_plans": actual, "recipient_missing_or_different": pending}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="action", required=True)
    for name in ("setup", "adopt", "status"):
        sub.add_parser(name)
    for name in ("cutover", "reconcile", "export", "import"):
        sub.add_parser(name).add_argument("path", type=Path)
    pg = sub.add_parser("pg-deliver")
    pg.add_argument("command_id")
    pg.add_argument("id")
    worker = sub.add_parser("worker")
    worker.add_argument("--once", action="store_true")
    worker.add_argument("--lease-ms", type=int, default=30000)
    args = parser.parse_args()
    action = args.action
    dsn = os.environ.get("PG_DSN", "")
    if action == "setup":
        result = setup(dsn)
    elif action == "pg-deliver":
        result = pg_deliver(dsn, args.command_id, args.id)
    elif action == "status":
        result = control(dsn)
    elif action == "import":
        result = logical.load(dsn, args.path)
    else:
        flower = Flower()
        if action == "worker":
            identity = f"delivery-{uuid.uuid4()}"
            while True:
                result = worker_once(dsn, flower, identity, args.lease_ms)
                if args.once:
                    break
                if result["claimed"]:
                    print(json.dumps(result), flush=True)
                else:
                    time.sleep(.25)
        elif action == "adopt":
            result = adopt(dsn, flower)
        elif action == "reconcile":
            result = reconcile(dsn, flower, args.path)
        elif action == "export":
            result = {"sha256": export(flower, args.path)}
        elif action == "cutover":
            result = cutover(dsn, flower, args.path)
    print(json.dumps(result, sort_keys=True))


if __name__ == "__main__":
    try:
        main()
    except (OSError, ValueError, RuntimeError, psycopg2.Error) as exc:
        raise SystemExit(str(exc))
