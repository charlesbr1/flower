"""Portable delivery/v1 codec and independent PostgreSQL reader. No Flower dependency."""

import hashlib
import json
import os
import re
import tempfile
from pathlib import Path

import psycopg2
from psycopg2.extras import Json, execute_values


FORMAT = "flower.delivery"
SCHEMA = {"plans": [["id", "text:key"], ["route", "nullable:text"], ["stops", "int64:string"]],
          "receipts": [["command_id", "text:key"], ["id", "text"], ["version", "positive:int32"]]}
BOUNDARY = ("source", "generation", "snapshot", "position")
MAX_LINE = 128 * 1024
MAX_BYTES = 1024 ** 3
BATCH = 64
STAGE = """
CREATE SCHEMA IF NOT EXISTS delivery_stage;
CREATE TABLE IF NOT EXISTS delivery_stage.control(
    singleton boolean PRIMARY KEY DEFAULT true CHECK (singleton),
    ready boolean NOT NULL, boundary jsonb, serial bigint, digest text);
INSERT INTO delivery_stage.control(ready) VALUES(false) ON CONFLICT DO NOTHING;
CREATE TABLE IF NOT EXISTS delivery_stage.plans(
    id text COLLATE "C" PRIMARY KEY, route text, stops bigint NOT NULL,
    command_id text, version integer NOT NULL);
CREATE TABLE IF NOT EXISTS delivery_stage.receipts(
    command_id text COLLATE "C" PRIMARY KEY,id text COLLATE "C" NOT NULL,
    version integer NOT NULL, UNIQUE(id,version));
CREATE OR REPLACE FUNCTION delivery_stage.expect_one(affected bigint) RETURNS void
LANGUAGE plpgsql SET search_path=pg_catalog AS $$
BEGIN
    IF affected<>1 THEN RAISE EXCEPTION 'Change references a missing plan'; END IF;
END $$;
"""


def record(data):
    return (json.dumps(data, ensure_ascii=False, sort_keys=True, separators=(",", ":"),
                       allow_nan=False) + "\n").encode()


def exact(obj, names):
    if not isinstance(obj, dict) or set(obj) != set(names):
        raise ValueError(f"Expected exactly the members {sorted(names)}")


def string(value, maximum, minimum=1):
    if not isinstance(value, str) or "\0" in value or not minimum <= len(value.encode()) <= maximum:
        raise ValueError("Text outside delivery/v1 limits")
    return value


def integer(value, maximum, minimum=0):
    if type(value) is not int or not minimum <= value <= maximum:
        raise ValueError("Integer outside delivery/v1 limits")
    return value


def lsn(value):
    if not isinstance(value, str) or not re.fullmatch(r"(?:0|[1-9A-F][0-9A-F]{0,7})/(?:0|[1-9A-F][0-9A-F]{0,7})", value):
        raise ValueError("Invalid canonical PostgreSQL LSN")
    hi, lo = value.split("/")
    return int(hi, 16) << 32 | int(lo, 16)


def boundary(state):
    result = {k: state[k] for k in BOUNDARY}
    string(result["source"], 4096)
    string(result["generation"], 256)
    if lsn(result["position"]) < lsn(result["snapshot"]):
        raise ValueError("Checkpoint precedes the snapshot")
    return result


def value_stops(value):
    if not isinstance(value, str) or len(value) > 20:
        raise ValueError("Expected a signed int64 decimal string")
    parsed = int(value)
    if str(parsed) != value or not -(2 ** 63) <= parsed < 2 ** 63:
        raise ValueError("Expected canonical signed int64")
    return parsed


def nullable_route(value):
    return None if value is None else string(value, 16384, 0)


def receipt(row):
    exact(row, ("command_id", "id", "version"))
    return (string(row["command_id"], 256), string(row["id"], 100),
            integer(row["version"], 2 ** 31 - 1, 1))


def plan(row):
    exact(row, ("id", "route", "stops", "command_id", "version"))
    version = integer(row["version"], 2 ** 31 - 1)
    command = row["command_id"]
    if version:
        string(command, 256)
    elif command is not None:
        raise ValueError("An undecided plan has a null command identity")
    return (string(row["id"], 100), nullable_route(row["route"]), value_stops(row["stops"]),
            command, version)


def header(kind, state):
    return {"format": FORMAT, "version": 1, "kind": kind, "schema": SCHEMA,
            "boundary": boundary(state)}


def write_file(path, head, body):
    path = Path(path)
    digest = hashlib.sha256()
    size = 0
    with tempfile.NamedTemporaryFile(dir=path.parent, delete=False) as out:
        temp = out.name
        try:
            def append(obj):
                nonlocal size
                data = record(obj)
                size += len(data)
                if len(data) > MAX_LINE or size > MAX_BYTES:
                    raise ValueError("Delivery artifact exceeds the v1 file or record limit")
                out.write(data)
                digest.update(data)
            append(head)
            count = 0
            for entry in body:
                append(entry)
                count += 1
            tail = record({"commit": {"sha256": digest.hexdigest(), "records": count}})
            if size + len(tail) > MAX_BYTES:
                raise ValueError("Delivery artifact exceeds the v1 file limit")
            out.write(tail)
            out.flush()
            os.fsync(out.fileno())
            os.replace(temp, path)
            with_dir = os.open(path.parent, os.O_RDONLY)
            try:
                os.fsync(with_dir)
            finally:
                os.close(with_dir)
        finally:
            Path(temp).unlink(missing_ok=True)
    return digest.hexdigest()


def write_snapshot(path, state, rows, receipts):
    def entries():
        for row in rows:
            plan(row)
            yield {"row": row}
        for item in receipts:
            receipt(item)
            yield {"receipt": item}
    return write_file(path, dict(header("snapshot", state), serial=state["serial"]), entries())


def write_transaction(path, state, previous, position, changes):
    head = header("plan_tx", dict(state, position=position))
    if lsn(previous) >= lsn(position) or len(changes) > BATCH:
        raise ValueError("Invalid transaction range or size")
    return write_file(path, dict(head, previous=previous), ({"change": c} for c in changes))


def objects(stream):
    def unique(pairs):
        obj = {}
        for k, v in pairs:
            if k in obj:
                raise ValueError(f"Duplicate member {k}")
            obj[k] = v
        return obj
    read = 0
    while data := stream.readline(MAX_LINE + 1):
        read += len(data)
        if read > MAX_BYTES or len(data) > MAX_LINE or not data.endswith(b"\n"):
            raise ValueError("Oversized or unterminated delivery stream")
        yield data, json.loads(data.decode("utf-8"), object_pairs_hook=unique)


def check_projection(cur):
    # Receipts survive deletion and must form a gapless history for each key.
    cur.execute("""SELECT 1 FROM delivery_stage.receipts GROUP BY id
                   HAVING MIN(version)<>1 OR MAX(version)<>COUNT(*) LIMIT 1""")
    if cur.fetchone():
        raise ValueError("Incomplete receipt history")
    cur.execute("""SELECT p.id FROM delivery_stage.plans p
        LEFT JOIN LATERAL (SELECT command_id,version FROM delivery_stage.receipts r
            WHERE r.id=p.id ORDER BY version DESC LIMIT 1) r ON true
        WHERE (p.command_id,p.version) IS DISTINCT FROM (r.command_id,COALESCE(r.version,0)) LIMIT 1""")
    if cur.fetchone():
        raise ValueError("Plan decision differs from the last receipt")


def change_statement(cur, change):
    """Prepare an individually checked statement for an ordered one-trip PG batch."""
    if not isinstance(change, dict):
        raise ValueError("Expected a planning change")
    op = change.get("op")
    key = string(change.get("id"), 100)
    if op == "put":
        exact(change, ("op", "id", "route", "stops"))
        statement = """INSERT INTO delivery_stage.plans SELECT %s,%s,%s,r.command_id,COALESCE(r.version,0)
            FROM (VALUES (1)) one(x) LEFT JOIN LATERAL (SELECT command_id,version FROM delivery_stage.receipts
                WHERE id=%s ORDER BY version DESC LIMIT 1) r ON true"""
        args = (key, nullable_route(change["route"]), value_stops(change["stops"]), key)
    elif op == "delete":
        exact(change, ("op", "id"))
        statement, args = "DELETE FROM delivery_stage.plans WHERE id=%s", (key,)
    elif op in ("patch", "move"):
        required = {"op", "id"} | ({"old_id"} if op == "move" else set())
        if not required <= change.keys() <= required | {"route", "stops"}:
            raise ValueError("Invalid patch members")
        old = string(change["old_id"], 100) if op == "move" else key
        if op == "move" and key == old:
            raise ValueError("A move requires a different old key")
        assignments, args = ["id=%s"], [key]
        if "route" in change:
            assignments.append("route=%s")
            args.append(nullable_route(change["route"]))
        if "stops" in change:
            assignments.append("stops=%s")
            args.append(value_stops(change["stops"]))
        if op == "move":
            assignments.extend(["command_id=(SELECT command_id FROM delivery_stage.receipts WHERE id=%s ORDER BY version DESC LIMIT 1)",
                                "version=COALESCE((SELECT max(version) FROM delivery_stage.receipts WHERE id=%s),0)"])
            args.extend([key, key])
        statement = "UPDATE delivery_stage.plans SET " + ",".join(assignments) + " WHERE id=%s"
        args.append(old)
    else:
        raise ValueError("Unknown planning operation")
    query = "WITH changed AS (" + statement + " RETURNING 1) SELECT delivery_stage.expect_one(count(*)) FROM changed"
    return cur.mogrify(query, args)


def load(dsn, path):
    conn = psycopg2.connect(dsn)
    try:
        # Only readers/installers of this private staging schema serialize.
        with conn.cursor() as cur, open(path, "rb") as stream:
            cur.execute("SELECT pg_advisory_lock(800719, 2)")
            cur.execute("SELECT to_regprocedure('delivery_stage.expect_one(bigint)') IS NOT NULL")
            if not cur.fetchone()[0]:
                cur.execute(STAGE)
            conn.commit()
            lines = objects(stream)
            first = next(lines, None)
            if first is None:
                raise ValueError("Empty delivery stream")
            data, head = first
            kind = head.get("kind") if isinstance(head, dict) else None
            if kind not in ("snapshot", "plan_tx"):
                raise ValueError("Unknown delivery stream kind")
            snapshot = kind == "snapshot"
            exact(head, ("format", "version", "kind", "schema", "boundary", "serial" if snapshot else "previous"))
            if head["format"] != FORMAT or type(head["version"]) is not int or head["version"] != 1 or head["schema"] != SCHEMA:
                raise ValueError("Unsupported delivery format version or schema")
            exact(head["boundary"], BOUNDARY)
            bound = boundary(head["boundary"])
            replay = False
            if snapshot:
                serial = integer(head["serial"], 2 ** 32 - 1)
                cur.execute("UPDATE delivery_stage.control SET ready=false,boundary=NULL,serial=NULL,digest=NULL")
                # Readers may have observed readiness in an older MVCC snapshot
                # without reading the data tables yet. Preserve their tuple versions.
                cur.execute("DELETE FROM delivery_stage.plans")
                cur.execute("DELETE FROM delivery_stage.receipts")
                conn.commit()
            else:
                if lsn(head["previous"]) >= lsn(bound["position"]):
                    raise ValueError("Transaction does not advance its checkpoint")
                cur.execute("SELECT boundary,serial,digest FROM delivery_stage.control WHERE ready FOR UPDATE")
                item = cur.fetchone()
                if not item:
                    raise ValueError("Import a complete snapshot before a transaction")
                current, serial, old_digest = item
                replay = current == bound
                if not replay and current != dict(bound, position=head["previous"]):
                    raise ValueError("Transaction gap or different source history")
            digest = hashlib.sha256(data)
            plans, receipts, changes = [], [], []
            def flush():
                if plans:
                    execute_values(cur, "INSERT INTO delivery_stage.plans VALUES %s", plans)
                    plans.clear()
                if receipts:
                    execute_values(cur, "INSERT INTO delivery_stage.receipts VALUES %s", receipts)
                    receipts.clear()
            count = 0
            for raw, entry in lines:
                if isinstance(entry, dict) and "commit" in entry:
                    exact(entry, ("commit",))
                    tail = entry["commit"]
                    exact(tail, ("sha256", "records"))
                    if (tail["sha256"] != digest.hexdigest() or
                            integer(tail["records"], MAX_BYTES) != count or next(lines, None) is not None):
                        raise ValueError("Commit checksum, record count or trailing bytes differ")
                    break
                digest.update(raw)
                count += 1
                if snapshot:
                    if isinstance(entry, dict) and "row" in entry:
                        exact(entry, ("row",))
                        plans.append(plan(entry["row"]))
                    else:
                        exact(entry, ("receipt",))
                        receipts.append(receipt(entry["receipt"]))
                    if len(plans) + len(receipts) == BATCH:
                        flush()
                        conn.commit()
                else:
                    exact(entry, ("change",))
                    if count > BATCH:
                        raise ValueError("Transaction exceeds 64 operations")
                    if not replay:
                        changes.append(change_statement(cur, entry["change"]))
            else:
                raise ValueError("Missing commit at end of delivery stream")
            if replay and old_digest != digest.hexdigest():
                raise ValueError("Conflicting replay at the same checkpoint")
            if changes:
                # The driver quotes each bound value. PostgreSQL executes up to 64 SQL
                # statements in order and rolls back the whole transaction on any error.
                cur.execute(b";".join(changes))
            flush()
            if snapshot:
                check_projection(cur)
                cur.execute("SELECT count(*) FROM delivery_stage.receipts")
                if cur.fetchone()[0] != serial:
                    raise ValueError("Decision serial differs from exported receipts")
            cur.execute("UPDATE delivery_stage.control SET ready=true,boundary=%s,serial=%s,digest=%s",
                        (Json(bound), serial, digest.hexdigest()))
            conn.commit()
            return {"boundary": bound, "serial": serial, "records": count, "sha256": digest.hexdigest()}
    finally:
        conn.close()


if __name__ == "__main__":
    import argparse
    parser = argparse.ArgumentParser(description="Import a delivery/v1 artifact into private PostgreSQL tables.")
    parser.add_argument("path", type=Path)
    args = parser.parse_args()
    try:
        print(json.dumps(load(os.environ.get("PG_DSN", ""), args.path), sort_keys=True))
    except (OSError, ValueError, psycopg2.Error) as exc:
        raise SystemExit(str(exc))
