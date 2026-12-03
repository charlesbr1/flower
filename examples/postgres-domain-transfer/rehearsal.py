"""Destructive fault rehearsal, run only against the private processes started here."""

import argparse
from contextlib import ExitStack, closing, contextmanager
import json
import math
import os
from pathlib import Path
import platform
import resource
import subprocess
import sys
import tempfile
import threading
import time

import psycopg2
import inbound
import inbound_rehearsal
import outbound
from flower import Flower, FlowerError
from processes import flower_node, pg_bin, postgres, stop


HERE = Path(__file__).resolve().parent
QUEUE = "delivery_events"


def sql(dsn, statement, params=(), role=None):
    with closing(psycopg2.connect(dsn)) as conn, conn, conn.cursor() as cur:
        if role:
            assert role in ("delivery_planner", "delivery_worker", "delivery_client")
            cur.execute("SET LOCAL ROLE " + role)
        cur.execute(statement, params)
        return cur.fetchall() if cur.description else []


def rejected(action, error, expected):
    try:
        action()
    except error as exc:
        if expected.lower() in str(exc).lower():
            return str(exc).splitlines()[0]
        raise
    raise AssertionError(f"Expected refusal containing {expected!r}")


def mark(client, key, command):
    return client.mutate("mark", {"id": key, "command_id": command})


def one_worker(dsn, flower):
    return outbound.worker_once(psycopg2.extensions.make_dsn(dsn, options="-c role=delivery_worker"),
                                flower, "recipient", 30000)


def drain(dsn, flower):
    start = time.monotonic()
    processed = 0
    while True:
        batch = one_worker(dsn, flower)
        if not batch["claimed"]:
            return {"seconds": time.monotonic() - start, "claims": processed}
        processed += batch["claimed"]
        if time.monotonic() - start > 120:
            raise TimeoutError("Recipient did not drain")


class ClaimTrace(Flower):
    def poll(self, *args, **kwargs):
        self.items = super().poll(*args, **kwargs)
        return self.items


def redelivery(dsn, operator, app):
    receipt = mark(app, "parcel-crash", "arrived")
    env = dict(os.environ, FLOWER_TRANSFER_FAILPOINT="after_recipient_commit",
               PG_DSN=psycopg2.extensions.make_dsn(dsn, options="-c role=delivery_worker"),
               FLOWER_TOKEN=os.environ["FLOWER_WORKER_TOKEN"])
    crashed = subprocess.run([sys.executable, HERE / "outbound.py", "worker", "--once",
                              "--lease-ms", "250"], env=env, timeout=30)
    assert crashed.returncode == 86, crashed
    select_effect = "SELECT command_id,version FROM delivery_bridge.effects WHERE id='parcel-crash'"
    assert sql(dsn, select_effect) == [("arrived", 1)]
    trace = ClaimTrace(token=os.environ["FLOWER_WORKER_TOKEN"])
    deadline = time.monotonic() + 15
    while time.monotonic() < deadline:
        batch = one_worker(dsn, trace)
        if batch["claimed"]:
            break
        time.sleep(.025)
    else:
        raise AssertionError("The expired claim was never delivered again")
    assert batch["duplicates"] == 1 and batch["applied"] == 0, batch
    second, = trace.items
    assert second["payload"] == receipt and second["attempts"] >= 2, second
    assert sql(dsn, select_effect) == [("arrived", 1)]
    assert sql(dsn, "SELECT command_id,id,version FROM delivery_bridge.receipts WHERE command_id='arrived'") == [
        ("arrived", "parcel-crash", 1)]
    assert mark(app, "parcel-crash", "arrived") == receipt
    # Deliver the third event to the SQL recipient before its predecessor.
    mark(app, "parcel-crash", "second")
    third = mark(app, "parcel-crash", "third")
    outcome, = sql(dsn, "SELECT delivery_bridge.apply_event(%s,%s,%s)",
                   (third["command_id"], third["id"], third["version"]), role="delivery_worker")
    assert outcome == ("deferred",) and sql(dsn, select_effect) == [("arrived", 1)]
    drain(dsn, operator)
    assert sql(dsn, select_effect) == [("third", 3)]
    return {"receipt": receipt, "attempts": second["attempts"], "redelivery": batch,
            "third_before_second": outcome[0], "final_effect": ["third", 3]}


@contextmanager
def activity(body):
    """Propagate background errors to the rehearsal and always join the writer."""
    closing_event = threading.Event()
    started = threading.Event()
    failure = []
    def run():
        try:
            while not closing_event.is_set():
                body()
                started.set()
        except BaseException as exc:
            failure.append(exc)
            started.set()
    thread = threading.Thread(target=run, daemon=True)
    thread.start()
    try:
        assert started.wait(30), "Background activity did not start"
        yield
    finally:
        closing_event.set()
        thread.join(35)
        assert not thread.is_alive(), "Background activity did not stop"
        if failure:
            raise failure[0]


def benchmark(dsn, operator, app, count):
    samples = {"disabled": [], "enabled": []}
    drains = []
    latest = 0
    source_updates = []
    for run, mode in enumerate(("disabled", "enabled", "enabled", "disabled")):
        def pump():
            one_worker(dsn, operator)
            time.sleep(.005)
        updates = []
        def plan():
            sql(dsn, "UPDATE public.route_plan SET stops=stops+1 WHERE id='planning-live'",
                role="delivery_planner")
            updates.append(1)
            time.sleep(.025)
        def catch_up():
            inbound.resume(dsn, operator)
            time.sleep(.025)
        with ExitStack() as jobs:
            jobs.enter_context(activity(plan))
            if mode == "enabled":
                jobs.enter_context(activity(pump))
                jobs.enter_context(activity(catch_up))
            for n in range(count):
                start = time.perf_counter_ns()
                receipt = mark(app, "parcel-load", f"bench-{run}-{n}")
                samples[mode].append((time.perf_counter_ns() - start) / 1e6)
                latest += 1
                assert receipt["version"] == latest
        source_updates.append(len(updates))
        drains.append(dict(mode=mode, **drain(dsn, operator)))
        inbound.resume(dsn, operator)
    summary = {}
    for mode, ms in samples.items():
        ms.sort()
        summary[mode] = {"writes": len(ms), "p95_ms": ms[math.ceil(.95 * len(ms)) - 1],
                         "p99_ms": ms[math.ceil(.99 * len(ms)) - 1]}
    return {"writes": summary, "drain": drains, "route_updates_per_round": source_updates}


def handback(dsn, operator, app, path):
    held = mark(app, "parcel-pre", "stale-worker")
    claim, = operator.poll(QUEUE, "paused-worker", 1, 120000)
    assert claim["payload"] == held
    accepted = []
    refused = []
    plans = []
    observed = {}
    def traffic():
        command = f"traffic-{len(accepted) + len(refused)}"
        sent = time.monotonic_ns()
        try:
            accepted.append(mark(app, "parcel-live", command))
            observed["last_flower_start"] = sent
        except FlowerError as exc:
            if exc.code != "FENCED":
                raise
            refused.append(command)
            observed.setdefault("first_fenced_reply", time.monotonic_ns())
        time.sleep(.01)
    def planning():
        number = len(plans) + 1
        sql(dsn, "UPDATE public.route_plan SET stops=%s WHERE id='planning-live'", (number,),
            role="delivery_planner")
        plans.append(number)
        time.sleep(.008)
    def pg_probe():
        if "pg_success_reply" not in observed:
            sent = time.monotonic_ns()
            try:
                outbound.pg_deliver(dsn, "opening-probe", "parcel-pre")
            except psycopg2.Error as exc:
                if "fenced" not in str(exc):
                    raise
                observed["last_pg_refusal_start"] = sent
            else:
                observed["pg_success_reply"] = time.monotonic_ns()
        time.sleep(.005)
    refusals = {}
    class OperatorStopped(Exception):
        pass
    def at_fence():
        refusals["old_flower"] = rejected(lambda: mark(app, "parcel-live", "late"), FlowerError, "FENCED")
        refusals["new_postgres"] = rejected(lambda: outbound.pg_deliver(dsn, "late", "parcel-live"),
                                            psycopg2.Error, "fenced")
        assert mark(app, "parcel-crash", "arrived")["version"] == 1
        sql(dsn, "UPDATE public.route_plan SET route='after fence' WHERE id='planning-live'",
            role="delivery_planner")
        raise OperatorStopped
    with activity(planning), activity(traffic), activity(pg_probe):
        try:
            outbound.cutover(dsn, operator, path, after_fence=at_fence)
        except OperatorStopped:
            pass
        else:
            raise AssertionError("Fence failpoint was not reached")
        result = outbound.cutover(dsn, operator, path)
        deadline = time.monotonic() + 5
        while "pg_success_reply" not in observed and time.monotonic() < deadline:
            time.sleep(.005)
    assert accepted and refused and plans
    for item in accepted:
        assert outbound.pg_deliver(dsn, item["command_id"], item["id"]) == item
    assert sql(dsn, "SELECT count(*) FROM delivery_exit.receipts WHERE id='parcel-live'") == [(len(accepted),)]
    assert sql(dsn, "SELECT stops,route FROM delivery_exit.route_plan WHERE id='planning-live'") == [
        (plans[-1], "after fence")]
    refusals["late_worker"] = rejected(
        lambda: sql(dsn, "SELECT delivery_bridge.apply_event(%s,%s,%s)",
                    (held["command_id"], held["id"], held["version"]), role="delivery_worker"), psycopg2.Error, "fenced")
    assert outbound.pg_deliver(dsn, held["command_id"], held["id"]) == held
    assert outbound.pg_deliver(dsn, "arrived", "parcel-crash")["version"] == 1
    assert operator.query("status")["authority"] == "retired"
    window_ms = {
        "lower": max(0, observed["last_pg_refusal_start"] - observed["first_fenced_reply"]) / 1e6,
        "upper": (observed["pg_success_reply"] - observed["last_flower_start"]) / 1e6,
    }
    return {"cutover": result, "observed_command_gap_ms": window_ms, "accepted_traffic": len(accepted), "refused_old_writer": len(refused),
            "concurrent_planning_commits": len(plans), "refusals": refusals,
            "resumed_after_fence": True, "export_bytes": path.stat().st_size}


def exercise(dsn, node, logs, rows, writes):
    operator, app = Flower(), Flower("delivery")
    outbound.setup(dsn)
    report = {"inbound": inbound_rehearsal.run(dsn, operator, rows=rows)}
    print("Verified bootstrap, checkpoint replay, history and schema recovery.", flush=True)
    for key in ("parcel-crash", "parcel-load", "parcel-live", "planning-live", "parcel-pre"):
        sql(dsn, "INSERT INTO public.route_plan VALUES (%s, NULL, 9223372036854775807)",
            (key,), role="delivery_planner")
    sql(dsn, "UPDATE public.route_plan SET stops=0 WHERE id='planning-live'", role="delivery_planner")
    inbound.resume(dsn, operator)
    prior = outbound.pg_deliver(dsn, "before-adoption", "parcel-pre")
    outbound.adopt(dsn, operator)
    assert prior == mark(app, "parcel-pre", "before-adoption")
    rejected(lambda: operator.mutate("mark", {"id": "parcel-pre", "command_id": "wrong-role"}),
             FlowerError, "forbidden")
    report["redelivery"] = redelivery(dsn, operator, app)
    # Replicating fresh planning and a nullable change must preserve the prior delivery decision.
    sql(dsn, "UPDATE public.route_plan SET route='replanned' WHERE id='parcel-crash'",
        role="delivery_planner")
    inbound.resume(dsn, operator)
    state = operator.query("status")
    row = next(r for r in outbound.pages(operator, state, "rows") if r["id"] == "parcel-crash")
    assert (row["route"], row["command_id"], row["version"]) == ("replanned", "third", 3)
    assert drain(dsn, operator)["claims"] == 0
    # Replacing a planning generation after adoption must preserve Flower's ledger.
    replacement = inbound.rebuild(dsn, operator)
    after = operator.query("status")
    restored = next(r for r in outbound.pages(operator, after, "rows") if r["id"] == "parcel-crash")
    assert replacement["generation"] != state["generation"]
    assert restored == row and after["serial"] == state["serial"]
    assert mark(app, "parcel-crash", "arrived") == report["redelivery"]["receipt"]
    assert drain(dsn, operator)["claims"] == 0
    report["rebuild_while_flower_owned"] = {"generation": after["generation"], "row": restored}
    report["adopted_receipt"] = prior
    report["reconciliation"] = outbound.reconcile(dsn, operator, logs / "preflight.jsonl")
    print("Verified recipient commit, worker crash, redelivery and ordering.", flush=True)
    report["cost"] = benchmark(dsn, operator, app, writes)
    report["handback"] = handback(dsn, operator, app, logs / "delivery.jsonl")
    stage_size, = sql(dsn, """
        SELECT sum(pg_total_relation_size(oid))::bigint FROM pg_class
        WHERE relnamespace='delivery_stage'::regnamespace AND relkind='r'
    """)
    report["postgres_staging_bytes_at_exit"] = stage_size[0]
    stop(node)
    assert node.poll() is not None
    # A new upstream-only client process uses the SQL application role and no Flower code.
    query = ("SET ROLE delivery_client; "
             "SELECT row_to_json(r) FROM delivery_bridge.mark('after-stop','parcel-crash') AS r")
    following = json.loads(subprocess.check_output(
        [pg_bin() / "psql", "-XqAt", "-v", "ON_ERROR_STOP=1", "-d", dsn, "-c", query],
        text=True,
    ))
    with closing(psycopg2.connect(dsn)) as conn, conn, conn.cursor() as cur:
        cur.execute("SET LOCAL ROLE delivery_planner")
        cur.execute("DELETE FROM public.route_plan WHERE id='parcel-crash'")
    assert sql(dsn, "SELECT id FROM delivery_exit.route_plan WHERE id='parcel-crash'") == []
    assert outbound.pg_deliver(dsn, "after-stop", "parcel-crash") == following
    assert following["version"] == 4 and outbound.pg_deliver(dsn, "before-adoption", "parcel-pre") == prior
    report["standalone"] = following
    # Copy just the standalone reader and the file to an empty database. It
    # requires neither the connector modules nor any preinstalled bridge tables.
    import shutil
    with closing(psycopg2.connect(dsn)) as admin:
        admin.autocommit = True
        with admin.cursor() as cur:
            cur.execute("CREATE DATABASE independent_reader")
    reader_dsn = psycopg2.extensions.make_dsn(dsn, dbname="independent_reader")
    with tempfile.TemporaryDirectory() as reader_dir:
        reader = Path(reader_dir) / "logical.py"
        shutil.copyfile(HERE / "logical.py", reader)
        result = json.loads(subprocess.check_output(
            [sys.executable, "-I", reader, logs / "delivery.jsonl"], cwd=reader_dir,
            env=dict(os.environ, PG_DSN=reader_dsn), text=True,
        ))
    cut = report["handback"]["cutover"]
    assert result == cut["artifact"]
    with closing(psycopg2.connect(reader_dsn)) as conn:
        verified = outbound.hash_plans(conn, "delivery_stage.plans")
    assert verified == {k: cut["proof"][k] for k in ("rows", "sha256")}
    report["isolated_reader"] = verified
    return report


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--node", type=Path, required=True)
    parser.add_argument("--wasm", type=Path, required=True)
    parser.add_argument("--output-dir", type=Path, help="New directory for logs, evidence and export")
    parser.add_argument("--rows", type=int, default=512)
    parser.add_argument("--writes", type=int, default=100, help="Writes in each of four alternating rounds")
    args = parser.parse_args()
    if args.rows < 80 or args.writes < 1:
        parser.error("Use at least 80 routes and one write per round")
    logs = args.output_dir or Path(tempfile.mkdtemp(prefix="flower-evidence-"))
    if args.output_dir:
        logs.mkdir(parents=True, exist_ok=False)
    logs = logs.resolve()
    print(f"Rehearsal evidence directory: {logs}", flush=True)
    with postgres(logs) as dsn, flower_node(args.node, args.wasm, logs) as node:
        os.environ["PG_DSN"] = dsn
        node_rss = []
        def sample_node():
            mem = subprocess.run(["ps", "-o", "rss=", "-p", str(node.pid)],
                                 text=True, capture_output=True)
            if mem.returncode == 0 and mem.stdout.strip():
                node_rss.append(int(mem.stdout) * 1024)
            time.sleep(.1)
        with activity(sample_node):
            report = exercise(dsn, node, logs, args.rows, args.writes)
        report["sampled_flower_peak_rss_bytes"] = max(node_rss)
    rss = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    report["environment"] = {"platform": platform.platform(), "architecture": platform.machine(),
                             "logical_cpus": os.cpu_count(), "python": platform.python_version(),
                             "psycopg2": psycopg2.__version__, "libpq": psycopg2.extensions.libpq_version(),
                             "postgres": "17.12", "rows": args.rows,
                             "coordinator_peak_rss_bytes": rss if sys.platform == "darwin" else rss * 1024}
    encoded = json.dumps(report, sort_keys=True, indent=2, allow_nan=False)
    (logs / "evidence.json").write_text(encoded + "\n")
    print(encoded)


if __name__ == "__main__":
    main()
