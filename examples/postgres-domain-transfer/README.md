# Adopt and return the “mark delivered” operation

PostgreSQL continues to accept route planning changes. Flower imports the plans and takes over one command. A dispatcher supplies a stable command ID when confirming a delivery. The response identifies the delivery, the command and its resulting version. The command ledger also covers deliveries whose plans have since been deleted.

## Rehearse on a workstation

Use Linux or macOS with Rustup, a C/C++ toolchain, Python 3, uv and the **PostgreSQL 17.12 server binaries**. Run as an ordinary user able to start a local postmaster. The script starts a private UTF-8 PostgreSQL cluster on a Unix socket and a single-member Flower node on loopback. It creates fresh temporary data directories and stops both processes on exit. Set `PG_BINDIR` if `pg_config` points elsewhere. For systems whose package manager has moved on, the [PostgreSQL 17.12 source distribution](https://ftp.postgresql.org/pub/source/v17.12/) includes the pinned source tarball. The SHA-256 of `postgresql-17.12.tar.bz2` is `9cf136a703d8ee2f83465c43be4e9e8e7930c82b0bfba13be7e2537be769ac55`.

```sh
rustup toolchain install 1.99.1 --profile minimal --target wasm32-unknown-unknown
./examples/postgres-domain-transfer/rehearse.sh --output-dir /tmp/flower-rehearsal-1
```

Choose a new output directory on each run. It holds the server logs, preflight and frozen logical files, and `evidence.json`. The rehearsal uses a released PostgreSQL patch, locked Rust dependencies, CPython 3.13 and psycopg2-binary 2.9.11. The script checks the PostgreSQL executable version. See [measurements and fault evidence](EVIDENCE.md), [portable format and support matrix](FORMAT.md), [source replication](INBOUND.md) and [authority and implementation decisions](ARCHITECTURE.md).

## Connect an application

| Operation or field | Before adoption | During Flower ownership | After exit |
| --- | --- | --- | --- |
| Create, move or remove route keys, change route or stops | PostgreSQL planner | PostgreSQL planner | PostgreSQL planner |
| Accept a new delivery command | PostgreSQL `mark` | Flower `mark` | PostgreSQL `mark` using the rebuilt tables |
| Set the delivery version and latest command | PostgreSQL | Flower mutation and transactional outgoing event | PostgreSQL |
| Deliver a prior result | PostgreSQL command receipt | Flower command receipt, imported on adoption or written by Flower | PostgreSQL command receipt, imported and verified during exit |

Use a permanent delivery ID. Changing a planning key moves the plan. A previous decision and its command history still refer to the original delivery. A newly inserted plan with that same ID refers to that same delivery. Choose a new ID for a different delivery. The planner publishes only `public.route_plan`. A recipient writes only the decision/receipt tables. Importing a plan changes neither a receipt nor a queue.

Keep the command ID when notifying either writer of an unknown outcome, including a network timeout. Before adoption the application calls the PostgreSQL function. During adoption PostgreSQL closes new commands before Flower opens them. During exit Flower closes new commands before PostgreSQL opens them. Existing receipts can still answer retries. A client seeing a fence retries with the same ID at the active endpoint. A newly received command during the closed interval has no success receipt and can be retried after opening. Routing changes affect availability, while the two write paths enforce authority even for a client with stale routing.

## Set up a deployment

The example uses a dedicated database and one deployment for this domain. Build from the repository root. Start the server on a test host, or use the existing Flower deployment's admin endpoint. The shell variables below refer to secrets provisioned on the operator host. Clients receive application credentials through their gateway.

```sh
export RUSTUP_TOOLCHAIN=1.99.1
cargo build --release --locked -p cargo-flower
cargo build --release --locked --target wasm32-unknown-unknown -p delivery-transfer
export FLOWER_URL=http://127.0.0.1:8080
export FLOWER_TOKEN="$FLOWER_ADMIN_TOKEN"
export FLOWER_DB=deliveries FLOWER_MODULE=delivery

# Terminal 1, for a new single-member deployment
target/release/cargo-flower serve --dir delivery-node --id 1 --bootstrap 1

# Terminal 2, using the same environment
target/release/cargo-flower deploy --endpoint "$FLOWER_URL" --db "$FLOWER_DB" \
  --module "$FLOWER_MODULE" --wasm target/wasm32-unknown-unknown/release/delivery_transfer.wasm
cd examples/postgres-domain-transfer
uv venv --python 3.13 /tmp/flower-transfer-venv
. /tmp/flower-transfer-venv/bin/activate
uv pip install -r requirements.txt
```

Use a UTF-8 PostgreSQL 17 database with `wal_level=logical`, an available replication slot and WAL sender, and a finite `max_slot_wal_keep_size` (64 MB in the rehearsal). Configure `PG_DSN` with a libpq connection string. Use TLS and the appropriate certificate configuration for remote connections. Run `setup` once as a PostgreSQL superuser to install the publication, group roles and two DDL event triggers. The inbound guide details the publication, source history, schema change guard and replication privileges.

```sh
python outbound.py setup
psql "$PG_DSN" -v ON_ERROR_STOP=1 -c \
  "INSERT INTO public.route_plan(id,route,stops) VALUES ('parcel-7','west',9007199254740993)"
python outbound.py pg-deliver first-arrival parcel-7
python inbound.py bootstrap
python inbound.py status
python outbound.py adopt
python flower.py first-arrival parcel-7
python flower.py inspection-confirmation parcel-7
```

The two submissions of `first-arrival` return the same version. The second distinct command advances that delivery's version. The application never hands the Flower admin credential to end users. The trusted gateway supplies subject `delivery` for `mark`; the operator uses subject `operator` for transfer controls and exports. The server verifies the gateway bearer token before accepting an asserted principal.

Give separate database logins membership in the installed NOLOGIN roles. `delivery_planner` can write the published plan. `delivery_client` can execute `delivery_bridge.mark` and read the exit projection. `delivery_worker` can execute `delivery_bridge.apply_event`. Leave direct DML on the receipt, effect, staging and authority tables to the operator. Provision a separate Flower worker token via `FLOWER_WORKER_TOKEN` on the server. The worker process can use it in `FLOWER_TOKEN` instead of the gateway credential.

```sh
# Operator process. Each resume consumes through its own ordered marker.
while python inbound.py resume; do sleep 1; done

# Separate recipient process, with worker-only credentials.
python outbound.py worker
```

An empty poll sleeps. A recipient batch commits effects and receipts before settling claims. A worker that loses the response can restart. Inspect pressure with `python inbound.py status` (source confirmation, target checkpoint, lag, retained WAL), `python outbound.py status` (authority and frozen proof), and the queue counts below. The CLI reads `FLOWER_WORKER_TOKEN` from the worker environment.

```sh
../../target/release/cargo-flower queue --endpoint "$FLOWER_URL" --db "$FLOWER_DB" stats --queue delivery_events
```

## Reconcile, recover and return authority

Pause the periodic inbound command before acquiring the operator lock for reconcile or cutover. Route planning and delivery traffic can continue. Live preflight pins a planning marker and checks a particular decision serial. A concurrent decision can force an export restart, reported as `BOUNDARY_CHANGED`. Repeat preflight or proceed to the fenced cutover.

```sh
python outbound.py reconcile preflight.jsonl
python outbound.py export checkpoint.jsonl
# Optional independent consumer. Use an empty target database it owns.
PG_DSN="$READER_DSN" python logical.py checkpoint.jsonl

python outbound.py cutover handback.jsonl
python outbound.py status
psql "$PG_DSN" -c "SELECT * FROM delivery_bridge.mark('next-arrival','parcel-7')"
```

Cutover first captures an independent PostgreSQL planning snapshot under a brief table lock and commits its marker. It catches Flower to that marker, persists the proof and fences new Flower decisions. It exports every plan and every immutable command receipt, including decisions for removed plans. It reconstructs a private PostgreSQL generation and checks plan keys and values, then reconciles missing recipient effects and compares the complete receipt and effect tables. An already claimed event can be included in this reconciliation. The worker is sealed before the final PostgreSQL transaction installs the verified data in `delivery_exit`, folds in subsequent planning commits, compares the live plan sets, and opens PostgreSQL. That last local transaction locks the planning table for the post-boundary update, comparison and authority switch. Future planning mutations mirror to the exit tables in the same commit.

| Status or interruption | Operator command |
| --- | --- |
| Transport failure during catch-up or a lost apply reply | Restore connectivity, run `python inbound.py status`, then `python inbound.py resume`. |
| Interrupted copy or pruning, lost WAL or missing slot on the same history | Run `python inbound.py rebuild`. This replaces the generation from a fresh exported snapshot. |
| Incompatible source schema | Restore the supported schema/publication, then run `python inbound.py rebuild`. |
| Wrong source identity, or a restore that lost accepted decisions | Reconnect the matching source and recover the authoritative decision history before resuming. |
| Interrupted adoption | Run `python outbound.py adopt` with the original endpoints. |
| Interrupted exit, including a completed Flower fence | Run `python outbound.py cutover handback.jsonl` again. The stored proof and write-path fence stay in force. |
| Export interrupted before cutover | Repeat `python outbound.py export checkpoint.jsonl`. A truncated file fails validation. |
| Standalone import interrupted | Repeat `python outbound.py import checkpoint.jsonl` from the start. Only a verified complete generation is ready. |

Each handoff progresses in one direction. Leave the current writer running if you stop before its fence. Once the fence has committed, resume the same transition. Never change the authority rows manually to recover from a timeout. Stop the old worker after cutover and retain the receipts and logical file for the required replay window. This profile retains the full command history for the lifetime of the domain. After slot cleanup, PostgreSQL serves delivery independently of Flower. Inspect the final plan and decisions with ordinary SQL.

```sql
SELECT p.id, p.route, p.stops, e.command_id, COALESCE(e.version, 0) AS delivery_version
FROM delivery_exit.route_plan p LEFT JOIN delivery_exit.effects e USING (id)
ORDER BY p.id;
```

### PostgreSQL transfer operator privileges

Run `outbound.py setup` as an installer with superuser privileges for the event triggers. Then connect **psql** to the domain database as the installer and run the following once. The transfer process uses this separate login for bootstrap, catch-up, adoption, reconciliation, handback and slot cleanup. Set its password or certificate and `pg_hba.conf` access according to the deployment. The login owns the private `delivery_stage` schema and objects it creates on its first import. Use that same login on subsequent imports.

```sql
CREATE ROLE delivery_transfer_operator LOGIN REPLICATION;
GRANT CONNECT, CREATE ON DATABASE :"DBNAME" TO delivery_transfer_operator;
GRANT USAGE ON SCHEMA public, delivery_bridge, delivery_exit TO delivery_transfer_operator;
GRANT SELECT, MAINTAIN ON public.route_plan TO delivery_transfer_operator;
GRANT SELECT ON delivery_bridge.plan_schema_epoch, delivery_bridge.receipts,
                delivery_bridge.effects TO delivery_transfer_operator;
GRANT SELECT, UPDATE ON delivery_bridge.control TO delivery_transfer_operator;
GRANT EXECUTE ON FUNCTION delivery_bridge.supported_plan_publication(),
    delivery_bridge.apply_event(text,text,integer),
    pg_catalog.pg_logical_emit_message(boolean,text,text,boolean) TO delivery_transfer_operator;
GRANT SELECT, INSERT, UPDATE, DELETE, TRUNCATE ON delivery_exit.route_plan TO delivery_transfer_operator;
GRANT SELECT, INSERT, TRUNCATE ON delivery_exit.receipts, delivery_exit.effects TO delivery_transfer_operator;
```

The operator takes PostgreSQL 17 table locks with `MAINTAIN`. Business clients continue to use their distinct planner, client and worker roles. Give an independent reader CREATE on its destination database so it can create and own its private staging schema. [PostgreSQL 17 table lock privileges](https://www.postgresql.org/docs/17/sql-lock.html) · [Logical replication security](https://www.postgresql.org/docs/17/logical-replication-security.html)
