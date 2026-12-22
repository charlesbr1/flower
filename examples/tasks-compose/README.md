# Flower tasks demo

Extract `flower-tasks-demo.tar.gz`, open the `flower-tasks-demo` directory and choose a runner. Both use the same compiled modules, browser SDK and Caddy routes.

## Run locally with Process Compose

On Linux or macOS, install [Process Compose](https://github.com/F1bonacc1/process-compose), [Caddy](https://caddyserver.com/) 2.11 or newer, Bash, OpenSSL and the matching `cargo-flower` executable. From a matching Flower checkout, `cargo install --locked --path crates/cargo-flower` installs the CLI. From the extracted demo directory, run

```sh
process-compose up --no-server
```

The flag disables the Process Compose HTTP API, which otherwise uses port 8080. Process Compose waits for Flower to become ready, deploys both modules and starts Caddy. Both services listen on loopback. Set `FLOWER_DEMO_PORT` for the website (default 8080) and `FLOWER_DEMO_SERVER_PORT` for the Flower API (default 18080). Use this demo on a trusted machine. Local applications can reach the Flower API directly.

Press Ctrl-C to stop. Restart with the same command to keep tasks and assignments. The `.flower-demo/` directory holds the database and credentials outside the web root. Remove it only when the demo has stopped and you want to erase its data.

## Run with Docker Compose

Install Docker with Compose v2 or newer. If you have a local server image, load it with `docker load -i <image-archive>` and set `FLOWER_IMAGE` to the tag printed by Docker. A release bundle uses its published image by default.

```sh
docker compose up
```

Docker selects native Linux images on x86-64 and ARM64, including Apple Silicon. Only the web service is published on loopback. Set `FLOWER_DEMO_PORT` to choose another web port. Press Ctrl-C to stop and run `docker compose up` to resume. `docker compose down` keeps the tasks. Use `docker compose down -v` to erase this demo’s Docker data.

## Try live tasks

Open <http://127.0.0.1:8080> in two tabs. Wait for **Live** in both, add a task in the first, then check it off in the second. Both lists follow the module's `open_tasks` query over HTTP. The query returns up to 100 open tasks.

## Confirm a delivery offline

1. Follow **Tournées et livraisons hors ligne** and choose **Alice**. The first launch assigns **COLIS-001** to her. Wait for the confirmed route and the offline-ready message.
2. Switch the browser tab offline in its Network developer tools. Select **Marquer livré**, then reload the same URL. The cached route and the action awaiting confirmation survive the reload.
3. Use a second, online browser window to open **Affectations** at `/dispatch.html`. Assign the parcel to **Karim**. Reconnect Alice's tab. Flower rejects her pending delivery because it checks the current assignment.
4. Choose **Karim** and mark the parcel delivered. Flower confirms it and removes the parcel from Karim's route. Use **Affectations** to reassign the parcel and repeat.

Alice and Karim are intentionally selectable identities for this loopback demo. Switching profiles clears the outgoing profile’s saved views and locks its action journal. Returning to that profile reopens its journal, including pending and decided actions. The service worker caches the route page and SDK assets. Flower responses stay outside that cache. Only the server and deployment processes read the operator credential.

In the extracted archive, `reference/mark-delivered.ts` and `reference/routes.rs` are the source of the delivery screen and its Rust guest. `reference/browser-sdk.md` describes the SDK. In the source repository, these live under `sdk/typescript/src`, `sdk/typescript/integration/routes/src` and `sdk/typescript/README.md`.

Flower source checkouts that include multi-group recovery provide an operator exercise in `crates/flower-bench/recovery/README.md`. The exercise starts a separate Raft cluster and restores it after simulated source loss.

## Change the demo

Edit the HTML, CSS and JavaScript in `public/` and refresh the browser. The guest source is in `module/src/lib.rs`; `tasks.wasm` is already built. To change the Rust logic, install the Rust toolchain from the [quickstart](https://flower.ipsomachina.com/docs/quickstart.html), rebuild and redeploy:

```sh
rustup target add wasm32-unknown-unknown
cargo build --manifest-path module/Cargo.toml --release --target wasm32-unknown-unknown
cp module/target/wasm32-unknown-unknown/release/tasks.wasm tasks.wasm
```

With Process Compose running, deploy the new module with `bash provision.sh --native`. With Docker Compose, use `docker compose run --rm deploy`.

From a Flower source checkout with Python 3.11 or newer, run `npm ci --prefix sdk/typescript` with Node.js 24 and then `bash scripts/package-tasks-demo.sh /tmp/flower-tasks-demo.tar.gz`. The archive contains both compiled guests and the ESM files from the packaged SDK. To exercise a locally built server image, set `FLOWER_IMAGE` (e.g. `flower:ci`). To test a different architecture on a Docker engine with emulation, set `DOCKER_DEFAULT_PLATFORM` to `linux/amd64` or `linux/arm64`.

To exercise the archive with Chrome, install the test dependencies and set `CHROME_BIN` to the browser executable. The native test needs the same commands on `PATH` as the local demo. Omit `--native` to test Docker Compose.

```sh
npm ci --prefix examples/tasks-compose/test
node examples/tasks-compose/test/demo.mjs /tmp/flower-tasks-demo.tar.gz --native
```
