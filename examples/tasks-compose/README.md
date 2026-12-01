# Flower tasks demo

Download `flower-tasks-demo.tar.gz` from the [Flower release](https://github.com/ipsomachina/flower/releases) you want to try. Extract it and run:

```sh
cd flower-tasks-demo
docker compose up
```

Open <http://127.0.0.1:8080> in two tabs. Wait for **Live** in both, add a task in the first, then check it off in the second. Both lists follow the module's `open_tasks` query over HTTP. The query returns up to 100 open tasks.

The demo requires Docker with Compose v2 or newer and a modern browser. The same archive runs on Linux containers on Intel/AMD x86-64 and ARM64, including Apple Silicon. Docker selects the native Flower and Caddy images automatically. Set `FLOWER_DEMO_PORT` to choose another local port. Only the web service is published on loopback. It forwards task calls and subscriptions to a private, single-node Flower server.

Press Ctrl-C to stop and run `docker compose up` to resume. `docker compose down` removes the containers and keeps the tasks. Use `docker compose down -v` to erase this demo's data.

## Change the demo

Edit the HTML, CSS and JavaScript in `public/` and refresh the browser. The guest source is in `module/src/lib.rs`; `tasks.wasm` is already built. To change the Rust logic, install the Rust toolchain from the [quickstart](https://flower.ipsomachina.com/docs/quickstart.html), rebuild and redeploy:

```sh
rustup target add wasm32-unknown-unknown
cargo build --manifest-path module/Cargo.toml --release --target wasm32-unknown-unknown
cp module/target/wasm32-unknown-unknown/release/tasks.wasm tasks.wasm
docker compose run --rm deploy
```

From a Flower source checkout, `bash scripts/package-tasks-demo.sh /tmp/flower-tasks-demo.tar.gz` builds the archive with the example workspace lockfile. To exercise a locally built server image, set `FLOWER_IMAGE` (e.g. `flower:ci`). To test a different architecture on a Docker engine with emulation, set `DOCKER_DEFAULT_PLATFORM` to `linux/amd64` or `linux/arm64`.
