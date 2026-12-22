# Route handoff

From the repository root, use Node.js 22+ and Rust 1.96 or later.

```sh
rustup target add wasm32-unknown-unknown
node examples/offline-projections/serve.mjs
```

Open the printed loopback URL. Alice's route loads in one-row pages. Select P01
to query its details, take Alice offline, then assign P01 to Karim. Karim gets an
addition while Alice keeps her last completed route. Reconnect Alice and inspect
the removal in the browser's network panel. Assign P01 back to reverse the move.

The page keeps each account's rows and cursor together in memory. It requests
[one-time catch-up](../../PROJECTIONS.md) on connect and after each dispatch.
Each card and browser tab refreshes independently. Concurrent dispatches can
leave them showing different revisions until the next refresh.
Network interruptions, HTTP 503 and a `retry` reset preserve the last complete
batch. Denial and other resets clear the account. Reconnect to resume or
bootstrap again. Reloading the tab starts fresh.

## Testing a client

The launcher builds a release node and guest in the Cargo target directory.
It creates a temporary database and random application credentials for local
testing. **Keep the demo private.** Anyone with local access can use all three
roles. Ctrl+C stops the member and removes its data.

From the demo page's console, fetch a real projection or run the same code in
your SDK tests with the printed origin prepended to both paths.

```js
const { Alice, Karim, dispatcher } = await fetch("/accounts").then(r => r.json());
const call = async (path, body) => (await fetch("/v1/" + path, {
  method: "POST",
  headers: { "content-type": "application/json" },
  body: JSON.stringify({ db: "demo", module: "routes", ...body }),
})).json();
const route = { name: "route", args: { driver: "Alice" }, credentials: Alice,
  version: 1, projection_version: 1 };
const baseline = await call("projection", route);
await call("mutate", { name: "put", credentials: dispatcher,
  args: { parcel: "P01", driver: "Karim", label: "Rose Lane", public_note: false } });
if (baseline.complete) console.log(await call("projection", { ...route, cursor: baseline.cursor }));
```

Use `remove({parcel})` to delete a parcel or `grant({digest, driver: null})`
to revoke a credential by its lowercase SHA-256 hex digest. Both require the
dispatcher. See the [guest](src/lib.rs) for the full methods and access rules.
