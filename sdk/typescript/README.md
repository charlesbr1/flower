# Flower browser client

Use the public HTTP aliases and wire types from your deployed Rust module in a browser or another Fetch runtime. The ESM package has no runtime dependencies. The development package name is `@flower-local/browser`.

## Install and generate a contract

From this directory, run `npm ci && npm pack`. In your TypeScript application, install the resulting archive and generate the types from the manifest used for deployment:

```sh
npm install /path/to/flower-local-browser-0.3.0.tgz
cargo flower contract typescript --manifest goblin-pizza.manifest.json --out goblin-pizza.ts
```

With a bundler or browser import map, import the package as ESM. Use TypeScript 5.4 or newer with `strict` and `exactOptionalPropertyTypes`. For the authenticated `goblin-pizza` example:

```ts
import { createClient } from "@flower-local/browser";
import type { Queries, Mutations } from "./goblin-pizza.js";

const app = createClient<Queries, Mutations>({
  endpoint: location.origin, db: "sdk", module: "pizza",
  credentials: () => ({ bearer: userToken() }),
});
const shop: [string, string] = ["garden", "store-0"];
const current = await app.query("pizza.shop", shop);
if (current.ok) console.log(current.value.tips);

const tip = app.prepareMutation("pizza.tip", { shop, amount: 3 });
const receipt = await tip.send();
if (receipt.ok) console.log(receipt.value, receipt.revision, receipt.duplicate);
```

`userToken()` comes from your application's sign-in flow. The provider synchronously returns the module's JSON credentials on each query and when preparing a mutation. Omit the provider for public methods. Use an absolute HTTP(S) endpoint on the application's origin. Flower does not send CORS headers. A reverse proxy mounted at `https://example.test/flower` receives requests at `/flower/v1/…`. Supply user credentials through the provider. `query`, `mutate` and `send` accept an optional `{ signal }`.

## Watch a query

```ts
const subscription = app.watch("pizza.shop", shop, {
  onSnapshot({ value, reset }) {
    console.log(reset ? "Current snapshot" : "Update", value.tips);
  },
  onError(error, reconnecting) {
    console.log(error.message, reconnecting);
  },
});
const latest = subscription.latest; // undefined until the first snapshot
// When leaving this view:
subscription.cancel();
```

Flower delivers full snapshots. The first snapshot on each connection has `reset: true`, so a view can replace its state after missed updates. Reconnects use increasing, cancellable delays and honor the server's retry hint. The server on this branch reports a leader transition as retryable. Older v1 servers can report `forward` with `retryable: false`. Reopen that subscription after election.

An access refusal stops the subscription and clears its cached value. Call `app.invalidateIdentity()` synchronously when switching accounts or signing out, then open a watch for the new account. A credential change observed on another call or reconnect also clears watches from the old context. If reading the credentials throws, active watches clear their cached values and report `client_credentials_unavailable` once. Pass a `signal` or call `cancel()` to end a watch.

## Keep a personal view offline

Call `watchOffline` for each query the user should be able to reopen on this device. In this example, `app` is the typed kitchen client above. The sign-in flow supplies stable, opaque local IDs for the account and organization. The two DOM elements display the leaderboard and any storage issue.

```ts
const scope = { account: session.localAccountId, organization: session.localOrganizationId };
const board = app.watchOffline("pizza.leaderboard", session.tenant, {
  scope,
  version: "leaderboard-v1",
  onState(state) {
    if (state.kind === "empty") {
      panel.textContent = "No saved leaderboard on this device.";
      return;
    }
    const names = state.snapshot.value.map((shop) => shop.name).join(", ") || "No shops";
    const when = new Date(state.confirmedAt).toLocaleString();
    panel.textContent = state.kind === "cached" ? `${names} · Last confirmed ${when}` : names;
  },
  onStorageError() {
    storageNotice.textContent = "Offline storage is unavailable.";
  },
});

function closeBoard() {
  board.cancel();
}

async function leaveAccount() {
  app.invalidateIdentity();
  await app.invalidateOfflineScope(scope);
}
```

| State | What the application can display |
| --- | --- |
| `empty` | No usable local value for this view, or the view has been invalidated. |
| `cached` | The last known full snapshot, restored locally or retained after losing the stream. Its `confirmedAt` is the device time when that server snapshot arrived, in milliseconds since the Unix epoch. |
| `confirmed` | The server's full result and its receipt time. An empty array or a valid `null` replaces everything previously shown. |

`subscription.latest` holds the most recent state and is `undefined` before the first state or after `cancel()`. The callback and `latest` share the same state object. Treat the snapshot and all nested values as read-only. Copy an array before sorting it for display. Restoring a saved value never overwrites a newer server result. Each accepted server snapshot replaces the entire previous value, including rows and fields whose visibility changed. IndexedDB preserves the snapshot metadata, including `bigint` counters. During a disconnection, the saved value reflects the permissions in force at its last confirmation. Flower supplies current permissions and results when the stream reconnects.

The view key includes the API origin and base path, database, module, account, optional organization, version, query alias and wire arguments. The network and the cache share the same base URL. `/a` and `/a/` share a view, while `/b` on the same origin has its own. On upgrade, the SDK discards older entries keyed only by origin because their mount is unknown. Views with a recorded mount stay available offline when their argument keys are unambiguous. Earlier SDK versions could round raw JSON numbers when identifying a view. A view whose arguments include a number therefore needs one online confirmation after upgrading. New numeric keys preserve the exact number sent to Flower. Object property order is immaterial. Array order matters. Keep tokens in the client's credentials provider. Choose views whose arguments and returned fields are appropriate to retain on the device. The SDK stores those arguments and results, and excludes transport credentials and headers. When a token rotates for the same account, reopen the subscription with the same scope to reuse its saved view. Change `version` whenever the deployed result shape or its meaning changes. Generated types are erased at runtime. The SDK ignores unreadable snapshot envelopes and trusts the application value within a valid envelope.

On sign-out or an account or organization switch, await `leaveAccount()` before starting a watch with the next identity and its scope. It clears every saved query and version for the old scope in this deployment, database and module. Invalidation removes the records and revokes their write permission in one transaction. Before deleting the view, the erasing tab writes a revocation stamp to Web Storage while it holds the IndexedDB write lock. Other tabs can check their generation even if the erasing tab closes immediately after the commit. Tabs recheck when a page returns from the browser’s back/forward cache. Generation checks protect delayed server diagnostics as well as snapshots.

During startup, Web Locks order the new watch against erasures of its scope. The SDK keeps opaque digests of the last 64 coordinated erasures so an unrelated logout can leave the watch open. IndexedDB also tracks each erase and whether its writer could notify other tabs through Web Storage.

If the SDK cannot rule out a logout during startup, it emits `empty` and reports the terminal error `client_offline_view_changed`. Reopen the watch under the current identity. This can happen when a tab discovers an erase it could not observe, the retained history has a gap, or two tabs initialize a fresh browser profile at the same time.

If the local credentials provider fails, the watch clears the screen and reports `client_credentials_unavailable` once. The saved result stays available when the same account reopens the view. HTTP 401 or 403 headers immediately clear the displayed view and start erasing its saved copy, even while the error body is still arriving. An authorization refusal inside the live stream also invalidates that view. Flower's `watch_scope_changed` signal for a changed principal invalidates the whole scope and stops the watch. Reopen under the new principal's local identity.

The cache holds up to 64 complete results per application origin. When full, it evicts the oldest other result by confirmation time. Up to 512 distinct view keys can reserve space across scopes, including keys whose results have been evicted. Scope invalidation frees these slots. While a write is in flight, the SDK keeps the latest full snapshot waiting to be saved. Calling `board.cancel()` immediately stops callbacks. While the page remains open, the SDK can finish saving values it already received under the original identity and generation. A reset establishes a new baseline, even at a lower revision. An ordinary frame cannot cross from one identified history to another or between an identified stream and one that omits its history. Two streams that both omit history have no comparable revision numbers. Explicit resets from different histories have incomparable revisions, so the last reset committed to IndexedDB establishes the saved baseline.

Use `onStorageError` to indicate that a live result may be unavailable on the next visit, for example after a quota failure. If a new watch cannot open IndexedDB or read its pending deletion journal in Web Storage, it skips the disk cache and starts online. If a previously opened database becomes unavailable, an unchanged revocation stamp in Web Storage lets the SDK continue displaying live results. A page restored from the browser’s back/forward cache can resume a live watch under that same condition. An intervening invalidation on this origin can stop the subscription. A subscription that acquired a generation without a usable stamp can keep receiving updates and wait to display them until it can verify its generation again. When the reader cannot access IndexedDB and receives neither a Web Storage update nor a cross-tab notification, it cannot observe a logout performed in another tab. A watch opened with both stores unavailable can use its in-memory identity and available cross-tab notifications. Network errors use `onError(error, reconnecting)`.

A failed erase rejects `invalidateOfflineScope` or calls `onStorageError` for a server refusal. Retry the scope invalidation before switching accounts if it rejected. When Web Storage and Web Locks are available, the SDK can retain up to 64 pending deletion requests with their local view addresses. It retries matching erasures before reopening a saved view. An older pending erase with no generation information still clears its recorded target on upgrade. That view needs a new online confirmation. The SDK stores full results only in IndexedDB. Queries for other arguments and mutations still require a connection.

## Mutation outcomes and recovery

For a single delivery, `await app.mutate("pizza.tip", { shop, amount: 3 })` includes the generated `idempotencyKey` in its result. To retain the intent before making a request, call `prepareMutation` as above. Pass `{ idempotencyKey: savedKey }` to use your own key. Each send rechecks the credential context before sending the captured arguments, credentials and key. Call `app.invalidateIdentity()` at sign-out or account switch. This releases saved mutation payloads, cancels pending requests and discards late responses from the previous identity. A write interrupted after dispatch returns its key with `execution: "unknown"`. Reconcile that write under its original account. Retrying an old handle then returns `client_identity_changed` with `execution: "not_started"` without sending it. If credentials rotate for the same account, prepare the original arguments with the original key after confirming that identity. Every delivery is explicit.

After an interrupted write, `!receipt.ok && receipt.error.execution === "unknown"` means the application can show **Confirmation pending**. Certainty describes each attempt. A later authorization refusal or an abort before dispatch leaves the first outcome pending until a receipt or reconciliation establishes what happened. Retain the prepared intent. Within the database's retry window, call `await tip.send()` to retrieve its recorded outcome. For recovery across reloads, retain the original key, module, database and arguments under the same signed-in identity. Flower can replay the outcome, including a recorded business failure, with `duplicate: true`.

A plain key identifies one intent. The server accepts different content under that key and returns the first receipt. The default `cargo flower serve` window is 24 hours (collection normally occurs within 24–27 hours). Operators can change retention. After collection, resending a plain key can execute a second write. Reconcile with application state when the window is over. See [Flower's receipt semantics](https://github.com/ipsomachina/flower/blob/main/web/docs/concepts/retries.html).

## Contracts and diagnostics

The SDK checks the protocol envelope. Flower checks method arguments on the server. The client trusts the deployed module to produce the result and declared error shapes in its manifest. Generated TypeScript types provide editor completion and compile-time checks. Keep the generated contract aligned with the deployment. Pass JSON values for arguments and credentials. Convert containers such as JavaScript maps and sets to the shape your module expects before calling the SDK. Omit optional fields or send explicit `null` where allowed. A successful response must contain `value`, even when its value is `null`.

A failed call returns `error.kind` (`authorization`, `business`, `server`, `transport` or `invalid-response`), `execution` and `retryable`. When reported, status, headers, code, message, details, ordering, read token and retry delay remain available. On a successful mutation, `revision` and `position` are both present. For conflicting receipt or retry advice, `reportedExecution` and `reportedRetryAfterMs` preserve the server’s values. Local configuration and JSON serialization errors reject the call promise. Invalid inputs to `prepareMutation` throw synchronously. On a business failure, `error.declared("TASK_DONE")` matches a code declared by a typed Rust method and returns its generated error shape or `undefined`. Host or validation codes can also occur. The SDK performs no runtime validation of method-specific payloads.

Numeric protocol counters (including revision and position) are `bigint`. Decimal strings in read tokens and application wire types stay strings. The decoder reads numeric protocol counters from the original JSON text and preserves the full u64 range. Application values use ordinary JSON number semantics.

## Development

The SDK development checks run on Node.js 24 in CI.

Run `npm ci`, `npm test`, `npm run check` and `npm run test:pack`. The packaging test installs the archive in an empty consumer, compiles the examples from the packaged README and `test/example.ts`, checks strict consumer types with both the minimum and development TypeScript versions under NodeNext and Bundler resolution, and imports the ESM client.

For `npm run test:integration`, install the workspace Rust build tools and the `wasm32-unknown-unknown` target. Set `CHROME_BIN` to an installed Chrome executable or run `npx playwright-core install chromium` first. The harness installs the tarball in a fresh consumer, builds Flower and the example modules, checks the generated contracts and starts temporary local nodes. Browser pages import the installed ESM and exercise live updates, reconnection, cancellation, offline reloads, reassignment, access refusal and cross-tab account changes through a same-origin proxy. Playwright is a development dependency used only to drive the browser.
