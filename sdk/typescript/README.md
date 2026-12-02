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

If the local credentials provider fails, the watch clears the screen and reports `client_credentials_unavailable` once. The saved result stays available when the same account reopens the view. HTTP 401 or 403 headers immediately clear the displayed view and start erasing its saved copy, even while the error body is still arriving. The watch delivers details from the body only after checking in IndexedDB that they still belong to this session. If the check fails because storage is unavailable, the view stays empty and the watch calls `onStorageError`. An authorization refusal inside the live stream also invalidates that view. Flower's `watch_scope_changed` signal for a changed principal invalidates the whole scope and stops the watch. Reopen under the new principal's local identity.

The cache holds up to 64 complete results per application origin. When full, it evicts the oldest other result by confirmation time. Up to 512 distinct view keys can reserve space across scopes, including keys whose results have been evicted. Scope invalidation frees these slots. While a write is in flight, the SDK keeps the latest full snapshot waiting to be saved. Calling `board.cancel()` immediately stops callbacks. While the page remains open, the SDK can finish saving values it already received under the original identity and generation. A reset establishes a new baseline, even at a lower revision. An ordinary frame cannot cross from one identified history to another or between an identified stream and one that omits its history. Two streams that both omit history have no comparable revision numbers. Explicit resets from different histories have incomparable revisions, so the last reset committed to IndexedDB establishes the saved baseline.

Use `onStorageError` to indicate that a live result may be unavailable on the next visit, for example after a quota failure. If a new watch cannot open IndexedDB or read its pending deletion journal in Web Storage, it skips the disk cache and starts online. If a previously opened database becomes unavailable, an unchanged revocation stamp in Web Storage lets the SDK continue displaying live results. A page restored from the browser’s back/forward cache can resume a live watch under that same condition. An intervening invalidation on this origin can stop the subscription. A subscription that acquired a generation without a usable stamp can keep receiving updates and wait to display them until it can verify its generation again. When the reader cannot access IndexedDB and receives neither a Web Storage update nor a cross-tab notification, it cannot observe a logout performed in another tab. A watch opened with both stores unavailable can use its in-memory identity and available cross-tab notifications. Network errors use `onError(error, reconnecting)`.

A failed erase rejects `invalidateOfflineScope` or calls `onStorageError` for a server refusal. Retry the scope invalidation before switching accounts if it rejected. When Web Storage and Web Locks are available, the SDK can retain up to 64 pending deletion requests with their local view addresses. It retries matching erasures before reopening a saved view. An older pending erase with no generation information still clears its recorded target on upgrade. That view needs a new online confirmation. The SDK stores full results only in IndexedDB. New query results and immediate mutation outcomes require a connection. The optional action queue below can record a mutation while offline.

## Mutation outcomes and recovery

For a single delivery, `await app.mutate("pizza.tip", { shop, amount: 3 })` includes the generated `idempotencyKey` in its result. To retain the intent before making a request, call `prepareMutation` as above. Pass `{ idempotencyKey: savedKey }` to use your own key. Each send rechecks the credential context before sending the captured arguments, credentials and key. Call `app.invalidateIdentity()` at sign-out or account switch. This releases saved mutation payloads, cancels pending requests and discards late responses from the previous identity. A write interrupted after dispatch returns its key with `execution: "unknown"`. Reconcile that write under its original account. Retrying an old handle then returns `client_identity_changed` with `execution: "not_started"` without sending it. If credentials rotate for the same account, prepare the original arguments with the original key after confirming that identity. Each delivery through this prepared handle is explicit.

After an interrupted write, `!receipt.ok && receipt.error.execution === "unknown"` means the application can show **Confirmation pending**. Certainty describes each attempt. A later authorization refusal or an abort before dispatch leaves the first outcome pending until a receipt or reconciliation establishes what happened. Retain the prepared intent. Within the database's retry window, call `await tip.send()` to retrieve its recorded outcome. Use the optional durable queue below for automatic recovery across reloads. A prepared handle lives in memory and belongs to its original credential context. Flower can replay the outcome, including a recorded business failure, with `duplicate: true`.

A plain key identifies one intent. The server accepts different content under that key and returns the first receipt. The default `cargo flower serve` window is 24 hours (collection normally occurs within 24–27 hours). Operators can change retention. After collection, resending a plain key can execute a second write. Reconcile with application state when the window is over. See [Flower's receipt semantics](https://github.com/ipsomachina/flower/blob/main/web/docs/concepts/retries.html).

## Record a mutation offline

Import the optional action queue in the part of the application that handles offline writes. Use the generated mutation contract from the deployed manifest. Creating a queue activates its journal, scheduler, retention requests and inter-tab notifications. Importing the ordinary client or using its existing methods leaves these facilities inactive.

```ts
import { createActionQueue, type ActionSession } from "@flower-local/browser/actions";
import type { Mutations } from "./routes.js";

// The sign-in flow owns both the provider and the signal for this login.
declare const readSession: () => ActionSession | undefined;
declare const login: AbortController;
declare const parcel: string;
const queue = createActionQueue<Mutations>({
  endpoint: new URL("/flower/", location.origin), db: "sdk", module: "routes",
  contract: "routes-delivery-v1", session: readSession, signal: login.signal,
});

const intent = crypto.randomUUID(); // One ID per user gesture.
const saved = await queue.enqueue("mark_delivered", { parcel, intent }, {
  intentId: intent, orderKey: parcel,
});
// Show the pending state only after the IndexedDB write commits.
const stop = queue.observe("mark_delivered", saved.id, (row) => {
  if (row?.receipt?.state === "confirmed") showDelivery(row.receipt.value);
  if (row?.receipt?.state === "rejected") {
    const refusal = row.receipt.refusal.declared("PARCEL_REASSIGNED");
    showReason(refusal?.message ?? row.receipt.refusal.code);
  }
  if (row?.status === "verify" || row?.status === "blocked") showReason(row.reason);
  if (row && ["queued", "sending", "retry", "auth"].includes(row.status)) {
    showPending("En attente de confirmation");
  }
});
```

Here `showDelivery`, `showReason` and `showPending` are application UI callbacks. `observe` starts with the current durable state, including after reload. Call `stop()` when the screen closes. `get(alias, id)` retrieves one action in the active scope. `page({limit, after})` and `observePage({limit, after}, callback)` traverse actions in local insertion order. Pass a page’s `next` as `after`. The default limit is 32 and the maximum is 100. Use `observeHead(orderKey, callback)` to show the earliest unfinished action next to its parcel even when the history screen displays another page. Each action in a page or single-action snapshot carries a generation, a machine-readable reason, the attempted delivery count and any next scheduled time (Unix milliseconds).

Each gesture gets a random local `id`. An optional application `intentId` allows two callers recording the same gesture to recover the existing action. Keep the argument content, alias, contract, order key and precondition stable. Reordered object members can recover the same action and its original wire bytes. Incompatible reuse rejects. Explicit `null` travels as JSON null. An optional `expectedRevision: bigint` pins a u64 precondition. Getters and `toJSON` run when the user records the action. Later edits to the argument object cannot change delivery.

### A delivery decision

| Status | Meaning and UI action |
| --- | --- |
| `queued` | Saved locally, never sent. `awaiting-retry-identity` is possible on first use offline. Show the pending intention. |
| `sending` | An ongoing or interrupted dispatch has a durable key and lease. Its effect is already uncertain. |
| `auth` / `retry` | Wait for the session or the next eligible attempt. The `certainty` field preserves any uncertainty from an earlier attempt. |
| `confirmed` / `rejected` | A recorded decision. Read the typed receipt. `proof` identifies an explicit business reconciliation. |
| `verify` | “À vérifier”. Automatic delivery has stopped. Consult an authorized business record for this exact gesture. |
| `blocked` | Inspect `reason` and `certainty`. A changed contract, invalid envelope or exhausted retry budget needs attention. |
| `cancelled` / `retired` | The user closed a never-sent gesture, or explicitly retired a blocked action whose nonexecution was established. |

`certainty` distinguishes `never-sent`, `not-executed`, `unknown` and `decided`. A transport failure can leave `retry` with `unknown` certainty. A later receipt can resolve it. A later “not started” or access refusal leaves a prior possible execution outstanding. A log position on an admission refusal does not establish a business outcome. A zero-position response can establish an outcome only when Flower identifies a replayed receipt. A committed receipt includes the server's available revision, position, per-group positions, per-database revisions, read token and duplicate flag, including for a business rejection. Counter fields retain their full u64 precision as `bigint`. Optional per-alias `decoders` validate successful application payloads when presented. A decoder exception leaves the durable confirmation and metadata available with reason `application_decode_failed`. Restore a compatible decoder to read the result.

The queue obtains the current database retry identity from `GET /v1/retry?db=…`. A fresh, offline-only installation can save a gesture before discovering an initialized identity with a nonzero incarnation. Before each dispatch the worker atomically claims a generation and records its possible execution and `f1` key. The key binds the history, epoch and SHA-256 digest of the local intention. Flower checks the command contents and principal when it receives that key. The queue retains the same key, arguments and precondition across timeouts, browser restarts and token rotation.

After a lost response, identical redelivery can retrieve the receipt. Flower can accept a predecessor incarnation after a partition move. A restored history or retired epoch can refuse the old key. `GET /v1/retry` reports retention policy and identity. The mutation response establishes whether its receipt can still be recovered. Changing the device clock can change when a local deadline wakes the worker. Flower checks the original key against the current history and retention floor on every submission. Revoked access, a key collision or an unavailable receipt after an uncertain dispatch require verification. Application proof may also be unavailable. Leave the action visible in that case.

When redelivery recovers a scoped business refusal, Flower returns its original revision and position with `duplicate: true`. If Flower reports `outcome_unavailable`, the queue enters `verify`. Resolve it with authorized business evidence. New f1 receipts are bound to the authenticated subject and tenant across credential rotation. Upgrade all serving members before relying on this protection. A stored f1 receipt from an older node contains no owner proof. The upgraded node returns `outcome_unavailable` for matching legacy content. Keep the original key and reconcile with authorized business evidence.

A guest can also return an error code that Flower uses for routing or admission. A current node identifies a durably recorded refusal with `receipt_recorded: true` and its commit coordinates. The queue can then display the business refusal and its details on the first response as well as on replay. Without this evidence or a matching duplicate receipt, reserved codes retain their conservative recovery semantics.

```ts
const checked = await app.query("delivery_proof", { intent });
const pending = await queue.get("mark_delivered", saved.id);
const history = checked.ok && checked.readToken
  ? BigInt(checked.readToken.incarnation).toString(16).padStart(16, "0")
  : undefined;
if (checked.ok && checked.value?.parcel === parcel && checked.value.intent === intent &&
    pending?.intentId === intent && pending.certainty === "unknown" &&
    history && pending.requestId?.startsWith(`f1:${history}:`)) {
  await queue.reconcile("mark_delivered", saved.id, {
    actionId: saved.id, state: "confirmed", value: checked.value,
    source: `routes.delivery_proof/${intent}`,
  });
}
```

In this snippet `app` is a routes client using the same login. Flower authenticates the query. The application checks the parcel and intention, then matches the proof query’s read token to the database incarnation in the action’s durable key. This prevents a different history served at the same URL from supplying evidence for this gesture. Reconciliation writes the outcome locally. A rejected outcome takes `{ actionId, state: "rejected", refusal, source }`. A new gesture after a user's decision receives a fresh action and business intention ID. For example, after a first dispatch under an obsolete history returns `wrong_history` with `not-executed` certainty, let the user dismiss it with `retire(alias, id)`. Retirement releases its order key. If the user still wants delivery under the new history, enqueue a new intention. An earlier possible execution instead requires evidence.

### Scheduling, sessions and storage

Give dependent actions the same `orderKey`, for example the parcel ID. Calls to the same queue with that order key retain their invocation order, including when an argument getter enqueues another gesture. Across tabs, the journal’s committed insertion order establishes the sequence. The earliest unfinished action holds it until resolved. A blocked or uncertain parcel can coexist with deliveries for other parcels. Each worker considers up to 16 eligible actions per batch and submits sequentially. A scope shares four active dispatch leases across its tabs. A stalled lease can expire after eight seconds. Another tab can send the identical request while an old reply is in flight. IndexedDB generation checks fence late owners. Flower's scoped receipt protects the business effect.

A queue resumes on creation, network and foreground events and periodic polling while open. A closed browser resumes when the application reopens and identifies the account. `resume()` asks the worker to process eligible records. `pause()` stops this queue instance. Other open tabs can own work. Use `waiting()` or `observeWaiting(callback)` to inspect a wait shared by the scope, for example `retry_identity_uninitialized`, `authorization_wait` or `retry_after`. The gate reports its `nextAt` and consecutive `failures`. When a longer local authorization wait overlaps a shorter server deadline, `retryAfterUntil` records the server deadline. Credential renewal can release the local wait once the server deadline passes. An absent gate leaves individual action deadlines in force. Retry deadlines, backoff with jitter and server wait hints survive reload. Five consecutive unsuccessful mutation submissions exhaust the budget. A local credential failure before fetch preserves the previous certainty and attempt count. An HTTP Retry-After survives a truncated response body and credential renewal. A late authorization refusal for a retired token leaves the renewed login eligible once any server deadline passes. A lower epoch or retention floor for the same known history produces a visible `retry_identity_regressed` wait. After investigating `attempt_budget_exhausted`, call `retry(alias, id)` to allow another bounded set with the original key.

Return account ID, organization ID and fresh JSON credentials from one synchronous `session()` snapshot. Use stable opaque local IDs. A locally identified user can enqueue while credentials are unavailable. Provide credentials when authorized and call `credentialsChanged()` after renewal. Broadcast sign-in state changes through your application's normal session mechanism to every tab. Abort the old login's signal or call `queue.lock()` synchronously at logout, organization change or deployment switch, then clear the screen. Create a fresh queue for the next login. An old instance stays locked. The same account can reopen its journal. The scope includes the normalized API origin and proxy path, database and module.

Transport credentials belong only in the provider. Keep tokens out of scope IDs, arguments, intent labels, proof strings and business results, all of which may be retained. IndexedDB is shared by scripts with access to the browser profile and application origin. The SDK's scope checks isolate application sessions through its API. Inter-tab notifications carry an invalidation signal; recipients read state from their own scope.

IndexedDB schema version 3 builds independent references for the action list, intention IDs and ordered lanes. The upgrade reads earlier records in place and preserves their request keys and certainty. A stored decision whose receipt fails validation appears as a blocked, unreadable record. Older workers close their connection on upgrade. The journal allows 4,096 entries and 32 MiB of encoded action data per scope. Each admitted entry reserves an additional 1 KiB within that budget for subsequent claim and status metadata. The browser may enforce a smaller origin quota. `forget(alias, id)` frees a terminal record and its application intent ID. `cancel(alias, id)` accepts a gesture known never to have been dispatched. Pending and uncertain actions require an explicit user decision to remove. A full `purge()` pauses the instance and erases its scope, including uncertain actions. Recording operations already bound to the erased scope generation reject if their digest finishes later. Obtain the user's decision while the original session still owns the queue. An issued request may still commit. Losing its key can also lose the ability to recover a receipt. Keep the queue locked on ordinary logout. Separately call `app.invalidateIdentity()` and await `app.invalidateOfflineScope(oldScope)` to clear personal views.

Handle a rejected `enqueue` before displaying local confirmation. Failed reads and background writes surface through the returned promises or `onError("action_storage_unavailable")`. A transaction which fails to save a server receipt leaves the earlier claim recoverable. Observers see terminal outcomes after successful storage. A committed IndexedDB transaction survives the normal close/reopen cycle. Site-data clearing, browser eviction, private-profile deletion or device loss can remove the journal. Deploy the application on HTTPS or loopback with IndexedDB and Web Crypto.

Supply a new `contract` version whenever wire shape **or meaning** changes. A different contract blocks reuse of existing arguments. Unknown or invalid journal formats are exposed for inspection under an opaque ID. Keep a deployment compatible with its original contract while its commands remain outstanding. Once a record is blocked for a changed contract, restoring the old version string alone cannot re-arm it. Inspect the old version under its own contract, cancel a never-sent action or reconcile an unknown effect before replacing it. Restore the matching decoders to read decided outcomes. A migration must preserve content, scope, possible execution and key. Changing any of these requires an explicit new gesture.

### Run the “Marquer livré” screen

The package includes the compiled UI for the `routes` example module. Pass its address and the same login provider used for the queue.

```ts
import { mountDeliveryScreen } from "@flower-local/browser/examples/mark-delivered";

const screen = mountDeliveryScreen(document.getElementById("routes")!, {
  endpoint: new URL("/flower/", location.origin), db: "sdk", module: "routes",
  session: readSession, signal: login.signal,
});
```

The route comes from `watchOffline("my_route", …)`. The action list displays local gestures and “En attente de confirmation” beside a pending parcel. A parcel can leave a route through reassignment or delivery. Only the server decision or an authorized `delivery_proof` for the gesture establishes the outcome. The guest checks the principal and current assignment inside the mutation. A delivery refused with `PARCEL_REASSIGNED` displays “Refusé · colis réaffecté”, including after reconciliation. Call `screen.credentialsChanged()` on renewal and await `screen.logout()` on the active screen before aborting the login or switching account. This locks the journal, clears the personal view and detaches the DOM. Closing an ordinary screen retains its cache for the next visit.

If the browser cannot erase the cached route, `screen.logout()` rejects. The screen is already blank and its queue is locked. Retry `screen.logout()` after storage recovers, while the original login is still active. A successful retry completes the physical erase.

For a cold start offline the application shell must also be available. The integration harness installs a service worker while online and caches the shell and installed ESM modules. API traffic, credentials and the connectivity probe use the network. The browser tests reopen the same Chromium profile with network access disabled, recover the queued gesture and then reconnect. The harness's drop-after-commit proxy and dispatcher's independent effect counter distinguish a missing reply from a missing write. Run `npm run test:integration` with the prerequisites below to reproduce these cases.

## Contracts and diagnostics

The SDK checks the protocol envelope. Flower checks method arguments on the server. The client trusts the deployed module to produce the result and declared error shapes in its manifest. Generated TypeScript types provide editor completion and compile-time checks. Keep the generated contract aligned with the deployment. Pass JSON values for arguments and credentials. Convert containers such as JavaScript maps and sets to the shape your module expects before calling the SDK. Omit optional fields or send explicit `null` where allowed. A successful response must contain `value`, even when its value is `null`.

A failed call returns `error.kind` (`authorization`, `business`, `server`, `transport` or `invalid-response`), `execution` and `retryable`. When reported, status, headers, code, message, details, ordering, read token and retry delay remain available. On a successful mutation, `revision` and `position` are both present. For conflicting receipt or retry advice, `reportedExecution` and `reportedRetryAfterMs` preserve the server’s values. Local configuration and JSON serialization errors reject the call promise. Invalid inputs to `prepareMutation` throw synchronously. On a business failure, `error.declared("TASK_DONE")` matches a code declared by a typed Rust method and returns its generated error shape or `undefined`. Host or validation codes can also occur. Direct calls trust method-specific payloads. The optional action queue also supports application-supplied result decoders.

Numeric protocol counters (including revision and position) are `bigint`. Decimal strings in read tokens and application wire types stay strings. The decoder reads numeric protocol counters from the original JSON text and preserves the full u64 range. Application values use ordinary JSON number semantics.

## Development

The SDK development checks run on Node.js 24 in CI.

Run `npm ci`, `npm test`, `npm run check` and `npm run test:pack`. The packaging test installs the archive in an empty consumer, compiles the examples from the packaged README and `test/example.ts`, checks strict consumer types with both the minimum and development TypeScript versions under NodeNext and Bundler resolution, and imports the ESM client.

For `npm run test:integration`, install the workspace Rust build tools and the `wasm32-unknown-unknown` target. Set `CHROME_BIN` to an installed Chrome executable or run `npx playwright-core install chromium` first. The harness installs the tarball in a fresh consumer, builds Flower and the example modules, checks the generated contracts and starts temporary local nodes. Browser pages import the installed ESM and exercise live updates, reconnection, cancellation, offline reloads, reassignment, access refusal and cross-tab account changes through a same-origin proxy. Playwright is a development dependency used only to drive the browser.

### Desktop and mobile browser checks

`npm run test:browsers` runs the reassignment, lost response and expired receipt scenarios against the installed package and a live Flower node. Choose drivers with `FLOWER_MATRIX_TARGETS`, a comma-separated list. For example, on macOS with Safari WebDriver and an Xcode iPhone simulator available:

```sh
FLOWER_MATRIX_TARGETS=chrome,firefox,safari,safari-ios,chrome-android-emulated,firefox-android-emulated npm run test:browsers
```

The emulated mobile profiles exercise phone screen dimensions and touch input on the desktop Chrome and Firefox engines. The Safari iOS target terminates and relaunches Mobile Safari on a disposable iPhone simulator. On macOS, Safari WebDriver closes all application tabs and opens fresh ones in the same isolated session so IndexedDB survives. Chrome and Firefox restart with the same temporary profile. Set `CHROME_BIN` or `FIREFOX_BIN` to select an installed executable. The test output reports the browser identity and the independent server counters for each target.
