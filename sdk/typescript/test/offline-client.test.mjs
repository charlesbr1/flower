import assert from "node:assert/strict";
import test from "node:test";
import { setImmediate as settled } from "node:timers/promises";
import { createClient } from "../dist/index.js";
import { offlineStore } from "../dist/offline-store.js";

const address = { endpoint: "https://flower.test", db: "db", module: "routes" };
const view = { scope: { account: "local-alice" }, version: "1" };

test("a credential change while acquiring an offline view prevents the first request and restore", async (t) => {
  const opening = Promise.withResolvers();
  let bearer = "first";
  const send = t.mock.fn();
  const states = [];
  t.mock.method(offlineStore, "claim", () => opening.promise);
  t.mock.method(offlineStore, "read", async () => ({
    snapshot: { value: ["old"], revision: 1n, reset: true },
    confirmedAt: 123,
  }));
  t.mock.method(offlineStore, "ifCurrent", async (_lease, effect) => {
    effect();
    return true;
  });
  const client = createClient({ ...address, credentials: () => ({ bearer }), fetch: send });
  const sub = client.watchOffline("route", {}, { ...view, onState: (state) => states.push(state) });
  t.after(() => sub.cancel());
  bearer = "next";
  opening.resolve({ scope: "old", key: "key", generation: "one" });
  await settled();
  assert.equal(send.mock.callCount(), 0);
  assert.deepEqual(states, [{ kind: "empty" }]);
});

test("HTTP denial fences a pending cache read before the error body arrives", async (t) => {
  const disk = Promise.withResolvers();
  const errors = [];
  const states = [];
  const lease = { scope: "old", key: "key", generation: "one" };
  t.mock.method(offlineStore, "claim", async () => lease);
  t.mock.method(offlineStore, "read", () => disk.promise);
  t.mock.method(offlineStore, "ifCurrent", async (_lease, effect) => {
    effect();
    return true;
  });
  const erase = t.mock.method(offlineStore, "invalidateView", async () => true);
  let body;
  const client = createClient({
    ...address,
    fetch: async () =>
      new Response(
        new ReadableStream({
          start(controller) {
            body = controller;
          },
        }),
        { status: 403 },
      ),
  });
  const sub = client.watchOffline(
    "route",
    {},
    {
      ...view,
      onState: (state) => states.push(state),
      onError: (error, retry) => errors.push({ error, retry }),
    },
  );
  t.after(() => sub.cancel());
  await settled();
  assert.equal(erase.mock.callCount(), 1);
  assert.deepEqual(erase.mock.calls[0].arguments, [lease]);
  disk.resolve({ snapshot: { value: ["old"], revision: 1n, reset: true }, confirmedAt: 123 });
  await settled();
  assert.deepEqual(states, [{ kind: "empty" }]);
  assert.equal(errors.length, 0);
  body.enqueue(
    new TextEncoder().encode('{"ok":false,"code":"forbidden","message":"route access revoked"}'),
  );
  body.close();
  await settled();
  assert.equal(errors.length, 1);
  assert.equal(errors[0].error.status, 403);
  assert.equal(errors[0].error.message, "route access revoked");
  assert.equal(errors[0].retry, false);
  assert.equal(erase.mock.callCount(), 1);
  assert.deepEqual(states, [{ kind: "empty" }]);
});

test("an authorization hook's error code cannot revoke sibling views", async (t) => {
  const viewErase = t.mock.method(offlineStore, "invalidateView", async () => true);
  const scopeErase = t.mock.method(offlineStore, "invalidateScope", async () => true);
  t.mock.method(offlineStore, "claim", async (scope, key) => ({ scope, key, generation: "one" }));
  t.mock.method(offlineStore, "read", async () => undefined);
  const client = createClient({
    ...address,
    fetch: async () =>
      new Response(
        'event: error\ndata: {"ok":false,"code":"watch_scope_changed","message":"access denied","problem":{"code":"watch_scope_changed","message":"access denied","status":403,"origin":"authorization","execution":"not_started","retryable":false}}\n\n',
        { headers: { "content-type": "text/event-stream" } },
      ),
  });
  const errors = [];
  const sub = client.watchOffline(
    "route",
    {},
    {
      ...view,
      onState() {},
      onError: (error) => errors.push(error),
    },
  );
  t.after(() => sub.cancel());
  await settled();
  assert.equal(errors[0]?.kind, "authorization");
  assert.equal(viewErase.mock.callCount(), 1);
  assert.equal(scopeErase.mock.callCount(), 0);
});
