import assert from "node:assert/strict";
import test from "node:test";
import { createClient } from "../dist/index.js";

const address = { endpoint: "https://flower.test", db: "db", module: "tasks" };
const success = () => Response.json({ ok: true, value: null, revision: 1, position: 4 });

test("query sends the v1 envelope with the current app credentials and signal", async () => {
  const ac = new AbortController();
  const calls = [];
  let credentials;
  const app = createClient({
    ...address,
    credentials: () => credentials,
    fetch: async (url, init) => {
      assert.equal(String(url), "https://flower.test/v1/query");
      assert.equal(init.method, "POST");
      assert.equal(init.headers["content-type"], "application/json");
      assert.equal(init.signal, ac.signal);
      calls.push(JSON.parse(init.body));
      return success();
    },
  });
  const result = await app.query("count", null, { signal: ac.signal });
  assert.equal(result.ok, true);
  assert.equal(result.value, null);
  credentials = null;
  await app.query("count", { filter: null }, { signal: ac.signal });
  credentials = { bearer: "user" };
  await app.query("count", {}, { signal: ac.signal });
  assert.deepEqual(calls, [
    { db: "db", module: "tasks", name: "count", args: null },
    { db: "db", module: "tasks", name: "count", args: { filter: null }, credentials: null },
    { db: "db", module: "tasks", name: "count", args: {}, credentials: { bearer: "user" } },
  ]);
  await assert.rejects(app.query("count", undefined), /JSON value/);
  await assert.rejects(app.query("count", [NaN]), /JSON value/);
});

test("prepared intent fixes key and bytes before sending, with explicit replay only", async () => {
  const calls = [];
  const args = { amount: 2 };
  const identity = { bearer: "user" };
  const app = createClient({
    ...address,
    credentials: () => identity,
    fetch: async (url, { body }) => {
      assert.equal(url.pathname, "/v1/mutate");
      calls.push(body);
      if (calls.length === 1) throw new TypeError("connection closed");
      return success();
    },
  });
  const intent = app.prepareMutation("tip", args);
  assert.ok(intent.idempotencyKey);
  assert.equal(calls.length, 0);
  args.amount++;

  const lost = await intent.send();
  assert.equal(lost.ok, false);
  assert.equal(lost.error.kind, "transport");
  assert.equal(lost.error.execution, "unknown");
  assert.equal(lost.idempotencyKey, intent.idempotencyKey);
  assert.equal(calls.length, 1);
  assert.equal((await intent.send()).ok, true);
  assert.equal(calls[0], calls[1]);
  assert.deepEqual(JSON.parse(calls[0]), {
    db: "db",
    module: "tasks",
    name: "tip",
    args: { amount: 2 },
    idempotency_key: intent.idempotencyKey,
    credentials: { bearer: "user" },
  });
  const direct = await app.mutate("tip", args, { idempotencyKey: "chosen" });
  assert.equal(direct.idempotencyKey, "chosen");
  assert.equal(JSON.parse(calls[2]).idempotency_key, "chosen");
  assert.notEqual(app.prepareMutation("tip", args).idempotencyKey, intent.idempotencyKey);
});

test("abort before dispatch and interruption while reading a response retain certainty", async () => {
  let requests = 0;
  const app = createClient({
    ...address,
    fetch: async () => {
      requests++;
      return new Response(
        new ReadableStream({
          start(c) {
            c.error(new Error("lost body"));
          },
        }),
      );
    },
  });
  const intent = app.prepareMutation("write", {});
  const aborted = await intent.send({ signal: AbortSignal.abort() });
  assert.equal(requests, 0);
  assert.equal(aborted.error.execution, "not_started");
  assert.equal(aborted.error.retryable, false);
  const lost = await intent.send();
  assert.equal(requests, 1);
  assert.equal(lost.error.kind, "transport");
  assert.equal(lost.error.execution, "unknown");
  assert.equal(lost.error.status, 200);
});

test("a prepared write cannot reuse the previous account after logout or a credential change", async () => {
  let count = 0;
  let identity = { tenant: "one", bearer: "a" };
  const app = createClient({
    ...address,
    credentials: () => identity,
    fetch: async () => {
      count++;
      return success();
    },
  });
  const a = app.prepareMutation("tip", { amount: 2 });
  // Object field order does not change Flower credentials.
  identity = { bearer: "a", tenant: "one" };
  assert.equal((await a.send()).ok, true);
  identity.bearer = "b";
  const refused = await a.send();
  assert.equal(refused.error.kind, "authorization");
  assert.equal(refused.error.execution, "not_started");
  assert.equal(refused.error.retryable, false);
  assert.equal(refused.idempotencyKey, a.idempotencyKey);
  const b = app.prepareMutation("tip", { amount: 2 });
  app.invalidateIdentity();
  assert.equal((await b.send()).error.code, "client_identity_changed");
  assert.equal(count, 1);
});

test("one-off mutations snapshot the credentials once and capture local errors before dispatch", async () => {
  let reads = 0;
  const app = createClient({
    ...address,
    credentials: () => ({
      get bearer() {
        return String(++reads);
      },
    }),
    fetch: async (_url, init) => {
      assert.equal(JSON.parse(init.body).credentials.bearer, "1");
      return success();
    },
  });
  assert.equal((await app.mutate("tip", {})).ok, true);
  assert.equal(reads, 1);
  await assert.rejects(app.mutate("tip", {}, { idempotencyKey: null }), /nonempty string/);
  const unavailable = createClient({
    ...address,
    credentials: () => {
      throw new Error("signed out");
    },
  });
  await assert.rejects(unavailable.query("count", {}), /signed out/);
});

test("HTTP(S) endpoint prefixes are preserved and ambiguous URLs are rejected before dispatch", async () => {
  for (const endpoint of ["https://flower.test/proxy", new URL("https://flower.test/proxy/")]) {
    const urls = [];
    const app = createClient({
      ...address,
      endpoint,
      fetch: async (url) => {
        urls.push(url.pathname);
        return success();
      },
    });
    await app.query("list", {});
    await app.mutate("tip", {});
    assert.deepEqual(urls, ["/proxy/v1/query", "/proxy/v1/mutate"]);
  }
  for (const endpoint of [
    "file:///tmp/node",
    "https://user@flower.test",
    "https://flower.test?db=a",
    "https://flower.test/#secret",
  ]) {
    assert.throws(() => createClient({ ...address, endpoint }), /HTTP\(S\) endpoint/);
  }
});

test("invalid UTF-8 cannot turn a damaged server reply into a successful write", async () => {
  const encoder = new TextEncoder();
  const bytes = Uint8Array.from([
    ...encoder.encode('{"ok":true,"revision":3,"position":7,"value":"'),
    0xff,
    ...encoder.encode('"}'),
  ]);
  const app = createClient({ ...address, fetch: async () => new Response(bytes) });
  const result = await app.mutate("write", {});
  assert.equal(result.error.kind, "invalid-response");
  assert.equal(result.error.execution, "unknown");
  assert.equal(result.error.status, 200);
});

test("requests keep their original identity when encoding arguments synchronously logs out", async (t) => {
  let bearer = 0;
  let sent = 0;
  const app = createClient({
    ...address,
    credentials: () => ({ bearer }),
    fetch: async () => {
      sent++;
      return success();
    },
  });
  const switchWhileEncoding = {
    toJSON() {
      bearer++;
      app.invalidateIdentity();
      return {};
    },
  };
  const mutation = app.prepareMutation("tip", switchWhileEncoding);
  const receipts = [
    await mutation.send(),
    await app.query("count", switchWhileEncoding),
    await app.mutate("tip", switchWhileEncoding),
  ];
  for (const result of receipts) {
    assert.equal(result.error.code, "client_identity_changed");
    assert.equal(result.error.execution, "not_started");
  }
  const ordinary = app.watch("count", switchWhileEncoding, { onSnapshot: assert.fail });
  const offline = app.watchOffline("count", switchWhileEncoding, {
    scope: { account: "old" },
    version: "v1",
    onState: assert.fail,
  });
  t.after(() => ordinary.cancel());
  t.after(() => offline.cancel());
  await new Promise((resolve) => setImmediate(resolve));
  assert.equal(sent, 0);
  assert.equal((await app.query("count", {})).ok, true);
  assert.equal(sent, 1, "The new context remains usable");
});
