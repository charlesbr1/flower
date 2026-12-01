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
  assert.throws(() => app.query("count", undefined), /JSON value/);
  assert.throws(() => app.query("count", [NaN]), /JSON value/);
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
  identity.bearer = "other";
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
  const lost = await intent.send();
  assert.equal(requests, 1);
  assert.equal(lost.error.kind, "transport");
  assert.equal(lost.error.execution, "unknown");
  assert.equal(lost.error.status, 200);
});
