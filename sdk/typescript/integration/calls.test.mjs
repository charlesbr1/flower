import assert from "node:assert/strict";
import { once } from "node:events";
import { createServer } from "node:http";
import { text } from "node:stream/consumers";
import test from "node:test";
import { createClient } from "@flower-local/browser";

test(
  "losing a committed tip and replaying its receipt pays the kitchen once",
  { timeout: 20_000 },
  async (t) => {
    const endpoint = process.env.FLOWER_ENDPOINT;
    const config = {
      endpoint,
      db: "sdk",
      module: "pizza",
      credentials: () => ({ bearer: process.env.FLOWER_TEST_BEARER }),
    };
    const observer = createClient(config);
    const shop = ["garden", "store-0"];
    async function tips() {
      const result = await observer.query("pizza.shop", shop);
      assert.equal(result.ok, true);
      return result.value.tips;
    }
    const before = await tips();

    // Forward both requests to Flower. On the first attempt wait for its
    // committed response, then break the socket before writing any reply.
    const deliveries = [];
    const receipts = [];
    const proxy = createServer(async (req, res) => {
      if (req.method !== "POST" || req.url !== "/v1/mutate") {
        res.writeHead(404).end();
        return;
      }
      try {
        const body = await text(req);
        deliveries.push(body);
        const response = await fetch(new URL(req.url, endpoint), {
          method: "POST",
          headers: { "content-type": "application/json" },
          body,
          signal: AbortSignal.timeout(10_000),
        });
        const reply = await response.text();
        receipts.push(JSON.parse(reply));
        if (receipts.length === 1) res.destroy();
        else res.writeHead(response.status, { "content-type": "application/json" }).end(reply);
      } catch (error) {
        res.destroy(error);
      }
    });
    proxy.listen(0, "127.0.0.1");
    t.after(() => {
      proxy.closeAllConnections();
      return new Promise((resolve) => proxy.close(resolve));
    });
    await once(proxy, "listening");
    const writer = createClient({
      ...config,
      endpoint: `http://127.0.0.1:${proxy.address().port}`,
    });
    const intent = writer.prepareMutation("pizza.tip", { shop, amount: 7 });
    const lost = await intent.send();
    assert.equal(lost.ok, false);
    assert.equal(lost.error.kind, "transport");
    assert.equal(lost.error.execution, "unknown");
    assert.equal(receipts[0].ok, true);
    assert.equal(receipts[0].duplicate, false);
    assert.equal(await tips(), before + 7);
    const replay = await intent.send();
    assert.equal(replay.ok, true);
    assert.equal(replay.value, before + 7);
    assert.equal(replay.duplicate, true);
    assert.equal(deliveries.length, 2);
    // The envelopes contain a bearer token. Keep failure diagnostics credential-free.
    assert.ok(deliveries[0] === deliveries[1], "replay changed the request envelope");
    assert.equal(JSON.parse(deliveries[0]).idempotency_key, intent.idempotencyKey);
    assert.equal(await tips(), before + 7);
  },
);

test(
  "the provider returns null and preserves its declared TASK_DONE refusal",
  { timeout: 10_000 },
  async () => {
    const client = createClient({
      endpoint: process.env.FLOWER_ENDPOINT,
      db: "sdk",
      module: "provider",
    });
    const id = "complete";
    const task = { owner: "Pat", title: "Test", done: true };
    const missing = await client.query("get_task", { id });
    assert.equal(missing.ok, true);
    assert.equal(missing.value, null);
    const created = await client.mutate("put_task", { id, task });
    assert.equal(created.ok, true);
    assert.equal(created.value, null);
    const update = await client.mutate("put_task", { id, task: { ...task, done: false } });
    assert.equal(update.ok, false);
    assert.equal(update.error.kind, "business");
    assert.equal(update.error.status, 422);
    assert.equal(update.error.declared("TASK_DONE")?.code, "TASK_DONE");
    const current = await client.query("get_task", { id });
    assert.equal(current.ok, true);
    assert.deepEqual(current.value, task);
  },
);

test("the node rejects an oversized mutation before execution", { timeout: 10_000 }, async () => {
  const client = createClient({
    endpoint: process.env.FLOWER_ENDPOINT,
    db: "sdk",
    module: "provider",
  });
  const id = "oversized";
  // A v1 call envelope is limited to 2 MiB before application dispatch.
  const refused = await client.mutate("put_task", {
    id,
    task: { owner: "Pat", title: "x".repeat(3 * 1024 * 1024), done: true },
  });
  assert.equal(refused.ok, false);
  // Flower may close while the HTTP client is still uploading. Only a
  // received refusal can establish the outcome for the SDK.
  if (refused.error.kind === "transport") {
    assert.equal(refused.error.execution, "unknown");
  } else {
    assert.equal(refused.error.kind, "server");
    assert.equal(refused.error.status, 413);
    assert.equal(refused.error.message, "request body too large");
    assert.equal(refused.error.execution, "not_started");
  }
  const missing = await client.query("get_task", { id });
  assert.equal(missing.ok, true);
  assert.equal(missing.value, null);
});
