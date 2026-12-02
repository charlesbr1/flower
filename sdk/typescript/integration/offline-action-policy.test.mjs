import assert from "node:assert/strict";
import test from "node:test";
import { chromium } from "playwright-core";
import { harness } from "./harness.mjs";

// Exercise the public queue in Chromium against deterministic protocol decisions.
// The real-node cases separately execute the guest, exercise retention and count effects.
async function policyPage(t) {
  const app = await harness(t);
  const browser = await chromium.launch({ executablePath: process.env.CHROME_BIN });
  t.after(() => browser.close());
  const page = await browser.newPage();
  await page.goto(app.url);
  await page.evaluate(async () => {
    const { createActionQueue } = await import("/sdk/actions.js");
    const realNow = Date.now.bind(Date);
    window.offset = 0;
    Date.now = () => realNow() + window.offset;
    window.identity = {
      initialized: true,
      incarnation: "1000000000000001",
      epoch: 2,
      min_epoch: 0,
      epoch_ms: null,
    };
    window.calls = [];
    window.probes = 0;
    window.mode = "ok";
    window.login = { account: "alice", organization: "org", credentials: "secret-test-token" };
    window.openQueue = (contract = "v1", decoders) => {
      window.q?.lock();
      window.q = createActionQueue({
        endpoint: new URL("/mount", location.origin),
        db: "route db",
        module: "routes",
        contract,
        decoders,
        session: () => window.login,
        fetch: async (url, init) => {
          if (url.pathname === "/mount/v1/retry" && url.searchParams.get("db") === "route db") {
            window.probes++;
            if (window.mode === "probe-denied")
              return new Response(null, {
                status: 401,
                headers: { "retry-after": window.retrySeconds ?? "120" },
              });
            return Response.json(window.identity);
          }
          if (url.pathname !== "/mount/v1/mutate") throw new Error("unexpected URL");
          const body = JSON.parse(init.body);
          window.calls.push({
            name: body.name,
            args: body.args,
            key: body.idempotency_key,
            raw: init.body,
            credential: body.credentials,
          });
          if (window.mode === "lost" || (window.mode === "lane" && body.args.seq === 1))
            throw new TypeError("secret-test-token");
          if (window.mode === "restore")
            return Response.json(
              {
                ok: false,
                code: "wrong_history",
                message: "replaced",
                revision: 5,
                position: 0,
                duplicate: false,
              },
              { status: 422 },
            );
          if (window.mode === "throttled")
            return Response.json(
              { ok: false, code: "overloaded", message: "secret-test-token" },
              { status: 503, headers: { "retry-after": "90", "x-debug": "secret-test-token" } },
            );
          return Response.json({
            ok: true,
            value: null,
            revision: 0,
            position: 13,
            duplicate: window.mode === "duplicate",
          });
        },
      });
      window.q.pause();
    };
    window.drain = async () => {
      await window.q.resume();
      window.q.pause();
    };
    window.openQueue();
  });
  return page;
}

test("uninitialized database keeps a never-sent action; a partition move can accept the originating history", async (t) => {
  const page = await policyPage(t);
  const a = await page.evaluate(async () => {
    window.identity.initialized = false;
    const start = Date.now();
    const queued = await q.enqueue("deliver", { seq: 0 });
    await drain();
    const held = await q.get("deliver", queued.id);
    const gate = await q.waiting();
    const seen = await new Promise((resolve) => {
      const stop = q.observeWaiting((value) => {
        stop();
        resolve(value);
      });
    });
    return {
      reason: held.reason,
      certainty: held.certainty,
      sends: calls.length,
      wait: seen.reason,
      matches: seen.nextAt === gate.nextAt && gate.failures === 1 && gate.nextAt >= start,
    };
  });
  assert.deepEqual(a, {
    reason: "awaiting-retry-identity",
    certainty: "never-sent",
    sends: 0,
    wait: "retry_identity_uninitialized",
    matches: true,
  });
  const result = await page.evaluate(async () => {
    window.offset += 120000;
    window.identity.initialized = true;
    await drain();
    const confirmed = (await q.page()).items[0];
    const old = window.identity.incarnation;
    const moved = await q.enqueue("deliver", { seq: 1 });
    window.identity.incarnation = "2000000000000002";
    window.identity.epoch = 5;
    await drain();
    return {
      confirmed: confirmed.status,
      current: (await q.get("deliver", moved.id)).status,
      oldKey: calls[1].key.startsWith(`f1:${old}:2:`),
      sends: calls.length,
    };
  });
  assert.deepEqual(result, {
    confirmed: "confirmed",
    current: "confirmed",
    oldKey: true,
    sends: 2,
  });
});

test("replaced history requires a new gesture; changing contracts never re-arms a lost response", async (t) => {
  const page = await policyPage(t);
  const result = await page.evaluate(async () => {
    await drain(); // cache the source identity before going offline
    const a = await q.enqueue("deliver", { parcel: "a" });
    window.identity.incarnation = "3000000000000003";
    window.mode = "restore";
    await drain();
    const refused = await q.get("deliver", a.id);
    window.mode = "ok";
    await drain();
    const stopped = calls.length;
    const b = await q.enqueue("deliver", { parcel: "a" });
    await drain();
    const c = await q.enqueue("deliver", { parcel: "b" });
    window.mode = "lost";
    await drain();
    const before = await q.get("deliver", c.id);
    window.openQueue("v2");
    window.mode = "ok";
    window.offset += 600000;
    await drain();
    const after = await q.get("deliver", c.id);
    const decided = await q.get("deliver", b.id);
    return {
      refused: [refused.status, refused.reason, refused.certainty],
      stopped,
      independent: b.id !== a.id && calls[0].key !== calls[1].key,
      newHistory: calls[1].key.startsWith("f1:3000000000000003:"),
      before: before.certainty,
      after: [after.status, after.reason, after.certainty],
      decided: [
        decided.status,
        decided.reason,
        decided.certainty,
        Boolean(decided.receipt),
        String(decided.metadata.position),
      ],
      sends: calls.length,
    };
  });
  assert.deepEqual(result, {
    refused: ["blocked", "wrong_history", "not-executed"],
    stopped: 1,
    independent: true,
    newHistory: true,
    before: "unknown",
    after: ["blocked", "contract_changed", "unknown"],
    decided: ["confirmed", "contract_changed", "decided", false, "13"],
    sends: 3,
  });
});

test("Retry-After, jitter and a finite retry budget survive reopen; manual retry reuses exact key and wire", async (t) => {
  const page = await policyPage(t);
  const result = await page.evaluate(async () => {
    const a = await q.enqueue("deliver", { seq: 8 }, { expectedRevision: 18446744073709551615n });
    window.mode = "throttled";
    const start = Date.now();
    await drain();
    const first = await q.get("deliver", a.id);
    const before = window.calls.length;
    window.openQueue();
    window.offset -= 7 * 86400000;
    await drain();
    const kept = await q.get("deliver", a.id);
    window.offset += 7 * 86400000 + 30000;
    await drain();
    const early = calls.length;
    window.offset += 60001;
    window.mode = "lost";
    for (let i = 0; i < 4; i++) {
      await drain();
      window.offset += 60000;
    }
    const blocked = await q.get("deliver", a.id);
    window.openQueue();
    await drain();
    const exhausted = calls.length;
    window.mode = "duplicate";
    await q.retry("deliver", a.id);
    await drain();
    const last = await q.get("deliver", a.id);
    const summarize = (r) => JSON.stringify(r, (_, v) => (typeof v === "bigint" ? String(v) : v));
    return {
      floor: first.nextAt - start >= 90000,
      before,
      early,
      kept: first.nextAt === kept.nextAt,
      source: [blocked.reason, blocked.certainty],
      exhausted,
      last: last.status,
      duplicate: last.receipt?.metadata.duplicate,
      calls: calls.length,
      keys: new Set(calls.map((x) => x.key)).size,
      bodies: new Set(calls.map((x) => x.raw)).size,
      precise: calls[0].raw.includes('"expected_revision":18446744073709551615'),
      clean: [first, kept, blocked, last].every((r) => !summarize(r).includes("secret-test-token")),
    };
  });
  assert.deepEqual(result, {
    floor: true,
    before: 1,
    early: 1,
    kept: true,
    source: ["attempt_budget_exhausted", "unknown"],
    exhausted: 5,
    last: "confirmed",
    duplicate: true,
    calls: 6,
    keys: 1,
    bodies: 1,
    precise: true,
    clean: true,
  });
});

test("an uncertain head fences its parcel while independent actions run; sourced resolution opens the lane", async (t) => {
  const page = await policyPage(t);
  const result = await page.evaluate(async () => {
    const first = await q.enqueue("deliver", { seq: 1 }, { orderKey: "parcel-a" });
    await q.enqueue("deliver", { seq: 2 }, { orderKey: "parcel-a" });
    await q.enqueue("deliver", { seq: 3 }, { orderKey: "parcel-b" });
    window.mode = "lane";
    await drain();
    window.offset += 60000;
    await drain();
    const during = calls.map((c) => c.args.seq);
    const head = await q.get("deliver", first.id);
    let cancelRefused = false,
      evidenceRefused = false;
    try {
      await q.cancel("deliver", first.id);
    } catch {
      cancelRefused = true;
    }
    try {
      await q.reconcile("deliver", first.id, {
        actionId: "wrong",
        source: "delivery-log",
        state: "confirmed",
        value: null,
      });
    } catch {
      evidenceRefused = true;
    }
    let invalidStateRefused = false;
    try {
      await q.reconcile("deliver", first.id, {
        actionId: first.id,
        source: "delivery-log",
        state: "pending",
        refusal: { code: "X", message: "no decision" },
      });
    } catch {
      invalidStateRefused = true;
    }
    let sourceRead = false;
    await q.reconcile("deliver", first.id, {
      actionId: first.id,
      get source() {
        if (sourceRead) throw new Error("proof source accessed twice");
        sourceRead = true;
        return "delivery-log/42";
      },
      state: "confirmed",
      value: null,
    });
    const resolved = await q.get("deliver", first.id);
    await drain();
    return {
      during,
      head: head.certainty,
      cancelRefused,
      evidenceRefused,
      invalidStateRefused,
      proof: resolved.proof,
      reason: resolved.reason,
      end: calls.map((c) => c.args.seq),
      confirmed: resolved.receipt.value,
      metadata: resolved.receipt.metadata,
    };
  });
  assert.deepEqual(result, {
    during: [1, 3, 1],
    head: "unknown",
    cancelRefused: true,
    evidenceRefused: true,
    invalidStateRefused: true,
    proof: "delivery-log/42",
    reason: "business_evidence",
    end: [1, 3, 1, 2],
    confirmed: null,
    metadata: undefined,
  });
});

test("enqueue freezes wire getters once before yielding; null is valid and an application decoder failure cannot re-send", async (t) => {
  const page = await policyPage(t);
  const result = await page.evaluate(async () => {
    window.openQueue("v1", {
      deliver: () => {
        throw new Error("secret-test-token");
      },
    });
    let getter = 0,
      json = 0,
      n = 2;
    const args = {
      toJSON(key) {
        json++;
        return {
          get n() {
            getter++;
            return n;
          },
          key,
        };
      },
    };
    const pending = q.enqueue("deliver", args, { intentId: "click" });
    n = 3;
    const r = await pending;
    const same = await q.enqueue("deliver", { n: 2, key: "args" }, { intentId: "click" });
    let conflict = false;
    try {
      await q.enqueue("deliver", { n: 3, key: "args" }, { intentId: "click" });
    } catch {
      conflict = true;
    }
    const another = await q.enqueue("deliver", { n: 2, key: "args" });
    await drain();
    const failed = await q.get("deliver", r.id);
    window.openQueue("v1");
    await drain();
    const restored = await q.get("deliver", r.id);
    return {
      getter,
      json,
      same: same.id === r.id,
      independent: another.id !== r.id,
      conflict,
      body: calls[0].args,
      sends: calls.length,
      failed: [failed.status, failed.certainty, failed.reason, failed.metadata.position],
      confirmed: restored.receipt.value,
    };
  });
  assert.deepEqual(result, {
    getter: 1,
    json: 1,
    same: true,
    independent: true,
    conflict: true,
    body: { n: 2, key: "args" },
    sends: 2,
    failed: ["confirmed", "decided", "application_decode_failed", 13n],
    confirmed: null,
  });
});

test("session abort during initial scope capture fences reads and sends; decoder selection uses own aliases", async (t) => {
  const page = await policyPage(t);
  const result = await page.evaluate(async () => {
    const { createActionQueue } = await import("/sdk/actions.js");
    const controller = new AbortController();
    const session = {
      get account() {
        controller.abort();
        return "alice";
      },
      credentials: "secret-test-token",
    };
    let fenced = false,
      callsAfterLogout = 0;
    try {
      const old = createActionQueue({
        endpoint: location.origin,
        db: "d",
        module: "m",
        contract: "v1",
        signal: controller.signal,
        session: () => session,
        fetch: async () => {
          callsAfterLogout++;
          throw new Error("after_logout");
        },
      });
      await old.enqueue("deliver", {});
      await old.resume();
      old.lock();
    } catch (error) {
      fenced = error.message === "action_session_locked";
    }
    window.openQueue("v1", {});
    const alias = "toString";
    const row = await q.enqueue(alias, { seq: 1 });
    await drain();
    const decision = await q.get(alias, row.id);
    return { fenced, callsAfterLogout, confirmed: decision.receipt.value, status: decision.status };
  });
  assert.deepEqual(result, {
    fenced: true,
    callsAfterLogout: 0,
    confirmed: null,
    status: "confirmed",
  });
});

test("a credential failure before fetch preserves certainty, cancellation and the original attempt count", async (t) => {
  const page = await policyPage(t);
  const result = await page.evaluate(async () => {
    const installRevokingCredential = () => {
      login.credentials = {
        toJSON() {
          delete login.credentials;
          return "revoked";
        },
      };
    };
    const first = await q.enqueue("deliver", { seq: 1 });
    installRevokingCredential();
    await drain();
    const waiting = await q.get("deliver", first.id);
    await q.cancel("deliver", first.id);
    const cancelled = await q.get("deliver", first.id);

    login.credentials = "renewed";
    window.mode = "lost";
    const second = await q.enqueue("deliver", { seq: 2 });
    await q.credentialsChanged();
    q.pause();
    const lost = await q.get("deliver", second.id);
    window.offset += 120000;
    installRevokingCredential();
    await drain();
    const held = await q.get("deliver", second.id);
    return {
      first: [waiting.status, waiting.certainty, waiting.attempts],
      cancelled: cancelled.status,
      lost: [lost.status, lost.certainty, lost.attempts],
      held: [held.status, held.certainty, held.attempts],
      pinned: held.requestId === lost.requestId,
      sent: calls.map((c) => [c.args.seq, c.credential]),
    };
  });
  assert.deepEqual(result, {
    first: ["auth", "never-sent", 0],
    cancelled: "cancelled",
    lost: ["retry", "unknown", 1],
    held: ["auth", "unknown", 1],
    pinned: true,
    sent: [[2, "renewed"]],
  });
});

test("a Retry-After on the identity endpoint survives token renewal and a browser queue reopen", async (t) => {
  const page = await policyPage(t);
  const result = await page.evaluate(async () => {
    window.mode = "probe-denied";
    const row = await q.enqueue("deliver", { seq: 1 });
    const start = Date.now();
    await drain();
    const gate = await q.waiting();
    window.mode = "ok";
    window.openQueue();
    window.offset += 119000;
    await q.credentialsChanged();
    q.pause();
    const before = [probes, calls.length, (await q.get("deliver", row.id)).certainty];
    window.offset += 2000;
    await drain();
    return {
      reason: gate.reason,
      floor: gate.nextAt >= start + 120000,
      before,
      after: [probes, calls.length, (await q.get("deliver", row.id)).status],
    };
  });
  assert.deepEqual(result, {
    reason: "retry_after",
    floor: true,
    before: [1, 0, "never-sent"],
    after: [2, 1, "confirmed"],
  });
});

test("renewal releases the authentication waits beyond the first scheduler batch", async (t) => {
  const page = await policyPage(t);
  const result = await page.evaluate(async () => {
    delete login.credentials;
    for (let seq = 0; seq < 17; seq++) await q.enqueue("deliver", { seq });
    await drain();
    await drain();
    const before = (await q.page()).items.filter((r) => r.status === "auth").length;
    login.credentials = "renewed";
    await q.credentialsChanged();
    q.pause();
    await drain();
    return {
      before,
      sends: calls.length,
      confirmed: (await q.page()).items.filter((r) => r.status === "confirmed").length,
    };
  });
  assert.deepEqual(result, { before: 17, sends: 17, confirmed: 17 });
});

test("renewing credentials keeps just the server floor of a longer local authorization wait", async (t) => {
  const page = await policyPage(t);
  const result = await page.evaluate(async () => {
    window.mode = "probe-denied";
    window.retrySeconds = "3";
    await q.enqueue("deliver", {});
    await drain();
    const before = await q.waiting();
    window.mode = "ok";
    await q.credentialsChanged();
    q.pause();
    const remaining = await q.waiting();
    const early = calls.length;
    window.offset += 4000;
    await drain();
    return [
      before.reason,
      remaining.reason,
      before.retryAfterUntil === remaining.nextAt,
      early,
      calls.length,
    ];
  });
  assert.deepEqual(result, ["authorization_wait", "retry_after", true, 0, 1]);
});
