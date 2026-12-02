import assert from "node:assert/strict";
import test from "node:test";
import { chromium } from "playwright-core";
import { harness } from "./harness.mjs";

async function pages(t, count) {
  const proxy = await harness(t);
  const browser = await chromium.launch({ executablePath: process.env.CHROME_BIN });
  t.after(() => browser.close());
  const context = await browser.newContext();
  const tabs = [];
  for (let i = 0; i < count; i++) {
    const page = await context.newPage();
    await page.goto(proxy.url);
    await page.evaluate(async () => {
      const { actionStore } = await import("/sdk/action-store.js");
      const source = {
        incarnation: "ffffffffffffffff",
        initialized: true,
        epoch: "18446744073709551615",
        minEpoch: "0",
        epochMs: null,
      };
      Object.assign(window, {
        store: actionStore,
        source,
        makeInput(id, options) {
          return {
            scope: "alice",
            alias: "mark",
            contract: "1",
            digest: "1".repeat(64),
            id,
            argsJson: '{"parcel":23}',
            ...options,
          };
        },
        claim(r, deadline) {
          return actionStore.update(r, (row) => ({
            ...row,
            key: row.key ?? `f1:${source.incarnation}:${source.epoch}:${row.digest}`,
            source,
            attempts: row.attempts + 1,
            status: "sending",
            certainty: "unknown",
            nextAt: deadline,
            reason: "dispatch",
          }));
        },
        finish(r) {
          return actionStore.update(r, (row) => ({
            ...row,
            status: "confirmed",
            certainty: "decided",
            reason: "receipt",
            receipt: {
              state: "confirmed",
              uncertain: false,
              value: null,
              reason: "receipt",
              metadata: { revision: 18446744073709551615n, position: 11n },
            },
          }));
        },
        async journal(fn) {
          const req = indexedDB.open("flower.offline-actions");
          const db = await new Promise((ok, no) => {
            req.onsuccess = () => ok(req.result);
            req.onerror = () => no(req.error);
          });
          try {
            const tx = db.transaction("records", "readwrite");
            const done = new Promise((ok, no) => {
              tx.oncomplete = ok;
              tx.onabort = () => no(tx.error);
            });
            fn(tx.objectStore("records"));
            await done;
          } finally {
            db.close();
          }
        },
      });
    });
    tabs.push(page);
  }
  return tabs;
}

test("a fenced claim serializes each lane across tabs and retains every uncertain key", async (t) => {
  const [a, b] = await pages(t, 2);
  const first = await a.evaluate(async () => {
    await store.remember("alice", source);
    return store.enqueue(makeInput("one", { orderKey: "parcel", intentId: "gesture" }));
  });
  assert.equal(first.status, "queued");
  assert.deepEqual(first.source, {
    incarnation: "ffffffffffffffff",
    initialized: true,
    epoch: "18446744073709551615",
    minEpoch: "0",
    epochMs: null,
  });
  const queued = await b.evaluate(async () => {
    const duplicate = await store.enqueue(
      makeInput("other-id", { orderKey: "parcel", intentId: "gesture", digest: "2".repeat(64) }),
    );
    let conflict;
    try {
      await store.enqueue(makeInput("other-id", { intentId: "gesture", argsJson: "null" }));
    } catch (e) {
      conflict = e.message;
    }
    await store.enqueue(makeInput("two", { orderKey: "parcel" }));
    await store.enqueue(makeInput("three", { orderKey: "elsewhere" }));
    return {
      duplicate: duplicate.id,
      conflict,
      due: (await store.due("alice", 1000, 10)).map((r) => r.id),
    };
  });
  assert.deepEqual(queued, {
    duplicate: "one",
    conflict: "Action intent ID conflict",
    due: ["one", "three"],
  });
  const claims = await Promise.all(
    [a, b].map((page) => page.evaluate((r) => claim(r, 2000), first)),
  );
  assert.equal(claims.filter(Boolean).length, 1);
  const held = claims.find(Boolean);
  await b.evaluate(async () => {
    const two = await store.get("alice", "two");
    if (await claim(two, 2100)) throw new Error("Non-head lane member dispatched");
  });
  const recovery = await b.evaluate(async () => {
    const first = await store.head("alice", "parcel");
    if (first.status !== "sending" || first.id !== "one")
      throw new Error("Missing sending lane head");
    const before = (await store.due("alice", 1999, 10)).map((r) => r.id);
    const expired = (await store.due("alice", 2000, 10)).find((r) => r.id === "one");
    const fresh = await claim(expired, 3000);
    const due = await store.nextDue("alice");
    return { before, fresh, due };
  });
  assert.deepEqual(recovery.before, ["three"]);
  assert.equal(recovery.due, 0);
  assert.equal(recovery.fresh.key, held.key);
  assert.equal(recovery.fresh.generation, held.generation + 1);
  await assert.rejects(
    b.evaluate(
      (r) =>
        store.update(r, (current) => ({
          ...current,
          status: "auth",
          certainty: "not-executed",
          reason: "next-attempt-denied",
        })),
      recovery.fresh,
    ),
    /Cannot erase an earlier uncertain dispatch/,
  );
  assert.equal(await a.evaluate((r) => finish(r), held), undefined);
  assert.equal(await a.evaluate(() => store.forget("alice", "one")), false);
  const done = await b.evaluate(async (r) => {
    await finish(r);
    const receipt = (await store.get("alice", "one")).receipt;
    const due = (await store.due("alice", 1, 100)).map((r) => r.id);
    const successor = await store.head("alice", "parcel");
    if (successor.id !== "two") throw new Error("Missing promoted lane head");
    const removed = await store.forget("alice", "one");
    return { receipt, due, removed };
  }, recovery.fresh);
  assert.equal(done.receipt.metadata.revision, 18446744073709551615n);
  assert.equal(done.receipt.value, null);
  assert.deepEqual(done.due, ["two", "three"]);
  assert.equal(done.removed, true);
});

test("quotas and transaction aborts leave the last committed dispatch recoverable", async (t) => {
  const [page] = await pages(t, 1);
  const results = await page.evaluate(async () => {
    const out = {};
    async function abortPut(method, operation) {
      const fn = IDBObjectStore.prototype[method];
      IDBObjectStore.prototype[method] = function (...args) {
        const request = fn.apply(this, args);
        if (this.name === "records")
          request.addEventListener("success", () => this.transaction.abort());
        return request;
      };
      try {
        await operation();
        return false;
      } catch {
        return true;
      } finally {
        IDBObjectStore.prototype[method] = fn;
      }
    }
    out.enqueueAborted = await abortPut("add", () => store.enqueue(makeInput("new")));
    out.missing = (await store.get("alice", "new")) === undefined;
    const queued = await store.enqueue(makeInput("held"));
    const held = await claim(queued, 1000);
    out.receiptAborted = await abortPut("put", () => finish(held));
    const retry = await store.get("alice", "held");
    out.sameClaim =
      retry.generation === held.generation &&
      retry.key === held.key &&
      retry.certainty === "unknown";
    out.recovered = (await finish(retry)).status;
    try {
      await store.enqueue(
        makeInput("too-large", { argsJson: JSON.stringify("é".repeat(17 * 1024 * 1024)) }),
      );
    } catch (e) {
      out.limit = e.message;
    }
    out.missingHuge = (await store.get("alice", "too-large")) === undefined;
    try {
      await store.purge("alice", () => false);
    } catch (e) {
      out.session = e.message;
    }
    out.keptAfterFence = (await store.get("alice", "held")).status;
    return out;
  });
  assert.deepEqual(results, {
    enqueueAborted: true,
    missing: true,
    receiptAborted: true,
    sameClaim: true,
    recovered: "confirmed",
    limit: "Action journal limit reached",
    missingHuge: true,
    session: "Action session changed",
    keptAfterFence: "confirmed",
  });
});

test("unsupported envelopes are inspectable and cannot block unrelated lanes", async (t) => {
  const [page] = await pages(t, 1);
  const result = await page.evaluate(async () => {
    const first = await store.enqueue(makeInput("broken", { orderKey: "x" }));
    await store.enqueue(makeInput("later", { orderKey: "x" }));
    await store.enqueue(makeInput("independent"));
    await store.enqueue(makeInput("private", { scope: "karim" }));
    await journal((records) => {
      const req = records.get(["alice", "broken"]);
      req.onsuccess = () => {
        const e = req.result;
        e.data.version = 42;
        records.put(e);
      };
    });
    const [broken] = (await store.page("alice", { limit: 1 })).items;
    const runnable = (await store.due("alice", 1, 100)).map((x) => x.id);
    const altered = await claim(first, 123);
    const before = (await store.page("alice", { after: first.sequence })).items.map((r) => r.id);
    await store.setGate("alice", { reason: "backoff", nextAt: 222, failures: 4 });
    await store.purge("alice");
    const replacement = await store.enqueue(makeInput("broken", { orderKey: "x" }));
    const stale = await claim(first, 100);
    return {
      broken: [broken.status, broken.certainty, broken.reason, broken.alias, broken.argsJson],
      runnable,
      changed: !!altered,
      before,
      stale: !!stale,
      born: replacement.birth !== first.birth,
      gate: await store.gate("alice"),
      others: (await store.page("karim")).items.map((x) => x.id),
    };
  });
  assert.deepEqual(result, {
    broken: ["blocked", "unknown", "unreadable-envelope", "", "null"],
    runnable: ["independent"],
    changed: false,
    before: ["later", "independent"],
    stale: false,
    born: true,
    gate: undefined,
    others: ["private"],
  });
});

test("new journal schema closes old connections and denies old writers", async (t) => {
  const [a, b] = await pages(t, 2);
  await a.evaluate(() => store.enqueue(makeInput("original")));
  const upgraded = await b.evaluate(
    () =>
      new Promise((resolve, reject) => {
        const req = indexedDB.open("flower.offline-actions", 2);
        req.onupgradeneeded = () => req.result.createObjectStore("future");
        req.onblocked = () => reject(new Error("An old writer blocked the upgrade"));
        req.onerror = () => reject(req.error);
        req.onsuccess = () => {
          req.result.close();
          resolve(true);
        };
      }),
  );
  assert.equal(upgraded, true);
  await assert.rejects(
    a.evaluate(() => store.enqueue(makeInput("old writer"))),
    /Cannot open/,
  );
  const count = await b.evaluate(
    () =>
      new Promise((resolve) => {
        const req = indexedDB.open("flower.offline-actions", 2);
        req.onsuccess = () => {
          const db = req.result;
          const count = db.transaction("records").objectStore("records").count();
          count.onsuccess = () => {
            db.close();
            resolve(count.result);
          };
        };
      }),
  );
  assert.equal(count, 1);
});

test("record and page reads remain bounded as the journal grows", async (t) => {
  const [page] = await pages(t, 1);
  const counts = await page.evaluate(async () => {
    await Promise.all(Array.from({ length: 200 }, (_, i) => store.enqueue(makeInput(String(i)))));
    const old = IDBIndex.prototype.getAll;
    const cursor = IDBObjectStore.prototype.openCursor;
    let pageLimit,
      scans = 0;
    IDBIndex.prototype.getAll = function (range, n) {
      if (this.name === "page") pageLimit = n;
      return old.call(this, range, n);
    };
    IDBObjectStore.prototype.openCursor = function (...args) {
      scans++;
      return cursor.apply(this, args);
    };
    try {
      await store.enqueue(makeInput("new"));
      const a = await store.page("alice", { limit: 7 });
      const b = await store.page("alice", { limit: 7, after: a.next });
      return { pageLimit, scans, ids: [a.items[0].id, b.items[0].id], next: b.next };
    } finally {
      IDBIndex.prototype.getAll = old;
      IDBObjectStore.prototype.openCursor = cursor;
    }
  });
  assert.deepEqual(counts, { pageLimit: 8, scans: 0, ids: ["0", "7"], next: 14 });
});

test("explicit retirement of a nonexecuted refusal releases its lane", async (t) => {
  const [page] = await pages(t, 1);
  const x = await page.evaluate(async () => {
    const r = await store.enqueue(makeInput("one", { orderKey: "parcel" }));
    await store.enqueue(makeInput("two", { orderKey: "parcel" }));
    const sent = await claim(r, 100);
    const retire = (x) =>
      store.update(x, (current) => ({ ...current, status: "retired", reason: "operator-retired" }));
    let refused = false;
    try {
      await retire(sent);
    } catch {
      refused = true;
    }
    const blocked = await store.update(sent, (current) => ({
      ...current,
      status: "blocked",
      certainty: "not-executed",
      reason: "wrong_history",
    }));
    const held = (await store.due("alice", 1000, 10)).map((x) => x.id);
    const retired = await retire(blocked);
    const released = (await store.due("alice", 1000, 10)).map((x) => x.id);
    return {
      refused,
      held,
      released,
      final: retired.status,
      forgotten: await store.forget("alice", "one"),
    };
  });
  assert.deepEqual(x, {
    refused: true,
    held: [],
    released: ["two"],
    final: "retired",
    forgotten: true,
  });
});

test("intent IDs compare objects by members without rounding lost-precision wire numbers", async (t) => {
  const [page] = await pages(t, 1);
  const x = await page.evaluate(async () => {
    const gesture = {
      intentId: "tap",
      argsJson: '{"x":{"n":9007199254740993,"s":"n9007199254740993"},"other":2}',
    };
    const original = await store.enqueue(makeInput("one", gesture));
    const repeated = await store.enqueue(
      makeInput("two", {
        ...gesture,
        argsJson: '{"other":2,"x":{"s":"n9007199254740993","n":9007199254740993}}',
      }),
    );
    let conflicts = 0;
    for (const argsJson of [
      '{"other":2,"x":{"s":"n9007199254740993","n":9007199254740992}}',
      '{"other":2,"x":{"s":"n9007199254740993","n":"9007199254740993"}}',
    ]) {
      try {
        await store.enqueue(makeInput("three", { ...gesture, argsJson }));
      } catch (e) {
        if (e.message === "Action intent ID conflict") conflicts++;
      }
    }
    const distinct = await store.enqueue(
      makeInput("different-tap", { argsJson: gesture.argsJson }),
    );
    return {
      original: original.id,
      repeated: repeated.id,
      conflicts,
      distinct: distinct.id,
      wire: repeated.argsJson,
    };
  });
  assert.deepEqual(x, {
    original: "one",
    repeated: "one",
    conflicts: 2,
    distinct: "different-tap",
    wire: '{"x":{"n":9007199254740993,"s":"n9007199254740993"},"other":2}',
  });
});

test("Chromium disk quota rejects the local commit; restoring quota permits a new write", async (t) => {
  const [page] = await pages(t, 1);
  const cdp = await page.context().newCDPSession(page);
  const origin = new URL(page.url()).origin;
  await cdp.send("Storage.overrideQuotaForOrigin", { origin, quotaSize: 262144 });
  await page.evaluate(() => store.enqueue(makeInput("existing")));
  const failed = await page.evaluate(async () => {
    // Random characters resist the database's compression and stay under the SDK byte cap.
    const chars = [];
    for (let i = 0; i < 256; i++)
      chars.push(btoa(String.fromCharCode(...crypto.getRandomValues(new Uint8Array(32768)))));
    try {
      await store.enqueue(makeInput("denied", { argsJson: JSON.stringify(chars) }));
    } catch {
      return true;
    }
    return false;
  });
  assert.equal(failed, true);
  const rows = await page.evaluate(async () => (await store.page("alice")).items.map((x) => x.id));
  assert.deepEqual(rows, ["existing"]);
  await cdp.send("Storage.overrideQuotaForOrigin", { origin });
  assert.equal((await page.evaluate(() => store.enqueue(makeInput("restored")))).sequence, 2);
});

test("unavailable opening and aborted schema initialization both permit later recovery", async (t) => {
  const [page] = await pages(t, 1);
  const x = await page.evaluate(async () => {
    const original = IDBFactory.prototype.open;
    let openFailed = false,
      upgradeFailed = false;
    IDBFactory.prototype.open = () => {
      throw new DOMException("Test unavailable", "SecurityError");
    };
    try {
      await store.enqueue(makeInput("denied"));
    } catch {
      openFailed = true;
    }
    IDBFactory.prototype.open = function (...args) {
      const req = original.apply(this, args);
      req.addEventListener("upgradeneeded", () => req.transaction.abort());
      return req;
    };
    try {
      await store.enqueue(makeInput("upgrade"));
    } catch {
      upgradeFailed = true;
    }
    IDBFactory.prototype.open = original;
    const saved = await store.enqueue(makeInput("restored"));
    return {
      openFailed,
      upgradeFailed,
      sequence: saved.sequence,
      rows: (await store.page("alice")).items.map((x) => x.id),
    };
  });
  assert.deepEqual(x, { openFailed: true, upgradeFailed: true, sequence: 1, rows: ["restored"] });
});

test("a full per-scope allocation leaves room to cancel or claim its existing intents", async (t) => {
  const [page] = await pages(t, 1);
  const x = await page.evaluate(async () => {
    const { actionLimits } = await import("/sdk/action-store.js");
    await store.remember("alice", source);
    const a = await store.enqueue(makeInput("one"));
    const b = await store.enqueue(makeInput("two"));
    const allocated = await new Promise((resolve) => {
      const req = indexedDB.open("flower.offline-actions");
      req.onsuccess = () => {
        const db = req.result;
        const m = db.transaction("scopes").objectStore("scopes").get("alice");
        m.onsuccess = () => {
          db.close();
          resolve(m.result.bytes);
        };
      };
    });
    actionLimits.bytes = allocated;
    let full = false,
      oversized = false;
    try {
      await store.enqueue(makeInput("three"));
    } catch (e) {
      full = e.message === "Action journal limit reached";
    }
    const sent = await claim(a, 5000);
    try {
      await store.update(sent, (r) => ({
        ...r,
        status: "confirmed",
        certainty: "decided",
        receipt: {
          state: "confirmed",
          uncertain: false,
          reason: "server_receipt",
          metadata: { revision: 1n, position: 1n },
          value: "x".repeat(8192),
        },
      }));
    } catch (e) {
      oversized = e.message === "Action journal limit reached";
    }
    const stillSent = await store.get("alice", "one");
    const cancelled = await store.update(b, (r) => ({
      ...r,
      status: "cancelled",
      reason: "cancelled_locally",
    }));
    const freed = await store.forget("alice", "two");
    return {
      full,
      oversized,
      sent: sent.key === stillSent.key && stillSent.generation === sent.generation,
      cancelled: cancelled.status,
      freed,
    };
  });
  assert.deepEqual(x, {
    full: true,
    oversized: true,
    sent: true,
    cancelled: "cancelled",
    freed: true,
  });
});

test("competing tabs share four dispatch slots and recover expired owners without a scan", async (t) => {
  const tabs = await pages(t, 3);
  const rows = await tabs[0].evaluate(async () => {
    const rows = [];
    for (let i = 0; i < 6; i++) rows.push(await store.enqueue(makeInput(String(i))));
    return rows;
  });
  const until = Date.now() + 60_000;
  const claims = await Promise.all(
    rows.map((row, i) =>
      tabs[i % tabs.length].evaluate(({ row, until }) => claim(row, until), { row, until }),
    ),
  );
  const live = claims.filter(Boolean);
  assert.equal(live.length, 4);
  const waiting = rows.filter((_, i) => !claims[i]);
  await tabs[0].evaluate((r) => finish(r), live[0]);
  const replacement = await tabs[2].evaluate(({ row, until }) => claim(row, until), {
    row: waiting[0],
    until,
  });
  assert.equal(replacement.status, "sending");
  assert.equal(
    await tabs[2].evaluate(({ row, until }) => claim(row, until), { row: waiting[1], until }),
    undefined,
  );
  const afterExpiry = await tabs[1].evaluate(
    async ({ row, until }) => {
      const now = Date.now;
      Date.now = () => until + 1;
      try {
        return await claim(row, until + 1000);
      } finally {
        Date.now = now;
      }
    },
    { row: waiting[1], until },
  );
  assert.equal(afterExpiry.status, "sending");
  // Expiration only made a slot available. Every suspended owner still carries
  // its previously claimed key and the committed uncertainty marker.
  const held = await tabs[0].evaluate(({ scope, id }) => store.get(scope, id), live[1]);
  assert.equal(held.certainty, "unknown");
  assert.equal(held.key, live[1].key);
});

test("late gate clears and shorter failures cannot replace newer persisted advice", async (t) => {
  const [a, b] = await pages(t, 2);
  const now = Date.now();
  const candidate = await a.evaluate(() =>
    store.enqueue(makeInput("late-claim", { scope: "scope" })),
  );
  const first = { reason: "authorization_wait", nextAt: now + 50_000, failures: 1 };
  const hard = { reason: "retry_after", nextAt: now + 100_000, failures: 2 };
  await a.evaluate((g) => store.setGate("scope", g), first);
  const read = await a.evaluate(() => store.gate("scope"));
  await b.evaluate((g) => store.setGate("scope", g), hard);
  await a.evaluate((g) => store.setGate("scope", undefined, undefined, g), read);
  await a.evaluate((g) => store.setGate("scope", g), first);
  assert.deepEqual(await a.evaluate(() => store.gate("scope")), hard);
  assert.equal(await a.evaluate((row) => claim(row, Date.now() + 8000), candidate), undefined);
  const longer = { reason: "authorization_wait", nextAt: now + 150_000, failures: 3 };
  await a.evaluate((g) => store.setGate("scope", g), longer);
  const retained = await b.evaluate(() => store.gate("scope"));
  assert.deepEqual(retained, { ...longer, reason: "retry_after" });
  await b.evaluate((g) => store.setGate("scope", undefined, undefined, g), retained);
  assert.equal(await b.evaluate(() => store.gate("scope")), undefined);
  assert.equal(
    (await a.evaluate((row) => claim(row, Date.now() + 8000), candidate)).status,
    "sending",
  );
});
