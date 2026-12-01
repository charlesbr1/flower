import assert from "node:assert/strict";
import test from "node:test";
import { chromium } from "playwright-core";
import { harness } from "./harness.mjs";

test(
  "IndexedDB bounds cached views and fences old writers across connections",
  { timeout: 45_000 },
  async (t) => {
    const proxy = await harness(t);
    const browser = await chromium.launch({ executablePath: process.env.CHROME_BIN });
    t.after(() => browser.close());
    const context = await browser.newContext();
    const a = await context.newPage();
    const b = await context.newPage();
    for (const page of [a, b]) await page.goto(proxy.url);

    const first = await a.evaluate(async () => {
      const { offlineStore } = await import("/sdk/offline-store.js");
      const lease = await offlineStore.claim("alice", "route");
      const view = {
        confirmedAt: 1,
        snapshot: {
          value: null,
          revision: 18446744073709551615n,
          id: 9223372036854775808n,
          history: { group: "route", incarnation: "18446744073709551615" },
          reset: true,
        },
      };
      await offlineStore.save(lease, view);
      return { lease, view };
    });
    assert.deepEqual(
      await b.evaluate(async (lease) => {
        const { offlineStore } = await import("/sdk/offline-store.js");
        return offlineStore.read(lease);
      }, first.lease),
      first.view,
    );

    // The stale tab keeps its lease. Re-admitting the same user and view must
    // create a distinct generation, even if the old tab missed every notification.
    const second = await b.evaluate(async (lease) => {
      const { offlineStore } = await import("/sdk/offline-store.js");
      await offlineStore.invalidateScope("alice");
      return offlineStore.claim("alice", lease.key);
    }, first.lease);
    assert.notDeepEqual(first.lease, second);
    assert.deepEqual(
      await a.evaluate(async ({ lease, view }) => {
        const { offlineStore, StaleView } = await import("/sdk/offline-store.js");
        let effects = 0;
        async function stale(operation) {
          try {
            await operation();
            return false;
          } catch (error) {
            return error instanceof StaleView;
          }
        }
        return {
          readRejected: await stale(() => offlineStore.read(lease)),
          saveRejected: await stale(() => offlineStore.save(lease, view)),
          current: await offlineStore.ifCurrent(lease, () => effects++),
          clearedScope: await offlineStore.invalidateScope("alice", lease),
          clearedView: await offlineStore.invalidateView(lease),
          effects,
        };
      }, first),
      {
        readRejected: true,
        saveRejected: true,
        current: false,
        clearedScope: false,
        clearedView: false,
        effects: 0,
      },
    );

    const bounds = await b.evaluate(async (second) => {
      const { offlineStore } = await import("/sdk/offline-store.js");
      const held = await offlineStore.claim("karim", "0");
      const created = [];
      for (let i = 0; i < 65; i++) {
        const lease = await offlineStore.claim("karim", String(i));
        await offlineStore.save(lease, {
          snapshot: { value: i, revision: BigInt(i), reset: true },
          confirmedAt: i,
        });
        created.push(lease);
      }
      const views = await Promise.all(created.map((lease) => offlineStore.read(lease)));
      // No snapshot eviction can turn a valid active watch into a revoked watch.
      const allAdmitted = (
        await Promise.all(created.map((lease) => offlineStore.current(lease)))
      ).every(Boolean);
      // Admission also bounds keys visited while offline; clearing one scope frees its slots.
      await Promise.all(
        Array.from({ length: 446 }, (_, i) => offlineStore.claim("empty", String(i))),
      );
      let full = false;
      try {
        await offlineStore.claim("overflow", "extra");
      } catch (error) {
        full = error.message.includes("limit");
      }
      await offlineStore.invalidateScope("empty");
      const admitted = await offlineStore.claim("overflow", "extra");
      const oldest = await offlineStore.read(held);
      // The newly written key sorts first among confirmations tied at 1.
      await offlineStore.save(held, {
        snapshot: { value: "returned", revision: 1n, reset: true },
        confirmedAt: 1,
      });
      return {
        count: views.filter(Boolean).length,
        oldest,
        newest: views.at(-1)?.snapshot.value,
        keptOnTie: (await offlineStore.read(held))?.snapshot.value,
        allAdmitted,
        full,
        released: await offlineStore.current(admitted),
        otherScopeValid: await offlineStore.current(second),
      };
    }, second);
    assert.deepEqual(bounds, {
      count: 64,
      oldest: undefined,
      newest: 64,
      keptOnTie: "returned",
      allAdmitted: true,
      full: true,
      released: true,
      otherScopeValid: true,
    });

    // Both connections have valid leases. A late ordinary snapshot in the
    // same history must not replace a higher confirmed revision on disk.
    async function save(page, revision, incarnation, reset, resetBaseline = false) {
      return page.evaluate(
        async ({ lease, revision, incarnation, reset, resetBaseline }) => {
          const { offlineStore } = await import("/sdk/offline-store.js");
          const stored = await offlineStore.save(
            lease,
            {
              snapshot: {
                value: revision.toString(),
                revision,
                reset,
                history: { group: "group", incarnation },
              },
              confirmedAt: Date.now(),
            },
            resetBaseline,
          );
          return [stored, (await offlineStore.read(lease)).snapshot.revision];
        },
        { lease: second, revision, incarnation, reset, resetBaseline },
      );
    }
    const high = 18446744073709551615n;
    assert.deepEqual(await save(b, high, "7", true), [true, high]);
    assert.deepEqual(await save(a, high - 1n, "7", false), [false, high]);
    assert.deepEqual(await save(a, 3n, "7", false, true), [true, 3n]);
    assert.deepEqual(await save(a, 2n, "7", true), [true, 2n]);
    assert.deepEqual(await save(b, 1n, "8", true), [true, 1n]);
    // The old tab wakes after the other tab's reset. Even a numerically higher
    // ordinary frame from the retired history cannot restore its rows.
    assert.deepEqual(await save(a, high, "7", false), [false, 1n]);
    assert.deepEqual(await save(b, 0n, "9", false, true), [true, 0n]);

    const validation = await b.evaluate(async (lease) => {
      const { offlineStore } = await import("/sdk/offline-store.js");
      const db = await new Promise((resolve, reject) => {
        const req = indexedDB.open("flower.offline-views");
        req.onsuccess = () => resolve(req.result);
        req.onerror = () => reject(req.error);
      });
      try {
        const good = {
          confirmedAt: 12,
          snapshot: {
            value: null,
            revision: 0n,
            reset: true,
            history: { group: "g", incarnation: "1" },
          },
        };
        async function replace(record) {
          await new Promise((resolve, reject) => {
            const tx = db.transaction("views", "readwrite");
            tx.objectStore("views").put(record, [lease.scope, lease.key]);
            tx.oncomplete = resolve;
            tx.onabort = () => reject(tx.error);
          });
          return offlineStore.read(lease);
        }
        const invalid = [
          { ...good, confirmedAt: 8_640_000_000_000_001 },
          { ...good, snapshot: { ...good.snapshot, revision: -1n } },
          { ...good, snapshot: { ...good.snapshot, id: 2n ** 64n } },
          { ...good, snapshot: { ...good.snapshot, history: { group: "", incarnation: "1" } } },
          { ...good, snapshot: { ...good.snapshot, history: { group: "g", incarnation: "01" } } },
        ];
        for (const entry of invalid) {
          if ((await replace(entry)) !== undefined) return false;
        }
        const stripped = await replace({
          ...good,
          extra: "unexpected",
          snapshot: { ...good.snapshot, extra: "unexpected" },
        });
        // A valid envelope with an absent/incompatible lease still belongs to
        // its former generation. Re-admission must start without that payload.
        for (const metadata of [undefined, { generation: "" }]) {
          await new Promise((resolve, reject) => {
            const tx = db.transaction(["views", "leases"], "readwrite");
            const key = [lease.scope, lease.key];
            const leases = tx.objectStore("leases");
            if (metadata) leases.put(metadata, key);
            else leases.delete(key);
            tx.objectStore("views").put(good, key);
            tx.oncomplete = resolve;
            tx.onabort = () => reject(tx.error);
          });
          const fresh = await offlineStore.claim(lease.scope, lease.key);
          if (!fresh.generation || (await offlineStore.read(fresh)) !== undefined) return false;
        }
        // A missing confirmation timestamp has no index entry. Even a cache
        // full of these incompatible rows must admit and retain new snapshots.
        await new Promise((resolve, reject) => {
          const tx = db.transaction("views", "readwrite");
          const views = tx.objectStore("views");
          views.clear();
          for (let i = 0; i < 64; i++)
            views.put({ snapshot: good.snapshot }, ["broken", String(i)]);
          tx.oncomplete = resolve;
          tx.onabort = () => reject(tx.error);
        });
        for (const key of ["one", "two"]) {
          const fresh = await offlineStore.claim("healthy", key);
          await offlineStore.save(fresh, good);
        }
        const retained = await offlineStore.read(await offlineStore.claim("healthy", "one"));
        if (!retained) return false;
        return (
          stripped?.snapshot.value === null &&
          !("extra" in stripped) &&
          !("extra" in stripped.snapshot)
        );
      } finally {
        db.close();
      }
    }, second);
    assert.equal(validation, true, "Only valid cached SDK metadata may be restored");
  },
);

test(
  "failed erasures survive reopen and only revoke the intended generations",
  { timeout: 45_000 },
  async (t) => {
    const proxy = await harness(t);
    const browser = await chromium.launch({ executablePath: process.env.CHROME_BIN });
    t.after(() => browser.close());
    const context = await browser.newContext();
    async function tab() {
      const page = await context.newPage();
      await page.goto(proxy.url);
      await page.evaluate(async () => {
        const { offlineStore, StaleView } = await import("/sdk/offline-store.js");
        window.store = offlineStore;
        window.StaleView = StaleView;
        const transaction = IDBDatabase.prototype.transaction;
        window.outage = (enabled) => {
          IDBDatabase.prototype.transaction = enabled
            ? function (stores, mode, options) {
                if (mode === "readwrite")
                  throw new DOMException("Temporary erase failure", "UnknownError");
                return transaction.call(this, stores, mode, options);
              }
            : transaction;
        };
      });
      return page;
    }
    const offline = await tab();
    const other = await tab();
    const leases = await offline.evaluate(async () => {
      const alice = await store.claim("a", "route-v1");
      const sibling = await store.claim("a", "route-v2");
      const otherAccount = await store.claim("b", "route-v1");
      for (const lease of [alice, sibling, otherAccount]) {
        await store.save(lease, {
          snapshot: { value: "previous", revision: 1n, reset: true },
          confirmedAt: 12,
        });
      }
      window.outage(true);
      return { alice, sibling, otherAccount };
    });
    const { alice, sibling, otherAccount } = leases;
    await assert.rejects(
      offline.evaluate((lease) => store.invalidateView(lease), alice),
      /Temporary erase failure/,
    );
    const checks = await other.evaluate(async ({ alice, sibling, otherAccount }) => {
      async function stale(operation) {
        try {
          await operation();
          return false;
        } catch (error) {
          return error instanceof window.StaleView;
        }
      }
      return {
        blocked: !(await store.current(alice)),
        blockedDelivery: !(await store.ifCurrent(alice, () => {
          throw new Error("Delivered old value");
        })),
        blockedRead: await stale(() => store.read(alice)),
        blockedWrite: await stale(() =>
          store.save(alice, {
            snapshot: { value: "late", revision: 2n, reset: false },
            confirmedAt: 13,
          }),
        ),
        sibling: (await store.read(sibling)).snapshot.value,
        other: (await store.read(otherAccount)).snapshot.value,
      };
    }, leases);
    assert.deepEqual(checks, {
      blocked: true,
      blockedDelivery: true,
      blockedRead: true,
      blockedWrite: true,
      sibling: "previous",
      other: "previous",
    });
    await offline.close();
    const fresh = await tab();
    const next = await fresh.evaluate((lease) => store.claim(lease.scope, lease.key), alice);
    assert.notDeepEqual(next, alice);
    assert.equal(await fresh.evaluate((lease) => store.read(lease), next), undefined);
    assert.equal(await fresh.evaluate(() => localStorage.length), 0);

    // The issuer of a delayed scope-change error was signed out and re-admitted.
    // Restoring its queued conditional erase must leave both new and sibling views intact.
    await other.evaluate(() => window.outage(true));
    await assert.rejects(
      other.evaluate((lease) => store.invalidateScope(lease.scope, lease), alice),
      /Temporary erase failure/,
    );
    assert.deepEqual(
      await fresh.evaluate((lease) => store.claim(lease.scope, lease.key), sibling),
      sibling,
    );
    assert.equal(await fresh.evaluate((lease) => store.current(lease), next), true);

    // A watch that started without IndexedDB can later receive a real denial.
    assert.equal(
      await other.evaluate(() => store.invalidateUnleased("a", "route-v1", () => false)),
      false,
    );
    assert.equal(await fresh.evaluate(() => localStorage.length), 0);
    await assert.rejects(
      other.evaluate(() => store.invalidateUnleased("a", "route-v1", () => true)),
      /Temporary erase failure/,
    );
    const reacquired = await fresh.evaluate(() => store.claim("a", "route-v1"));
    assert.equal(await fresh.evaluate((lease) => store.current(lease), next), false);
    assert.equal(await fresh.evaluate((lease) => store.current(lease), sibling), true);

    // Two failed operations share the same issuing lease. Replaying a narrow
    // denial must not remove the guard before the whole-scope erase is evaluated.
    await assert.rejects(
      other.evaluate((lease) => store.invalidateView(lease), sibling),
      /Temporary erase failure/,
    );
    await assert.rejects(
      other.evaluate((lease) => store.invalidateScope(lease.scope, lease), sibling),
      /Temporary erase failure/,
    );
    // Race two admissions after the earlier pages have shut down.
    await other.close();
    const another = await tab();
    const recovered = await Promise.all(
      [fresh, another].map((page) => page.evaluate(() => store.claim("a", "route-v2"))),
    );
    assert.deepEqual(recovered[0], recovered[1]);
    assert.notDeepEqual(recovered[0], sibling);
    assert.equal(await fresh.evaluate((lease) => store.current(lease), reacquired), false);
    assert.equal(await fresh.evaluate((lease) => store.read(lease), recovered[0]), undefined);
    assert.equal(await fresh.evaluate((lease) => store.current(lease), otherAccount), true);
    assert.equal(await fresh.evaluate(() => localStorage.length), 0);
  },
);

test(
  "v2 discards ambiguous v1 origins and preserves known deployment prefixes",
  { timeout: 45_000 },
  async (t) => {
    const proxy = await harness(t);
    const browser = await chromium.launch({ executablePath: process.env.CHROME_BIN });
    t.after(() => browser.close());
    const page = await browser.newPage();
    await page.goto(proxy.url);
    const observed = await page.evaluate(async () => {
      const name = "flower.offline-views";
      const journal = "flower.offline-pending-erasures.v1";
      const identity = { account: "a", organization: "garden" };
      const scope = (prefix) =>
        JSON.stringify([location.origin + prefix, "db", "tasks", "a", "garden"]);
      const lease = (prefix, key = "route") => ({
        scope: scope(prefix),
        key,
        generation: `gen:${prefix}:${key}`,
      });
      const old = lease("");
      const mount = lease("/a");
      // The v1 SDK removed exactly one trailing slash. This is the "//" mount.
      const double = lease("/");
      const denied = lease("/a", "denied");
      const saved = (value) => ({
        confirmedAt: 12,
        snapshot: { revision: 1n, reset: true, value },
      });
      function request(req) {
        return new Promise((resolve, reject) => {
          req.onsuccess = () => resolve(req.result);
          req.onerror = () => reject(req.error);
        });
      }
      const opening = indexedDB.open(name, 1);
      opening.onupgradeneeded = () => {
        opening.result.createObjectStore("leases");
        opening.result.createObjectStore("views").createIndex("confirmations", "confirmedAt");
      };
      const previous = await request(opening);
      await new Promise((resolve, reject) => {
        const tx = previous.transaction(["leases", "views"], "readwrite");
        for (const [seed, label] of [
          [old, "ambiguous"],
          [mount, "north"],
          [double, "double-slash"],
          [denied, "revoked"],
        ]) {
          const id = [seed.scope, seed.key];
          tx.objectStore("leases").add({ generation: seed.generation }, id);
          tx.objectStore("views").add(saved(label), id);
        }
        tx.oncomplete = resolve;
        tx.onabort = () => reject(tx.error);
      });
      previous.close();
      const prefixIntent = {
        id: "keep",
        scope: denied.scope,
        key: denied.key,
        guard: { key: denied.key, generation: denied.generation },
      };
      const stale = Array.from({ length: 63 }, (_, i) => ({
        id: `purge-${i}`,
        scope: old.scope,
        key: i === 0 ? undefined : String(i),
      }));
      localStorage.setItem(journal, JSON.stringify([...stale, prefixIntent]));

      const { scopeKey } = await import("/sdk/offline-key.js");
      const { offlineStore, StaleView } = await import("/sdk/offline-store.js");
      const currentScope = (path) =>
        scopeKey(new URL(location.origin + path), "db", "tasks", identity);
      const root = await offlineStore.claim(currentScope("/"), "route");
      const empty = (await offlineStore.read(root)) === undefined;
      const migrated = await request(indexedDB.open(name));
      const tx = migrated.transaction(["leases", "views"]);
      const lists = await Promise.all(
        ["leases", "views"].map((s) => request(tx.objectStore(s).getAllKeys())),
      );
      const removed = lists.every((keys) => keys.every(([s]) => s !== old.scope));
      const version = migrated.version;
      migrated.close();
      let fenced = false;
      try {
        await offlineStore.save(old, saved("old tab"));
      } catch (error) {
        fenced = error instanceof StaleView;
      }
      const retained = [];
      for (const path of ["/a/", "//"]) {
        const held = await offlineStore.claim(currentScope(path), "route");
        retained.push([held.generation, (await offlineStore.read(held))?.snapshot.value]);
      }
      // With a full v1 journal, the next failed erase still has room. The
      // pending denial for a valid prefix must survive exactly as originally recorded.
      const unrelated = currentScope("/b/");
      const original = IDBDatabase.prototype.transaction;
      IDBDatabase.prototype.transaction = () => {
        throw new Error("forced temporary outage");
      };
      let queued = false;
      try {
        await offlineStore.invalidateScope(unrelated);
      } catch (error) {
        queued = error.message === "forced temporary outage";
      } finally {
        IDBDatabase.prototype.transaction = original;
      }
      const remaining = JSON.parse(localStorage.getItem(journal));
      const preservedIntent =
        remaining.length === 2 &&
        JSON.stringify(remaining[0]) === JSON.stringify(prefixIntent) &&
        remaining[1].scope === unrelated;
      // A disconnected v1 tab can queue an unconditional origin-wide intent late.
      await offlineStore.save(root, saved("current root"));
      localStorage.setItem(
        journal,
        JSON.stringify([...remaining, { id: "late-old", scope: old.scope }]),
      );
      const reopened = await offlineStore.claim(currentScope("/"), "route");
      const safeRoot = (await offlineStore.read(reopened))?.snapshot.value;
      const newDenied = await offlineStore.claim(denied.scope, denied.key);
      const prefixErased =
        newDenied.generation !== denied.generation &&
        (await offlineStore.read(newDenied)) === undefined;
      return {
        empty,
        removed,
        version,
        fenced,
        retained,
        queued,
        preservedIntent,
        safeRoot,
        prefixErased,
      };
    });
    assert.deepEqual(observed, {
      empty: true,
      removed: true,
      version: 2,
      fenced: true,
      retained: [
        ["gen:/a:route", "north"],
        ["gen:/:route", "double-slash"],
      ],
      queued: true,
      preservedIntent: true,
      safeRoot: "current root",
      prefixErased: true,
    });
  },
);

test(
  "an inaccessible erasure journal cannot disclose a denied view or prevent physical logout",
  { timeout: 45_000 },
  async (t) => {
    const proxy = await harness(t);
    const browser = await chromium.launch({ executablePath: process.env.CHROME_BIN });
    t.after(() => browser.close());
    const page = await browser.newPage();
    await page.goto(proxy.url);
    const result = await page.evaluate(async () => {
      const { offlineStore: store } = await import("/sdk/offline-store.js");
      const denied = await store.claim("a", "route");
      const sibling = await store.claim("a", "list");
      const other = await store.claim("b", "route");
      const entry = {
        confirmedAt: 12,
        snapshot: { value: "previously authorized", revision: 1n, reset: true },
      };
      for (const lease of [denied, sibling, other]) await store.save(lease, entry);
      const original = IDBDatabase.prototype.transaction;
      IDBDatabase.prototype.transaction = () => {
        throw new DOMException("IDB unavailable", "UnknownError");
      };
      try {
        await store.invalidateScope("a", denied);
        throw new Error("Missing failed erase");
      } catch (error) {
        if (error.name !== "UnknownError") throw error;
      } finally {
        IDBDatabase.prototype.transaction = original;
      }

      async function blocked(op) {
        try {
          await op();
          return false;
        } catch {
          return true;
        }
      }
      const storage = Object.getOwnPropertyDescriptor(window, "localStorage");
      Object.defineProperty(window, "localStorage", {
        configurable: true,
        get() {
          throw new DOMException("Web Storage denied", "SecurityError");
        },
      });
      let noCache;
      let narrow;
      try {
        noCache =
          (await blocked(() => store.claim(sibling.scope, sibling.key))) &&
          (await blocked(() => store.read(sibling))) &&
          (await blocked(() => store.save(sibling, entry)));
        // Also deny the issuing view while the earlier, broader intent is unreadable.
        narrow = await store.invalidateView(denied);
      } finally {
        Object.defineProperty(window, "localStorage", storage);
      }

      // Some browsers expose the Storage object but reject individual operations.
      const getItem = Storage.prototype.getItem;
      Storage.prototype.getItem = () => {
        throw new DOMException("Web Storage denied", "SecurityError");
      };
      let loggedOut;
      try {
        loggedOut = await store.invalidateScope("b");
      } finally {
        Storage.prototype.getItem = getItem;
      }

      const remaining = await new Promise((resolve, reject) => {
        const open = indexedDB.open("flower.offline-views");
        open.onerror = () => reject(open.error);
        open.onsuccess = () => {
          const db = open.result;
          const tx = db.transaction("views");
          const keys = tx.objectStore("views").getAllKeys();
          tx.oncomplete = () => {
            db.close();
            resolve(keys.result);
          };
          tx.onabort = () => {
            db.close();
            reject(tx.error);
          };
        };
      });
      const newSibling = await store.claim(sibling.scope, sibling.key);
      return {
        noCache,
        narrow,
        loggedOut,
        remaining,
        earlierScopeErased:
          newSibling.generation !== sibling.generation &&
          (await store.read(newSibling)) === undefined,
      };
    });
    assert.deepEqual(result, {
      noCache: true,
      narrow: true,
      loggedOut: true,
      remaining: [["a", "list"]],
      earlierScopeErased: true,
    });
  },
);

test(
  "a timeout racing committed deletion observes the IndexedDB outcome",
  { timeout: 45_000 },
  async (t) => {
    const proxy = await harness(t);
    const browser = await chromium.launch({ executablePath: process.env.CHROME_BIN });
    t.after(() => browser.close());
    const page = await browser.newPage();
    await page.goto(proxy.url);
    const queued = await page.evaluate(async () => {
      const { offlineStore: store } = await import("/sdk/offline-store.js");
      await store.claim("a", "route");
      const completed = Promise.withResolvers();
      const descriptor = Object.getOwnPropertyDescriptor(IDBTransaction.prototype, "oncomplete");
      Object.defineProperty(IDBTransaction.prototype, "oncomplete", {
        ...descriptor,
        set(callback) {
          descriptor.set.call(this, (event) => completed.resolve(() => callback.call(this, event)));
        },
      });
      const set = window.setTimeout;
      let expire;
      window.setTimeout = (fn, delay, ...args) => {
        if (delay === 5000) expire = fn;
        return set(fn, delay, ...args);
      };
      try {
        const erase = store.invalidateScope("a");
        // The database has committed, but the SDK's completion notification was delayed.
        const notify = await completed.promise;
        expire();
        notify();
        await erase;
        return localStorage.getItem("flower.offline-pending-erasures.v1");
      } finally {
        window.setTimeout = set;
        Object.defineProperty(IDBTransaction.prototype, "oncomplete", descriptor);
      }
    });
    assert.equal(queued, null);
  },
);

test(
  "an unknown erasure blocks cached data and still permits online views",
  { timeout: 15_000 },
  async (t) => {
    const proxy = await harness(t);
    const browser = await chromium.launch({ executablePath: process.env.CHROME_BIN });
    t.after(() => browser.close());
    const page = await browser.newPage();
    await page.goto(proxy.url);
    const result = await page.evaluate(async () => {
      const { offlineStore } = await import("/sdk/offline-store.js");
      const { startOfflineWatch } = await import("/sdk/offline-watch.js");
      const lease = await offlineStore.claim("Alice", "routes");
      await offlineStore.save(lease, {
        confirmedAt: 1,
        snapshot: { value: "private cached route", revision: 1n, reset: true },
      });
      const journal = "flower.offline-pending-erasures.v1";
      const unknown = JSON.stringify([{ scope: "Alice", id: "1", guard: { key: "routes" } }]);
      localStorage.setItem(journal, unknown);
      const initial = Promise.withResolvers();
      const confirmed = Promise.withResolvers();
      const states = [];
      let stream;
      const watch = startOfflineWatch(
        "Alice",
        "routes",
        new AbortController().signal,
        (callbacks) => {
          stream = callbacks;
          return { cancel() {} };
        },
        {
          scope: { account: "Alice" },
          version: "1",
          onState(state) {
            states.push([state.kind, state.snapshot?.value ?? null]);
            initial.resolve();
            if (state.kind === "confirmed") confirmed.resolve();
          },
        },
      );
      await initial.promise;
      stream.onSnapshot({ value: "fresh online route", revision: 2n, reset: true });
      await confirmed.promise;
      watch.cancel();
      return { states, preserved: localStorage.getItem(journal) === unknown };
    });
    assert.deepEqual(result, {
      states: [
        ["empty", null],
        ["confirmed", "fresh online route"],
      ],
      preserved: true,
    });
  },
);
