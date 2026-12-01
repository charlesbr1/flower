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
    assert.deepEqual(await save(b, 1n, "8", false), [true, 1n]);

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
