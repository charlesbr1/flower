import assert from "node:assert/strict";
import test from "node:test";
import { chromium } from "playwright-core";
import { harness } from "./harness.mjs";

test(
  "a closing logout tab still fences a pending admission and an idle screen",
  { timeout: 30_000 },
  async (t) => {
    const proxy = await harness(t);
    const browser = await chromium.launch({ executablePath: process.env.CHROME_BIN });
    t.after(() => browser.close());
    const context = await browser.newContext();
    context.setDefaultTimeout(5000);
    const [idle, pending, eraser] = await Promise.all(
      Array.from({ length: 3 }, () => context.newPage()),
    );
    for (const page of [idle, pending, eraser]) {
      await page.goto(proxy.url);
      await page.evaluate(async () => {
        const { createClient } = await import("/sdk/index.js");
        window.sent = 0;
        window.states = [];
        window.scope = { account: "active-driver" };
        window.client = createClient({
          endpoint: location.origin,
          db: "db",
          module: "routes",
          async fetch() {
            window.sent++;
            return new Response(
              new ReadableStream({
                start(out) {
                  out.enqueue(
                    new TextEncoder().encode(
                      'event: snapshot\ndata: {"value":["parcel"],"revision":1}\n\n',
                    ),
                  );
                },
              }),
              { headers: { "content-type": "text/event-stream" } },
            );
          },
        });
        window.openView = () =>
          window.client.watchOffline(
            "mine",
            {},
            {
              scope: window.scope,
              version: "1",
              onState: (state) => window.states.push(state.kind),
            },
          );
      });
    }
    await idle.evaluate(() => {
      window.openView();
    });
    await idle.waitForFunction(() => window.states.includes("confirmed"));
    await pending.evaluate(() => {
      const queue = navigator.locks.request.bind(navigator.locks);
      const gate = new Promise((resolve) => {
        window.release = resolve;
      });
      navigator.locks.request = async (name, options, grant) => {
        if (options.mode === "shared") await gate;
        return queue(name, options, grant);
      };
      window.openView();
    });
    await eraser.evaluate(async () => {
      const { offlineStore } = await import("/sdk/offline-store.js");
      const erase = offlineStore.invalidateScope.bind(offlineStore);
      offlineStore.invalidateScope = async (...args) => {
        await erase(...args);
        window.committed = true;
        // The renderer disappears before the adapter can perform any post-commit work.
        return new Promise(() => {});
      };
      void window.client.invalidateOfflineScope(window.scope);
    });
    await eraser.waitForFunction(() => window.committed);
    await eraser.close();
    await pending.evaluate(() => window.release());
    await pending.waitForFunction(() => window.states.length > 0);
    assert.deepEqual(await pending.evaluate(() => [window.sent, window.states]), [0, ["empty"]]);
    await idle.waitForFunction(() => window.states.at(-1) === "empty");
    assert.equal(await idle.evaluate(() => window.sent), 1);
  },
);
