import assert from "node:assert/strict";
import { once } from "node:events";
import { readFile } from "node:fs/promises";
import { createServer, request } from "node:http";

// Serve the installed tarball on the application origin and proxy Flower API calls.
// Closing a watch socket affects A alone: B's calls still reach Flower.
export async function harness(t) {
  const entry = new URL(process.env.FLOWER_TEST_ENTRY);
  const calls = new Set();
  const streams = new Set();
  let disconnected = false;
  let offline = false;
  let attempts = 0;
  const server = createServer(async (req, res) => {
    if (req.url === "/") {
      res
        .writeHead(200, { "content-type": "text/html" })
        .end("<!doctype html><title>SDK test</title>");
      return;
    }
    if (/^\/sdk\/[\w-]+\.js$/.test(req.url)) {
      try {
        const source = req.url === "/sdk/index.js" ? entry : new URL(req.url.slice(5), entry);
        const js = await readFile(source);
        res.writeHead(200, { "content-type": "text/javascript" }).end(js);
      } catch {
        res.writeHead(404).end();
      }
      return;
    }
    // The root and /a are served by the first node, /b by an independent one.
    const api = /^\/(?:(a|b)\/)?(v1\/(query|mutate|watch))$/.exec(req.url);
    if (!api) {
      res.writeHead(404).end();
      return;
    }
    if (offline) {
      res.destroy();
      return;
    }
    const [, mount, path, operation] = api;
    const watch = operation === "watch";
    if (watch) {
      attempts++;
      if (disconnected) {
        res.destroy();
        return;
      }
    }
    // The API can go offline before Flower has sent any response headers.
    calls.add(res);
    const upstream = request(
      new URL(
        path,
        mount === "b" ? process.env.FLOWER_SECONDARY_ENDPOINT : process.env.FLOWER_ENDPOINT,
      ),
      {
        method: req.method,
        headers: { "content-type": "application/json", accept: req.headers.accept ?? "*/*" },
      },
      (reply) => {
        res.writeHead(reply.statusCode, reply.headers);
        if (watch && reply.statusCode === 200) streams.add(res);
        reply.on("error", () => res.destroy());
        reply.pipe(res);
      },
    );
    upstream.on("error", () => res.destroy());
    res.on("close", () => {
      calls.delete(res);
      streams.delete(res);
      upstream.destroy();
    });
    req.pipe(upstream);
  });
  const closed = once(server, "close");
  t.after(() => {
    server.closeAllConnections();
    server.close();
    return closed;
  });
  server.listen(0, "127.0.0.1");
  await once(server, "listening");
  return {
    url: `http://127.0.0.1:${server.address().port}`,
    offline(value) {
      offline = value;
      if (offline) for (const response of calls) response.destroy();
    },
    disconnect() {
      assert.equal(streams.size, 1);
      disconnected = true;
      for (const stream of streams) stream.destroy();
    },
    reconnect() {
      disconnected = false;
    },
    closed() {
      assert.equal(streams.size, 1);
      return once([...streams][0], "close", { signal: AbortSignal.timeout(10_000) });
    },
    get attempts() {
      return attempts;
    },
  };
}
