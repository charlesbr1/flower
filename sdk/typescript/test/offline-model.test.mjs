import assert from "node:assert/strict";
import test from "node:test";
import { defaultOfflineModelBytes, loadOfflineModel } from "../dist/index.js";
import { deliveryDefaults, deliverySettings } from "../dist/mark-delivered.js";

test("delivery settings are validated before opening a login", () => {
  assert.deepEqual(deliverySettings({}), deliveryDefaults);
  for (const key of Object.keys(deliveryDefaults)) {
    assert.equal(deliverySettings({ [key]: 128 })[key], 128);
    for (const invalid of [-1, 0, 0.1, null, NaN, "1", Infinity]) {
      assert.throws(() => deliverySettings({ [key]: invalid }), RangeError);
    }
  }
  assert.throws(() => deliverySettings({ pageSize: 10001 }), /pageSize/);
  assert.throws(() => deliverySettings({ maxRouteBytes: 1 }), /maxRouteBytes/);
  assert.throws(() => deliverySettings({ maxModelBytes: 0x80000000 }), /maxModelBytes/);
});

const header = [0, 97, 115, 109, 1, 0, 0, 0];

// An echo model lets us test the loader's independent byte checks, even when
// a guest ignores its configured budget or returns a malformed output length.
function echoModel(t) {
  const module = new WebAssembly.Module(new Uint8Array(header));
  const configured = [];
  let length;
  const exports = {
    memory: new WebAssembly.Memory({ initial: 17 }),
    flower_version: () => 1,
    flower_configure: (n) => {
      configured.push(n);
      return 1;
    },
    flower_input: (n) => {
      length = n;
      return 8;
    },
    flower_evaluate: () => length,
    flower_output: () => 8,
  };
  t.mock.method(WebAssembly, "instantiate", async () => ({ exports }));
  return { module, configured, exports };
}

test("the model byte limit is validated before requesting any code", async (t) => {
  const request = t.mock.method(globalThis, "fetch", () => assert.fail("unexpected request"));
  const url = new URL("https://app.example/model.wasm");
  for (const maxBytes of [null, true, "1", NaN, Infinity, -Infinity, -1, 0, 1.5, 0x8000_0000]) {
    await assert.rejects(loadOfflineModel(url, { maxBytes }), /maxBytes must be an integer/);
  }
  assert.equal(request.mock.callCount(), 0);
});

test("the loader configures the default and supports larger inputs and results", async (t) => {
  const { module, configured } = echoModel(t);
  assert.equal(defaultOfflineModelBytes, 1 << 20);
  const standard = await loadOfflineModel(module);
  const input = { snapshot: null, actions: [], query: "é".repeat(1 << 19) };
  assert.throws(() => standard.evaluate(input), /input exceeds 1 MiB/);
  const extended = await loadOfflineModel(module, { maxBytes: 0x7fff_ffff });
  assert.deepEqual(extended.evaluate(input), input);
  await loadOfflineModel(module, { maxBytes: 1 });
  assert.deepEqual(configured, [defaultOfflineModelBytes, 0x7fff_ffff, 1]);
});

test("request and response limits count encoded bytes independently", async (t) => {
  const { module, exports } = echoModel(t);
  const input = { snapshot: null, actions: [], query: "é" };
  const maxBytes = Buffer.byteLength(JSON.stringify(input));
  const model = await loadOfflineModel(module, { maxBytes });
  assert.deepEqual(model.evaluate(input), input);
  assert.throws(() => model.evaluate({ ...input, query: "é!" }), /input exceeds/);
  exports.flower_evaluate = () => maxBytes + 1;
  exports.flower_output = () => assert.fail("oversized output must not be read");
  const oversized = await loadOfflineModel(module, { maxBytes });
  assert.throws(() => oversized.evaluate(input), /output exceeds/);
});

test("a missing or rejected budget fails at load time", async (t) => {
  const { module, exports } = echoModel(t);
  exports.flower_configure = () => 0;
  await assert.rejects(loadOfflineModel(module), /refused the byte limit/);
  delete exports.flower_configure;
  await assert.rejects(loadOfflineModel(module), /Unsupported offline model ABI/);
});

test("the browser model must implement the ABI without importing host functions", async () => {
  const empty = new WebAssembly.Module(new Uint8Array(header));
  await assert.rejects(loadOfflineModel(empty), /Unsupported offline model ABI/);
  // (module (import "h" "f" (func)))
  const linked = new WebAssembly.Module(
    new Uint8Array([...header, 1, 4, 1, 96, 0, 0, 2, 7, 1, 1, 104, 1, 102, 0, 0]),
  );
  await assert.rejects(loadOfflineModel(linked), /must have no host imports/);
});

test("an aborted login never requests a model, and a failed fetch stops before compilation", async (t) => {
  const url = new URL("https://app.example/model.wasm");
  const request = t.mock.method(
    globalThis,
    "fetch",
    async () => new Response(null, { status: 404 }),
  );
  await assert.rejects(loadOfflineModel(url, { signal: AbortSignal.abort() }), {
    name: "AbortError",
  });
  assert.equal(request.mock.callCount(), 0);
  await assert.rejects(loadOfflineModel(url), /404/);
  assert.deepEqual(request.mock.calls[0].arguments, [
    url,
    { mode: "same-origin", credentials: "omit", redirect: "error" },
  ]);
});
