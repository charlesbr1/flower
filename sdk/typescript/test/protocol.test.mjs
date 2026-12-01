import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import test from "node:test";

import { counter, decodeCall } from "../dist/protocol.js";

const fixtures = JSON.parse(
  readFileSync(
    new URL("../../../web/docs/assets/protocol/v1.fixtures.json", import.meta.url),
    "utf8",
  ),
);
function http(status = 200, headers = {}) {
  return { status, headers: new Headers(headers) };
}

for (const fixture of fixtures.filter((f) =>
  ["call", "mutation", "token", "problem"].includes(f.kind),
)) {
  test(`v1 ${fixture.name}`, () => {
    let body = fixture.payload;
    let status = body.ok === false ? 422 : 200;
    if (fixture.kind === "token") body = { ok: true, value: null, read_token: body };
    if (fixture.kind === "problem") {
      status = body.status;
      body = { ok: false, code: body.code, message: body.message, problem: body };
    }
    const result = decodeCall(JSON.stringify(body), http(status), fixture.kind === "mutation");
    if (fixture.valid && body.ok) {
      assert.equal(result.ok, true);
      assert.deepEqual(result.value, body.value);
    } else {
      assert.equal(result.ok, false);
      assert.equal(result.error.kind, fixture.valid ? "business" : "invalid-response");
      if (fixture.valid) {
        assert.equal(result.error.code, body.code);
        assert.equal(result.error.message, body.message);
        assert.deepEqual(result.error.details, fixture.payload.details);
      }
    }
  });
}

test("unquoted u64s stay exact without converting numbers inside application data", () => {
  const result = decodeCall(
    '{"ok":true,"value":{"revision":2.5,"position":"01","nested":[null,false,3]},"revision":9007199254740993,"position":18446744073709551615,"duplicate":true,"revisions":{"__proto__":9007199254740993}}',
    http(),
    true,
  );
  assert.equal(result.ok, true);
  assert.equal(result.revision, 9007199254740993n);
  assert.equal(result.position, 18446744073709551615n);
  assert.equal(result.revisions.__proto__, 9007199254740993n);
  assert.equal(result.duplicate, true);
  assert.deepEqual(result.value, { revision: 2.5, position: "01", nested: [null, false, 3] });
});

test("unsafe counter without its numeric source is explicitly rejected", () => {
  assert.throws(
    () => counter({ revision: 9007199254740992 }, "revision"),
    /exact unsigned integer/,
  );
});

test("invalid numeric counters never become valid through JSON number rounding", () => {
  for (const raw of ["null", "-1", '"7"', "1.0000000000000000001", "18446744073709551616"]) {
    const result = decodeCall(
      `{"ok":true,"value":null,"position":1,"revision":${raw}}`,
      http(),
      true,
    );
    assert.equal(result.error.kind, "invalid-response", raw);
  }
});

test("absent, null and present fields are distinct in values, metadata and errors", () => {
  for (const value of [{}, { field: null }, { field: "" }]) {
    const result = decodeCall(JSON.stringify({ ok: true, value }), http(), false);
    assert.deepEqual(result.value, value);
    assert.equal("revision" in result, false);
    assert.equal("readToken" in result, false);
  }
  const query = decodeCall(
    '{"ok":true,"value":null,"revision":null,"read_token":null}',
    http(),
    false,
  );
  assert.equal(query.revision, null);
  assert.equal(query.readToken, null);
  for (const extra of [{}, { details: null }, { details: { id: "x" } }]) {
    const body = { code: "MISSING", message: "no task", ...extra };
    const { error } = decodeCall(JSON.stringify({ ok: false, ...body }), http(422), false);
    assert.equal(error.kind, "business");
    assert.deepEqual(error.declared("MISSING"), body);
    assert.equal(error.declared("LOCKED"), undefined);
    assert.equal("details" in error, "details" in extra);
  }
});

test("HTTP read tokens use the same validated wire format as mutation tokens", () => {
  const token = fixtures.find((f) => f.name === "full-width-token").payload;
  const encoded = Buffer.from(JSON.stringify(token)).toString("base64url");
  const response = http(200, {
    "x-flower-read-token": encoded,
    "x-flower-consistency": "linearizable",
  });
  const result = decodeCall('{"ok":true,"value":[]}', response, false);
  assert.deepEqual(result.readToken, token);
  assert.equal(result.headers.get("x-flower-consistency"), "linearizable");
  for (const malformed of ["a", "!", Buffer.from("{}").toString("base64url")]) {
    const result = decodeCall(
      '{"ok":true,"value":null}',
      http(200, { "x-flower-read-token": malformed }),
      false,
    );
    assert.equal(result.error.kind, "invalid-response");
  }
});

test("decided mutation failures carry their receipt metadata", () => {
  const result = decodeCall(
    '{"ok":false,"revision":7,"position":12,"duplicate":true,"code":"TASK_LOCKED","message":"locked","details":{"owner":"ada"}}',
    http(422),
    true,
  );
  assert.equal(result.error.kind, "business");
  assert.equal(result.error.revision, 7n);
  assert.equal(result.error.position, 12n);
  assert.equal(result.error.duplicate, true);
  assert.equal(result.error.execution, "decided");
  assert.equal(result.error.retryable, false);
  const partial = decodeCall(
    '{"ok":false,"revision":7,"code":"TASK_LOCKED","message":"locked"}',
    http(422),
    true,
  );
  assert.equal(partial.error.kind, "invalid-response");
});

test("refusals and native retry advice remain observable independently of execution certainty", () => {
  const response = http(503, { "retry-after": "5" });
  const text =
    '{"ok":false,"code":"quorum","message":"retry","problem":{"status":503,"code":"quorum","message":"retry","execution":"unknown","origin":"host","retryable":true,"retry_after_ms":9007199254740993}}';
  const { error } = decodeCall(text, response, true);
  assert.equal(error.kind, "server");
  assert.equal(error.origin, "host");
  assert.equal(error.execution, "unknown");
  assert.equal(error.status, 503);
  assert.equal(error.retryable, true);
  assert.equal(error.retryAfterMs, 9007199254740993n);
  assert.equal(error.headers.get("retry-after"), "5");
  const denied = decodeCall(
    '{"ok":false,"code":"unauthorized","message":"denied"}',
    http(403),
    true,
  );
  assert.equal(denied.error.kind, "authorization");
  assert.equal(denied.error.execution, "not_started");
});

test("invalid responses preserve status and never confirm a write", () => {
  for (const [body, response] of [
    ["<html>bad gateway</html>", http(502)],
    ['{"ok":true,"value":1}', http(403)],
    ['{"ok":true,"value":1}', http(200, { "x-flower-protocol-version": "2" })],
  ]) {
    const result = decodeCall(body, response, true);
    assert.equal(result.error.kind, "invalid-response");
    assert.equal(result.error.status, response.status);
    assert.equal(result.error.execution, "unknown");
  }
});

test("receipt refusal from an older peer leaves the original delivery uncertain", () => {
  for (const code of [
    "wrong_history",
    "epoch_retired",
    "receipt_released",
    "already_acknowledged",
    "retry_session_closed",
    "retry_session_unknown",
    "retry_session_mismatch",
    "outcome_unavailable",
  ]) {
    const result = decodeCall(
      JSON.stringify({ ok: false, code, message: "receipt unavailable", revision: 5, position: 9 }),
      http(422),
      true,
    );
    assert.equal(result.error.execution, "unknown", code);
    assert.equal(result.error.code, code);
    assert.equal(result.error.position, 9n);
  }
});

test("503 forward may omit the message and carry a full-width leader identifier", () => {
  const result = decodeCall(
    '{"ok":false,"code":"forward","leader":9007199254740993}',
    http(503, { "x-flower-leader-url": "https://node.example" }),
    true,
  );
  assert.equal(result.error.kind, "server");
  assert.equal(result.error.code, "forward");
  assert.equal(result.error.leader, 9007199254740993n);
  assert.equal(result.error.headers.get("x-flower-leader-url"), "https://node.example");
  assert.equal(result.error.execution, "unknown");
});

test("two read tokens for one response must agree in both scope and counters", () => {
  const token = fixtures.find((f) => f.name === "full-width-token").payload;
  const header = http(200, {
    "x-flower-read-token": Buffer.from(JSON.stringify(token)).toString("base64url"),
  });
  for (const changes of [{}, { incarnation: "1" }, { database: "other" }]) {
    const body = JSON.stringify({
      ok: true,
      value: null,
      revision: 1,
      position: 2,
      read_token: { ...token, ...changes },
    });
    const result = decodeCall(body, header, true);
    if (!Object.keys(changes).length) assert.deepEqual(result.readToken, token);
    else assert.equal(result.error.kind, "invalid-response");
  }
});
