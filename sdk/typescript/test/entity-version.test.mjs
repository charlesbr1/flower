import assert from "node:assert/strict";
import test from "node:test";
import { classifyReply, isActionDecision } from "../dist/action-protocol.js";
import { createClient } from "../dist/index.js";

const token = "ev1.00000000000000000000000000009007199254740993";
const headers = new Headers({ "content-type": "application/json" });
test("an older node only sees the incompatible path; prepared retries freeze both guards", async () => {
  const calls = [];
  const client = createClient({
    endpoint: "https://flower.test/mount",
    db: "one",
    module: "notes",
    fetch: async (url, init) => {
      calls.push({ path: url.pathname, body: init.body });
      return new Response("Not found", { status: 404 });
    },
  });
  const options = {
    idempotencyKey: "same",
    expectedEntityVersion: token,
    expectedRevision: 2n ** 63n,
  };
  const command = client.prepareMutation("save", { parcel: "A" }, options);
  options.expectedEntityVersion = "another-token";
  assert.equal((await command.send()).ok, false);
  assert.equal((await command.send()).ok, false);
  assert.deepEqual(
    calls.map((c) => c.path),
    ["/mount/v1/mutate-entity", "/mount/v1/mutate-entity"],
  );
  assert.equal(calls[0].body, calls[1].body);
  assert.equal(JSON.parse(calls[0].body).expected_entity_version, token);
  assert.match(calls[0].body, /"expected_revision":9223372036854775808/);
  await assert.rejects(client.mutate("save", {}, { expectedEntityVersion: null }), TypeError);
  await client.mutate("save", {});
  assert.equal(calls.at(-1).path, "/mount/v1/mutate");
  assert.equal("expected_entity_version" in JSON.parse(calls.at(-1).body), false);
});
test("only a recorded entity conflict can settle an offline refusal; prior uncertainty requires a replay receipt", () => {
  const response = { headers, status: 422 };
  const refusal = {
    ok: false,
    code: "stale_entity",
    message: "Entity changed",
    receipt_recorded: true,
  };
  const decide = (changes, prior) =>
    classifyReply(JSON.stringify({ ...refusal, ...changes }), response, "db", prior, true);
  const conflict = decide({}, false);
  assert.equal(conflict.state, "rejected");
  assert.equal(isActionDecision(conflict), true);
  assert.equal(decide({}, true).state, "verify");
  assert.equal(decide({ duplicate: true }, true).state, "rejected");
  assert.equal(decide({ receipt_recorded: false }, true).uncertain, true);
  assert.equal(decide({ receipt_recorded: false }, false).state, "blocked");
  assert.equal(decide({ revision: 42, position: 42 }, false).reason, "invalid_response");
  assert.equal(decide({ details: { name: "secret" } }, false).reason, "invalid_response");
});
test("an uncertain prepared send and a fresh conflict do not establish the first outcome", async () => {
  let sends = 0;
  const client = createClient({
    endpoint: "https://flower.test",
    db: "one",
    module: "notes",
    fetch: async () => {
      if (++sends === 1) throw new TypeError("disconnected");
      return Response.json(
        {
          ok: false,
          code: "stale_entity",
          message: "Stale edit",
          receipt_recorded: true,
          duplicate: sends === 3,
        },
        { status: 422 },
      );
    },
  });
  const prepared = client.prepareMutation(
    "save",
    { parcel: "A" },
    { expectedEntityVersion: token },
  );
  assert.equal((await prepared.send()).error.kind, "transport");
  assert.equal((await prepared.send()).error.kind, "unconfirmed");
  assert.equal((await prepared.send()).error.kind, "entity-conflict");
});

test("a fresh guarded refusal with a reserved guest code cannot resolve a lost delivery", () => {
  const response = { headers, status: 422 };
  const receipt = {
    ok: false,
    code: "epoch_retired",
    message: "Recorded guest refusal",
    receipt_recorded: true,
    revision: 3,
    position: 9,
  };
  const decide = (fields) =>
    classifyReply(JSON.stringify({ ...receipt, ...fields }), response, "db", true, true);
  assert.deepEqual(decide({ duplicate: false }), {
    state: "verify",
    uncertain: true,
    reason: "outcome_unavailable",
  });
  assert.equal(decide({ duplicate: true }).state, "rejected");
  assert.deepEqual(decide({ receipt_recorded: false, position: 0 }), {
    state: "verify",
    uncertain: true,
    reason: "epoch_retired",
  });
});

test("overlapping guarded sends remember uncertainty when the earlier response arrives last", async () => {
  let first;
  let entered;
  const started = new Promise((resolve) => {
    entered = resolve;
  });
  let count = 0;
  const client = createClient({
    endpoint: "https://flower.test",
    db: "db",
    module: "parcels",
    fetch: async () => {
      if (++count === 1) {
        entered();
        return new Promise((resolve) => {
          first = resolve;
        });
      }
      throw new TypeError("disconnected");
    },
  });
  const action = client.prepareMutation("save", {}, { expectedEntityVersion: token });
  const slow = action.send();
  await started;
  assert.equal((await action.send()).error.execution, "unknown");
  first(
    Response.json(
      { ok: false, code: "stale_entity", message: "Changed", receipt_recorded: true },
      { status: 422 },
    ),
  );
  assert.equal((await slow).error.kind, "unconfirmed");
});

test("guarded commands enforce the wire limit before persistence or dispatch", () => {
  const client = createClient({ endpoint: "https://flower.test", db: "db", module: "parcels" });
  for (const invalid of ["", "é".repeat(129), "x".repeat(257)])
    assert.throws(
      () => client.prepareMutation("save", {}, { expectedEntityVersion: invalid }),
      TypeError,
    );
  client.prepareMutation("save", {}, { expectedEntityVersion: "é".repeat(128) });
});

test("guarded conflict evidence requires a redacted and consistent decorated envelope", () => {
  const problem = {
    status: 422,
    code: "stale_entity",
    message: "Changed",
    origin: "application",
    execution: "decided",
    retryable: false,
  };
  const envelope = {
    ok: false,
    code: problem.code,
    message: problem.message,
    duplicate: true,
    receipt_recorded: true,
    problem,
  };
  const decide = (body) =>
    classifyReply(JSON.stringify(body), { status: 422, headers }, "db", true, true);
  assert.equal(decide(envelope).state, "rejected");
  for (const fields of [{ value: null }, { details: null }, { position: null }])
    assert.equal(decide({ ...envelope, ...fields }).reason, "invalid_response");
  for (const fields of [
    { status: 403 },
    { code: "other" },
    { message: "other" },
    { origin: "authorization" },
    { execution: "unknown" },
    { details: null },
    { details: { parcel: "A" } },
    { extra_field: "other" },
    { retryable: true },
  ]) {
    const reply = { ...envelope, problem: { ...problem, ...fields } };
    assert.equal(decide(reply).reason, "invalid_response");
    assert.equal(
      decide({ ...reply, receipt_recorded: false, duplicate: false }).reason,
      "invalid_response",
    );
  }
});
