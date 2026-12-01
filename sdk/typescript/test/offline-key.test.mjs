import assert from "node:assert/strict";
import test from "node:test";

import { scopeKey, viewKey } from "../dist/offline-key.js";

const endpoint = new URL("https://flower.test");
const scope = { account: "alice", organization: "garden" };

test("the deployment base, db, module and local scope isolate views", () => {
  const expected = scopeKey(endpoint, "db", "tasks", scope);
  const north = scopeKey(new URL("https://flower.test/north"), "db", "tasks", scope);
  const withCredentials = new URL(
    "https://user:password@FLOWER.test:443/north/?token=secret#other",
  );
  assert.equal(scopeKey(withCredentials, "db", "tasks", scope), north);
  assert.equal(scopeKey(new URL("https://flower.test/north/./"), "db", "tasks", scope), north);
  assert.doesNotMatch(north, /user|password|secret|other/);

  const keys = [
    expected,
    north,
    scopeKey(new URL("https://flower.test/south"), "db", "tasks", scope),
    scopeKey(new URL("https://flower.test/north/inner"), "db", "tasks", scope),
    scopeKey(new URL("https://flower.test/north//"), "db", "tasks", scope),
    scopeKey(new URL("http://flower.test"), "db", "tasks", scope),
    scopeKey(new URL("https://flower.test:444"), "db", "tasks", scope),
    scopeKey(new URL("https://other.test"), "db", "tasks", scope),
    scopeKey(endpoint, "db2", "tasks", scope),
    scopeKey(endpoint, "db", "tasks2", scope),
    scopeKey(endpoint, "db", "tasks", { ...scope, account: "karim" }),
    scopeKey(endpoint, "db", "tasks", { ...scope, organization: "moon" }),
    scopeKey(endpoint, "db", "tasks", { account: "alice" }),
    scopeKey(endpoint, "db", "tasks", { account: "alice", organization: "null" }),
  ];
  assert.equal(new Set(keys).size, keys.length);
  assert.notEqual(
    scopeKey(endpoint, "db", "tasks", { account: "a|b", organization: "c" }),
    scopeKey(endpoint, "db", "tasks", { account: "a", organization: "b|c" }),
  );
});

test("view keys normalize wire objects while preserving arrays, types and data properties", () => {
  const key = (wire) => viewKey("contract-1", "tasks.route", JSON.parse(wire));
  assert.equal(
    key('{"q":[{"z":0,"__proto__":null,"10":1,"2":3,"01":"a"}],"a":true}'),
    key('{ "a": true, "q": [{"01":"a","2":3,"10":1,"__proto__":null,"z":0}] }'),
  );
  for (const [left, right] of [
    ['["a","b"]', '["b","a"]'],
    ["{}", '{"x":null}'],
    ["{}", '{"__proto__":null}'],
    ['{"toJSON":2}', '{"toJSON":"2"}'],
    ["[]", "null"],
    ['["null"]', "[null]"],
  ]) {
    assert.notEqual(key(left), key(right));
  }
  assert.notEqual(key("[]"), viewKey("contract-2", "tasks.route", []));
  assert.notEqual(key("[]"), viewKey("contract-1", "tasks.other", []));
});

test("missing local identities and versions fail before persistence", () => {
  for (const invalid of [{}, { account: "" }, { account: "alice", organization: "" }]) {
    assert.throws(() => scopeKey(endpoint, "db", "tasks", invalid), TypeError);
  }
  assert.throws(() => viewKey("", "tasks.route", null), TypeError);
  assert.throws(() => scopeKey(new URL("file:///tasks"), "db", "tasks", scope), TypeError);
});
