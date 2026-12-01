// Only the provisioning process can assert a dispatcher principal. Tests get
// independent, random credentials that authorize calls to the test guest.
import assert from "node:assert/strict";
import { hash, randomUUID } from "node:crypto";

const tokens = {};
for (const [label, driver] of [
  ["alice", "Alice"],
  ["aliceRenewed", "Alice"],
  ["karim", "Karim"],
  ["dispatcher", "dispatcher"],
  ["mounts", "mount-driver"],
]) {
  const token = randomUUID();
  // The same credentials address independent route data on both nodes.
  for (const endpoint of [process.env.FLOWER_ENDPOINT, process.env.FLOWER_SECONDARY_ENDPOINT]) {
    const response = await fetch(new URL("/v1/mutate", endpoint), {
      method: "POST",
      headers: {
        authorization: `Bearer ${process.env.FLOWER_ADMIN_TOKEN}`,
        "content-type": "application/json",
      },
      signal: AbortSignal.timeout(10_000),
      body: JSON.stringify({
        db: "sdk",
        module: "routes",
        name: "grant",
        principal: { subject: "dispatcher" },
        args: { digest: hash("sha256", token), driver },
        idempotency_key: randomUUID(),
      }),
    });
    const result = await response.json();
    assert.equal(result.ok, true, `grant ${label}: ${response.status} ${result.code}`);
  }
  tokens[label] = token;
}
process.stdout.write(JSON.stringify(tokens));
