import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { once } from "node:events";
import { createInterface } from "node:readline";
import test from "node:test";
import { harness } from "../../../../sdk/typescript/integration/harness.mjs";
import { watchWire } from "../../../../sdk/typescript/integration/live-delta-wire.mjs";

test(
	"the legacy native client consumes live patches from the candidate node",
	{ timeout: 100_000 },
	async (t) => {
		const wire = watchWire(true);
		const proxy = await harness(
			t,
			{ "": process.env.FLOWER_ENDPOINT },
			undefined,
			wire.observe,
		);
		const client = spawn(process.env.FLOWER_LEGACY_CLIENT, [], {
			env: { ...process.env, NATIVE_PROXY: proxy.url },
			stdio: ["ignore", "pipe", "inherit"],
		});
		t.after(() => client.kill());
		const exit = once(client, "exit");
		const phases = [];
		for await (const line of createInterface({ input: client.stdout })) {
			const update = JSON.parse(line);
			phases.push(update.phase);
			t.diagnostic(JSON.stringify(update));
			if (update.phase === "initial") {
				const response = await fetch(
					new URL("/v1/mutate", process.env.FLOWER_ENDPOINT),
					{
						method: "POST",
						headers: {
							authorization: `Bearer ${process.env.FLOWER_TEST_BEARER}`,
							"content-type": "application/json",
						},
						body: JSON.stringify({
							db: "sdk",
							module: "pizza",
							name: "pizza.tip",
							args: { shop: ["garden", "store-0"], amount: 1 },
						}),
					},
				);
				const result = await response.json();
				assert.equal(result.ok, true, result.message);
			}
			if (update.phase === "patched") {
				proxy.disconnect();
				proxy.reconnect();
			}
		}
		assert.equal((await exit)[0], 0);
		assert.deepEqual(phases, ["initial", "patched", "reopened", "refused"]);
		assert.deepEqual(
			wire.streams.map(({ offer }) => offer),
			[{ deltas: true }, { deltas: true }],
		);
		assert.deepEqual(
			wire.streams.map(({ frames }) => frames.map((f) => f.kind)),
			[
				["snapshot", "patch"],
				["snapshot", "error"],
			],
		);
		const [snapshot, patch] = wire.streams[0].frames.map((f) =>
			JSON.parse(
				f.text
					.split("\n")
					.find((line) => line.startsWith("data: "))
					.slice(6),
			),
		);
		assert.equal(patch.base, snapshot.id);
		assert.deepEqual(patch.patch, [{ op: "replace", path: "/tips", value: 1 }]);
		t.diagnostic(
			JSON.stringify(
				wire.streams.map(({ offer, frames }) => ({
					offer,
					frames: frames.map(({ kind, bytes }) => ({ kind, bytes })),
				})),
			),
		);
	},
);
