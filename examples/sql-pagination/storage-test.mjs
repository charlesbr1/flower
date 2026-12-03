// Rebuild a ranked companion over a live unranked collection, then restore it
// from an authenticated backup with the same cursor encryption key.
import assert from "node:assert/strict";
import { randomBytes } from "node:crypto";
import { mkdtemp, mkdir, writeFile, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { resolve, join } from "node:path";
import { setTimeout as sleep } from "node:timers/promises";
import { fixtureParcel, org, provision, root } from "./node.mjs";

const dir = await mkdtemp(join(tmpdir(), "flower-rank-backup-"));
try {
  const backupDir = join(dir, "objects"),
    kek = join(dir, "kek"),
    cursorKey = join(dir, "cursors");
  await mkdir(backupDir);
  for (const path of [kek, cursorKey])
    await writeFile(path, randomBytes(32), { mode: 0o600 });
  const nodeEnv = {
    FLOWER_BACKUP_DIR: backupDir,
    FLOWER_BACKUP_KEYSTORE: join(dir, "keys"),
    FLOWER_BACKUP_KEK_FILE: kek,
    FLOWER_SQL_CURSOR_KEY_FILE: cursorKey,
  };
  const n = await provision({
    ranked: false,
    initialWasm: process.env.FLOWER_UNRANKED_WASM,
    nodeEnv,
    count: 1000,
    executable: process.env.FLOWER_BASE_CLI,
  });
  try {
    if (process.env.FLOWER_BASE_CLI) {
      await n.restart(
        undefined,
        process.env.FLOWER_TEST_CLI ||
          resolve(root, "target/release/cargo-flower"),
      );
    }
    let ranked = process.env.FLOWER_RANKED_WASM;
    if (!ranked) {
      await n.operator([
        "build",
        "--locked",
        "-p",
        "pagination-parcels",
        "--out-dir",
        dir,
      ]);
      ranked = join(dir, "pagination-parcels.wasm");
    }
    const deploy = n.operator([
      "deploy",
      "--db",
      "dispatch",
      "--module",
      "parcels",
      "--wasm",
      ranked,
    ]);
    const changes = Array.from({ length: 80 }, (_, i) =>
      fixtureParcel(1 + i, "Karim"),
    );
    await Promise.all([
      deploy,
      (async () => {
        for (let i = 0; i < changes.length; i += 4)
          await n.update(changes.slice(i, i + 4));
      })(),
    ]);
    const body = {
      name: "route",
      credentials: n.tokens.Alice,
      args: { org, driver: "Alice" },
    };
    const window = async () => {
      const request = { ...body, mode: "numbered", page: 36, page_size: 25 };
      let reply = await n.call("page", request);
      // The new leader establishes a fresh incarnation after restore. Its
      // HTTP listener may already be ready while this Raft entry is pending.
      for (
        let i = 0;
        i < 100 && reply.data.code === "page_history_unavailable";
        i++
      ) {
        assert.equal(reply.status, 503);
        assert.equal(reply.data.rows, undefined);
        await sleep(100);
        reply = await n.call("page", request);
      }
      const { status, data } = reply;
      assert.equal(status, 200, JSON.stringify(data));
      const sql = await n.call("query", { ...body, name: "reference" });
      assert.deepEqual(data.rows, sql.data.value.slice(875, 900));
      assert.equal(data.total, 920);
      return data;
    };
    const original = await window();
    const sequential = { ...body, mode: "export", page_size: 25 };
    const first = await n.call("page", sequential);
    assert.ok(first.data.cursor);
    await n.restart();
    const replay = await n.call("page", {
      ...sequential,
      cursor: first.data.cursor,
    });
    assert.equal(replay.status, 200, JSON.stringify(replay.data));
    assert.deepEqual((await window()).rows, original.rows);
    // The change journal is process-local. A foreign account write plus a
    // restart removes any contiguous journal proof for the old export.
    await n.grant(randomBytes(32).toString("hex"), "Other", "south");
    await n.restart();
    const gap = await n.call("page", { ...sequential, cursor: first.data.cursor });
    assert.equal(gap.data.code, "cursor_restart");
    assert.equal(gap.data.rows, undefined);
    const atCut = await n.call("page", sequential);
    assert.ok(atCut.data.cursor);
    await n.operator(["backup"]);
    await n.restart((data) => n.operator(["backup", "restore", "--dir", data]));
    const recovered = await window();
    assert.notEqual(
      recovered.history.incarnation,
      original.history.incarnation,
    );
    assert.deepEqual(recovered.rows, original.rows);
    const stale = await n.call("page", {
      ...sequential,
      cursor: atCut.data.cursor,
    });
    assert.equal(stale.data.code, "cursor_restart");
    console.log(
      "Verified live backfill, member restart, backup restoration and old-history refusal.",
    );
  } finally {
    await n.close();
  }
} finally {
  await rm(dir, { recursive: true, force: true });
}
