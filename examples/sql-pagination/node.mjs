// Start an isolated single-member Flower database for an example or a benchmark.
// The admin credential stays in this process and its provisioning subprocess.
import assert from "node:assert/strict";
import { spawn, execFile, execFileSync } from "node:child_process";
import { createHash, randomUUID } from "node:crypto";
import { once } from "node:events";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import { createInterface } from "node:readline";
import { setTimeout as sleep } from "node:timers/promises";
import { fileURLToPath } from "node:url";
import { promisify } from "node:util";

export const root = fileURLToPath(new URL("../../", import.meta.url));
export const org = "north";
export const fixtureParcel = (i, driver = "Alice", organization = org) => ({
  id: `P${String(i).padStart(6, "0")}`,
  parcel: {
    org: organization,
    driver,
    priority: Math.floor(i / 3),
    label: `Parcel ${i}`,
  },
});
export const digest = (value) =>
  createHash("sha256").update(value).digest("hex");

export async function provision({
  ranked = true,
  count = 201,
  trace = false,
  nodeEnv = {},
  initialWasm,
  executable,
} = {}) {
  const dir = await mkdtemp(join(tmpdir(), "flower-pagination-"));
  let cli =
    executable ||
    process.env.FLOWER_TEST_CLI ||
    resolve(root, "target/release/cargo-flower");
  const admin = randomUUID();
  const tokens = {
    Alice: randomUUID(),
    Karim: randomUUID(),
    South: randomUUID(),
  };
  const env = { ...process.env, ...nodeEnv, FLOWER_ADMIN_TOKEN: admin };
  function run(args) {
    execFileSync(cli, args, { stdio: "inherit", cwd: root, env });
  }
  let server;
  let closed;
  const stop = async () => {
    if (server && server.exitCode === null && server.signalCode === null)
      server.kill();
    if (closed) await closed;
  };
  const close = async () => {
    await stop();
    await rm(dir, { recursive: true, force: true });
  };
  try {
    let wasm = initialWasm || process.env.FLOWER_TEST_WASM;
    if (!wasm) {
      run([
        "build",
        "--locked",
        "-p",
        "pagination-parcels",
        ...(!ranked ? ["--no-default-features"] : []),
        "--out-dir",
        dir,
      ]);
      wasm = join(dir, "pagination-parcels.wasm");
    }
    const data = join(dir, "member");
    const commits = new Map();
    let endpoint;
    const launch = async () => {
      server = spawn(
        cli,
        [
          "serve",
          "--dir",
          data,
          "--id",
          "1",
          "--bootstrap",
          "1",
          "--http",
          "127.0.0.1:0",
          "--raft",
          "127.0.0.1:0",
        ],
        {
          cwd: root,
          env: {
            ...env,
            RUST_LOG: trace ? "warn,flower::commit_notice=trace" : "warn",
          },
          stdio: ["ignore", "pipe", "pipe"],
        },
      );
      closed = once(server, "exit");
      const listening = Promise.withResolvers();
      function line(raw) {
        const text = raw.replace(/\x1b\[[0-9;]*m/g, "");
        if (text.startsWith("listening http="))
          listening.resolve("http://" + text.slice(15));
        const match =
          /^(\S+) .*flower::commit_notice.*applied revision=(\d+)/.exec(text);
        if (match) {
          const [seconds, fraction] = match[1].replace(/Z$/, "").split(".");
          commits.set(
            match[2],
            Date.parse(seconds + "Z") + Number("0." + (fraction || "0")) * 1e3,
          );
        }
      }
      for (const stream of [server.stdout, server.stderr])
        createInterface({ input: stream }).on("line", line);
      endpoint = await Promise.race([
        listening.promise,
        closed.then(([code]) => {
          throw new Error(`Node exited before listening (${code})`);
        }),
        sleep(20000, null, { ref: false }).then(() => {
          throw new Error("Node listen timeout");
        }),
      ]);
      env.FLOWER_ENDPOINT = endpoint;
      let ready = false;
      for (let i = 0; i < 80; i++) {
        if (
          (await fetch(endpoint + "/health/ready").catch(() => undefined))?.ok
        ) {
          ready = true;
          break;
        }
        await sleep(100);
      }
      assert.ok(ready, "Raft node became ready");
    };
    await launch();
    run(["deploy", "--db", "dispatch", "--module", "parcels", "--wasm", wasm]);
    async function call(path, body, trusted = false, extraHeaders = {}) {
      const response = await fetch(endpoint + "/v1/" + path, {
        method: "POST",
        headers: {
          "content-type": "application/json",
          ...extraHeaders,
          ...(trusted && { authorization: "Bearer " + admin }),
        },
        body: JSON.stringify({ db: "dispatch", module: "parcels", ...body }),
        signal: AbortSignal.timeout(15000),
      });
      return {
        status: response.status,
        data: await response.json(),
        headers: response.headers,
      };
    }
    async function mutate(name, args) {
      const { status, data } = await call(
        "mutate",
        {
          name,
          args,
          principal: { subject: "dispatcher" },
          idempotency_key: randomUUID(),
        },
        true,
      );
      assert.equal(status, 200, JSON.stringify(data));
      assert.ok(data.ok, JSON.stringify(data));
      return data;
    }
    // A standalone deployment gets a durable, scope-qualified history on first rotation.
    const rotated = await fetch(endpoint + "/v1/admin/retention", {
      method: "POST",
      headers: {
        authorization: "Bearer " + admin,
        "content-type": "application/json",
      },
      body: JSON.stringify({
        db: "dispatch",
        operation: "rotate",
        keep_epochs: 2,
      }),
    });
    assert.ok((await rotated.json()).ok, "initialize database history");
    const grant = (token, driver, organization = org) =>
      mutate("grant", {
        digest: digest(token),
        account: driver === null ? null : { org: organization, driver },
      });
    for (const [name, token] of Object.entries(tokens)) {
      await grant(
        token,
        name === "South" ? "Alice" : name,
        name === "South" ? "south" : org,
      );
    }
    const update = (changes) => mutate("update", { changes });
    for (let i = 1; i <= count; i += 32) {
      await update(
        Array.from({ length: Math.min(count - i + 1, 32) }, (_, j) =>
          fixtureParcel(i + j),
        ),
      );
    }
    const operator = (args) =>
      promisify(execFile)(cli, args, { cwd: root, env, timeout: 60000 });
    const restart = async (prepare, nextCli = cli) => {
      await stop();
      if (prepare) await prepare(data);
      cli = nextCli;
      await launch();
    };
    return {
      data,
      get endpoint() {
        return endpoint;
      },
      tokens,
      commits,
      get pid() {
        return server.pid;
      },
      grant,
      call,
      update,
      close,
      operator,
      restart,
    };
  } catch (e) {
    await close();
    throw e;
  }
}
