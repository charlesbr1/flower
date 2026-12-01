// Exercise the downloadable archive in a fresh directory, like a user.
import assert from "node:assert/strict";
import { execFile } from "node:child_process";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import { promisify } from "node:util";
import { chromium } from "playwright-core";

if (!process.argv[2]) throw new Error("Usage: node demo.mjs BUNDLE.tar.gz");
const archive = resolve(process.argv[2]);
const run = promisify(execFile);
const temp = await mkdtemp(join(tmpdir(), "flower-compose-"));
const cwd = join(temp, "flower-tasks-demo");
const env = { ...process.env, FLOWER_DEMO_PORT: "0", COMPOSE_PROJECT_NAME: `flower-tasks-${process.pid}` };
const compose = (...args) => run("docker", ["compose", ...args], { cwd, env, timeout: 180_000 });
let browser;
let started = false;

try {
  await run("tar", ["-xzf", archive, "-C", temp]);
  started = true;
  await compose("up", "-d");
  const { stdout } = await compose("port", "web", "8080");
  const url = "http://" + stdout.trim();
  assert.equal((await fetch(url + "/admin")).status, 404);
  assert.ok([404, 405].includes((await fetch(url + "/v1/deploy", { method: "POST" })).status));
  browser = await chromium.launch({ executablePath: process.env.CHROME_BIN });
  const a = await browser.newPage();
  const b = await browser.newPage();
  const pages = [a, b];
  const status = (page, text) => page.getByText(text, { exact: true }).waitFor();
  const task = (page, text) => page.getByRole("checkbox", { name: text, exact: true });
  const add = async (page, text) => {
    await page.getByLabel("New task").fill(text);
    await page.getByRole("button", { name: "Add task" }).click();
    await task(page, text).waitFor();
  };

  await Promise.all(pages.map(async page => {
    page.setDefaultTimeout(30_000);
    await page.goto(url);
    await status(page, "Live");
  }));
  await add(a, "Send the parcel");
  await task(b, "Send the parcel").check();
  await Promise.all(pages.map(page => task(page, "Send the parcel").waitFor({ state: "detached" })));
  await add(a, "Keep on disk");
  await task(b, "Keep on disk").waitFor();

  // Break real streams. B stays offline long enough to miss a new task.
  await compose("stop", "flower");
  await Promise.all(pages.map(page => status(page, "Reconnecting…")));
  await b.context().setOffline(true);
  // A new server container must recover the tasks from its named volume.
  await compose("rm", "-f", "flower");
  await compose("up", "-d");
  await status(a, "Live");
  await task(a, "Keep on disk").waitFor();
  await add(a, "Added while offline");
  await b.context().setOffline(false);
  await status(b, "Live");
  await task(b, "Keep on disk").waitFor();
  await task(b, "Added while offline").waitFor();
  assert.equal(await task(b, "Send the parcel").count(), 0);
  console.log("Two tabs observed add/complete, persisted data and a fresh snapshot after reconnect.");
} catch (error) {
  if (started) console.error((await compose("logs", "--no-color").catch(e => e)).stdout);
  throw error;
} finally {
  try {
    await browser?.close();
    if (started) await compose("down", "-v", "--remove-orphans");
  } finally {
    await rm(temp, { recursive: true, force: true });
  }
}
