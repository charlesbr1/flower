import { execFileSync } from "node:child_process";
import { copyFileSync, mkdtempSync, readdirSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { fileURLToPath } from "node:url";

const sdk = fileURLToPath(new URL("../", import.meta.url));
const consumer = mkdtempSync(join(tmpdir(), "flower-sdk-consumer-"));
function run(cmd, args, cwd = consumer) {
  execFileSync(cmd, args, { cwd, stdio: "inherit" });
}

try {
  run("npm", ["pack", "--pack-destination", consumer], sdk);
  writeFileSync(join(consumer, "package.json"), JSON.stringify({ private: true, type: "module" }));
  run("npm", [
    "install",
    "--offline",
    "--ignore-scripts",
    "--no-audit",
    "--no-fund",
    join(
      consumer,
      readdirSync(consumer).find((name) => name.endsWith(".tgz")),
    ),
  ]);
  for (const file of ["example.ts", "types.ts", "goblin-pizza.ts", "provider.ts"]) {
    copyFileSync(join(sdk, "test", file), join(consumer, file));
  }
  run(process.execPath, [
    join(sdk, "node_modules/typescript/bin/tsc"),
    "--strict",
    "--exactOptionalPropertyTypes",
    "--target",
    "es2022",
    "--module",
    "nodenext",
    "example.ts",
    "types.ts",
  ]);
  run(process.execPath, [
    "--input-type=module",
    "-e",
    'import {kitchen} from "./example.js"; import {createClient} from "@flower-local/browser"; if (typeof kitchen("http://localhost", () => "user").query !== "function" || typeof createClient !== "function") throw new Error("Missing package export");',
  ]);
  console.log("Packed ESM import, example and strict consumer types passed.");
} finally {
  rmSync(consumer, { recursive: true, force: true });
}
