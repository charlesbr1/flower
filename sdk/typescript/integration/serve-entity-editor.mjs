// Launch with "npm run example:entity-editor". The upstream node, credentials and
// editable records belong to this temporary loopback demo only.
import { createInterface } from "node:readline/promises";
import { call, routes, tokens } from "./action-harness.mjs";
import { harness } from "./harness.mjs";

const cleanup = [];
const dispatch = routes();
for (const parcel of ["A", "B"]) {
  await call(dispatch, "mutate", "replace_note", { parcel, note: `Deliver parcel ${parcel}` });
  for (const driver of ["Alice", "Karim"])
    await call(dispatch, "mutate", "parcel_editor", { parcel, driver, allowed: true });
}
const proxy = await harness(
  {
    after(fn) {
      cleanup.push(fn);
    },
  },
  undefined,
  (req, res) => {
    if (req.url !== "/edit") return false;
    res
      .writeHead(200, {
        "content-type": "text/html; charset=utf-8",
        "cache-control": "no-store",
        "referrer-policy": "no-referrer",
      })
      .end(`<!doctype html>
<html lang="en"><meta charset="utf-8"><meta name="viewport" content="width=device-width, initial-scale=1">
<title>Flower parcel editor</title>
<style>body{max-width:38em;margin:4em auto;font:18px system-ui;padding:1em}textarea{display:block;width:100%;margin:.5em 0;min-height:6em;font:inherit}button{padding:.5em 1em;margin:.4em .5em .4em 0}output{display:block;margin-top:1em}</style>
<main></main><script type="module">
import {mountParcelEditor} from "/sdk/entity-editor.js";
const params = new URLSearchParams(location.hash.slice(1));
history.replaceState(null,"",location.pathname);
const session = {account:params.get("account"),organization:"depot",credentials:params.get("token")};
const parcel = params.get("parcel");
const login = new AbortController();
addEventListener("pagehide",()=>login.abort(),{once:true});
if(session.credentials && session.account && parcel)
  mountParcelEditor(document.querySelector("main"),{endpoint:new URL(location.origin),parcel,session,signal:login.signal});
else document.querySelector("main").textContent="Open your session link from the terminal.";
</script></html>`);
    return true;
  },
);
console.log(
  "Open two session links. Edit the same parcel to see a conflict, or different parcels to save independently.",
);
for (const [account, token] of [
  ["Alice", tokens.alice],
  ["Karim", tokens.karim],
]) {
  for (const parcel of ["A", "B"])
    console.log(
      `${account} · ${parcel}    ${proxy.url}/edit#${new URLSearchParams({ account, parcel, token })}`,
    );
}
const rl = createInterface({ input: process.stdin, output: process.stdout });
try {
  await rl.question("Press Return to stop.\n");
} finally {
  rl.close();
  for (const fn of cleanup) await fn();
}
