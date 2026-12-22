// Run beside a temporary node_modules. Capture files come from measure.py --capture.
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { gzipSync } from "node:zlib";
import { chromium } from "playwright-core";

const browser = await chromium.launch({ channel: "chrome" });
try {
  const page = await browser.newPage();
  await page.addScriptTag({ path: "node_modules/cbor-x/dist/index.min.js" });
  console.log("Chrome", browser.version());
  for (const file of process.argv.slice(2)) {
    const text = readFileSync(file, "utf8");
    const pageData = JSON.parse(text);
    assert.equal(pageData.kind, "delta");
    assert.ok(pageData.complete);
    // Here only label changed, so a field patch can omit the unchanged null note.
    const fields = pageData.changes.map(([key, { label }]) => [key, { label }]);
    for (const [kind, body] of [["row", text], ["field", JSON.stringify({ ...pageData, changes: fields })]]) {
      const results = await page.evaluate((body) => {
        const decoder = new TextDecoder();
        const json = new TextEncoder().encode(body);
        const binary = CBOR.encode(JSON.parse(body)).slice();
        function time(bytes, decode) {
          if (JSON.stringify(decode(bytes)) !== body) throw Error("codec mismatch");
          const runs = [];
          let consumed = 0;
          for (let pass = 0; pass < 11; pass++) {
            const start = performance.now();
            for (let n = 0; n < 2000; n++) consumed += decode(bytes).changes.length;
            runs.push((performance.now() - start) / 2);
          }
          if (!consumed) throw Error("empty delta");
          return runs.slice(2).sort((a, b) => a - b)[4];
        }
        return {
          json: time(json, (bytes) => JSON.parse(decoder.decode(bytes))),
          cbor: time(binary, (bytes) => CBOR.decode(bytes)),
          bytes: [...binary],
        };
      }, body);
      for (const codec of ["json", "cbor"]) {
        const payload = codec === "json" ? Buffer.from(body) : Buffer.from(results.bytes);
        const frame = `event: projection\ndata: ${payload.toString(codec === "json" ? "utf8" : "base64")}\n\n`;
        console.log(pageData.changes.length, kind, codec, {
          bytes: payload.length, sse: Buffer.byteLength(frame), gzip: gzipSync(payload).length,
          decode_us: results[codec].toFixed(2),
        });
      }
    }
  }
} finally {
  await browser.close();
}
