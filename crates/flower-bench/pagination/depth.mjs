// The scan control uses Flower's ordinary SQL evaluator and then slices its
// materialized result at the client. The engine benchmark isolates index work.
import assert from "node:assert/strict";
import { writeFile } from "node:fs/promises";
import { provision, org } from "../../../examples/sql-pagination/node.mjs";
const repeats = Number(process.env.FLOWER_BENCH_REPEATS || 30);
const size = Number(process.env.FLOWER_BENCH_ROWS || 2000);
const rowsPerPage = 25;
const n = await provision({ count: size });
const result = [];
const args = { driver: "Alice", org };
const request = {
  name: "route",
  credentials: n.tokens.Alice,
  args,
  page_size: rowsPerPage,
};
const depth = [
  1,
  Math.floor(size / rowsPerPage / 2),
  Math.ceil(size / rowsPerPage),
];
const diagnostic = { "x-flower-page-explain": "1" };
function summary(vals) {
  const sorted = vals.toSorted((a, b) => a - b);
  return Object.fromEntries(
    [50, 95, 99].map((q) => [
      "p" + q,
      +sorted[Math.ceil((q * sorted.length) / 100) - 1].toFixed(3),
    ]),
  );
}
try {
  const pos = new Map();
  let cursor;
  for (let i = 1; i <= depth.at(-1); i++) {
    if (depth.includes(i)) pos.set(i, cursor);
    const p = await n.call("page", {
      ...request,
      mode: "moving",
      ...(cursor && { cursor }),
    });
    assert.equal(p.status, 200, JSON.stringify(p.data));
    cursor = p.data.cursor;
  }
  for (const page of depth) {
    for (const mode of ["numbered", "moving", "scan"]) {
      const samples = [];
      let details, bytes, producedBytes;
      for (let i = 0; i < repeats; i++) {
        const start = performance.now();
        const r =
          mode === "scan"
            ? await n.call("query", { ...request, name: "reference" })
            : await n.call(
                "page",
                {
                  ...request,
                  mode,
                  ...(mode === "numbered"
                    ? { page }
                    : pos.get(page) && { cursor: pos.get(page) }),
                },
                true,
                diagnostic,
              );
        assert.equal(r.status, 200, JSON.stringify(r.data).slice(0, 200));
        const rows =
          mode === "scan"
            ? r.data.value.slice((page - 1) * rowsPerPage, page * rowsPerPage)
            : r.data.rows;
        samples.push(performance.now() - start);
        assert.ok(rows.length > 0);
        details = r.data.diagnostics;
        bytes = Buffer.byteLength(JSON.stringify(r.data));
        producedBytes = Buffer.byteLength(JSON.stringify(rows));
      }
      result.push({
        mode,
        page,
        samples: repeats,
        latencyMs: summary(samples),
        jsonBytes: bytes,
        producedBytes,
        ...(details && { details }),
      });
    }
  }
  const json = JSON.stringify({ size, rowsPerPage, result }, null, 2) + "\n";
  if (process.env.FLOWER_BENCH_OUT)
    await writeFile(process.env.FLOWER_BENCH_OUT, json);
  else console.log(json);
} finally {
  await n.close();
}
