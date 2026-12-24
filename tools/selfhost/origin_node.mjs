// The REAL origin worker (api/worker/src/index.ts) in plain Node, on 127.0.0.1, for the restore proof
// (tools/selfhost/backup_restore.py prove). Never a production server.
//
// Why not wrangler: a wrangler instance reads the origin's secret file. The proof needs no secret of the
// machine: it gives this process a random one (B7_SECRET) that lives as long as the proof.
//
// What is the worker's own: every route, every SQL statement, the licence gate, the withheld list, the blob
// adapter (src/localBucket.ts) and the local-mode gate. What is not: workerd itself, and D1, which is a small
// shim over node:sqlite here (read-only files). The clock is FIXED (--now), so an answer that holds a
// time or an age is the same on both sides of a comparison.
//
//   node origin_node.mjs --src <api/worker/src> --deps <a node_modules folder with fflate>
//        --primary <primary.sqlite> --climate <climate.sqlite> --sidecar http://127.0.0.1:<port> --now <ms>
// Prints PORT=<n> when it listens.
import { createServer } from "node:http";
import { register } from "node:module";
import { join } from "node:path";
import { DatabaseSync } from "node:sqlite";
import { pathToFileURL } from "node:url";

const arg = (name) => {
  const i = process.argv.indexOf(`--${name}`);
  if (i < 0 || !process.argv[i + 1]) throw new Error(`--${name} is missing`);
  return process.argv[i + 1];
};
const secret = process.env.B7_SECRET;
if (!secret) throw new Error("B7_SECRET is not set");

const fixed = Number(arg("now"));
if (!Number.isFinite(fixed)) throw new Error("--now must be milliseconds");
const RealDate = Date;
globalThis.Date = class extends RealDate {
  constructor(...a) { if (a.length) super(...a); else super(fixed); }
  static now() { return fixed; }
};

register("./origin_node_hooks.mjs", import.meta.url, { data: { deps: pathToFileURL(join(arg("deps"), "x")).href } });

// The parts of D1 the origin's read routes use. A write cannot work: the file is opened read-only.
function d1(file) {
  const db = new DatabaseSync(file, { readOnly: true });
  const prepare = (sql) => {
    const make = (args) => ({
      bind: (...more) => make(more),
      async all() { return { results: db.prepare(sql).all(...args), success: true, meta: {} }; },
      async first(col) {
        const row = db.prepare(sql).get(...args) ?? null;
        return col === undefined || row === null ? row : row[col] ?? null;
      },
    });
    return make([]);
  };
  return { prepare, batch: (stmts) => Promise.all(stmts.map((s) => s.all())) };
}

const worker = (await import(pathToFileURL(join(arg("src"), "index.ts")).href)).default;
const env = { LOCAL: "1", ORIGIN_SECRET: secret, BLOB_SIDECAR_URL: arg("sidecar"),
              CATALOG: d1(arg("primary")), CATALOG_CLIMATE: d1(arg("climate")) };
const ctx = { waitUntil(p) { Promise.resolve(p).catch(() => {}); }, passThroughOnException() {} };

const server = createServer(async (req, res) => {
  try {
    const r = await worker.fetch(new Request(`http://127.0.0.1${req.url}`, { method: req.method, headers: req.headers }),
                                 env, ctx);
    const body = Buffer.from(await r.arrayBuffer());
    const headers = Object.fromEntries(r.headers);
    delete headers["content-length"];
    res.writeHead(r.status, { ...headers, "content-length": body.length });
    res.end(body);
  } catch (e) {
    // the worker threw, or its body broke: an answer no real origin gives, so it can never match a good one
    res.writeHead(599, { "content-type": "text/plain" });
    res.end(`worker error: ${e?.name}`);
  }
});
server.listen(0, "127.0.0.1", () => console.log(`PORT=${server.address().port}`));
