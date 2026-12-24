import assert from "node:assert/strict";
import { setFlagsFromString } from "node:v8";
import { runInNewContext } from "node:vm";
import { test } from "node:test";
import { describeValues, quoteIsOpen, scanCsv, splitCsv } from "../src/csvscan.ts";

const OPT = { maxBytes: 1e9, maxMs: 5000, keep: 3, id: "s:x", today: "2026-12-23" };
/** The text in chunks of `size` bytes: a row must survive any cut, also inside a two-byte letter. */
function stream(text: string, size = 7): ReadableStream<Uint8Array> {
  const b = new TextEncoder().encode(text);
  let i = 0;
  return new ReadableStream({ pull(c) { if (i >= b.length) c.close(); else { c.enqueue(b.slice(i, i + size)); i += size; } } });
}
const H = "series_id,obs_date,value\n";

test("splitCsv and quoteIsOpen follow RFC 4180, and a quote inside a plain field opens nothing", () => {
  assert.deepEqual(splitCsv('a,"b,c",d'), ["a", "b,c", "d"]);
  assert.deepEqual(splitCsv('"say ""hi""",2,'), ['say "hi"', "2", ""]);
  assert.deepEqual(splitCsv('5" pipe,3'), ['5" pipe', "3"]);
  assert.equal(quoteIsOpen('a,"b'), true);
  assert.equal(quoteIsOpen('a,"b""'), true);
  assert.equal(quoteIsOpen('a,"b",c'), false);
  assert.equal(quoteIsOpen('5" pipe,3'), false);
});

test("the same result for every chunk size, CRLF, a missing last newline and a two-byte letter", async () => {
  const body = H + "s:é,2020-01-01,1\r\ns:é,2020-01-02,\r\ns:é,2020-01-03,0\r\ns:é,2020-01-04,-2.5e3";
  for (const size of [1, 2, 3, 7, 64, 10_000]) {
    const s = await scanCsv(stream(body, size), OPT);
    assert.equal(s.rows, 4);
    assert.equal(s.layout, "long");
    assert.deepEqual(s.last, ["s:é,2020-01-02,", "s:é,2020-01-03,0", "s:é,2020-01-04,-2.5e3"]);
    assert.deepEqual([s.checks[0].numbers, s.checks[0].empty, s.checks[0].zeros, s.checks[0].min], [3, 1, 1, -2500]);
    assert.equal(s.series, 1);
    assert.equal(s.stopped, null);
  }
});

test("a quoted line break is one row", async () => {
  const s = await scanCsv(stream('date,note,x\n2020-01-01,"two\nlines",5\n2020-01-02,b,6\n'), OPT);
  assert.equal(s.rows, 2);
  assert.equal(s.checks[2].numbers, 2);
});

test("a stray opening quote stops the read, it does not swallow the file", async () => {
  const s = await scanCsv(stream('date,note\n2020-01-01,"open\n' + "2020-01-02,b\n".repeat(200_000), 65536), OPT);
  assert.equal(s.stopped, "line");
});

test("the completeness line counts only when it is last, and comment lines are not rows", async () => {
  let s = await scanCsv(stream("# note\n" + H + "a,2020-01-01,1\n# econdl-complete rows=1\n"), OPT);
  assert.deepEqual([s.rows, s.declaredRows], [1, 1]);
  s = await scanCsv(stream(H + "# econdl-complete rows=1\na,2020-01-01,1\n"), OPT);
  assert.equal(s.declaredRows, null);
});

test("missing-value marks are empty, words are text, Infinity is not a number", async () => {
  const v = ["NaN", "null", "NA", ".", "..", "-", ":", " ", "n/a", "abc", "Infinity", "7"];
  const s = await scanCsv(stream(H + v.map((x) => `a,2020-01-01,${x}\n`).join("")), OPT);
  assert.deepEqual([s.checks[0].empty, s.checks[0].text, s.checks[0].numbers], [9, 2, 1]);
});

test("the size limit stops the read; a body that ends exactly at the limit is complete", async () => {
  const body = H + "a,2020-01-01,1\n".repeat(100);
  const len = body.length;
  assert.equal((await scanCsv(stream(body, len), { ...OPT, maxBytes: len })).stopped, null);
  const s = await scanCsv(stream(body, 100), { ...OPT, maxBytes: 500 });
  assert.equal(s.stopped, "size");
  assert.ok(s.rows > 0 && s.rows < 100);
});

test("a stalled body ends at the time limit", async () => {
  const stalled = new ReadableStream<Uint8Array>({ start(c) { c.enqueue(new TextEncoder().encode(H + "a,2020-01-01,1\n")); }, pull() { return new Promise(() => {}); } });
  const s = await scanCsv(stalled, { ...OPT, maxMs: 50 });
  assert.deepEqual([s.stopped, s.rows], ["time", 1]);
});

test("a broken transfer throws, it does not look complete", async () => {
  let n = 0;
  const broken = new ReadableStream<Uint8Array>({ pull(c) { if (n++) c.error(new Error("reset")); else c.enqueue(new TextEncoder().encode(H + "a,2020-01-01,1\n")); } });
  await assert.rejects(scanCsv(broken, OPT), /reset/);
});

test("memory is bounded with many series: a held id does not keep its chunk alive", async () => {
  setFlagsFromString("--expose-gc");
  const gc = runInNewContext("gc") as () => void;
  for (const letter of ["T", "日"]) {
    gc();
    const before = process.memoryUsage().heapUsed;
    let peak = 0, n = 0;
    const e = new TextEncoder();
    const body = new ReadableStream<Uint8Array>({ pull(c) {
      if (n === 0) c.enqueue(e.encode(H));
      const id = `statcan:${letter}able-with-a-long-identifier-${String(n).padStart(6, "0")}`;
      c.enqueue(e.encode(`${id},2020-01-01,${n}\n`.repeat(600)));
      if (n % 200 === 199) { gc(); peak = Math.max(peak, process.memoryUsage().heapUsed - before); }
      if (++n === 1200) c.close();
    } }, { highWaterMark: 0 });
    const s = await scanCsv(body, OPT);
    assert.deepEqual([s.series, s.rows, s.emptySeries], [1200, 720_000, 0]);
    assert.ok(peak < 8e6, `${letter}: ${(peak / 1e6).toFixed(1)} MB of live heap for ${(s.bytes / 1e6).toFixed(0)} MB of text`);
  }
});

test("more series than are held: exact while the ids come in order, 'not counted' when they do not", async () => {
  const ids = Array.from({ length: 12_000 }, (_, i) => `t:${String(i).padStart(5, "0")}`);
  const body = (list: string[]) => H + list.map((x, i) => `${x},2020-01-01,${i % 3 ? 1 : ""}\n`).join("");
  let s = await scanCsv(stream(body(ids), 65536), OPT);
  assert.deepEqual([s.series, s.seriesCapped, s.emptySeries], [12_000, false, 4000]);
  s = await scanCsv(stream(body([...ids].reverse()), 65536), OPT);
  assert.deepEqual([s.series, s.seriesCapped, s.emptySeries], [10_000, true, null]);
  assert.match(describeValues(s, OPT.today).lines.join("\n"), /were not counted/);
});

test("the series at which a read stops is not called empty", async () => {
  const s = await scanCsv(stream(H + "a,2020-01-01,1\n" + "b,2020-01-01,\n".repeat(100), 50), { ...OPT, maxBytes: 200 });
  assert.deepEqual([s.stopped, s.series, s.emptySeries], ["size", 2, 0]);
});

test("an id with a comma, a quoted id, and a row without its columns", async () => {
  const s = await scanCsv(stream(H + 'x:a,b,2020-01-01,1\n"x:c,d",2020-01-02,2\nbroken\n'), OPT);
  assert.deepEqual([s.series, s.checks[0].numbers, s.checks[0].empty, s.lastNumberDate], [3, 2, 1, "2020-01-02"]);
  assert.deepEqual([s.emptySeries, s.emptyExamples], [1, ["broken"]]);
});

test("a table with many series is counted as such", async () => {
  const s = await scanCsv(stream(H + "a,2020-01-01,1\nb,2020-01-01,1\na,2020-01-02,1\n"), OPT);
  assert.equal(s.series, 2);
});

test("trailing empty rows: the newest number is named", async () => {
  const s = await scanCsv(stream(H + "a,2020-01-01,1\na,2020-01-02,\n"), OPT);
  assert.match(describeValues(s, OPT.today).lines.join("\n"), /newest rows are empty; the newest number is dated 2020-01-01/);
});
