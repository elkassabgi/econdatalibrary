// node --test test/publisherCitations.test.ts
//
// A PAGE PRINTS THE CITATION THAT ITS PUBLISHER ASKS FOR (2026-12-23).
//
// catalog/publisher_citations.json holds that citation and the page of the publisher where it was read.
// gen_site.py prints it (tests/test_publisher_citations.py). This reads the COMMITTED pages, so a table
// entry that never reached the site, or a page that went back to the old text, fails here.
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { test } from "node:test";

const read = (p: string) => readFileSync(new URL(`../../../catalog/${p}`, import.meta.url), "utf8").replace(/\r\n/g, "\n");
const esc = (s: string) => s.replace(/&/g, "&amp;").replace(/</g, "&lt;").replace(/>/g, "&gt;").replace(/"/g, "&quot;").replace(/'/g, "&#x27;");
const count = (hay: string, needle: string) => hay.split(needle).length - 1;

interface Entry { citation?: string; name?: string; attribution?: string; terms_url?: string; note?: string; last_update?: string; read_url: string; read_on: string }
const table: Record<string, Entry> = JSON.parse(read("publisher_citations.json")).sources;
for (const e of Object.values(table)) for (const k of ["citation", "attribution"] as const) { // as load_publisher_citations()
  if (e[k]?.includes("{last_update}")) e[k] = e[k]!.replace("{last_update}", e.last_update!);
}

/** What is wrong with a page for this entry; empty when the page says what the table says. */
function faults(html: string, e: Entry): string[] {
  const out: string[] = [];
  if (!e.citation) return ["the table holds no citation"];
  const block = `<div class="citation-block"><p>${esc(e.citation)}</p></div>\n` + (e.note ? `<p class="proc">${esc(e.note)}</p>\n` : "");
  if (count(html, block) !== 1) out.push("citation block");
  const blocks = [...html.matchAll(/<script type="application\/ld\+json">([\s\S]*?)<\/script>/g)].map((m) => JSON.parse(m[1]));
  const cited = blocks.filter((b) => "citation" in b);
  if (cited.length !== 2 || cited.some((b) => b.citation !== e.citation)) out.push("structured citation");
  if (e.name && (count(html, `<h1>${esc(e.name)}</h1>`) !== 1 || blocks[0].name !== e.name)) out.push("name");
  if (e.attribution && (blocks[0].creditText !== e.attribution
      || count(html, `<dt>Required attribution</dt><dd>${esc(e.attribution)}</dd>`) !== 1)) out.push("attribution");
  if (e.terms_url && count(html, `<dt>Provider terms</dt><dd><a href="${esc(e.terms_url)}">`) !== 1) out.push("terms");
  return out;
}

test("each entry names the page where it was read", () => {
  assert.ok(Object.keys(table).length >= 7);
  for (const [sid, e] of Object.entries(table)) {
    assert.match(e.read_url, /^https:\/\//, sid);
    assert.match(e.read_on, /^\d{4}-\d{2}-\d{2}$/, sid);
    assert.ok(e.citation || e.attribution || e.note, sid);
  }
});

test("the seven pages that were wrong on the live site print the publisher's citation", () => {
  for (const sid of ["cepii_baci", "maddison", "fao_ga", "fao_gb", "fao_ge", "fao_qp", "fao_rp"]) {
    assert.deepEqual(faults(read(`site/${sid}.html`), table[sid]), [], sid);
  }
});

test("control: a page with the old text is reported", () => {
  const old = read("site/maddison.html").split("version 2020").join("2023");   // the terms link is a separate line and stays
  assert.deepEqual(faults(old, table.maddison), ["citation block", "structured citation", "attribution"]);
});

test("maddison is cited as the version that is served", () => {
  // jobs/ingest_maddison.py reads mpd2020.xlsx: 2011 US$, years to 2018.
  assert.match(readFileSync(new URL("../../../jobs/ingest_maddison.py", import.meta.url), "utf8"), /maddison\/data\/mpd2020\.xlsx/);
  assert.match(table.maddison.citation!, /version 2020\. Bolt, Jutta and Jan Luiten van Zanden \(2020\)/);
});

test("ggdc holds two Maddison versions, and its citation names both", () => {
  assert.match(table.ggdc.citation!, /version 2020\. Bolt/);
  assert.match(table.ggdc.citation!, /version 2023: Bolt/);
});

test("BACI: the date that CEPII states, with the day it was read, and no release number", () => {
  // The licence asks for the date of the last update. That our file is that release is not proven.
  const said = "last update stated by CEPII: January 30, 2026 (read on December 23, 2026)";
  const page = read("site/cepii_baci.html");
  for (const t of [table.cepii_baci.citation!, table.cepii_baci.attribution!, page]) {
    assert.ok(t.includes(said));
    assert.doesNotMatch(t, /V20\d{4}|\b20\d{4} version|2026-01-22|\{last_update/);
  }
});

test("no page and no list keeps a wrong FAO dataset name", () => {
  const wrong = ["Agriculture: Energy Use", "Burning — Savanna", "Burning — Crop Residues (domain GA)", "Production / Crops primary", "RFB-family"];
  for (const f of ["fao_ga.html", "fao_gb.html", "fao_ge.html", "fao_qp.html", "fao_rp.html", "catalog.html", "sources_meta.json"]) {
    const t = read(`site/${f}`);
    for (const w of wrong) assert.equal(count(t, w), 0, `${f}: ${w}`);
  }
  const meta = JSON.parse(read("site/sources_meta.json"));
  const idx = JSON.parse(/const IDX=(\[.*?\]);\n/s.exec(read("site/catalog.html"))![1]) as { id: string; name: string }[];
  for (const [sid, e] of Object.entries(table)) if (e.name) {
    assert.equal(meta[sid].name, e.name);
    assert.equal(idx.find((x) => x.id === sid)!.name, e.name);
  }
});
