// Two editions of the Ecological Threat Report sit side by side for the year 2024, and they use two methods. A user
// must see it on every etr series: in the CSV header and in the metadata.
import assert from "node:assert/strict";
import test from "node:test";

import { handleMetadata } from "../src/metadata.ts";
import { ETR_2024_EDITION_ONLY, ETR_ENDED_NOTE, ETR_NOTE, etrNote, headerRows } from "../src/seriesHeader.ts";
import type { Env } from "../src/types.ts";

async function meta(id: string, metadata: string | null = null) {
  const series = { series_id: id, source_id: id.split(":")[0], title: "t", metadata, last_updated: "2026-12-23", license_id: null };
  const db = { prepare: (sql: string) => ({ bind: () => ({
    first: async () => (/FROM series/i.test(sql) ? series : null), all: async () => ({ results: [] }) }) }) };
  return JSON.parse(await (await handleMetadata(id, { CATALOG: db } as unknown as Env)).text()) as Record<string, unknown>;
}

test("the 35 countries are marked as the ended 2024 edition, also a name with a comma or an accent", () => {
  assert.equal(ETR_2024_EDITION_ONLY.size, 35);
  for (const c of ["Tuvalu", "Virgin Islands, U.S.", "São Tomé and Príncipe"]) {
    assert.equal(etrNote("etr:ETR:Overall_Score:" + c), ETR_ENDED_NOTE);
  }
  assert.match(ETR_ENDED_NOTE, /^2024 edition, ended/);
  assert.match(ETR_ENDED_NOTE, /file name/);
});

test("a country of the 2025 edition gets the other note", () => {
  for (const c of ["Niger", "Türkiye", "Germany"]) assert.equal(etrNote("etr:ETR:Water_Risk:" + c), ETR_NOTE);
});

test("both notes stay inside the header's 78 columns", () => {
  for (const n of [ETR_NOTE, ETR_ENDED_NOTE]) {
    for (const l of headerRows("Caveat", n).split("\n").filter(Boolean)) assert.ok(l.length <= 78 && l.startsWith("#  "), l);
  }
});

test("the metadata carries the note, after what the catalogue already says", async () => {
  assert.deepEqual((await meta("etr:ETR:Overall_Score:Tuvalu")).description_key, [ETR_ENDED_NOTE]);
  assert.deepEqual((await meta("etr:ETR:Overall_Score:Niger", '{"description_key":["a"]}')).description_key, ["a", ETR_NOTE]);
});

test("another source gets no etr note", async () => {
  assert.equal("description_key" in (await meta("gti:GTI:score:Niger")), false);
});
