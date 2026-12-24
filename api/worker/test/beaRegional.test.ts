// The texts of the BEA regional series, bea:<table>:<line>:<area> (src/beaRegional.ts), beside the notices of the source.
import assert from "node:assert/strict";
import { test } from "node:test";

import { beaRegionalNote, beaRegionalTable } from "../src/beaRegional.ts";
import { seriesNote, seriesWarning, withDataWarning } from "../src/sourceNotices.ts";

test("the table of an id", () => {
  assert.equal(beaRegionalTable("bea:PRGDP4-1-1:3:72000"), "PRGDP4-1-1");
  for (const id of ["bea:3:05000", "bea:XAINC1:3:05000", "bea:CAINC1:3:0500", "bea:CAINC1:3:05000:A", "ecb:CAINC1:3:05000", "bea:constructor:3:05000"])
    assert.equal(beaRegionalTable(id), null, id);
});

test("a repaired series has the note, and not the notice about zeros", () => {
  assert.deepEqual(seriesWarning("bea:CAINC1:3:05000"), {});
  assert.match(seriesNote("bea:CAINC1:3:05000").data_note!, /^An empty value means that BEA shows no number there/);
  const r = withDataWarning(new Response("x"), "bea:CAINC1:3:05000");
  assert.equal(r.headers.get("x-econdl-data-warning"), null);
  assert.match(r.headers.get("x-econdl-data-note")!, /^An empty value/);
});

test("where the zeros are not repaired, and on the older ids, the warning stays", () => {
  for (const t of ["TASUMMARY1", "PRGDP1-1"]) {
    assert.equal(beaRegionalNote(`bea:${t}:1:01000`), null);
    assert.deepEqual(seriesNote(`bea:${t}:1:01000`), {});
    assert.match(seriesWarning(`bea:${t}:1:01000`).data_warning!, /some zeros in the BEA regional tables are not real zeros/, t);
  }
  assert.match(seriesWarning("bea:70:21227").data_warning!, /mixes numbers from different BEA tables/);
});
