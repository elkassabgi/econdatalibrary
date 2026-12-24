// ---------------------------------------------------------------------------
// src/metadata.ts  --  GET /v1/series/{id}.metadata.json, fully live from D1.
//
// Builds the CONTRACT.md metadata.json from catalog.db (series + source +
// license) and, where available, freshness (unit_state) for last_updated.
//
// HONEST FIELD POLICY (CONTRACT.md): description_key / description_processing /
// citation_short / citation_long come from the series-tier metadata pass
// (Task #5), which has not run for every series. A description that the row does
// not have is OMITTED, never faked. A citation that the row does not have is made
// from the facts of its source (citation.ts). We DO surface the per-series
// `description` and producer `citation` strings that some series already carry
// in metadata JSON, under clearly-named keys, and we never invent obs_count:
// it requires reading the parquet rows (the R2 path), so it is omitted here and
// the .csv body is the source of truth for the actual row count.
// ---------------------------------------------------------------------------

import type { Env, SeriesRow, SourceRow, LicenseRow, LastUpdateRow } from "./types.ts";
import { closingNote, unknownOrReplaced } from "./replacedIds.ts";
import { seriesNote, seriesWarning } from "./sourceNotices.ts";
import { standing } from "./standing.ts";
import { SELECT_SERIES, SELECT_SOURCE, SELECT_LICENSE, UNIT_STATE_FOR_SOURCE } from "./sql.ts";
import { noValuesDetail } from "./noValues.ts";
import { json, licenseBlock, sourceOf, localizedTitle, dbForSeries } from "./util.ts";
import { datesNote } from "./datesNote.ts";
import { sourceCitation } from "./citation.ts";
import { etrNote } from "./seriesHeader.ts";

interface SeriesMeta {
  citation?: string;
  description?: string;
  description_key?: unknown;
  description_processing?: unknown;
  citation_short?: string;
  citation_long?: string;
  [k: string]: unknown;
}

export async function handleMetadata(seriesId: string, env: Env, lang = "en"): Promise<Response> {
  const series = await dbForSeries(env, seriesId).prepare(SELECT_SERIES).bind(seriesId).first<SeriesRow>();
  if (!series) return unknownOrReplaced(seriesId, env);

  const source = sourceOf(seriesId);
  const srcRow = await env.CATALOG.prepare(SELECT_SOURCE).bind(source).first<SourceRow>();
  const licId = series.license_id ?? srcRow?.license_id ?? null;
  const licRow = licId
    ? await env.CATALOG.prepare(SELECT_LICENSE).bind(licId).first<LicenseRow>()
    : null;

  // Parse per-series metadata JSON for producer citation / description (honest:
  // only emit what is actually present).
  let meta: SeriesMeta = {};
  if (series.metadata) {
    try {
      meta = JSON.parse(series.metadata) as SeriesMeta;
    } catch {
      meta = {};
    }
  }

  // last_updated: prefer the series row's own column; fall back to the source's
  // freshness last_success_utc. Never fabricate -> null if neither exists.
  let lastUpdated: string | null = series.last_updated;
  if (!lastUpdated) {
    const units = await env.CATALOG.prepare(UNIT_STATE_FOR_SOURCE)
      .bind(source).all<LastUpdateRow>();
    const all = (units.results ?? []).find((u) => u.unit_id === "_all");
    lastUpdated = (all ?? units.results?.[0])?.last_success_utc ?? null;
  }

  const out: Record<string, unknown> = {
    series_id: seriesId,
    source,
    title: series.title,
    frequency: series.frequency,
    unit: series.unit,
    geography: series.geography,
    category: series.category,
    start_date: series.start_date,
    end_date: series.end_date,
    ...datesNote(env),
    // obs_count intentionally OMITTED: it requires reading the parquet rows (R2);
    // the .csv response is the source of truth for the row count. Never faked.
    license: licenseBlock(licRow),
    attribution: srcRow?.attribution ?? null,
    homepage: srcRow?.homepage ?? null,
    terms_url: srcRow?.terms_url ?? null,
    last_updated: lastUpdated,
    csv_url: `/v1/series/${encodeURIComponent(seriesId)}.csv`,
  };
  Object.assign(out, seriesWarning(seriesId), seriesNote(seriesId)); // while a repair is not live; no field for every other series
  const closing = await closingNote(seriesId, env);                 // an old id beside its new ones; asks nothing for other ids
  if (closing.data_note) Object.assign(out, closing, { data_note: [out.data_note, closing.data_note].filter(Boolean).join(" ") });

  const still = await standing(seriesId, series.end_date, env);     // the publisher's file of today has no numbers for it; {} for the others
  if (still.data_note) still.data_note = [out.data_note, still.data_note].filter(Boolean).join(" ");
  Object.assign(out, still);

  // Human-context fields (CONTRACT.md v1.1 pin, byte-for-byte with the dev shim).
  // Prefer the series-tier metadata pass (Task #5) keys verbatim when present;
  // ELSE fall back to the catalog's existing `description` / `citation` keys.
  // Fields absent under both are OMITTED, never faked.
  if (meta.description_key != null && meta.description_key !== "") {
    out.description_key = meta.description_key;
  } else if (typeof meta.description === "string" && meta.description) {
    out.description = meta.description;
  }
  // The same note as in the CSV header, for a reader who takes the metadata and the bare rows (?raw=1).
  if (source === "etr") {
    const had = out.description_key;
    out.description_key = [...(Array.isArray(had) ? had : had != null ? [had] : []), etrNote(seriesId)];
  }
  if (meta.description_processing != null && meta.description_processing !== "") {
    out.description_processing = meta.description_processing;
  }
  if (
    (typeof meta.citation_short === "string" && meta.citation_short) ||
    (typeof meta.citation_long === "string" && meta.citation_long)
  ) {
    if (typeof meta.citation_short === "string" && meta.citation_short) {
      out.citation_short = meta.citation_short;
    }
    if (typeof meta.citation_long === "string" && meta.citation_long) {
      out.citation_long = meta.citation_long;
    }
  } else if (typeof meta.citation === "string" && meta.citation) {
    // producer citation FIRST (CONTRACT.md), library compiled-by appended.
    out.citation_short = meta.citation;
    out.citation_long = `${meta.citation}. Compiled by Elkassabgi Data Library.`;
  } else {
    Object.assign(out, sourceCitation(srcRow));
  }

  // i18n: serve the source-official localized title when ?lang= was asked for AND
  // we have it; English otherwise. `title_en` preserves the native label so it is
  // never lost. For lang=en this block is a no-op (byte-identical pre-i18n shape).
  if (lang !== "en") {
    const localized = localizedTitle(meta as { titles?: Record<string, string> }, out.title, lang);
    if (localized !== out.title) {
      out.title_en = out.title;
      out.title = localized;
    }
    out.lang = lang;
  }

  // The publisher shows no number for any period (src/noValues.ts): no dates and no download are offered for it.
  const noValues = noValuesDetail(series);
  if (noValues !== null) Object.assign(out, { start_date: null, end_date: null, csv_url: null, no_published_values: noValues });

  return json(out);
}
