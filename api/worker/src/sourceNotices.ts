// ---------------------------------------------------------------------------
// src/sourceNotices.ts  --  a warning about the DATA of one source, while a repair is not live.
//
// Copy of catalog/source_notices.json (test/sourceNotices.test.ts keeps the two equal). It is shown in
// metadata.json and each search row (`data_warning`), in the CSV comment header, and in the response header
// `x-econdl-data-warning` of a CSV, because the clients remove the comment header.
//
// TO REMOVE A NOTICE when its repair is live: delete its entry here and in the JSON file.
// ---------------------------------------------------------------------------
export interface SourceNotice { title: string; text: string; action: string }

export const SOURCE_NOTICES: Record<string, SourceNotice> = {
  "idb": {
    "title": "Data warning: many series of this source hold more than one value for the same date.",
    "text": "The publisher also gives these numbers by sex, area, age, sector or survey. Our files do not say which value belongs to which group. This affects more than half of the series, most of them in three datasets: Social Indicators of Latin America and the Caribbean; Population and Housing Censuses Indicators; Database of Priorities for Productivity and Income (PPIs). It has been so since we added this source in July 2026.",
    "action": "Do not use a series that has more than one value for a date. If a series has one value for each date, compare it with the publisher (data.iadb.org) before you use it. We are working on a repair, and this warning stays until the repair is live."
  },
  "fao_et": {
    "title": "Data warning: the values dated 1 January in this source are very likely wrong.",
    "text": "These series are monthly. FAO's file also has one value for the whole year. Since 28 July 2026 our import program puts that value on 1 January in place of the January value. This applies to almost every year of every series. For 2024 and 2025 we very likely have only this 1 January point, and it is not a January value. The values from February to December are not affected by this fault. We found it in our program and in FAO's file. We have not yet compared the download files, so some of them can still hold the correct January values.",
    "action": "Do not use a value dated 1 January. Take the January value from FAO (fao.org/faostat, Temperature change on land). We are working on a repair, and this warning stays until the repair is live."
  },
  "fao_pp": {
    "title": "Data warning: values dated 1 January 2010 or later are very likely wrong in many of the series named Producer Price (LCU/tonne).",
    "text": "For many of these prices in local currency, FAO also gives monthly prices since 2010. Since 28 July 2026 our import program puts the price of the last month that FAO gives for a year, mostly December, on 1 January. It is there in place of the January price or the yearly price. More than half of the local-currency series are affected. For 2023 and later these series very likely have only this 1 January point. The values from February to December, the years before 2010, and the yearly series in US dollars, in standard local currency (SLC) and as an index are not affected by this fault. We found it in our program and in FAO's file. We have not yet compared the download files, so some of them can still hold the correct values.",
    "action": "Do not use a local-currency value dated 1 January 2010 or later. Take it from FAO (fao.org/faostat, Producer Prices). We are working on a repair, and this warning stays until the repair is live."
  },
  "bea": {
    "title": "Data warning: some zeros in the BEA regional tables are not real zeros.",
    "text": "In the BEA regional tables (for example earnings and GDP by industry), a value of 0 in our file can be a figure that BEA does not show: withheld to protect confidential information, marked \"(D)\". BEA also publishes true zeros, and our file does not tell them apart.",
    "action": "Check a 0 in BEA's own table before you use it, and do not add up series that contain a 0."
  },
  "cbs_nl": {
    "title": "Data warning: some tables of this source hold months, quarters and years in one series.",
    "text": "In such a table our file gives the figures of a month, a quarter, a half-year and a year the same name in the column series_id. So one series can have two values for one date, for example January and the first quarter. In at least one table (83817NED) both half-years stand on 1 July, and in another (84954NED) several weeks stand on one date. This stays so until we have read a table again from the publisher. In the new file each frequency has its own series_id: one frequency, mostly the finest one, keeps the old series_id, and each other one has a mark in it, for example :period_type=JJ for years, :period_type=KW for quarters and :period_type=HJ for half-years. The id and the download address of a table do not change.",
    "action": "If your code selects rows by series_id, look for the marks: without them it finds no yearly or quarterly rows in a new file, and gets no error. In a file without marks, do not use a series that has more than one value for a date, and look at the time between the dates before you use a series as monthly or quarterly."
  }
};

export const DATA_WARNING_HEADER = "x-econdl-data-warning";

/** The whole notice of a source as one string, or null. */
export function dataWarning(source: string): string | null {
  const n = Object.hasOwn(SOURCE_NOTICES, source) ? SOURCE_NOTICES[source] : null;
  return n ? `${n.title} ${n.text} ${n.action}` : null;
}

/** The same answer; a 200 CSV of a source with a notice also carries it as a response header. */
export function withDataWarning(resp: Response, source: string): Response {
  const w = resp.status === 200 ? dataWarning(source) : null;
  if (w) {
    resp.headers.set(DATA_WARNING_HEADER, w);
    resp.headers.set("access-control-expose-headers", DATA_WARNING_HEADER);
  }
  return resp;
}
