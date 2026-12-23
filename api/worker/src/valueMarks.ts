// ---------------------------------------------------------------------------
// src/valueMarks.ts  --  what a publisher's mark in place of a number means.
//
// Some publishers print a mark instead of a number (withheld as confidential, not available, too
// unreliable). The store keeps the row with an empty value and the mark; the CSV derive drops every
// row with an empty value (tools/derive_statcan_tables.py, tools/derive_usda_bulk.py,
// tools/derive_ilostat_indicators.py: `WHERE value IS NOT NULL`), so the user's file is silent about
// it. metadata.json says so, as `value_marks`, for the sources in this table and for no other.
//
// The CSV itself is UNCHANGED: clients depend on its form.
//
// GENERATED COPY of catalog/value_marks.json (the source pages read that file);
// test/valueMarks.test.ts fails when the two differ. Meanings are the publisher's own words, from
// the page in definitions_url. Do not reword them.
// ---------------------------------------------------------------------------
export interface ValueMarks {
  note: string;
  marks: { mark: string; meaning: string }[];
  definitions_url: string;
}

export const VALUE_MARKS: Record<string, ValueMarks> = {
  "statcan": {
    "note": "Statistics Canada publishes some cells with a mark instead of a number. The CSV leaves these rows out and does not show the mark, so a missing date can mean that the publisher withheld the value. A row marked 0s is a value that rounds to zero, not a missing one. Marks on published values (for example E, use with caution) are not shown in the CSV either.",
    "marks": [
      {
        "mark": "..",
        "meaning": "not available for a specific reference period"
      },
      {
        "mark": "x",
        "meaning": "suppressed to meet the confidentiality requirements of the Statistics Act"
      },
      {
        "mark": "F",
        "meaning": "too unreliable to be published"
      },
      {
        "mark": "0s",
        "meaning": "value rounded to 0 (zero) where there is a meaningful distinction between true zero and the value that was rounded"
      },
      {
        "mark": "E",
        "meaning": "use with caution"
      }
    ],
    "definitions_url": "https://www.statcan.gc.ca/en/concepts/definitions/guide-symbol"
  },
  "usda": {
    "note": "USDA NASS publishes some cells with a mark instead of a number. The CSV leaves these rows out and does not show the mark, so a missing row can mean that the publisher withheld the value. A row marked (Z) is a small value, not a missing one.",
    "marks": [
      {
        "mark": "(D)",
        "meaning": "Withheld to avoid disclosing data for individual operations"
      },
      {
        "mark": "(Z)",
        "meaning": "Less than half the rounding unit"
      },
      {
        "mark": "(NA)",
        "meaning": "Not available"
      },
      {
        "mark": "(X)",
        "meaning": "Not applicable"
      },
      {
        "mark": "(S)",
        "meaning": "Insufficient number of reports to establish an estimate"
      }
    ],
    "definitions_url": "https://quickstats.nass.usda.gov/src/glossary.pdf"
  },
  "ilostat": {
    "note": "ILOSTAT publishes some cells with a status mark and no number. The CSV leaves these rows out and does not show the mark, so a missing date can mean that the publisher judged the value unreliable. Marks on published values (U, unreliable; B, break in series) are not shown in the CSV either.",
    "marks": [
      {
        "mark": "U",
        "meaning": "Unreliable"
      },
      {
        "mark": "B",
        "meaning": "Break in series"
      }
    ],
    "definitions_url": "https://rplumber.ilo.org/metadata/dic/?var=obs_status&format=.csv"
  }
};

/** The note for one source, or null when its CSVs leave no marked cell out. */
export function valueMarks(source: string): ValueMarks | null {
  return Object.hasOwn(VALUE_MARKS, source) ? VALUE_MARKS[source] : null;
}
