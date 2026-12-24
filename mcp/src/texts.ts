// ---------------------------------------------------------------------------
// texts.ts - the standing texts the server shows. Every public sentence about the
// hf data is here or in tools.ts: read BOTH in full after a change of wording.
// The honesty charter has a copy in assistant/src/prompt.ts (kept word for word;
// test/texts.test.ts fails when the two differ).
// ---------------------------------------------------------------------------

export const VERSION = "1.3.0";

export const ECON = "https://econdl-api.elkassabgi.workers.dev";
export const IP_API = "https://api.ipdatalibrary.com";
export const HF_API = "https://api.hfdatalibrary.com";
export const HF_SITE = "https://hfdatalibrary.com";
// econ's account page creates the family account (one account for every library).
export const ACCOUNT_URL = "https://econdatalibrary.com/account";
export const HF_TERMS_URL = "https://hfdatalibrary.com/pages/terms";

// How to get and configure the key - true wherever it is shown.
export const KEY_HOWTO =
  "the free ElkassabgiData API key - ONE account for every Elkassabgi data library " +
  "(hfdatalibrary.com, econdatalibrary.com, ipdatalibrary.com, and future ones). If you " +
  `registered on any of them, that key works here. Get one free at ${ACCOUNT_URL} , then add it ` +
  "to this MCP server's configuration (Authorization: Bearer <key>, X-API-Key header, or " +
  "?api_key=<key> appended to the server URL). Do not type the key into the chat.";
// for a tool that is free itself but hands out URLs that need the key (AR-186 #6)
export const KEY_FOR_URLS_MSG = "Downloading these URLs requires " + KEY_HOWTO;

export const HF_NOTICE =
  "NOTE: HF data is provided for academic research only - not for trading, not investment advice, no warranty " +
  `(Terms of Use: ${HF_TERMS_URL}).`;
// The sentence the publisher's terms ask everyone who shares the data to keep (hf Terms of Use, section 6).
export const IEX_ATTRIBUTION =
  "Attribution to keep with the data: Data provided for free by IEX. By accessing or using IEX Historical Data, " +
  "you agree to the IEX Historical Data Terms of Use (https://www.iex.io/legal/hist-data-terms).";

// The period the IP site states for vintage v2026-07-16 (ipdatalibrary.com/cite, read 2026-12-23). Change it with the vintage.
export const IP_PERIOD =
  "Period: US patents granted 1976-01-06 to 2025-12-30 (vintage v2026-07-16). Patents granted before or after it are not in the files.";

// ── the 25 academic variables, as the published dictionary states them ───────
export const VARIABLES_25 = `The 25 pre-computed academic variables (per ticker, per trading day, raw & clean; source: hfdatalibrary.com/pages/dictionary):
1. Realized variance (5-min) — RV = Σ r² using 5-minute sampled returns
2. Realized variance (1-min) — RV = Σ r² using all 1-minute returns
3. Bipower variation — BV = (π/2) Σ |r_i||r_(i-1)| (Barndorff-Nielsen and Shephard 2004)
4. Parkinson range volatility — σ² = (1/4 ln 2)(ln H/L)² (Parkinson 1980)
5. Rogers-Satchell volatility — RS = ln(H/O)·ln(H/C) + ln(L/O)·ln(L/C) — drift-independent per-day core of Yang-Zhang (Rogers & Satchell 1991; Yang and Zhang 2000)
6. Roll implied spread — S = 2√(−Cov(r_t, r_(t-1))) in basis points (Roll 1984)
7. Corwin-Schultz spread — high-low spread estimator (Corwin and Schultz 2012)
8. AC(1) — first-order autocorrelation of 1-minute log returns
9. VR(5) — variance ratio: Var(5-min returns) / [5 × Var(1-min returns)]
10. VR(10) — variance ratio: Var(10-min returns) / [10 × Var(1-min returns)]
11. BNS z-statistic — z = √M(1 − BV/RV)/√(θ·max(1, TQ/BV²)), θ = π²/4 + π − 5, TQ = tri-power quarticity, on 5-minute returns (Barndorff-Nielsen & Shephard 2006; Huang & Tauchen 2005)
12. BNS jump (1%) — indicator: 1 if z > 2.326
13. BNS jump (5%) — indicator: 1 if z > 1.645
14. Amihud illiquidity — |r_daily| / dollar volume (Amihud 2002)
15. Daily dollar volume — Σ (Close_i × Volume_i)
16. Daily share volume — Σ Volume_i
17. Traded bars — number of 1-minute bars with actual trading (Volume > 0)
18. Gap rate — fraction of the daily session grid (390 bars; fewer on an early-close day for a ticker that trades through the short session) with no trade
19. Observed bars — number of bars with actual trades
20. Longest gap — maximum consecutive missing bars in the day
21. Max bars since last trade — largest gap between consecutive observed bars
22. Open-to-close return — ln(Close_last / Open_first)
23. Overnight return — ln(Open_today / Close_yesterday)
24. Daily high-low range — ln(High_max / Low_min)
25. Intraday return std — standard deviation of 1-minute log returns`;

export const HONESTY_CHARTER = `ElkassabgiData honesty charter (relay these caveats with any analysis):
• HF data is IEX Exchange HIST only, 2022-03-07 to the present: IEX is ~2-3% of consolidated volume, so volumes and some prices differ from the full tape. The ticker list is not point-in-time: names are not added or removed automatically as companies list or delist. HF data is provided for academic research only - not for trading, not investment advice, no warranty (Terms of Use: https://hfdatalibrary.com/pages/terms).
• 1-minute bars are NOT tick data: no quotes, no trade-level timestamps, no order book.
• Econ licensing is PER SOURCE: most are CC-BY-class (attribution required); a substantial share are non-commercial (commercial_ok=false in the metadata), and some forbid modification (no_modify). Data whose licence does not allow redistribution is not served or offered for download. The license ships in every series' metadata — honor it.
• IP measures cover US patents granted 1976 to 2025 and are computed from USPTO data (public domain, via PatentsView bulk tables); they are not the official USPTO record. Forward-citation counts are right-censored for recent patents.
• Freshness is the date of a source's last successful update, not the newest date in its data: some series hold dates after today (projections, period-end labels). A source with no update record is shown as such (see get_data_freshness).
• Missing values stay missing: nothing is interpolated, forward-filled, or invented anywhere in the pipeline.`;

export const ABOUT =
  "ElkassabgiData (elkassabgidata.com) is a family of free, research-grade data libraries " +
  "by Ahmed Elkassabgi: HF Data Library (1-minute US equity OHLCV from IEX Exchange HIST, 2022-03-07→present, " +
  "raw+clean, " +
  "25 academic variables), Econ Data Library (billions of economic/financial series from hundreds of " +
  "sources with per-series licensing and citations) and IP Data Library (patent & innovation measures " +
  "from USPTO data). Live figures: get_family_status. ONE free account works across every " +
  `library, current and future: ${ACCOUNT_URL}. Cite series using the attribution shipped in their metadata.`;

export const LANDING = `<!doctype html><html><head><meta charset="utf-8"><title>ElkassabgiData MCP</title>
<meta name="viewport" content="width=device-width,initial-scale=1">
<style>body{font-family:system-ui;max-width:680px;margin:3rem auto;padding:0 1rem;color:#111827;line-height:1.6}
h1{font-family:Georgia,serif}code{background:#f3f4f6;padding:.15rem .4rem;border-radius:5px}
.gold{color:#977f3f}</style></head><body>
<h1>Elkassabgi<span class="gold">Data</span> MCP server</h1>
<p>AI-native access to the family of free research data libraries —
<a href="https://econdatalibrary.com">Econ Data Library</a> (billions of economic series),
<a href="https://hfdatalibrary.com">HF Data Library</a> (1-minute US equity data) and
<a href="https://ipdatalibrary.com">IP Data Library</a> (patent &amp; innovation measures) - one server for all of them.</p>
<p><b>Connect:</b> add this server to Claude, Cursor, or any MCP client:</p>
<p><code>https://elkassabgidata-mcp.elkassabgi.workers.dev/mcp</code></p>
<p><b>Downloads</b> need the free ElkassabgiData key (browse/search is open). Configure it as an
<code>X-API-Key</code> header, <code>Authorization: Bearer</code>, or append
<code>?api_key=YOUR_KEY</code> to the URL above.
<a href="https://econdatalibrary.com/account">Get a free key</a> — one account for every library.</p>
<p>Tools: search &amp; fetch econ series with citations · value checks · bundle manifests · per-source freshness board ·
HF ticker list, file manifests and bars/variables download links · IP bundle download links · family status ·
honesty charter · analysis prompts.</p>
</body></html>`;
