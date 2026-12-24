// ---------------------------------------------------------------------------
// upstream.ts - how the server reads the three APIs: a time limit, a size limit on
// every JSON body, and tool results that say when they are errors.
// ---------------------------------------------------------------------------

export const MAX_CHARS = 45_000;             // per-tool-response ceiling (context-friendly)
export const MCP_MAX_JSON_BYTES = 4 * 1024 * 1024;  // JSON bodies that grow with the fleet (R622)
/**
 * One time budget for a WHOLE tool call. The MCP SDK's client gives up after 60 s by default, and then the
 * user sees no answer at all; so all requests of one call share `callMs`, and a body may end `bodyMs` later.
 */
export const LIMITS = { callMs: 48_000, tryMs: 25_000, bodyMs: 4_000, retryWaitMs: 1_000, retryNeedsMs: 15_000 };
export interface Clock { end: number }
export const startClock = (ms: number = LIMITS.callMs): Clock => ({ end: Date.now() + ms });
export const timeLeft = (c: Clock) => Math.max(0, c.end - Date.now());
/** When the body of a response must have arrived. */
const bodyEnd = new WeakMap<Response, number>();

export type ToolResult = { content: Array<{ type: "text"; text: string }>; isError?: boolean };

export function text(s: string): ToolResult {
  if (s.length > MAX_CHARS) {
    s = s.slice(0, MAX_CHARS) +
      "\n\n[Output truncated at the response ceiling — narrow the query " +
      "(date range, limit, source filter) for complete results.]";
  }
  return { content: [{ type: "text", text: s }] };
}

/** A tool result the client can tell from data: `isError` is set, so no answer is built on it. */
export function fail(s: string): ToolResult {
  return { ...text(s), isError: true };
}

/** Drop a response body without reading it. */
export async function discard(r: Response): Promise<void> {
  try { await r.body?.cancel(); } catch { /* the body is being discarded anyway */ }
}

/** A response body as text, stopping at `cap` bytes: `r.text()` has no ceiling (R615, R622). */
export async function readCapped(r: Response, cap: number): Promise<{ text: string; capped: boolean }> {
  const body = r.body;
  if (!body) return { text: "", capped: false };
  const reader = body.getReader();
  const dec = new TextDecoder();
  let out = "";
  let seen = 0;
  const end = bodyEnd.get(r) ?? Date.now() + LIMITS.tryMs;
  for (;;) {
    let timer: ReturnType<typeof setTimeout> | null = null;
    const step = await Promise.race([
      reader.read(),
      new Promise<null>((res) => { timer = setTimeout(() => res(null), Math.max(0, end - Date.now())); }),
    ]).finally(() => clearTimeout(timer));
    if (step === null) {
      reader.cancel().catch(() => { /* already going away */ });
      throw new Error("the answer did not arrive in time");
    }
    const { done, value } = step;
    if (done) break;
    seen += value.byteLength;
    if (seen > cap) {
      reader.cancel().catch(() => { /* already going away */ });
      return { text: out, capped: true };
    }
    out += dec.decode(value, { stream: true });
  }
  return { text: out + dec.decode(), capped: false };
}

/** JSON body under the ceiling, or null when it is too large or does not parse. */
export async function jsonCapped<T>(r: Response, cap: number = MCP_MAX_JSON_BYTES): Promise<T | null> {
  try {
    const { text: t, capped } = await readCapped(r, cap);
    return capped ? null : JSON.parse(t) as T;
  } catch { return null; }
}

/** The API's answer for an id or a window with no rows: a second try gives the same answer. */
const NOT_TRANSIENT = /"error"\s*:\s*"resolver_empty"/;

/**
 * GET with a time limit and one retry on a transient failure.
 *
 * `retry` is false for a bundle manifest and for a search inside one source: these are asked once. The
 * retry waits a moment. It is also skipped when little time is left, and for an answer that a second try
 * cannot change (NOT_TRANSIENT).
 */
export async function upstream(url: string, apiKey?: string | null, retry: boolean = true, clock: Clock = startClock()): Promise<Response> {
  const headers: Record<string, string> = { "User-Agent": "elkassabgidata-mcp", "X-Elkassabgi-Client": "mcp" };
  if (apiKey) headers["X-API-Key"] = apiKey;
  for (let attempt = 0; ; attempt++) {
    const ctl = new AbortController();
    const wait = Math.min(LIMITS.tryMs, timeLeft(clock));
    const t = setTimeout(() => ctl.abort(new Error(`no answer within ${Math.round(wait / 1000)} s`)), wait);
    const again = () => retry && attempt === 0 && timeLeft(clock) >= LIMITS.retryNeedsMs;
    try {
      const r = await fetch(url, { headers, signal: ctl.signal });
      bodyEnd.set(r, clock.end + LIMITS.bodyMs);
      if (r.status < 500 || !again()) return r;
      const said = (await readCapped(r, 64 * 1024)).text;
      if (NOT_TRANSIENT.test(said)) {
        const same = new Response(said, { status: r.status, headers: { "content-type": "application/json" } });
        bodyEnd.set(same, clock.end + LIMITS.bodyMs);
        return same;
      }
    } catch (e) {
      if (!again()) throw e;
    } finally {
      clearTimeout(t);
    }
    await new Promise((res) => setTimeout(res, LIMITS.retryWaitMs));
  }
}

/** The API's own words for a refusal: they are written to be acted on. */
export async function errorDetail(r: Response): Promise<string> {
  const j = await jsonCapped<{ error?: string; detail?: string }>(r, 64 * 1024);
  return `${j?.error ?? ""}${j?.detail ? " — " + j.detail : ""}`;
}

/** The 5xx answers that the contract defines (api/CONTRACT.md). Any other one is a fault inside the service: its text helps no user and is not relayed. */
const CONTRACT_5XX = new Set(["not_migrated", "resolver_empty", "data_unavailable"]);

export function relayDetail(status: number, d: { error?: string; detail?: string } | null, what: string, advice = ""): ToolResult {
  if (status >= 500 && !CONTRACT_5XX.has(d?.error ?? "")) {
    return fail(`${what}: the service could not answer this request just now. Nothing was read.${advice ? `\n\n${advice}` : " Try again later."}`);
  }
  const detail = `${d?.error ?? ""}${d?.detail ? " — " + d.detail : ""}`;
  return fail(`${what}: upstream returned HTTP ${status}${detail ? ` (${detail})` : ""}${advice ? `\n\n${advice}` : ""}`);
}

export async function relayError(r: Response, what: string, advice = ""): Promise<ToolResult> {
  return relayDetail(r.status, await jsonCapped<{ error?: string; detail?: string }>(r, 64 * 1024), what, advice);
}

export function unreachable(what: string, e: unknown): ToolResult {
  return fail(`${what}: no answer from the data API (${e instanceof Error ? e.message : String(e)}). Nothing was read. Try again in a minute.`);
}
