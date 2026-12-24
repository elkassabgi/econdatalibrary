// ---------------------------------------------------------------------------
// ElkassabgiData MCP server — AI-native access to the family of free
// research-grade data libraries, ONE server for all of them:
//   * Econ Data Library  (econdatalibrary.com)  — billions of economic series
//   * HF Data Library    (hfdatalibrary.com)    — 1-minute US equity bars
//   * IP Data Library    (ipdatalibrary.com)    — patent & innovation measures
//
// Design rules (mirroring the sites exactly):
//   * BROWSE IS FREE, DOWNLOADS ARE KEYED: search/metadata/freshness/status
//     tools work without a key; data tools require the free ElkassabgiData
//     API key (ONE account across every library, current and future).
//   * HONESTY IS LAW: upstream error messages (401/404/429/501/502) are
//     relayed — they are designed to be actionable. Data caveats
//     (coverage, licensing, freshness, empty values) ship WITH the data, and
//     truncation is always disclosed, never silent.
//   * The user's key passes through per-request (header or ?api_key= on the
//     configured URL) into ctx.props; it is never stored, logged, or echoed
//     back into the conversation.
//
// This file is the Worker and Durable Object shell. The tools are in tools.ts,
// the standing texts in texts.ts, the CSV reader in csvscan.ts, the freshness
// wording in freshness.ts, the API reads in upstream.ts. Tests: npm test.
// ---------------------------------------------------------------------------

import { McpServer } from "@modelcontextprotocol/sdk/server/mcp.js";
import { McpAgent } from "agents/mcp";
import { LANDING, VERSION } from "./texts.ts";
import { registerTools } from "./tools.ts";

interface Env {
  MCP_OBJECT: DurableObjectNamespace;
}
type Props = { apiKey: string | null };

export class ElkassabgiDataMCP extends McpAgent<Env, Record<string, never>, Props> {
  // `any`: the agents package carries its own copy of the MCP SDK, and TypeScript refuses to equate
  // the two McpServer classes (a private field). They are the same class at run time.
  server: any = new McpServer({ name: "elkassabgidata", version: VERSION });

  async init() {
    registerTools(this.server, () => this.props?.apiKey ?? null);
  }
}

// ── entry: extract the per-request key into props, serve /mcp ────────────────
const handler = ElkassabgiDataMCP.serve("/mcp", { binding: "MCP_OBJECT" });

export default {
  async fetch(request: Request, env: Env, ctx: ExecutionContext): Promise<Response> {
    const url = new URL(request.url);
    if (url.pathname === "/" && request.method === "GET") {
      return new Response(LANDING, { headers: { "content-type": "text/html; charset=utf-8" } });
    }
    const auth = request.headers.get("authorization") ?? "";
    const apiKey =
      request.headers.get("x-api-key")?.trim() ||
      (auth.toLowerCase().startsWith("bearer ") ? auth.slice(7).trim() : "") ||
      url.searchParams.get("api_key")?.trim() || null;
    (ctx as ExecutionContext & { props: Props }).props = { apiKey };
    return handler.fetch(request, env, ctx);
  },
};
