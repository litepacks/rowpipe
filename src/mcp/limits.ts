import { delimiter as PATH_LIST_DELIMITER } from "node:path";

/**
 * Single source of truth for every limit and access policy of the rowpipe MCP server.
 *
 * Nothing else under src/mcp should hard-code a row count, byte budget, timeout or root
 * directory. Every value can be overridden through an environment variable so operators can
 * tighten (or deliberately relax) the server without code changes:
 *
 *   ROWPIPE_MCP_ROOTS               Allowed root directories, separated by the OS path delimiter
 *                                   (":" on macOS/Linux, ";" on Windows). Default: the server's cwd.
 *                                   Use "*" to disable the sandbox (not recommended).
 *   ROWPIPE_MCP_MAX_RESPONSE_BYTES  Hard budget for row payloads returned by one tool call.
 *   ROWPIPE_MCP_MAX_CELL_CHARS      Cells longer than this are truncated.
 *   ROWPIPE_MCP_MAX_SCAN_ROWS       Upper bound for any "scan N rows" parameter (inspect, schema, stats, profile).
 *   ROWPIPE_MCP_MAX_COLUMNS         Maximum column descriptors listed by rowpipe_inspect / rowpipe_schema.
 *   ROWPIPE_MCP_MAX_QUERY_ROWS      Upper bound for rowpipe_query `limit`.
 *   ROWPIPE_MCP_TIMEOUT_MS          Per-tool timeout.
 */
export interface McpLimits {
  /** Rows returned by rowpipe_query. */
  query: { defaultRows: number; maxRows: number };
  /** Rows returned by rowpipe_table. */
  table: { defaultRows: number; maxRows: number };
  /** Rows returned by rowpipe_sample. */
  sample: { defaultSize: number; maxSize: number };
  /** Sample diff events returned by rowpipe_diff. */
  diff: { defaultEvents: number; maxEvents: number };
  /** How many rows analytical tools may scan. `max` also caps user supplied `sample` values. */
  scan: {
    inspectDefault: number;
    schemaDefault: number;
    statsDefault: number;
    profileDefault: number;
    max: number;
  };
  /** Maximum number of column descriptors returned by inspect / schema. */
  maxColumns: number;
  /** Size guards applied to everything that is sent back to the model. */
  response: { maxBytes: number; maxCellChars: number; maxTextChars: number };
  /** Per-tool execution timeout in milliseconds. */
  timeoutMs: number;
  /** Directories the server may read from / write to. `null` means unrestricted. */
  roots: string[] | null;
}

function envInt(name: string, fallback: number): number {
  const raw = process.env[name];
  if (raw === undefined || raw.trim() === "") return fallback;
  const n = Number(raw);
  return Number.isFinite(n) && n > 0 ? Math.floor(n) : fallback;
}

function resolveRoots(): string[] | null {
  const raw = process.env.ROWPIPE_MCP_ROOTS;
  if (raw === undefined || raw.trim() === "") return [process.cwd()];
  if (raw.trim() === "*") return null;
  const roots = raw
    .split(PATH_LIST_DELIMITER)
    .map((r) => r.trim())
    .filter(Boolean);
  return roots.length > 0 ? roots : [process.cwd()];
}

/** Resolves limits at call time so environment overrides (and tests) are always honoured. */
export function getMcpLimits(): McpLimits {
  const maxScan = envInt("ROWPIPE_MCP_MAX_SCAN_ROWS", 5_000_000);
  const maxQuery = envInt("ROWPIPE_MCP_MAX_QUERY_ROWS", 1000);
  const maxBytes = envInt("ROWPIPE_MCP_MAX_RESPONSE_BYTES", 256 * 1024);

  return {
    query: { defaultRows: Math.min(100, maxQuery), maxRows: maxQuery },
    table: { defaultRows: 20, maxRows: 200 },
    sample: { defaultSize: 10, maxSize: 500 },
    diff: { defaultEvents: 20, maxEvents: 100 },
    scan: {
      inspectDefault: Math.min(100_000, maxScan),
      schemaDefault: Math.min(10_000, maxScan),
      statsDefault: Math.min(1_000_000, maxScan),
      profileDefault: Math.min(1_000_000, maxScan),
      max: maxScan,
    },
    response: {
      maxBytes,
      maxCellChars: envInt("ROWPIPE_MCP_MAX_CELL_CHARS", 2000),
      maxTextChars: maxBytes,
    },
    maxColumns: envInt("ROWPIPE_MCP_MAX_COLUMNS", 500),
    timeoutMs: envInt("ROWPIPE_MCP_TIMEOUT_MS", 120_000),
    roots: resolveRoots(),
  };
}

/**
 * Normalises a user supplied count: non-numeric / non-finite values fall back to `fallback`,
 * everything else is floored and clamped into [min, max].
 */
export function clampInt(value: unknown, fallback: number, max: number, min = 1): number {
  const n = typeof value === "number" && Number.isFinite(value) ? Math.floor(value) : fallback;
  return Math.min(Math.max(n, min), max);
}
