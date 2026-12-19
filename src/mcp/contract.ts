import type { z } from "mcponce";
import { createPipeline } from "../core/pipeline.js";
import type { Row, TabularReader } from "../core/types.js";
import { formatTable } from "../utils/formatting.js";
import { McpToolError } from "./errors.js";
import { getMcpLimits } from "./limits.js";
import { guardPath } from "./paths.js";

/* -------------------------------------------------------------------------- */
/* Tool definition helper                                                      */
/* -------------------------------------------------------------------------- */

export interface RowpipeToolAnnotations {
  readOnlyHint: boolean;
  destructiveHint: boolean;
  idempotentHint: boolean;
  openWorldHint: boolean;
}

/** Hints for tools that only read local files. */
export const READ_ONLY: RowpipeToolAnnotations = {
  readOnlyHint: true,
  destructiveHint: false,
  idempotentHint: true,
  openWorldHint: false,
};

/** Hints for tools that write files (and may overwrite when explicitly asked to). */
export const WRITES_FILES: RowpipeToolAnnotations = {
  readOnlyHint: false,
  destructiveHint: true,
  idempotentHint: true,
  openWorldHint: false,
};

export type ToolPayload = Record<string, unknown>;

export interface ToolSpec<A extends object> {
  name: string;
  title: string;
  description: string;
  annotations: RowpipeToolAnnotations;
  inputSchema: z.ZodTypeAny;
  outputSchema: z.ZodTypeAny;
  /** Argument names holding paths that are only read. */
  readPaths?: ReadonlyArray<keyof A & string>;
  /** Argument names holding paths that are written. */
  writePaths?: ReadonlyArray<keyof A & string>;
  /** The tool logic. Receives sandbox-validated, symlink-resolved paths. */
  run: (args: A) => Promise<ToolPayload>;
}

/**
 * Builds a tool definition with one uniform contract:
 *  - every path argument is validated against the MCP sandbox before `run` is called;
 *  - successful calls always return an object (`structuredContent`) matching `outputSchema`,
 *    plus a text rendering for clients that only show text;
 *  - failures return `isError: true` with a machine readable `{code, message, hint}` in `_meta`.
 *
 * `execute` returns the raw payload (used by resource templates and tests);
 * `handler` returns the MCP wire result.
 */
export function defineTool<A extends object>(spec: ToolSpec<A>) {
  const execute = async (args: A): Promise<ToolPayload> => {
    const safe = { ...args } as Record<string, unknown>;
    for (const key of spec.readPaths ?? []) {
      if (typeof safe[key] === "string") safe[key] = await guardPath(safe[key] as string, "read");
    }
    for (const key of spec.writePaths ?? []) {
      if (typeof safe[key] === "string") safe[key] = await guardPath(safe[key] as string, "write");
    }
    return spec.run(safe as A);
  };

  const handler = async (args: A) => {
    try {
      return shapeResult(await execute(args));
    } catch (err) {
      return errorResult(err);
    }
  };

  return {
    name: spec.name,
    title: spec.title,
    description: spec.description,
    annotations: spec.annotations,
    inputSchema: spec.inputSchema,
    outputSchema: spec.outputSchema,
    timeoutMs: getMcpLimits().timeoutMs,
    execute,
    handler,
  };
}

/* -------------------------------------------------------------------------- */
/* Result shaping                                                              */
/* -------------------------------------------------------------------------- */

const TEXT_FORMATS = new Set(["markdown", "table", "summary"]);

export function shapeResult(payload: ToolPayload) {
  const isTextView = TEXT_FORMATS.has(String(payload.format)) && typeof payload.text === "string";
  const text = isTextView ? (payload.text as string) : JSON.stringify(payload);
  return {
    content: [{ type: "text" as const, text }],
    structuredContent: payload,
    data: payload,
  };
}

export interface ToolErrorPayload {
  code: string;
  message: string;
  hint?: string;
  file?: string;
}

export function toErrorPayload(err: unknown): ToolErrorPayload {
  const e = err as { code?: unknown; name?: string; message?: string; hint?: unknown; file?: unknown };
  const sysCode = typeof e?.code === "string" ? e.code : undefined;

  if (sysCode === "ENOENT") {
    return { code: "FILE_NOT_FOUND", message: e.message ?? "File not found", hint: "Check the path; relative paths resolve from the server's working directory." };
  }
  if (sysCode === "EACCES" || sysCode === "EPERM") {
    return { code: "PERMISSION_DENIED", message: e.message ?? "Permission denied" };
  }

  return {
    code: sysCode ?? (e?.name && e.name !== "Error" ? e.name : "TOOL_ERROR"),
    message: e?.message ?? String(err),
    hint: typeof e?.hint === "string" ? e.hint : undefined,
    file: typeof e?.file === "string" ? e.file : undefined,
  };
}

export function errorResult(err: unknown) {
  const payload = toErrorPayload(err);
  const text = payload.hint ? `${payload.message}\nHint: ${payload.hint}` : payload.message;
  return {
    isError: true as const,
    content: [{ type: "text" as const, text: `[${payload.code}] ${text}` }],
    // Kept out of `structuredContent` on purpose: error results must not be validated
    // against the tool's success outputSchema.
    _meta: { rowpipe: { error: payload } },
  };
}

/* -------------------------------------------------------------------------- */
/* Scanning with a row budget                                                  */
/* -------------------------------------------------------------------------- */

export interface ScanInfo {
  rowsScanned: number;
  limit: number;
  /** True when the dataset has more rows than `limit`, i.e. results describe a prefix. */
  truncated: boolean;
}

/** Feeds at most `limit` rows to `onRow` and reports whether more rows were left unread. */
export async function scanRows(
  reader: TabularReader,
  limit: number,
  onRow: (row: Row) => void
): Promise<ScanInfo> {
  const pipeline = createPipeline(reader, { maxRows: limit + 1 });
  let count = 0;
  for await (const row of pipeline.rows()) {
    if (count >= limit) return { rowsScanned: count, limit, truncated: true };
    onRow(row);
    count++;
  }
  return { rowsScanned: count, limit, truncated: false };
}

/* -------------------------------------------------------------------------- */
/* Row payload budgeting & rendering                                           */
/* -------------------------------------------------------------------------- */

export function cellText(value: unknown): string {
  if (value === null || value === undefined) return "";
  const s = typeof value === "object" ? JSON.stringify(value) : String(value);
  return s.replace(/\r?\n|\r/g, " ");
}

/** Truncates over-long string cells and reports how many were cut. */
export function sanitizeRows(rows: Row[], maxCellChars: number): { rows: Row[]; cellsTruncated: number } {
  let cellsTruncated = 0;
  const out = rows.map((row) => {
    let copy: Row | null = null;
    for (const key in row) {
      const v = row[key];
      if (typeof v === "string" && v.length > maxCellChars) {
        copy ??= { ...row };
        copy[key] = `${v.slice(0, maxCellChars)}… [+${v.length - maxCellChars} chars]`;
        cellsTruncated++;
      }
    }
    return copy ?? row;
  });
  return { rows: out, cellsTruncated };
}

/** Keeps rows while the serialized payload stays inside `maxBytes` (always keeps at least one). */
export function fitRowsToBudget(rows: Row[], maxBytes: number): { rows: Row[]; omitted: number } {
  let bytes = 0;
  let keep = 0;
  for (const row of rows) {
    bytes += Buffer.byteLength(JSON.stringify(row), "utf8") + 1;
    if (bytes > maxBytes && keep > 0) break;
    keep++;
  }
  return { rows: keep === rows.length ? rows : rows.slice(0, keep), omitted: rows.length - keep };
}

export type RowFormat = "json" | "markdown" | "table";

function escapeMarkdownCell(value: unknown): string {
  return cellText(value).replace(/\\/g, "\\\\").replace(/\|/g, "\\|");
}

export function renderRows(rows: Row[], format: "markdown" | "table", emptyMessage: string): string {
  if (rows.length === 0) return emptyMessage;
  const headers = Object.keys(rows[0]!);

  if (format === "markdown") {
    const head = `| ${headers.map(escapeMarkdownCell).join(" | ")} |`;
    const sep = `| ${headers.map(() => "---").join(" | ")} |`;
    const body = rows.map((r) => `| ${headers.map((h) => escapeMarkdownCell(r[h])).join(" | ")} |`);
    return [head, sep, ...body].join("\n");
  }

  return formatTable(
    headers,
    rows.map((r) => headers.map((h) => cellText(r[h])))
  );
}

/**
 * Applies cell + byte budgets to collected rows and renders them in the requested format.
 * The returned fields are shared by rowpipe_query, rowpipe_table and rowpipe_sample.
 */
export function buildRowsPayload(
  collected: Row[],
  format: RowFormat,
  emptyMessage: string
): ToolPayload {
  const { response } = getMcpLimits();
  const { rows: trimmed, cellsTruncated } = sanitizeRows(collected, response.maxCellChars);
  const { rows, omitted } = fitRowsToBudget(trimmed, response.maxBytes);

  const base: ToolPayload = {
    format,
    totalReturned: rows.length,
    columns: collected.length > 0 ? Object.keys(collected[0]!) : [],
    truncated: omitted > 0,
    omittedRows: omitted,
    cellsTruncated,
  };

  if (format === "json") return { ...base, rows };
  return { ...base, text: renderRows(rows, format, emptyMessage) };
}

/** Caps long text blocks (markdown reports etc.) and says so when it cut something. */
export function capText(text: string): { text: string; truncated: boolean } {
  const { maxTextChars } = getMcpLimits().response;
  if (text.length <= maxTextChars) return { text, truncated: false };
  return {
    text: `${text.slice(0, maxTextChars)}\n\n… [truncated ${text.length - maxTextChars} chars]`,
    truncated: true,
  };
}

export { McpToolError };
