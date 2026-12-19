import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it } from "vitest";
import { mkdir, mkdtemp, rm, symlink, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { createRowpipeMcpServer } from "../src/mcp/index.js";
import { allRowpipeTools, convertToolDefinition, queryToolDefinition } from "../src/mcp/tools.js";
import { clampInt, getMcpLimits } from "../src/mcp/limits.js";

const TEST_DIR = join(process.cwd(), "scratch_test_mcp_contract");
const OUTSIDE_DIR_PREFIX = join(tmpdir(), "rowpipe-mcp-outside-");
const SMALL_CSV = join(TEST_DIR, "small.csv");
const BIG_CSV = join(TEST_DIR, "big.csv");
const WIDE_CSV = join(TEST_DIR, "wide.csv");
const PIPE_CSV = join(TEST_DIR, "pipes.csv");

const ENV_KEYS = [
  "ROWPIPE_MCP_ROOTS",
  "ROWPIPE_MCP_MAX_QUERY_ROWS",
  "ROWPIPE_MCP_MAX_RESPONSE_BYTES",
  "ROWPIPE_MCP_MAX_CELL_CHARS",
  "ROWPIPE_MCP_MAX_SCAN_ROWS",
];

function errorOf(res: any) {
  return res?._meta?.rowpipe?.error ?? res?.data?._meta?.rowpipe?.error;
}

describe("MCP contract: sandbox, limits, schemas, errors", () => {
  let outsideDir: string;
  let outsideCsv: string;
  const app = createRowpipeMcpServer({ registerInCentral: false });
  const saved: Record<string, string | undefined> = {};

  beforeAll(async () => {
    await mkdir(TEST_DIR, { recursive: true });
    outsideDir = await mkdtemp(OUTSIDE_DIR_PREFIX);
    outsideCsv = join(outsideDir, "secret.csv");
    await writeFile(outsideCsv, "id,secret\n1,hunter2\n", "utf8");

    await writeFile(SMALL_CSV, "id,name\n1,Alice\n2,Bob\n3,Carol\n", "utf8");
    await writeFile(
      BIG_CSV,
      ["id,name", ...Array.from({ length: 50 }, (_, i) => `${i + 1},user${i + 1}`)].join("\n"),
      "utf8"
    );
    await writeFile(WIDE_CSV, `id,blob\n1,${"x".repeat(5000)}\n2,short\n`, "utf8");
    await writeFile(PIPE_CSV, 'id,note\n1,"a|b"\n2,"line1\nline2"\n', "utf8");
  });

  afterAll(async () => {
    await rm(TEST_DIR, { recursive: true, force: true });
    await rm(outsideDir, { recursive: true, force: true });
  });

  beforeEach(() => {
    for (const k of ENV_KEYS) saved[k] = process.env[k];
  });

  afterEach(() => {
    for (const k of ENV_KEYS) {
      if (saved[k] === undefined) delete process.env[k];
      else process.env[k] = saved[k];
    }
  });

  describe("path sandbox", () => {
    it("rejects files outside the allowed roots with a structured error", async () => {
      const res: any = await app.callTool("rowpipe_inspect", { filePath: outsideCsv });
      expect(res.isError).toBe(true);
      expect(errorOf(res).code).toBe("PATH_NOT_ALLOWED");
      expect(errorOf(res).hint).toContain("ROWPIPE_MCP_ROOTS");
    });

    it("rejects ../ traversal out of the root", async () => {
      const res: any = await app.callTool("rowpipe_query", { filePath: join(TEST_DIR, "..", "..", "etc", "hosts") });
      expect(res.isError).toBe(true);
      expect(errorOf(res).code).toBe("PATH_NOT_ALLOWED");
    });

    it("rejects symlinks that point outside the roots", async () => {
      const link = join(TEST_DIR, "link.csv");
      await symlink(outsideCsv, link);
      const res: any = await app.callTool("rowpipe_query", { filePath: link });
      expect(res.isError).toBe(true);
      expect(errorOf(res).code).toBe("PATH_NOT_ALLOWED");
    });

    it("rejects database and remote URLs", async () => {
      const res: any = await app.callTool("rowpipe_query", { filePath: "postgres://user:pw@host/db" });
      expect(res.isError).toBe(true);
      expect(errorOf(res).code).toBe("REMOTE_SOURCE_NOT_ALLOWED");
      expect(JSON.stringify(res)).not.toContain("pw@host");
    });

    it("guards diff and convert paths too", async () => {
      const diff: any = await app.callTool("rowpipe_diff", { leftPath: SMALL_CSV, rightPath: outsideCsv, key: "id" });
      expect(errorOf(diff).code).toBe("PATH_NOT_ALLOWED");

      const conv: any = await app.callTool("rowpipe_convert", {
        inputPath: SMALL_CSV,
        outputPath: join(outsideDir, "out.json"),
      });
      expect(errorOf(conv).code).toBe("PATH_NOT_ALLOWED");
    });

    it("honours ROWPIPE_MCP_ROOTS and the '*' opt-out", async () => {
      process.env.ROWPIPE_MCP_ROOTS = outsideDir;
      const ok: any = await app.callTool("rowpipe_query", { filePath: outsideCsv });
      expect(ok.isError).toBeFalsy();
      const denied: any = await app.callTool("rowpipe_query", { filePath: SMALL_CSV });
      expect(errorOf(denied).code).toBe("PATH_NOT_ALLOWED");

      process.env.ROWPIPE_MCP_ROOTS = "*";
      const open: any = await app.callTool("rowpipe_query", { filePath: outsideCsv });
      expect(open.isError).toBeFalsy();
    });

    it("applies the sandbox to resource templates", async () => {
      await expect(
        app.readResource(`rowpipe://metadata/${encodeURIComponent(outsideCsv)}`)
      ).rejects.toThrow();
    });

    it("maps missing files to FILE_NOT_FOUND", async () => {
      const res: any = await app.callTool("rowpipe_inspect", { filePath: join(TEST_DIR, "nope.csv") });
      expect(res.isError).toBe(true);
      expect(errorOf(res).code).toBe("FILE_NOT_FOUND");
    });
  });

  describe("limits (src/mcp/limits.ts)", () => {
    it("clampInt normalises junk input", () => {
      expect(clampInt(undefined, 10, 100)).toBe(10);
      expect(clampInt(Number.NaN, 10, 100)).toBe(10);
      expect(clampInt(-5, 10, 100)).toBe(1);
      expect(clampInt(5000, 10, 100)).toBe(100);
      expect(clampInt(7.9, 10, 100)).toBe(7);
      expect(clampInt(0, 20, 100, 0)).toBe(0);
    });

    it("env overrides are read at call time and ignore invalid values", () => {
      process.env.ROWPIPE_MCP_MAX_QUERY_ROWS = "7";
      expect(getMcpLimits().query.maxRows).toBe(7);
      process.env.ROWPIPE_MCP_MAX_QUERY_ROWS = "banana";
      expect(getMcpLimits().query.maxRows).toBe(1000);
    });

    it("rowpipe_query never returns more than the configured max rows", async () => {
      process.env.ROWPIPE_MCP_MAX_QUERY_ROWS = "5";
      const res: any = await app.callTool("rowpipe_query", { filePath: BIG_CSV, limit: 1000 });
      expect(res.data.totalReturned).toBe(5);
      expect(res.data.limit).toBe(5);
    });

    it("rowpipe_query enforces the response byte budget", async () => {
      process.env.ROWPIPE_MCP_MAX_RESPONSE_BYTES = "200";
      const res: any = await app.callTool("rowpipe_query", { filePath: BIG_CSV, limit: 50 });
      expect(res.data.truncated).toBe(true);
      expect(res.data.omittedRows).toBeGreaterThan(0);
      expect(res.data.totalReturned).toBeGreaterThanOrEqual(1);
      expect(res.data.totalReturned + res.data.omittedRows).toBe(50);
    });

    it("truncates over-long cells and reports it", async () => {
      process.env.ROWPIPE_MCP_MAX_CELL_CHARS = "100";
      const res: any = await app.callTool("rowpipe_query", { filePath: WIDE_CSV });
      expect(res.data.cellsTruncated).toBe(1);
      expect(res.data.rows[0].blob.length).toBeLessThan(200);
      expect(res.data.rows[0].blob).toContain("[+4900 chars]");
    });

    it("rowpipe_inspect scans at most the row budget and says so", async () => {
      process.env.ROWPIPE_MCP_MAX_SCAN_ROWS = "10";
      const res: any = await app.callTool("rowpipe_inspect", { filePath: BIG_CSV });
      expect(res.data.rows).toBe(10);
      expect(res.data.rowCountExact).toBe(false);
      expect(res.data.scan).toEqual({ rowsScanned: 10, limit: 10, truncated: true });
    });

    it("rowpipe_inspect reports an exact count when the file fits the budget", async () => {
      const res: any = await app.callTool("rowpipe_inspect", { filePath: BIG_CSV });
      expect(res.data.rows).toBe(50);
      expect(res.data.rowCountExact).toBe(true);
      expect(res.data.scan.truncated).toBe(false);
    });

    it("schema, stats and profile honour the scan cap", async () => {
      process.env.ROWPIPE_MCP_MAX_SCAN_ROWS = "10";
      for (const tool of ["rowpipe_schema", "rowpipe_stats", "rowpipe_profile"]) {
        const res: any = await app.callTool(tool, { filePath: BIG_CSV, sample: 1_000_000 });
        expect(res.isError, tool).toBeFalsy();
        expect(res.data.scan, tool).toEqual({ rowsScanned: 10, limit: 10, truncated: true });
      }
    });
  });

  describe("tool contract", () => {
    it("every tool declares annotations, a title and an outputSchema", () => {
      for (const tool of allRowpipeTools) {
        expect(tool.title, tool.name).toBeTruthy();
        expect(tool.outputSchema, tool.name).toBeDefined();
        expect(tool.annotations.openWorldHint, tool.name).toBe(false);
      }
    });

    it("only rowpipe_convert is non-read-only, and it is flagged destructive", () => {
      for (const tool of allRowpipeTools) {
        if (tool.name === "rowpipe_convert") {
          expect(tool.annotations.readOnlyHint).toBe(false);
          expect(tool.annotations.destructiveHint).toBe(true);
        } else {
          expect(tool.annotations.readOnlyHint, tool.name).toBe(true);
          expect(tool.annotations.destructiveHint, tool.name).toBe(false);
        }
      }
    });

    it("every successful payload validates against its own outputSchema", async () => {
      const calls: Array<[string, Record<string, unknown>]> = [
        ["rowpipe_inspect", { filePath: SMALL_CSV }],
        ["rowpipe_query", { filePath: SMALL_CSV }],
        ["rowpipe_query", { filePath: SMALL_CSV, format: "markdown" }],
        ["rowpipe_schema", { filePath: SMALL_CSV }],
        ["rowpipe_stats", { filePath: SMALL_CSV }],
        ["rowpipe_sample", { filePath: SMALL_CSV, size: 2, seed: 1 }],
        ["rowpipe_sample", { filePath: SMALL_CSV, size: 2, format: "table" }],
        ["rowpipe_diff", { leftPath: SMALL_CSV, rightPath: BIG_CSV, key: "id" }],
        ["rowpipe_profile", { filePath: SMALL_CSV }],
        ["rowpipe_profile", { filePath: SMALL_CSV, format: "markdown" }],
        ["rowpipe_profile", { filePath: SMALL_CSV, format: "summary" }],
        ["rowpipe_table", { filePath: SMALL_CSV }],
        ["rowpipe_formats", {}],
        ["rowpipe_formats", { format: "markdown" }],
      ];

      for (const [name, args] of calls) {
        const tool = allRowpipeTools.find((t) => t.name === name)!;
        const payload = await (tool.execute as (a: unknown) => Promise<unknown>)(args);
        const parsed = tool.outputSchema.safeParse(payload);
        expect(parsed.success, `${name} ${JSON.stringify(args)}: ${parsed.success ? "" : parsed.error.message}`).toBe(true);
      }
    });

    it("text formats return a structured object plus the text rendering", async () => {
      const res: any = await app.callTool("rowpipe_query", { filePath: SMALL_CSV, format: "markdown" });
      expect(res.isError).toBeFalsy();
      expect(res.text).toContain("| id | name |");
      expect(res.structuredContent.format).toBe("markdown");
      expect(res.structuredContent.totalReturned).toBe(3);
    });

    it("escapes pipes and flattens newlines in markdown tables", async () => {
      const res: any = await app.callTool("rowpipe_query", { filePath: PIPE_CSV, format: "markdown" });
      expect(res.text).toContain("a\\|b");
      expect(res.text).toContain("line1 line2");
      // header + separator + 2 data rows, no extra lines from embedded newlines
      expect(res.text.split("\n")).toHaveLength(4);
    });

    it("errors are structured and never leak into structuredContent", async () => {
      const res: any = await app.callTool("rowpipe_query", { filePath: join(TEST_DIR, "missing.csv") });
      expect(res.isError).toBe(true);
      expect(res.structuredContent).toBeUndefined();
      expect(errorOf(res)).toMatchObject({ code: "FILE_NOT_FOUND" });
    });
  });

  describe("rowpipe_convert write safety", () => {
    const out = join(TEST_DIR, "converted.json");

    it("refuses to overwrite unless overwrite is true", async () => {
      const first: any = await app.callTool("rowpipe_convert", { inputPath: SMALL_CSV, outputPath: out });
      expect(first.isError).toBeFalsy();
      expect(first.data.success).toBe(true);

      const second: any = await app.callTool("rowpipe_convert", { inputPath: SMALL_CSV, outputPath: out });
      expect(second.isError).toBe(true);
      expect(errorOf(second).code).toBe("OUTPUT_EXISTS");

      const third: any = await app.callTool("rowpipe_convert", { inputPath: SMALL_CSV, outputPath: out, overwrite: true });
      expect(third.isError).toBeFalsy();
    });

    it("never lets the output replace the input", async () => {
      const res: any = await app.callTool("rowpipe_convert", {
        inputPath: SMALL_CSV,
        outputPath: SMALL_CSV,
        overwrite: true,
      });
      expect(res.isError).toBe(true);
      expect(errorOf(res).code).toBe("OUTPUT_IS_INPUT");
    });
  });

  it("exposes execute() as the raw, sandboxed payload for programmatic use", async () => {
    const payload: any = await queryToolDefinition.execute({ filePath: SMALL_CSV });
    expect(payload.totalReturned).toBe(3);
    await expect(queryToolDefinition.execute({ filePath: outsideCsv })).rejects.toMatchObject({ code: "PATH_NOT_ALLOWED" });
    expect(typeof convertToolDefinition.handler).toBe("function");
  });
});
