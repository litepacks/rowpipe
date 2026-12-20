import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { mkdir, rm, writeFile } from "node:fs/promises";
import { join } from "node:path";
import { Client } from "@modelcontextprotocol/sdk/client/index.js";
import { StdioClientTransport } from "@modelcontextprotocol/sdk/client/stdio.js";

// Talks to the built CLI over real MCP stdio with the official SDK client. The SDK validates
// every structuredContent against the tool's advertised outputSchema, so a schema/payload
// mismatch fails these tests exactly as it would fail a real client.
const TEST_DIR = join(process.cwd(), "scratch_test_mcp_e2e");
const CLI = join(process.cwd(), "dist", "cli", "index.js");
const CSV = join(TEST_DIR, "people.csv");
const PARQUET = join(TEST_DIR, "people.parquet");
const WIDE = join(TEST_DIR, "wide.csv");

describe("MCP end-to-end over stdio (official SDK client)", () => {
  let client: Client;
  let transport: StdioClientTransport;

  beforeAll(async () => {
    await mkdir(TEST_DIR, { recursive: true });
    await writeFile(CSV, "id,name,note\n1,Alice,a|b\n2,Bob,plain\n3,Carol,x\n", "utf8");
    const header = Array.from({ length: 8 }, (_, i) => `c${i}`).join(",");
    await writeFile(WIDE, `${header}\n${Array.from({ length: 8 }, (_, i) => i).join(",")}\n`, "utf8");

    transport = new StdioClientTransport({
      command: process.execPath,
      args: [CLI, "mcp"],
      cwd: process.cwd(),
      env: {
        ...(process.env as Record<string, string>),
        ROWPIPE_MCP_MAX_COLUMNS: "5",
        ROWPIPE_MCP_MAX_SCAN_ROWS: "2",
      },
      stderr: "ignore",
    });
    client = new Client({ name: "rowpipe-e2e", version: "1.0.0" });
    await client.connect(transport);
  }, 30_000);

  afterAll(async () => {
    await client?.close();
    await rm(TEST_DIR, { recursive: true, force: true });
  });

  it("advertises annotations, titles and output schemas for every tool", async () => {
    const { tools } = await client.listTools();
    expect(tools).toHaveLength(10);
    for (const tool of tools) {
      expect(tool.title, tool.name).toBeTruthy();
      expect(tool.outputSchema, tool.name).toBeDefined();
      expect(tool.annotations, tool.name).toBeDefined();
    }
    const convert = tools.find((t) => t.name === "rowpipe_convert")!;
    expect(convert.annotations?.destructiveHint).toBe(true);
    expect(tools.find((t) => t.name === "rowpipe_query")!.annotations?.readOnlyHint).toBe(true);
  });

  it("returns schema-valid structuredContent plus a text rendering", async () => {
    const res: any = await client.callTool({ name: "rowpipe_query", arguments: { filePath: CSV, format: "markdown" } });
    expect(res.isError).toBeFalsy();
    expect(res.structuredContent.totalReturned).toBe(3);
    expect(res.content[0].text).toContain("| id | name | note |");
    expect(res.content[0].text).toContain("a\\|b");
  });

  it("returns schema-valid payloads for the analytical tools", async () => {
    for (const name of ["rowpipe_inspect", "rowpipe_schema", "rowpipe_stats", "rowpipe_profile", "rowpipe_table", "rowpipe_sample", "rowpipe_formats"]) {
      const args = name === "rowpipe_formats" ? {} : { filePath: CSV };
      const res: any = await client.callTool({ name, arguments: args });
      expect(res.isError, name).toBeFalsy();
      expect(res.structuredContent, name).toBeDefined();
    }
  });

  it("reports scan budgets over the wire", async () => {
    const res: any = await client.callTool({ name: "rowpipe_inspect", arguments: { filePath: CSV } });
    expect(res.structuredContent.scan).toEqual({ rowsScanned: 2, limit: 2, truncated: true });
    expect(res.structuredContent.rowCountExact).toBe(false);
  });

  it("caps column listings and says how many exist", async () => {
    for (const name of ["rowpipe_inspect", "rowpipe_schema"]) {
      const res: any = await client.callTool({ name, arguments: { filePath: WIDE } });
      expect(res.structuredContent.columnsCount, name).toBe(8);
      expect(res.structuredContent.columnsTruncated, name).toBe(true);
      expect(res.structuredContent.columns, name).toHaveLength(5);
    }
  });

  it("reports the exact Parquet row count from the footer even when scanning a prefix", async () => {
    const conv: any = await client.callTool({ name: "rowpipe_convert", arguments: { inputPath: CSV, outputPath: PARQUET } });
    expect(conv.isError).toBeFalsy();

    const res: any = await client.callTool({ name: "rowpipe_inspect", arguments: { filePath: PARQUET } });
    expect(res.isError).toBeFalsy();
    expect(res.structuredContent.rows).toBe(3);
    expect(res.structuredContent.rowCountExact).toBe(true);
    expect(res.structuredContent.scan.truncated).toBe(true);
  });

  it("returns structured errors without tripping output validation", async () => {
    const denied: any = await client.callTool({ name: "rowpipe_inspect", arguments: { filePath: "/etc/hosts" } });
    expect(denied.isError).toBe(true);
    expect(denied._meta?.rowpipe?.error?.code).toBe("PATH_NOT_ALLOWED");

    const again: any = await client.callTool({ name: "rowpipe_convert", arguments: { inputPath: CSV, outputPath: PARQUET } });
    expect(again.isError).toBe(true);
    expect(again._meta?.rowpipe?.error?.code).toBe("OUTPUT_EXISTS");
  });
});
