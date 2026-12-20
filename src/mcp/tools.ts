import { stat } from "node:fs/promises";
import { z } from "mcponce";
import { SchemaInferenceAggregator } from "../analytics/schema-inference.js";
import { DatasetStatsAggregator } from "../analytics/stats.js";
import { DatasetProfiler, formatProfileMarkdown, formatProfileTerminal } from "../analytics/profiler.js";
import { computeDiff, diffRows } from "../diff/engine.js";
import { convertCommand } from "../cli/commands/convert.js";
import { buildOperationsFromOptions } from "../cli/commands/pipeline.js";
import { optimizePipeline, executePlannedPipeline } from "../planner/index.js";
import { createPipeline } from "../core/pipeline.js";
import { createReader, inferFormatFromPath } from "../readers/index.js";
import { sampleRows } from "../transforms/sample.js";
import { formatBytes } from "../utils/formatting.js";
import { SUPPORTED_FORMATS } from "../cli/commands/formats.js";
import type { Row } from "../core/types.js";
import {
  READ_ONLY,
  WRITES_FILES,
  buildRowsPayload,
  capText,
  defineTool,
  scanRows,
  type RowFormat,
} from "./contract.js";
import { McpToolError } from "./errors.js";
import { clampInt, getMcpLimits } from "./limits.js";

/**
 * MCP tools for rowpipe tabular data operations.
 *
 * All limits live in ./limits.ts, all path checks in ./paths.ts and the shared result /
 * error contract in ./contract.ts. Tools here only describe their inputs, outputs and logic.
 */

/* -------------------------------------------------------------------------- */
/* Shared input fragments                                                      */
/* -------------------------------------------------------------------------- */

const filePathInput = z.string().describe("Path to the tabular data file (must be inside the server's allowed roots)");
const xmlPathInput = z.string().optional().describe("For XML files, dot-path of repeating record element (e.g. 'products.product')");
const sheetInput = z.string().optional().describe("For XLSX workbooks, the sheet name");
const delimiterInput = z.string().optional().describe("Custom delimiter character for delimited text files (e.g. ',', ';', '\\t')");

interface SourceArgs {
  filePath: string;
  path?: string;
  sheet?: string;
  delimiter?: string;
}

function openReader(args: SourceArgs, extra: { maxRows?: number } = {}) {
  const format = inferFormatFromPath(args.filePath) || "csv";
  const reader = createReader(args.filePath, {
    format,
    path: args.path,
    sheet: args.sheet,
    delimiter: args.delimiter,
    filePath: args.filePath,
    ...extra,
  });
  return { format, reader };
}

/* -------------------------------------------------------------------------- */
/* Shared output fragments                                                     */
/* -------------------------------------------------------------------------- */

const scanOutput = z
  .object({
    rowsScanned: z.number().describe("Rows actually read"),
    limit: z.number().describe("Row budget that applied to this call"),
    truncated: z.boolean().describe("True when the dataset has more rows than were scanned"),
  })
  .describe("How much of the dataset the result is based on");

const rowsOutputShape = {
  format: z.enum(["json", "markdown", "table"]),
  totalReturned: z.number(),
  columns: z.array(z.string()),
  truncated: z.boolean().describe("True when rows were dropped to stay inside the response byte budget"),
  omittedRows: z.number(),
  cellsTruncated: z.number().describe("Number of over-long cells that were shortened"),
  rows: z.array(z.record(z.string(), z.any())).optional().describe("Present when format is 'json'"),
  text: z.string().optional().describe("Rendered table when format is 'markdown' or 'table'"),
};

/* -------------------------------------------------------------------------- */
/* 1. rowpipe_inspect                                                          */
/* -------------------------------------------------------------------------- */

interface InspectArgs extends SourceArgs {
  sample?: number;
}

export const inspectToolDefinition = defineTool<InspectArgs>({
  name: "rowpipe_inspect",
  title: "Inspect dataset",
  description:
    "Inspect a tabular data file (CSV, TSV, PSV, JSON, JSONL, NDJSON, Parquet, Arrow, Feather, Avro, XML, XLSX) to retrieve file size, row count, column count, types, null percentages, approximate distinct percentages, or sheet summaries. Large files are scanned up to a row budget; check `scan.truncated` / `rowCountExact`.",
  annotations: READ_ONLY,
  inputSchema: z.object({
    filePath: filePathInput,
    path: xmlPathInput,
    sheet: sheetInput,
    delimiter: delimiterInput,
    sample: z.number().optional().describe("Maximum rows to scan (default and upper bound are set by the server)"),
  }),
  outputSchema: z
    .object({
      file: z.string(),
      format: z.string(),
      sheet: z.string().optional(),
      sizeBytes: z.number().optional(),
      sizeFormatted: z.string().optional(),
      rows: z.number().optional().describe("Rows scanned; equals the dataset size when rowCountExact is true"),
      rowCountExact: z.boolean().optional(),
      columnsCount: z.number().optional().describe("Total number of columns, even if `columns` was shortened"),
      columnsTruncated: z.boolean().optional().describe("True when `columns` lists only the first columns"),
      columns: z
        .array(
          z
            .object({
              name: z.string(),
              type: z.string(),
              nullPercentage: z.number(),
              approxUniquePercentage: z.number(),
            })
            .passthrough()
        )
        .optional(),
      sheetsCount: z.number().optional(),
      sheets: z.array(z.record(z.string(), z.any())).optional(),
      scan: scanOutput.optional(),
    })
    .passthrough(),
  readPaths: ["filePath"],
  run: async (args) => {
    const limits = getMcpLimits();
    const fileStat = await stat(args.filePath);
    const fileSize = fileStat.size;

    const { format, reader } = openReader(args);

    try {
      // XLSX workbook inspection when no specific sheet requested
      if (format === "xlsx" && !args.sheet && reader.inspect) {
        const meta = await reader.inspect();
        return {
          file: args.filePath,
          format: "XLSX",
          sizeBytes: fileSize,
          sizeFormatted: formatBytes(fileSize),
          sheetsCount: meta.sheets?.length ?? 0,
          sheets: meta.sheets?.map((s) => ({
            name: s.name,
            rows: s.rowCount,
            columnsCount: s.columnCount,
            columnsPreview: s.columns?.slice(0, 10),
          })),
        };
      }

      // Parquet keeps the exact row count in its footer, so report it even when the
      // column statistics below are computed from a prefix of the file.
      let exactRows: number | undefined;
      if (format === "parquet" && reader.inspect) {
        exactRows = (await reader.inspect()).rowCount;
      }

      const scanLimit = clampInt(args.sample, limits.scan.inspectDefault, limits.scan.max);
      const schemaAgg = new SchemaInferenceAggregator();
      const statsAgg = new DatasetStatsAggregator();
      const scan = await scanRows(reader, scanLimit, (row) => {
        schemaAgg.add(row);
        statsAgg.add(row);
      });

      const schemaRes = schemaAgg.result();
      const statsRes = statsAgg.result();
      const totalRows = schemaRes.totalRowsScanned;

      const allColumns = schemaRes.columns.map((col) => {
        const nullPct = col.sampleCount > 0 ? (col.nullCount / col.sampleCount) * 100 : 0;
        const colStats = statsRes.columns[col.name];
        const approxDistinct = colStats?.numeric?.approxDistinct ?? colStats?.string?.approxDistinct ?? 0;
        const uniquePct = totalRows > 0 ? Math.min(100, (approxDistinct / totalRows) * 100) : 0;

        return {
          name: col.name,
          type: col.type,
          nullPercentage: Math.round(nullPct * 10) / 10,
          approxUniquePercentage: Math.round(uniquePct * 10) / 10,
          semantic: col.semantic,
        };
      });

      return {
        file: args.filePath,
        format: format.toUpperCase(),
        sheet: args.sheet,
        sizeBytes: fileSize,
        sizeFormatted: formatBytes(fileSize),
        rows: exactRows ?? totalRows,
        rowCountExact: exactRows !== undefined || !scan.truncated,
        columnsCount: allColumns.length,
        columnsTruncated: allColumns.length > limits.maxColumns,
        columns: allColumns.slice(0, limits.maxColumns),
        scan,
      };
    } finally {
      if (reader.close) await reader.close();
    }
  },
});

/* -------------------------------------------------------------------------- */
/* 2. rowpipe_query                                                            */
/* -------------------------------------------------------------------------- */

type StringOrList = string | string[];
const stringOrList = z.union([z.string(), z.array(z.string())]);

interface QueryArgs extends SourceArgs {
  filter?: StringOrList;
  select?: StringOrList;
  rename?: StringOrList;
  map?: StringOrList;
  cast?: StringOrList;
  sort?: StringOrList;
  limit?: number;
  offset?: number;
  format?: RowFormat;
}

export const queryToolDefinition = defineTool<QueryArgs>({
  name: "rowpipe_query",
  title: "Query dataset",
  description:
    "Stream-query and transform tabular data (CSV, TSV, JSON, JSONL, NDJSON, Parquet, Arrow, Avro, XML, XLSX) with filter expressions, column selection, renaming, mapped expressions, casting, sorting, and pagination in bounded O(1) memory. Output is capped by row count and response size; check `truncated`.",
  annotations: READ_ONLY,
  inputSchema: z.object({
    filePath: filePathInput,
    path: xmlPathInput,
    filter: stringOrList.optional().describe("Filter expression(s), e.g. 'age > 30' or 'country == \"TR\"'"),
    select: stringOrList.optional().describe("Column(s) to select, e.g. 'id,name,age' or ['id', 'name']"),
    rename: stringOrList.optional().describe("Column rename expressions, e.g. 'old_name=new_name'"),
    map: stringOrList.optional().describe("Computed column expressions, e.g. 'total=price * qty'"),
    cast: stringOrList.optional().describe("Column cast expressions, e.g. 'age:int' or 'price:float'"),
    sort: stringOrList.optional().describe("Sort keys, e.g. 'age:desc' or 'name:asc'"),
    limit: z.number().optional().describe("Maximum rows to return (server default and upper bound apply)"),
    offset: z.number().optional().describe("Number of initial rows to skip"),
    sheet: sheetInput,
    delimiter: delimiterInput,
    format: z.enum(["json", "markdown", "table"]).optional().describe("Result format: 'json' (default), 'markdown', or 'table'"),
  }),
  outputSchema: z.object({ ...rowsOutputShape, limit: z.number() }).passthrough(),
  readPaths: ["filePath"],
  run: async (args) => {
    const { query } = getMcpLimits();
    const effectiveLimit = clampInt(args.limit, query.defaultRows, query.maxRows);
    const operations = buildOperationsFromOptions({
      filter: args.filter,
      select: args.select,
      rename: args.rename,
      map: args.map,
      cast: args.cast,
      sort: args.sort,
      offset: args.offset,
      limit: effectiveLimit,
    });

    const plan = optimizePipeline(operations);
    const { reader } = openReader(args, { maxRows: plan.effectiveReadLimit });

    try {
      const pipeline = executePlannedPipeline(reader, plan, { batchSize: 1000 });
      const rows: Row[] = [];

      for await (const row of pipeline.rows()) {
        rows.push(row);
        if (rows.length >= effectiveLimit) break;
      }

      return { ...buildRowsPayload(rows, args.format ?? "json", "(No matching rows)"), limit: effectiveLimit };
    } finally {
      if (reader.close) await reader.close();
    }
  },
});

/* -------------------------------------------------------------------------- */
/* 3. rowpipe_schema                                                           */
/* -------------------------------------------------------------------------- */

interface SchemaArgs extends SourceArgs {
  sample?: number;
}

export const schemaToolDefinition = defineTool<SchemaArgs>({
  name: "rowpipe_schema",
  title: "Infer schema",
  description:
    "Infer accurate schema, SQL data types, null rates, and semantic types for any tabular dataset across all supported formats (CSV, TSV, JSON, JSONL, NDJSON, Parquet, Arrow, Avro, XML, XLSX).",
  annotations: READ_ONLY,
  inputSchema: z.object({
    filePath: filePathInput,
    path: xmlPathInput,
    sample: z.number().optional().describe("Maximum rows to scan for schema inference (server default and upper bound apply)"),
    sheet: sheetInput,
    delimiter: delimiterInput,
  }),
  outputSchema: z
    .object({
      totalRowsScanned: z.number(),
      columnsCount: z.number(),
      columnsTruncated: z.boolean(),
      columns: z.array(z.record(z.string(), z.any())),
      scan: scanOutput,
    })
    .passthrough(),
  readPaths: ["filePath"],
  run: async (args) => {
    const { scan: limits, maxColumns } = getMcpLimits();
    const sampleLimit = clampInt(args.sample, limits.schemaDefault, limits.max);
    const { reader } = openReader(args);

    try {
      const schemaAgg = new SchemaInferenceAggregator({ sample: sampleLimit });
      const scan = await scanRows(reader, sampleLimit, (row) => schemaAgg.add(row));
      const result = schemaAgg.result();
      return {
        ...result,
        columnsCount: result.columns.length,
        columnsTruncated: result.columns.length > maxColumns,
        columns: result.columns.slice(0, maxColumns),
        scan,
      };
    } finally {
      if (reader.close) await reader.close();
    }
  },
});

/* -------------------------------------------------------------------------- */
/* 4. rowpipe_stats                                                            */
/* -------------------------------------------------------------------------- */

interface StatsArgs extends SourceArgs {
  column?: string;
  sample?: number;
}

export const statsToolDefinition = defineTool<StatsArgs>({
  name: "rowpipe_stats",
  title: "Column statistics",
  description:
    "Calculate summary statistics (min, max, mean, sum, quantiles, approx distinct, null count) for numeric and string columns across all tabular formats. Scans up to a row budget; check `scan.truncated`.",
  annotations: READ_ONLY,
  inputSchema: z.object({
    filePath: filePathInput,
    path: xmlPathInput,
    column: z.string().optional().describe("Specific column name to compute stats for (default: all columns)"),
    sample: z.number().optional().describe("Maximum rows to scan (server default and upper bound apply)"),
    sheet: sheetInput,
    delimiter: delimiterInput,
  }),
  outputSchema: z
    .object({
      totalRows: z.number(),
      columns: z.record(z.string(), z.any()),
      scan: scanOutput,
    })
    .passthrough(),
  readPaths: ["filePath"],
  run: async (args) => {
    const { scan: limits } = getMcpLimits();
    const scanLimit = clampInt(args.sample, limits.statsDefault, limits.max);
    const { reader } = openReader(args);

    try {
      const statsAgg = new DatasetStatsAggregator({ column: args.column });
      const scan = await scanRows(reader, scanLimit, (row) => statsAgg.add(row));
      return { ...statsAgg.result(), scan };
    } finally {
      if (reader.close) await reader.close();
    }
  },
});

/* -------------------------------------------------------------------------- */
/* 5. rowpipe_sample                                                           */
/* -------------------------------------------------------------------------- */

interface SampleArgs extends SourceArgs {
  size?: number;
  seed?: number;
  format?: RowFormat;
}

export const sampleToolDefinition = defineTool<SampleArgs>({
  name: "rowpipe_sample",
  title: "Sample rows",
  description:
    "Perform reservoir sampling on a tabular dataset with bounded O(k) memory and optional deterministic random seed across all supported formats.",
  annotations: READ_ONLY,
  inputSchema: z.object({
    filePath: filePathInput,
    path: xmlPathInput,
    size: z.number().optional().describe("Number of sample rows to retrieve (server default and upper bound apply)"),
    seed: z.number().optional().describe("Deterministic random seed integer"),
    sheet: sheetInput,
    delimiter: delimiterInput,
    format: z.enum(["json", "markdown", "table"]).optional().describe("Output representation: 'json' (default), 'markdown', or 'table'"),
  }),
  outputSchema: z.object({ ...rowsOutputShape, sampleSize: z.number() }).passthrough(),
  readPaths: ["filePath"],
  run: async (args) => {
    const { sample } = getMcpLimits();
    const sampleSize = clampInt(args.size, sample.defaultSize, sample.maxSize);
    const { reader } = openReader(args);

    try {
      const pipeline = createPipeline(reader).pipe(sampleRows({ rows: sampleSize, seed: args.seed }));
      const rows: Row[] = [];
      for await (const row of pipeline.rows()) {
        rows.push(row);
      }

      const payload = buildRowsPayload(rows, args.format ?? "json", "(No rows sampled)");
      return { ...payload, sampleSize: rows.length };
    } finally {
      if (reader.close) await reader.close();
    }
  },
});

/* -------------------------------------------------------------------------- */
/* 6. rowpipe_convert                                                          */
/* -------------------------------------------------------------------------- */

interface ConvertArgs {
  inputPath: string;
  outputPath: string;
  path?: string;
  xmlRoot?: string;
  xmlRow?: string;
  compression?: string;
  sheet?: string;
  delimiter?: string;
  overwrite?: boolean;
}

export const convertToolDefinition = defineTool<ConvertArgs>({
  name: "rowpipe_convert",
  title: "Convert dataset",
  description:
    "Convert tabular datasets between formats (CSV, TSV, PSV, JSON, JSONL, NDJSON, Parquet, Arrow, Feather, Avro, XML, XLSX, Markdown) with high throughput streaming. Refuses to replace an existing file unless `overwrite` is true.",
  annotations: WRITES_FILES,
  inputSchema: z.object({
    inputPath: z.string().describe("Source file path (must be inside the server's allowed roots)"),
    outputPath: z.string().describe("Target file path inside the allowed roots (extension determines format: .csv, .json, .ndjson, .parquet, .arrow, .avro, .xml, .xlsx, .md)"),
    path: z.string().optional().describe("For XML input, repeating record element path (e.g. 'products.product')"),
    xmlRoot: z.string().optional().describe("For XML target, root element tag name (default: 'records')"),
    xmlRow: z.string().optional().describe("For XML target, record element tag name (default: 'record')"),
    compression: z.string().optional().describe("Target compression method (e.g. 'gzip', 'zstd', 'deflate', 'snappy')"),
    sheet: z.string().optional().describe("For XLSX input/output, sheet name"),
    delimiter: z.string().optional().describe("Custom delimiter for delimited formats"),
    overwrite: z.boolean().optional().describe("Allow replacing an existing output file (default: false)"),
  }),
  outputSchema: z
    .object({
      success: z.boolean(),
      input: z.string(),
      output: z.string(),
      outputSizeBytes: z.number(),
      outputSizeFormatted: z.string(),
    })
    .passthrough(),
  readPaths: ["inputPath"],
  writePaths: ["outputPath"],
  run: async (args) => {
    if (args.inputPath === args.outputPath) {
      throw new McpToolError("OUTPUT_IS_INPUT", "Input and output refer to the same file.", "Choose a different outputPath.");
    }

    const exists = await stat(args.outputPath).then(
      () => true,
      () => false
    );
    if (exists && !args.overwrite) {
      throw new McpToolError(
        "OUTPUT_EXISTS",
        `Output file already exists: ${args.outputPath}`,
        "Pass overwrite: true to replace it, or choose another outputPath."
      );
    }

    await convertCommand(args.inputPath, args.outputPath, {
      path: args.path,
      xmlRoot: args.xmlRoot,
      xmlRow: args.xmlRow,
      compression: args.compression,
      sheet: args.sheet,
      delimiter: args.delimiter,
      quiet: true,
      noProgress: true,
    } as any);

    const targetStat = await stat(args.outputPath);
    return {
      success: true,
      input: args.inputPath,
      output: args.outputPath,
      outputSizeBytes: targetStat.size,
      outputSizeFormatted: formatBytes(targetStat.size),
    };
  },
});

/* -------------------------------------------------------------------------- */
/* 7. rowpipe_diff                                                             */
/* -------------------------------------------------------------------------- */

interface DiffArgs {
  leftPath: string;
  rightPath: string;
  key: string;
  columns?: string;
  ignore?: string;
  sheet?: string;
  limit?: number;
}

const splitList = (value?: string) => (value ? value.split(",").map((v) => v.trim()).filter(Boolean) : undefined);

export const diffToolDefinition = defineTool<DiffArgs>({
  name: "rowpipe_diff",
  title: "Diff datasets",
  description:
    "Compare two tabular datasets with key-based row-level diffing, identifying added, removed, changed, and unchanged rows and column differences.",
  annotations: READ_ONLY,
  inputSchema: z.object({
    leftPath: z.string().describe("Baseline dataset path"),
    rightPath: z.string().describe("Comparison dataset path"),
    key: z.string().describe("Key column(s), comma-separated (e.g. 'id' or 'id,date')"),
    columns: z.string().optional().describe("Columns to compare (comma-separated; default: all)"),
    ignore: z.string().optional().describe("Columns to ignore (comma-separated)"),
    sheet: z.string().optional().describe("Sheet name for XLSX workbooks"),
    limit: z.number().optional().describe("Maximum sample diff events to include in output (server default and upper bound apply)"),
  }),
  outputSchema: z
    .object({
      left: z.string(),
      right: z.string(),
      keys: z.array(z.string()),
      rows: z.record(z.string(), z.any()),
      changedColumns: z.any(),
      schemaDiff: z.any(),
      sampleEvents: z.array(z.record(z.string(), z.any())),
    })
    .passthrough(),
  readPaths: ["leftPath", "rightPath"],
  run: async (args) => {
    const { diff, response } = getMcpLimits();
    const keys = splitList(args.key) ?? [];
    const compareColumns = splitList(args.columns);
    const ignoreColumns = splitList(args.ignore);

    const diffOptions = {
      left: args.leftPath,
      right: args.rightPath,
      keys,
      columns: compareColumns,
      ignore: ignoreColumns,
      leftOptions: { sheet: args.sheet, filePath: args.leftPath },
      rightOptions: { sheet: args.sheet, filePath: args.rightPath },
    };

    const summary = await computeDiff(diffOptions);

    const eventLimit = clampInt(args.limit, diff.defaultEvents, diff.maxEvents, 0);
    const sampleEvents: Record<string, unknown>[] = [];
    let bytes = 0;

    if (eventLimit > 0) {
      for await (const event of diffRows(diffOptions)) {
        if (event.type === "unchanged") continue;
        bytes += Buffer.byteLength(JSON.stringify(event), "utf8");
        if (bytes > response.maxBytes && sampleEvents.length > 0) break;
        sampleEvents.push(event as unknown as Record<string, unknown>);
        if (sampleEvents.length >= eventLimit) break;
      }
    }

    return {
      left: args.leftPath,
      right: args.rightPath,
      keys,
      rows: summary.rows,
      changedColumns: summary.columns,
      schemaDiff: summary.schema,
      sampleEvents,
    };
  },
});

/* -------------------------------------------------------------------------- */
/* 8. rowpipe_profile                                                          */
/* -------------------------------------------------------------------------- */

interface ProfileArgs extends SourceArgs {
  sample?: number;
  format?: "json" | "markdown" | "summary";
}

export const profileToolDefinition = defineTool<ProfileArgs>({
  name: "rowpipe_profile",
  title: "Profile dataset",
  description:
    "Comprehensive data profile with type inference, null percentages, distinct counts, distributions, and quality warnings across all tabular formats. Profiles up to a row budget; check `scan.truncated`.",
  annotations: READ_ONLY,
  inputSchema: z.object({
    filePath: filePathInput,
    path: xmlPathInput,
    sample: z.number().optional().describe("Maximum rows to profile (server default and upper bound apply)"),
    sheet: sheetInput,
    delimiter: delimiterInput,
    format: z.enum(["json", "markdown", "summary"]).optional().describe("Output representation: 'json' (default), 'markdown', or 'summary'"),
  }),
  outputSchema: z
    .object({
      format: z.enum(["json", "markdown", "summary"]).optional(),
      text: z.string().optional().describe("Rendered report when format is 'markdown' or 'summary'"),
      textTruncated: z.boolean().optional(),
      scan: scanOutput,
    })
    .passthrough(),
  readPaths: ["filePath"],
  run: async (args) => {
    const { scan: limits } = getMcpLimits();
    const scanLimit = clampInt(args.sample, limits.profileDefault, limits.max);
    const { reader } = openReader(args);

    try {
      const profiler = new DatasetProfiler();
      const scan = await scanRows(reader, scanLimit, (row) => profiler.add(row));
      const result = profiler.result();

      if (args.format === "markdown" || args.format === "summary") {
        const rendered = args.format === "markdown" ? formatProfileMarkdown(result) : formatProfileTerminal(result);
        const { text, truncated } = capText(rendered);
        return { format: args.format, text, textTruncated: truncated, scan };
      }

      return { ...result, scan };
    } finally {
      if (reader.close) await reader.close();
    }
  },
});

/* -------------------------------------------------------------------------- */
/* 9. rowpipe_table                                                            */
/* -------------------------------------------------------------------------- */

interface TableArgs extends SourceArgs {
  limit?: number;
  filter?: string;
  select?: string;
}

export const tableToolDefinition = defineTool<TableArgs>({
  name: "rowpipe_table",
  title: "Preview as table",
  description: "Render a clean, aligned tabular preview of a dataset with optional filtering and column selection across all formats.",
  annotations: READ_ONLY,
  inputSchema: z.object({
    filePath: filePathInput,
    path: xmlPathInput,
    limit: z.number().optional().describe("Maximum rows to preview (server default and upper bound apply)"),
    filter: z.string().optional().describe("Filter expression (e.g. 'age >= 21')"),
    select: z.string().optional().describe("Comma-separated list of columns to display"),
    sheet: sheetInput,
    delimiter: delimiterInput,
  }),
  outputSchema: z.object({ ...rowsOutputShape, limit: z.number() }).passthrough(),
  readPaths: ["filePath"],
  run: async (args) => {
    const { table } = getMcpLimits();
    const effectiveLimit = clampInt(args.limit, table.defaultRows, table.maxRows);
    const operations = buildOperationsFromOptions({
      filter: args.filter,
      select: args.select,
      limit: effectiveLimit,
    });

    const plan = optimizePipeline(operations);
    const { reader } = openReader(args, { maxRows: plan.effectiveReadLimit });

    try {
      const pipeline = executePlannedPipeline(reader, plan, { batchSize: 500 });
      const rows: Row[] = [];

      for await (const row of pipeline.rows()) {
        rows.push(row);
        if (rows.length >= effectiveLimit) break;
      }

      return { ...buildRowsPayload(rows, "table", "(No rows to display)"), limit: effectiveLimit };
    } finally {
      if (reader.close) await reader.close();
    }
  },
});

/* -------------------------------------------------------------------------- */
/* 10. rowpipe_formats                                                         */
/* -------------------------------------------------------------------------- */

interface FormatsArgs {
  category?: string;
  format?: "json" | "markdown";
}

export const formatsToolDefinition = defineTool<FormatsArgs>({
  name: "rowpipe_formats",
  title: "List supported formats",
  description:
    "List all 16 supported tabular, columnar, binary, and database formats with their streaming read/write, compression, schema, and nested path capabilities.",
  annotations: READ_ONLY,
  inputSchema: z.object({
    category: z.string().optional().describe("Filter by category: Columnar, Binary, Text, Database, Presentation"),
    format: z.enum(["json", "markdown"]).optional().describe("Output representation: 'json' (default) or 'markdown'"),
  }),
  outputSchema: z
    .object({
      format: z.enum(["json", "markdown"]),
      totalFormats: z.number(),
      formats: z.array(z.record(z.string(), z.any())).optional(),
      text: z.string().optional(),
    })
    .passthrough(),
  run: async (args) => {
    let list = SUPPORTED_FORMATS;
    if (args.category) {
      const cat = args.category.toLowerCase();
      list = list.filter((f) => f.category.toLowerCase() === cat);
    }
    if (args.format === "markdown") {
      const header = "| Format | Name | Category | Read | Write | Compression | Schema | Nested |";
      const divider = "|:---|:---|:---|:---|:---|:---|:---|:---|";
      const lines = list.map(
        (f) =>
          `| **${f.format}** | ${f.name} | ${f.category} | ${f.read} | ${f.write} | ${f.compression} | ${f.schema} | ${f.nested} |`
      );
      return { format: "markdown", totalFormats: list.length, text: [header, divider, ...lines].join("\n") };
    }
    return { format: "json", totalFormats: list.length, formats: list };
  },
});

export const allRowpipeTools = [
  inspectToolDefinition,
  queryToolDefinition,
  schemaToolDefinition,
  statsToolDefinition,
  sampleToolDefinition,
  convertToolDefinition,
  diffToolDefinition,
  profileToolDefinition,
  tableToolDefinition,
  formatsToolDefinition,
];
