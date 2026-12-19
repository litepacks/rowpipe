import type { Readable } from "node:stream";
import { openDecompressedReadStream } from "../utils/compression.js";
import { FormatMismatchError, ParseError } from "../core/errors.js";
import { RowErrorHandler } from "../core/error-handler.js";
import { sniffFormatFromBuffer, sniffFormatFromFile } from "./sniff.js";
import type {
  ColumnType,
  DataBatch,
  DataStream,
  InspectionMetadata,
  ReaderOptions,
  Row,
  TabularReader,
} from "../core/types.js";
import type * as arrow from "apache-arrow";

/**
 * Local mirror of apache-arrow's `Type` enum so type mapping stays synchronous
 * without loading the (large) apache-arrow package at CLI startup.
 * Kept in sync by tests/arrow-type-enum.test.ts.
 */
export const ArrowType = {
  NONE: 0,
  Null: 1,
  Int: 2,
  Float: 3,
  Binary: 4,
  Utf8: 5,
  Bool: 6,
  Decimal: 7,
  Date: 8,
  Time: 9,
  Timestamp: 10,
  Interval: 11,
  List: 12,
  Struct: 13,
  Union: 14,
  FixedSizeBinary: 15,
  FixedSizeList: 16,
  Map: 17,
  Duration: 18,
  LargeBinary: 19,
  LargeUtf8: 20,
  LargeList: 21,
  BinaryView: 23,
  Utf8View: 24,
  Dictionary: -1,
  Int8: -2,
  Int16: -3,
  Int32: -4,
  Int64: -5,
  Uint8: -6,
  Uint16: -7,
  Uint32: -8,
  Uint64: -9,
  Float16: -10,
  Float32: -11,
  Float64: -12,
  DateDay: -13,
  DateMillisecond: -14,
  TimestampSecond: -15,
  TimestampMillisecond: -16,
  TimestampMicrosecond: -17,
  TimestampNanosecond: -18,
  TimeSecond: -19,
  TimeMillisecond: -20,
  TimeMicrosecond: -21,
  TimeNanosecond: -22,
  DenseUnion: -23,
  SparseUnion: -24,
  IntervalDayTime: -25,
  IntervalYearMonth: -26,
  DurationSecond: -27,
  DurationMillisecond: -28,
  DurationMicrosecond: -29,
  DurationNanosecond: -30,
  IntervalMonthDayNano: -31,
} as const;

async function loadArrow(): Promise<typeof arrow> {
  return import("apache-arrow");
}

export interface ArrowReaderOptions extends ReaderOptions {
  filePath?: string;
}

/**
 * Maps Apache Arrow DataType to Rowpipe ColumnType.
 */
export function mapArrowType(dataType?: arrow.DataType): ColumnType {
  if (!dataType) return "mixed";
  const typeId = dataType.typeId;

  switch (typeId) {
    case ArrowType.Null:
      return "null";
    case ArrowType.Bool:
      return "boolean";
    case ArrowType.Int:
    case ArrowType.Int8:
    case ArrowType.Int16:
    case ArrowType.Int32:
    case ArrowType.Int64:
    case ArrowType.Uint8:
    case ArrowType.Uint16:
    case ArrowType.Uint32:
    case ArrowType.Uint64: {
      const intType = dataType as arrow.Int;
      if (intType && intType.bitWidth === 64) {
        return "bigint";
      }
      return "integer";
    }
    case ArrowType.Float:
    case ArrowType.Float16:
    case ArrowType.Float32:
    case ArrowType.Float64:
      return "number";
    case ArrowType.Decimal:
      return "decimal";
    case ArrowType.Date:
    case ArrowType.DateDay:
    case ArrowType.DateMillisecond:
      return "date";
    case ArrowType.Time:
    case ArrowType.TimeSecond:
    case ArrowType.TimeMillisecond:
    case ArrowType.TimeMicrosecond:
    case ArrowType.TimeNanosecond:
    case ArrowType.Timestamp:
    case ArrowType.TimestampSecond:
    case ArrowType.TimestampMillisecond:
    case ArrowType.TimestampMicrosecond:
    case ArrowType.TimestampNanosecond:
      return "datetime";
    case ArrowType.Binary:
    case ArrowType.LargeBinary:
    case ArrowType.FixedSizeBinary:
      return "binary";
    case ArrowType.Utf8:
    case ArrowType.LargeUtf8:
    case ArrowType.Utf8View:
      return "string";
    case ArrowType.List:
    case ArrowType.FixedSizeList:
    case ArrowType.LargeList:
    case ArrowType.Struct:
    case ArrowType.Map:
      return "json";
    case ArrowType.Dictionary: {
      const dict = dataType as arrow.Dictionary;
      return dict.valueType ? mapArrowType(dict.valueType) : "string";
    }
    default:
      return "mixed";
  }
}

/**
 * Normalizes values returned from Arrow vectors into standard JavaScript types.
 */
export function normalizeArrowValue(val: unknown, dataType?: arrow.DataType): unknown {
  if (val === null || val === undefined) {
    return null;
  }

  if (typeof val === "bigint") {
    if (val <= BigInt(Number.MAX_SAFE_INTEGER) && val >= BigInt(Number.MIN_SAFE_INTEGER)) {
      return Number(val);
    }
    return Number(val);
  }

  if (val instanceof Uint8Array) {
    if (dataType && (dataType.typeId === ArrowType.Utf8 || dataType.typeId === ArrowType.LargeUtf8)) {
      return new TextDecoder().decode(val);
    }
    return val;
  }

  if (val instanceof Date) {
    return val.toISOString();
  }

  if (dataType) {
    const tid = dataType.typeId;
    if (
      tid === ArrowType.Date ||
      tid === ArrowType.DateDay ||
      tid === ArrowType.DateMillisecond ||
      tid === ArrowType.Timestamp ||
      tid === ArrowType.TimestampSecond ||
      tid === ArrowType.TimestampMillisecond ||
      tid === ArrowType.TimestampMicrosecond ||
      tid === ArrowType.TimestampNanosecond
    ) {
      if (typeof val === "number") {
        const d = new Date(val);
        if (!Number.isNaN(d.getTime())) {
          return d.toISOString();
        }
      }
    }
  }

  return val;
}

async function* captureFirstStreamChunk(
  stream: Readable,
  onFirstChunk: (chunk: Buffer) => void
) {
  let captured = false;
  for await (const chunk of stream) {
    if (!captured) {
      const b = Buffer.isBuffer(chunk)
        ? chunk
        : typeof chunk === "string"
          ? Buffer.from(chunk)
          : Buffer.from(chunk.buffer, chunk.byteOffset, chunk.byteLength);
      onFirstChunk(b.subarray(0, 1024));
      captured = true;
    }
    yield chunk;
  }
}

/**
 * Stream-first Apache Arrow IPC & Feather Reader.
 * Consumes Arrow IPC stream or file batches and yields Rowpipe rows with bounded memory.
 */
export class ArrowReader implements TabularReader {
  private input: Readable | string;
  private options: ArrowReaderOptions;

  constructor(input: Readable | string, options: ArrowReaderOptions = {}) {
    this.input = input;
    this.options = { ...options };
    if (typeof input === "string") {
      this.options.filePath = input;
    }
  }

  private getInputStream(opts?: ReaderOptions): Readable {
    return openDecompressedReadStream(this.input, { ...this.options, ...opts });
  }

  async *read(options?: ReaderOptions): DataStream {
    const mergedOptions: ArrowReaderOptions = {
      ...this.options,
      ...options,
    };
    const batchSize = Math.max(1, mergedOptions.batchSize ?? 1000);
    const inputStream = this.getInputStream(mergedOptions);

    const errorHandler = new RowErrorHandler({
      strategy: mergedOptions.onError,
      badRowsLog: mergedOptions.badRowsLog,
      sourceFile: mergedOptions.filePath,
    });

    let initialBuffer: Buffer | null = null;
    let arrowReader: arrow.RecordBatchReader;
    try {
      arrowReader = await (await loadArrow()).RecordBatchReader.from(
        captureFirstStreamChunk(inputStream, (buf) => {
          initialBuffer = buf;
        })
      );
      await arrowReader.open();
    } catch (err: any) {
      let detected: string | null = null;
      if (initialBuffer) {
        detected = sniffFormatFromBuffer(initialBuffer);
      } else if (typeof this.input === "string" && this.input !== "-") {
        detected = sniffFormatFromFile(this.input);
      }
      if (detected && detected !== "arrow") {
        const isStdin = mergedOptions.filePath === "-" || !mergedOptions.filePath;
        const formatName = detected === "ndjson" ? "JSONL/NDJSON" : detected.toUpperCase();
        const flagName = detected === "ndjson" ? "jsonl" : detected;
        const hint = isStdin
          ? `Input from stdin appears to be ${formatName}, but rowpipe is attempting to parse it as Arrow. Did you mean to pass '--from ${flagName}'?`
          : `File appears to be ${formatName} format, but was opened as Arrow. Did you mean to pass '--from ${flagName}'?`;
        throw new FormatMismatchError(
          `Input data appears to be ${formatName} format, not Arrow. (${err.message})`,
          {
            expectedFormat: "arrow",
            detectedFormat: detected,
            hint,
            file: mergedOptions.filePath,
          }
        );
      }
      throw new ParseError(`Failed to initialize Arrow reader: ${err.message}`, {
        file: mergedOptions.filePath,
      });
    }

    const fields = arrowReader.schema.fields;
    const numFields = fields.length;

    let rowsInCurrentBatch: Row[] = [];
    let globalOffset = 0;
    let rowIndex = 0;

    try {
      for await (const recordBatch of arrowReader) {
        const batchRowCount = recordBatch.numRows;
        if (batchRowCount === 0) continue;

        const vectors = new Array(numFields);
        for (let c = 0; c < numFields; c++) {
          vectors[c] = recordBatch.getChildAt(c);
        }

        for (let r = 0; r < batchRowCount; r++) {
          rowIndex++;
          try {
            const row: Row = {};
            for (let c = 0; c < numFields; c++) {
              const field = fields[c]!;
              const rawVal = vectors[c] ? vectors[c].get(r) : null;
              row[field.name] = normalizeArrowValue(rawVal, field.type);
            }

            rowsInCurrentBatch.push(row);

            if (rowsInCurrentBatch.length >= batchSize) {
              yield {
                rows: rowsInCurrentBatch,
                offset: globalOffset,
              };
              globalOffset += rowsInCurrentBatch.length;
              rowsInCurrentBatch = [];
            }
          } catch (err: any) {
            errorHandler.handle(
              new ParseError(`Failed to process Arrow record at row ${rowIndex}: ${err.message}`, {
                file: mergedOptions.filePath,
                row: rowIndex,
              }),
              { row: rowIndex, file: mergedOptions.filePath }
            );
          }
        }
      }

      if (rowsInCurrentBatch.length > 0) {
        yield {
          rows: rowsInCurrentBatch,
          offset: globalOffset,
        };
      }
    } finally {
      errorHandler.close();
    }
  }

  async inspect(options?: ReaderOptions): Promise<InspectionMetadata> {
    const inputStream = this.getInputStream(options);
    let initialBuffer: Buffer | null = null;
    let arrowReader: arrow.RecordBatchReader;
    try {
      arrowReader = await (await loadArrow()).RecordBatchReader.from(
        captureFirstStreamChunk(inputStream, (buf) => {
          initialBuffer = buf;
        })
      );
      await arrowReader.open();
    } catch (err: any) {
      let detected: string | null = null;
      if (initialBuffer) {
        detected = sniffFormatFromBuffer(initialBuffer);
      } else if (typeof this.input === "string" && this.input !== "-") {
        detected = sniffFormatFromFile(this.input);
      }
      if (detected && detected !== "arrow") {
        const isStdin = this.options.filePath === "-" || !this.options.filePath;
        const formatName = detected === "ndjson" ? "JSONL/NDJSON" : detected.toUpperCase();
        const flagName = detected === "ndjson" ? "jsonl" : detected;
        const hint = isStdin
          ? `Input from stdin appears to be ${formatName}, but rowpipe is attempting to parse it as Arrow. Did you mean to pass '--from ${flagName}'?`
          : `File appears to be ${formatName} format, but was opened as Arrow. Did you mean to pass '--from ${flagName}'?`;
        throw new FormatMismatchError(
          `Input data appears to be ${formatName} format, not Arrow. (${err.message})`,
          {
            expectedFormat: "arrow",
            detectedFormat: detected,
            hint,
            file: this.options.filePath,
          }
        );
      }
      throw new ParseError(`Failed to inspect Arrow data: ${err.message}`, {
        file: this.options.filePath,
      });
    }

    const fields = arrowReader.schema.fields;
    const columns = fields.map((f) => ({
      name: f.name,
      type: mapArrowType(f.type),
      nullPercentage: 0,
    }));

    let rowCount = 0;
    for await (const recordBatch of arrowReader) {
      rowCount += recordBatch.numRows;
    }

    const formatName = this.options.format
      ? this.options.format.toUpperCase()
      : this.options.filePath?.toLowerCase().endsWith(".feather")
        ? "FEATHER"
        : "ARROW";

    return {
      format: formatName,
      rowCount,
      columnCount: columns.length,
      columns,
    };
  }
}

export const FeatherReader = ArrowReader;
export type FeatherReaderOptions = ArrowReaderOptions;
