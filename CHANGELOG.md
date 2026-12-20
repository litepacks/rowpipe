# Changelog

## 2.10.9 - 2026-12-21

### CI
- The darwin-arm64 release build runs on `macos-15`; GitHub retired the `macos-14` runner image
  on 2026-11-02, which made the release pipeline fail before it started. (2.10.8 was tagged but
  never released for this reason.)

### Performance
- CLI startup dropped from ~370 ms to ~50 ms: command modules and heavy dependencies
  (`apache-arrow`, `avsc`, `hyparquet`, `sax`, Excel libs, `parquetjs-lite`, `pg`, `mysql2`,
  `mcponce`) are now loaded on first use. The public library API is unchanged.

### MCP server — breaking changes
- **Path sandbox.** Tools may only read/write inside `ROWPIPE_MCP_ROOTS`, which defaults to the
  server's working directory. If your MCP client reads datasets elsewhere, set
  `ROWPIPE_MCP_ROOTS` (or `*` to disable the sandbox). Database/remote URLs are rejected.
- **`rowpipe_convert`** no longer replaces an existing file unless `overwrite: true` is passed.
- **Structured results.** `format: "markdown" | "table" | "summary"` now returns an object with a
  `text` field (and the same text as the content block) instead of a bare string. Every tool
  declares an `outputSchema`, MCP annotations (`readOnlyHint`, `destructiveHint`, ...) and a title.
- **Structured errors.** Failures return `isError: true` with `{ code, message, hint }` in
  `_meta.rowpipe.error`.

### MCP server — additions
- All limits live in `src/mcp/limits.ts` with `ROWPIPE_MCP_*` environment overrides (query rows,
  scan rows, response bytes, cell size, column count, timeout).
- `rowpipe_inspect`, `schema`, `stats` and `profile` scan within a row budget and report
  `scan: { rowsScanned, limit, truncated }`; `inspect` also reports `rowCountExact`.
- `rowpipe_query`, `table` and `sample` enforce response byte and cell budgets
  (`truncated`, `omittedRows`, `cellsTruncated`).
- `rowpipe_stats` accepts a `sample` parameter.
