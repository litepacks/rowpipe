import { RowpipeError } from "../core/errors.js";

/**
 * Error raised by the MCP layer itself (sandbox violations, refused overwrites, ...).
 * `code` and `hint` are forwarded to the client in the structured error payload.
 */
export class McpToolError extends RowpipeError {
  readonly code: string;
  readonly hint?: string;

  constructor(code: string, message: string, hint?: string) {
    super(message, 2);
    this.name = "McpToolError";
    this.code = code;
    this.hint = hint;
  }
}
