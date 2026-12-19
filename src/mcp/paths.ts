import { realpath } from "node:fs/promises";
import { basename, dirname, isAbsolute, join, relative, resolve } from "node:path";
import { McpToolError } from "./errors.js";
import { getMcpLimits } from "./limits.js";

export type PathMode = "read" | "write";

const URL_LIKE = /^[a-z][a-z0-9+.-]*:\/\//i;
const GLOB_CHARS = /[*?[\]{}]/;

async function realpathOrAncestor(target: string): Promise<string> {
  // Resolve symlinks for the longest existing prefix, then re-attach the missing tail.
  // This lets us validate output files that do not exist yet.
  const tail: string[] = [];
  let current = target;
  for (;;) {
    try {
      const real = await realpath(current);
      return tail.length ? join(real, ...tail.reverse()) : real;
    } catch (err: any) {
      if (err?.code !== "ENOENT" && err?.code !== "ENOTDIR") throw err;
      const parent = dirname(current);
      if (parent === current) return target;
      tail.push(basename(current));
      current = parent;
    }
  }
}

function isInside(root: string, target: string): boolean {
  const rel = relative(root, target);
  return rel === "" || (!rel.startsWith("..") && !isAbsolute(rel));
}

/**
 * Validates that `input` is a local path inside one of the configured MCP roots and returns
 * the symlink-resolved absolute path that must be used for the actual I/O.
 *
 * Rejects database / remote URLs (the MCP surface is file-only), and any path that escapes
 * the roots through `..` or symlinks. Glob patterns are checked by their static prefix.
 */
export async function guardPath(input: string, mode: PathMode): Promise<string> {
  const limits = getMcpLimits();

  if (URL_LIKE.test(input)) {
    throw new McpToolError(
      "REMOTE_SOURCE_NOT_ALLOWED",
      `Remote or database sources are not allowed through MCP: ${input.split("://")[0]}://...`,
      "Pass a local file path instead."
    );
  }

  const absolute = resolve(input);

  // Glob: validate the directory that precedes the first wildcard.
  let probe = absolute;
  const globAt = absolute.search(GLOB_CHARS);
  if (globAt >= 0) {
    const prefix = absolute.slice(0, globAt);
    probe = prefix.endsWith("/") || prefix.endsWith("\\") ? prefix : dirname(prefix);
  }

  const real = await realpathOrAncestor(probe);

  if (limits.roots !== null) {
    const realRoots = await Promise.all(limits.roots.map((r) => realpathOrAncestor(resolve(r))));
    if (!realRoots.some((root) => isInside(root, real))) {
      throw new McpToolError(
        "PATH_NOT_ALLOWED",
        `Access to "${input}" is outside the directories this MCP server may ${mode}.`,
        `Allowed roots: ${limits.roots.join(", ")}. Set ROWPIPE_MCP_ROOTS to change them.`
      );
    }
  }

  if (globAt >= 0) {
    // Keep the wildcard part intact, anchored at the resolved directory.
    return join(real, absolute.slice(probe.length));
  }
  return real;
}
