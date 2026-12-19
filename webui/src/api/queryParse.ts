import {
  type FetchLike,
  type NearTermAst,
  type ParseQueryDto,
  type QueryAstNode,
  type QueryField,
  type QueryParseResult,
  isAbortError,
  isRecord,
  parseHttpErrorResponse,
} from "./types";

/**
 * Maximum recursive AST depth accepted by `parseQueryAstNode`.
 * Strictly exceeds the maximum server AST height (`3 * 32 + 4 = 100`).
 */
export const MAX_AST_PARSE_DEPTH = 128;

function isQueryField(value: unknown): value is QueryField {
  return value === "name" || value === "files";
}

function parseNearTermAst(value: unknown): NearTermAst | null {
  if (!isRecord(value)) {
    return null;
  }
  if (typeof value.value !== "string" || typeof value.quoted !== "boolean") {
    return null;
  }
  return {
    value: value.value,
    quoted: value.quoted,
  };
}

function parseNearTermsArray(value: unknown): NearTermAst[] | null {
  if (!Array.isArray(value) || value.length < 2) {
    return null;
  }
  const terms: NearTermAst[] = [];
  for (const item of value) {
    const parsed = parseNearTermAst(item);
    if (parsed === null) {
      return null;
    }
    terms.push(parsed);
  }
  return terms;
}

function parseChildrenArray(value: unknown, depth: number): QueryAstNode[] | null {
  if (!Array.isArray(value) || value.length < 2) {
    return null;
  }
  const children: QueryAstNode[] = [];
  for (const item of value) {
    const parsed = parseQueryAstNode(item, depth + 1);
    if (parsed === null) {
      return null;
    }
    children.push(parsed);
  }
  return children;
}

/**
 * Validates and normalizes an unknown JSON value into a `QueryAstNode`, failing
 * closed (`null`) on malformed fields, unknown types, or depth `> MAX_AST_PARSE_DEPTH`.
 * Ignores extra unknown properties on valid objects for forward compatibility.
 */
export function parseQueryAstNode(value: unknown, depth = 0): QueryAstNode | null {
  if (!Number.isInteger(depth) || depth < 0 || depth > MAX_AST_PARSE_DEPTH) {
    return null;
  }
  if (!isRecord(value) || typeof value.type !== "string") {
    return null;
  }

  switch (value.type) {
    case "term": {
      if (typeof value.value !== "string" || typeof value.quoted !== "boolean") {
        return null;
      }
      return {
        type: "term",
        value: value.value,
        quoted: value.quoted,
      };
    }
    case "near": {
      if (
        typeof value.slop !== "number" ||
        !Number.isSafeInteger(value.slop) ||
        value.slop < 0
      ) {
        return null;
      }
      const terms = parseNearTermsArray(value.terms);
      if (terms === null) {
        return null;
      }
      return {
        type: "near",
        slop: value.slop,
        terms,
      };
    }
    case "field": {
      if (!isQueryField(value.field)) {
        return null;
      }
      const child = parseQueryAstNode(value.child, depth + 1);
      if (child === null) {
        return null;
      }
      return {
        type: "field",
        field: value.field,
        child,
      };
    }
    case "boost": {
      if (
        typeof value.weight !== "number" ||
        !Number.isFinite(value.weight) ||
        value.weight <= 0
      ) {
        return null;
      }
      const child = parseQueryAstNode(value.child, depth + 1);
      if (child === null) {
        return null;
      }
      return {
        type: "boost",
        weight: value.weight,
        child,
      };
    }
    case "not": {
      const child = parseQueryAstNode(value.child, depth + 1);
      if (child === null) {
        return null;
      }
      return {
        type: "not",
        child,
      };
    }
    case "and":
    case "or": {
      const children = parseChildrenArray(value.children, depth);
      if (children === null) {
        return null;
      }
      return {
        type: value.type,
        children,
      };
    }
    case "any": {
      const children = parseChildrenArray(value.children, depth);
      if (children === null) {
        return null;
      }
      if (
        typeof value.min_match !== "number" ||
        !Number.isSafeInteger(value.min_match) ||
        value.min_match < 1 ||
        value.min_match > children.length
      ) {
        return null;
      }
      return {
        type: "any",
        min_match: value.min_match,
        children,
      };
    }
    default:
      return null;
  }
}

/** Validates an unknown JSON payload into a `ParseQueryDto` (`{ ast }`), or `null` if invalid. */
export function parseQueryResponseDto(value: unknown): ParseQueryDto | null {
  if (!isRecord(value)) {
    return null;
  }
  const ast = parseQueryAstNode(value.ast, 0);
  if (ast === null) {
    return null;
  }
  return { ast };
}

function astContainsNode(
  root: QueryAstNode,
  predicate: (node: QueryAstNode) => boolean,
): boolean {
  const stack: QueryAstNode[] = [root];
  while (stack.length > 0) {
    const node = stack.pop();
    if (node === undefined) {
      continue;
    }
    if (predicate(node)) {
      return true;
    }
    switch (node.type) {
      case "term":
      case "near":
        break;
      case "field":
      case "boost":
      case "not":
        stack.push(node.child);
        break;
      case "and":
      case "or":
      case "any":
        for (let i = node.children.length - 1; i >= 0; i -= 1) {
          const child = node.children[i];
          if (child !== undefined) {
            stack.push(child);
          }
        }
        break;
    }
  }
  return false;
}

/** Iteratively checks whether `root` or any descendant is a `boost` node. */
export function astContainsBoost(root: QueryAstNode): boolean {
  return astContainsNode(root, (node) => node.type === "boost");
}

/** Iteratively checks whether `root` or any descendant is a `near` node. */
export function astContainsNear(root: QueryAstNode): boolean {
  return astContainsNode(root, (node) => node.type === "near");
}

/** Options accepted by `fetchParsedQuery`. */
export interface FetchParsedQueryOptions {
  fetchFn?: FetchLike;
  signal?: AbortSignal;
}

/** Fetches and validates the parsed query AST from `GET /v1/search/parse`. */
export async function fetchParsedQuery(
  q: string,
  options: FetchParsedQueryOptions = {},
): Promise<QueryParseResult> {
  const fetchFn: FetchLike = options.fetchFn ?? ((input, init) => fetch(input, init));
  const { signal } = options;

  if (signal?.aborted) {
    return { kind: "aborted" };
  }

  const url = `/v1/search/parse?q=${encodeURIComponent(q)}`;
  const init: RequestInit =
    signal !== undefined
      ? { method: "GET", headers: { Accept: "application/json" }, signal }
      : { method: "GET", headers: { Accept: "application/json" } };

  let response: Response;
  try {
    response = await fetchFn(url, init);
  } catch (err) {
    if (signal?.aborted || isAbortError(err)) {
      return { kind: "aborted" };
    }
    return {
      kind: "error",
      error: {
        error: err instanceof Error ? err.message : "Network request failed",
        code: "network_error",
      },
    };
  }

  if (signal?.aborted) {
    return { kind: "aborted" };
  }

  if (!response.ok) {
    const error = await parseHttpErrorResponse(response);
    if (signal?.aborted) {
      return { kind: "aborted" };
    }
    return {
      kind: "error",
      httpStatus: response.status,
      error,
    };
  }

  let rawJson: unknown;
  try {
    rawJson = await response.json();
  } catch (err) {
    if (signal?.aborted || isAbortError(err)) {
      return { kind: "aborted" };
    }
    return {
      kind: "error",
      httpStatus: response.status,
      error: {
        error: "Invalid JSON response from server",
        code: "invalid_payload",
      },
    };
  }

  if (signal?.aborted) {
    return { kind: "aborted" };
  }

  const dto = parseQueryResponseDto(rawJson);
  if (dto === null) {
    return {
      kind: "error",
      httpStatus: response.status,
      error: {
        error: "Invalid query AST payload from server",
        code: "invalid_payload",
      },
    };
  }

  return { kind: "ok", ast: dto.ast };
}
