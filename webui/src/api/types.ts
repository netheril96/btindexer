/** Individual file entry inside a torrent payload (matches `dto::FileDto`). */
export interface FileDto {
  path: string;
  size: number;
}

/** Swarm discovery and passive DHT activity metrics (matches `dto::SwarmStatsDto`). */
export interface SwarmStatsDto {
  last_seen_at: number;
  discovery_peers: number;
  passive_hits_total: number;
  recent_activity_milli: number;
}

/** JSON/NDJSON representation of an indexed torrent record (matches `dto::TorrentDto`). */
export interface TorrentDto {
  id: number;
  v1_hash: string | null;
  v2_hash: string | null;
  magnet: string;
  name: string;
  total_size: number;
  file_count: number;
  source: string | null;
  private: boolean;
  files_truncated: boolean;
  files_unknown: boolean;
  discovered_at: number;
  files?: FileDto[];
  stats?: SwarmStatsDto;
}

/** Structured JSON error payload returned by all HTTP error handlers (matches `dto::ApiErrorDto`). */
export interface ApiErrorDto {
  error: string;
  code: string;
}

/** Execution strategy accepted by `GET /v1/search`. */
export type SearchMode = "stream" | "ranked" | "linear";

/**
 * Compile-time safe search request parameters: `ranked` mode always requires a
 * bounded positive `limit`, making `ranked` + unlimited unrepresentable.
 */
export type SearchRequestParams =
  | { q: string; mode: "stream" | "linear"; limit: number | null; includeFiles: boolean }
  | { q: string; mode: "ranked"; limit: number; includeFiles: boolean };

/** Tagged result of parsing a single NDJSON line from `/v1/search`. */
export type NdjsonLineResult =
  | { kind: "hit"; torrent: TorrentDto }
  | { kind: "stream_error"; error: ApiErrorDto }
  | { kind: "malformed"; raw: string };

/** Target field scope accepted by `QueryAstNode` (`field` variant). */
export type QueryField = "name" | "files";

/** Term inside a `near` proximity AST node (matches `bt_search::NearTermAst`). */
export interface NearTermAst {
  readonly value: string;
  readonly quoted: boolean;
}

/** Public query AST node returned by `GET /v1/search/parse` (matches `bt_search::QueryAstNode`). */
export type QueryAstNode =
  | { readonly type: "term"; readonly value: string; readonly quoted: boolean }
  | { readonly type: "near"; readonly slop: number; readonly terms: readonly NearTermAst[] }
  | { readonly type: "field"; readonly field: QueryField; readonly child: QueryAstNode }
  | { readonly type: "boost"; readonly weight: number; readonly child: QueryAstNode }
  | { readonly type: "not"; readonly child: QueryAstNode }
  | { readonly type: "and"; readonly children: readonly QueryAstNode[] }
  | { readonly type: "or"; readonly children: readonly QueryAstNode[] }
  | {
      readonly type: "any";
      readonly min_match: number;
      readonly children: readonly QueryAstNode[];
    };

/** JSON response payload returned by `GET /v1/search/parse` (matches `dto::ParseQueryDto`). */
export interface ParseQueryDto {
  readonly ast: QueryAstNode;
}

/** Tagged result of calling `GET /v1/search/parse`. */
export type QueryParseResult =
  | { readonly kind: "ok"; readonly ast: QueryAstNode }
  | { readonly kind: "aborted" }
  | { readonly kind: "error"; readonly httpStatus?: number; readonly error: ApiErrorDto };

/** Minimal fetch signature injected into API clients for deterministic testing. */
export type FetchLike = (input: RequestInfo | URL, init?: RequestInit) => Promise<Response>;

const V1_HASH_RE = /^[0-9a-fA-F]{40}$/;
const V2_HASH_RE = /^[0-9a-fA-F]{64}$/;
const POSITIVE_INT_RE = /^[1-9]\d*$/;
const UNSAFE_URI_CHARS_RE = /[\x00-\x20\x7f]/;

/** Returns `true` if `value` is a non-null, non-array object record. */
export function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

function isNonNegativeInt(value: unknown): value is number {
  return typeof value === "number" && Number.isInteger(value) && value >= 0;
}

/** Cross-realm check for DOM/Fetch `AbortError` objects. */
export function isAbortError(err: unknown): boolean {
  return typeof err === "object" && err !== null && "name" in err && err.name === "AbortError";
}

/** Parses a limit text input into a positive safe integer, or `null` if invalid/empty. */
export function parseLimitInput(raw: string): number | null {
  const trimmed = raw.trim();
  if (!POSITIVE_INT_RE.test(trimmed)) {
    return null;
  }
  const parsed = Number(trimmed);
  return Number.isSafeInteger(parsed) && parsed > 0 ? parsed : null;
}

/** Returns `true` if `value` is a positive safe integer valid as a torrent ID. */
export function isValidTorrentId(value: unknown): value is number {
  return typeof value === "number" && Number.isSafeInteger(value) && value >= 1;
}

/** Returns `true` if `hash` is a 40-hex BitTorrent v1 info-hash. */
export function isValidV1Hash(hash: string): boolean {
  return V1_HASH_RE.test(hash);
}

/** Returns `true` if `hash` is a 64-hex BitTorrent v2 info-hash. */
export function isValidV2Hash(hash: string): boolean {
  return V2_HASH_RE.test(hash);
}

/** Returns `true` if `hash` is a valid 40-hex v1 or 64-hex v2 info-hash. */
export function isValidInfoHash(hash: string): boolean {
  return isValidV1Hash(hash) || isValidV2Hash(hash);
}

/** Validates that a magnet URI uses the `magnet:?` scheme with no control or whitespace bytes. */
export function isSafeMagnetUri(uri: string): boolean {
  return uri.startsWith("magnet:?") && uri.length > 8 && !UNSAFE_URI_CHARS_RE.test(uri);
}

/** Parses an unknown JSON value into an `ApiErrorDto`, or `null` if invalid. */
export function parseApiErrorDto(value: unknown): ApiErrorDto | null {
  if (!isRecord(value)) {
    return null;
  }
  if (typeof value.error !== "string" || typeof value.code !== "string" || value.code.length === 0) {
    return null;
  }
  return {
    error: value.error,
    code: value.code,
  };
}

function parseFileDto(value: unknown): FileDto | null {
  if (!isRecord(value)) {
    return null;
  }
  if (typeof value.path !== "string" || !isNonNegativeInt(value.size)) {
    return null;
  }
  return {
    path: value.path,
    size: value.size,
  };
}

function parseSwarmStatsDto(value: unknown): SwarmStatsDto | null {
  if (!isRecord(value)) {
    return null;
  }
  if (
    !isNonNegativeInt(value.last_seen_at) ||
    !isNonNegativeInt(value.discovery_peers) ||
    !isNonNegativeInt(value.passive_hits_total) ||
    !isNonNegativeInt(value.recent_activity_milli)
  ) {
    return null;
  }
  return {
    last_seen_at: value.last_seen_at,
    discovery_peers: value.discovery_peers,
    passive_hits_total: value.passive_hits_total,
    recent_activity_milli: value.recent_activity_milli,
  };
}

/**
 * Parses an unknown JSON value into a validated `TorrentDto`.
 * Accepts extra unknown fields for forward compatibility, and rejects payloads
 * with invalid field types or where neither `v1_hash` (40-hex) nor `v2_hash` (64-hex) is valid.
 */
export function parseTorrentDto(value: unknown): TorrentDto | null {
  if (!isRecord(value)) {
    return null;
  }

  const v1Raw = value.v1_hash;
  const v2Raw = value.v2_hash;
  if (v1Raw !== null && (typeof v1Raw !== "string" || !isValidV1Hash(v1Raw))) {
    return null;
  }
  if (v2Raw !== null && (typeof v2Raw !== "string" || !isValidV2Hash(v2Raw))) {
    return null;
  }
  if (v1Raw === null && v2Raw === null) {
    return null;
  }

  if (
    !isValidTorrentId(value.id) ||
    typeof value.magnet !== "string" ||
    typeof value.name !== "string" ||
    !isNonNegativeInt(value.total_size) ||
    !isNonNegativeInt(value.file_count) ||
    (value.source !== null && typeof value.source !== "string") ||
    typeof value.private !== "boolean" ||
    typeof value.files_truncated !== "boolean" ||
    typeof value.files_unknown !== "boolean" ||
    !isNonNegativeInt(value.discovered_at)
  ) {
    return null;
  }

  let files: FileDto[] | undefined;
  if (value.files !== undefined && value.files !== null) {
    if (!Array.isArray(value.files)) {
      return null;
    }
    const parsedFiles: FileDto[] = [];
    for (const item of value.files) {
      const parsedFile = parseFileDto(item);
      if (parsedFile === null) {
        return null;
      }
      parsedFiles.push(parsedFile);
    }
    files = parsedFiles;
  }

  let stats: SwarmStatsDto | undefined;
  if (value.stats !== undefined && value.stats !== null) {
    const parsedStats = parseSwarmStatsDto(value.stats);
    if (parsedStats === null) {
      return null;
    }
    stats = parsedStats;
  }

  return {
    id: value.id,
    v1_hash: v1Raw,
    v2_hash: v2Raw,
    magnet: value.magnet,
    name: value.name,
    total_size: value.total_size,
    file_count: value.file_count,
    source: value.source,
    private: value.private,
    files_truncated: value.files_truncated,
    files_unknown: value.files_unknown,
    discovered_at: value.discovered_at,
    ...(files !== undefined ? { files } : {}),
    ...(stats !== undefined ? { stats } : {}),
  };
}

/** Parses one NDJSON line into a typed hit, mid-stream error, or malformed marker. */
export function parseNdjsonLine(rawLine: string): NdjsonLineResult {
  let parsed: unknown;
  try {
    parsed = JSON.parse(rawLine);
  } catch {
    return { kind: "malformed", raw: rawLine };
  }

  const torrent = parseTorrentDto(parsed);
  if (torrent !== null) {
    return { kind: "hit", torrent };
  }

  const apiError = parseApiErrorDto(parsed);
  if (apiError !== null) {
    return { kind: "stream_error", error: apiError };
  }

  return { kind: "malformed", raw: rawLine };
}

const MAX_FALLBACK_ERROR_BODY_CHARS = 512;

/** Extracts an `ApiErrorDto` from a non-2xx HTTP response, with a truncated plain-text/status fallback. */
export async function parseHttpErrorResponse(response: Response): Promise<ApiErrorDto> {
  let bodyText = "";
  try {
    bodyText = await response.text();
  } catch {
    bodyText = "";
  }

  const trimmed = bodyText.trim();
  if (trimmed.length > 0) {
    try {
      const parsed = parseApiErrorDto(JSON.parse(trimmed));
      if (parsed !== null) {
        return parsed;
      }
    } catch {
      // Non-JSON proxy/server error body falls back to plain-text summary below.
    }
  }

  const truncated =
    trimmed.length > MAX_FALLBACK_ERROR_BODY_CHARS
      ? `${trimmed.slice(0, MAX_FALLBACK_ERROR_BODY_CHARS)}…`
      : trimmed;
  const fallbackMessage =
    truncated || `HTTP ${response.status}${response.statusText ? ` ${response.statusText}` : ""}`;
  return {
    error: fallbackMessage,
    code: `http_${response.status}`,
  };
}
