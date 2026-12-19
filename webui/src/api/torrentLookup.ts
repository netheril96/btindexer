import {
  type ApiErrorDto,
  type FetchLike,
  type TorrentDto,
  isAbortError,
  isValidInfoHash,
  isValidV1Hash,
  isValidV2Hash,
  parseHttpErrorResponse,
  parseTorrentDto,
} from "./types";

export const MAX_DETAIL_CACHE_ENTRIES = 256;

export type TorrentLookupResult =
  | { kind: "ok"; torrent: TorrentDto }
  | { kind: "aborted" }
  | { kind: "error"; httpStatus?: number; error: ApiErrorDto };

export interface FetchTorrentDetailDeps {
  fetchFn?: FetchLike;
  signal?: AbortSignal;
}

/** Selects the canonical lookup hash (`v1_hash` if valid 40-hex, else `v2_hash` if valid 64-hex). */
export function primaryLookupHash(torrent: TorrentDto): string | null {
  if (torrent.v1_hash !== null && isValidV1Hash(torrent.v1_hash)) {
    return torrent.v1_hash;
  }
  if (torrent.v2_hash !== null && isValidV2Hash(torrent.v2_hash)) {
    return torrent.v2_hash;
  }
  return null;
}

/** Fetches full torrent metadata (including files) from `GET /v1/torrents/{hash}`. */
export async function fetchTorrentDetail(
  hash: string,
  deps: FetchTorrentDetailDeps = {},
): Promise<TorrentLookupResult> {
  if (!isValidInfoHash(hash)) {
    return {
      kind: "error",
      error: {
        error: "Invalid info-hash format",
        code: "invalid_infohash",
      },
    };
  }

  const fetchFn: FetchLike = deps.fetchFn ?? ((input, init) => fetch(input, init));
  const { signal } = deps;

  if (signal?.aborted) {
    return { kind: "aborted" };
  }

  let response: Response;
  try {
    response = await fetchFn(
      `/v1/torrents/${encodeURIComponent(hash)}`,
      signal !== undefined ? { method: "GET", signal } : { method: "GET" },
    );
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

  const torrent = parseTorrentDto(rawJson);
  if (torrent === null) {
    return {
      kind: "error",
      httpStatus: response.status,
      error: {
        error: "Invalid torrent payload from server",
        code: "invalid_payload",
      },
    };
  }

  return { kind: "ok", torrent };
}

/** Bounded LRU cache keyed by lookup info-hash using `Map` insertion order. */
export class DetailCache {
  private readonly entries = new Map<string, TorrentDto>();
  private readonly maxEntries: number;

  constructor(maxEntries: number = MAX_DETAIL_CACHE_ENTRIES) {
    if (!Number.isSafeInteger(maxEntries) || maxEntries < 1) {
      throw new Error("DetailCache maxEntries must be a positive integer");
    }
    this.maxEntries = maxEntries;
  }

  get(hash: string): TorrentDto | undefined {
    const value = this.entries.get(hash);
    if (value === undefined) {
      return undefined;
    }
    // Promote hit to most-recently-used position.
    this.entries.delete(hash);
    this.entries.set(hash, value);
    return value;
  }

  set(hash: string, torrent: TorrentDto): void {
    if (this.entries.has(hash)) {
      this.entries.delete(hash);
    } else if (this.entries.size >= this.maxEntries) {
      const oldest = this.entries.keys().next();
      if (!oldest.done) {
        this.entries.delete(oldest.value);
      }
    }
    this.entries.set(hash, torrent);
  }

  has(hash: string): boolean {
    return this.entries.has(hash);
  }

  clear(): void {
    this.entries.clear();
  }

  get size(): number {
    return this.entries.size;
  }
}
