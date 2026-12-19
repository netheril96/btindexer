import {
  type ApiErrorDto,
  type FetchLike,
  type TorrentDto,
  isAbortError,
  isValidTorrentId,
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

/** Fetches full torrent metadata (including files) from `GET /v1/torrents/by-id/{id}`. */
export async function fetchTorrentDetailById(
  id: number,
  deps: FetchTorrentDetailDeps = {},
): Promise<TorrentLookupResult> {
  if (!isValidTorrentId(id)) {
    return {
      kind: "error",
      error: {
        error: "Invalid torrent ID",
        code: "invalid_torrent_id",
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
      `/v1/torrents/by-id/${id}`,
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

  if (torrent.id !== id) {
    return {
      kind: "error",
      httpStatus: response.status,
      error: {
        error: "Torrent ID mismatch in server response",
        code: "invalid_payload",
      },
    };
  }

  return { kind: "ok", torrent };
}

/** Bounded LRU cache keyed by numeric torrent ID using `Map` insertion order. */
export class DetailCache {
  private readonly entries = new Map<number, TorrentDto>();
  private readonly maxEntries: number;

  constructor(maxEntries: number = MAX_DETAIL_CACHE_ENTRIES) {
    if (!Number.isSafeInteger(maxEntries) || maxEntries < 1) {
      throw new Error("DetailCache maxEntries must be a positive integer");
    }
    this.maxEntries = maxEntries;
  }

  get(id: number): TorrentDto | undefined {
    const value = this.entries.get(id);
    if (value === undefined) {
      return undefined;
    }
    // Promote hit to most-recently-used position.
    this.entries.delete(id);
    this.entries.set(id, value);
    return value;
  }

  set(torrent: TorrentDto): void {
    if (!isValidTorrentId(torrent.id)) {
      throw new RangeError("DetailCache torrent.id must be a positive safe integer");
    }
    const id = torrent.id;
    if (this.entries.has(id)) {
      this.entries.delete(id);
    } else if (this.entries.size >= this.maxEntries) {
      const oldest = this.entries.keys().next();
      if (!oldest.done) {
        this.entries.delete(oldest.value);
      }
    }
    this.entries.set(id, torrent);
  }

  has(id: number): boolean {
    return this.entries.has(id);
  }

  clear(): void {
    this.entries.clear();
  }

  get size(): number {
    return this.entries.size;
  }
}
