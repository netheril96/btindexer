import {
  type ApiErrorDto,
  type FetchLike,
  type SearchRequestParams,
  type TorrentDto,
  isAbortError,
  parseHttpErrorResponse,
  parseNdjsonLine,
} from "./types";

const DEFAULT_BATCH_INTERVAL_MS = 60;
const DEFAULT_BATCH_MAX_SIZE = 250;

/**
 * Stateful UTF-8 chunk-to-line NDJSON decoder.
 * Handles arbitrary chunk boundaries, multi-byte UTF-8 sequences split across chunks,
 * CRLF/LF endings, and trailing unterminated lines on `finish()`.
 */
export class NdjsonLineDecoder {
  private readonly decoder = new TextDecoder("utf-8", { fatal: false });
  private buffer = "";
  private bomChecked = false;
  private finished = false;

  /** Feeds a binary chunk and returns all complete non-empty lines decoded so far. */
  push(chunk: Uint8Array): string[] {
    if (this.finished) {
      return [];
    }
    this.buffer += this.decoder.decode(chunk, { stream: true });
    this.stripInitialBom();
    return this.drainCompleteLines();
  }

  /** Flushes any trailing decoder state and returns the final unterminated non-empty line if present. */
  finish(): string[] {
    if (this.finished) {
      return [];
    }
    this.finished = true;
    this.buffer += this.decoder.decode();
    this.stripInitialBom();
    const lines = this.drainCompleteLines();
    const trailing = stripTrailingCr(this.buffer);
    this.buffer = "";
    if (trailing.trim().length > 0) {
      lines.push(trailing);
    }
    return lines;
  }

  private stripInitialBom(): void {
    if (!this.bomChecked && this.buffer.length > 0) {
      this.bomChecked = true;
      if (this.buffer.startsWith("\uFEFF")) {
        this.buffer = this.buffer.slice(1);
      }
    }
  }

  private drainCompleteLines(): string[] {
    const lines: string[] = [];
    let start = 0;
    while (true) {
      const nlIdx = this.buffer.indexOf("\n", start);
      if (nlIdx === -1) {
        break;
      }
      const line = stripTrailingCr(this.buffer.slice(start, nlIdx));
      if (line.trim().length > 0) {
        lines.push(line);
      }
      start = nlIdx + 1;
    }
    if (start > 0) {
      this.buffer = this.buffer.slice(start);
    }
    return lines;
  }
}

function stripTrailingCr(line: string): string {
  return line.endsWith("\r") ? line.slice(0, -1) : line;
}

function isNdjsonContentType(headers: Headers): boolean {
  const raw = headers.get("content-type");
  if (raw === null) {
    return false;
  }
  const semiIdx = raw.indexOf(";");
  const mediaType = (semiIdx === -1 ? raw : raw.slice(0, semiIdx)).trim().toLowerCase();
  return mediaType === "application/x-ndjson";
}

/** Validates `params` and constructs the `/v1/search` URL with encoded query parameters. */
export function buildSearchUrl(params: SearchRequestParams): string {
  const q = params.q.trim();
  if (q.length === 0) {
    throw new Error("Search query must not be empty");
  }
  if (params.limit !== null && (!Number.isSafeInteger(params.limit) || params.limit <= 0)) {
    throw new Error("Search limit must be a positive safe integer");
  }

  const sp = new URLSearchParams();
  sp.set("q", q);
  sp.set("mode", params.mode);
  if (params.limit !== null) {
    sp.set("limit", String(params.limit));
  }
  if (params.includeFiles) {
    sp.set("include_files", "true");
  }
  return `/v1/search?${sp.toString()}`;
}

export interface StreamSearchDeps {
  fetchFn?: FetchLike;
  signal: AbortSignal;
  nowMs?: () => number;
  onBatch: (hits: TorrentDto[]) => void;
  onMalformedLine?: (raw: string) => void;
  batchIntervalMs?: number;
  batchMaxSize?: number;
}

export type StreamSearchResult =
  | {
      status: "eof" | "stopped";
      elapsedMs: number;
      totalHits: number;
      malformedLineCount: number;
    }
  | {
      status: "stream_error";
      elapsedMs: number;
      totalHits: number;
      malformedLineCount: number;
      error: ApiErrorDto;
    }
  | {
      status: "http_error";
      httpStatus: number;
      error: ApiErrorDto;
    };

/**
 * Streams NDJSON search results from `/v1/search`, batching hits to `onBatch` on
 * interval or size thresholds and guaranteeing timer cleanup and final flush on exit.
 */
export async function streamSearch(
  params: SearchRequestParams,
  deps: StreamSearchDeps,
): Promise<StreamSearchResult> {
  const fetchFn: FetchLike = deps.fetchFn ?? ((input, init) => fetch(input, init));
  const nowMs = deps.nowMs ?? (() => performance.now());
  const batchIntervalMs = Math.max(0, deps.batchIntervalMs ?? DEFAULT_BATCH_INTERVAL_MS);
  const batchMaxSize = Math.max(1, deps.batchMaxSize ?? DEFAULT_BATCH_MAX_SIZE);
  const { signal, onBatch, onMalformedLine } = deps;

  const startedAtMs = nowMs();
  const url = buildSearchUrl(params);

  if (signal.aborted) {
    return {
      status: "stopped",
      elapsedMs: Math.max(0, nowMs() - startedAtMs),
      totalHits: 0,
      malformedLineCount: 0,
    };
  }

  let response: Response;
  try {
    response = await fetchFn(url, {
      method: "GET",
      headers: { Accept: "application/x-ndjson, application/json" },
      signal,
    });
  } catch (err) {
    if (signal.aborted || isAbortError(err)) {
      return {
        status: "stopped",
        elapsedMs: Math.max(0, nowMs() - startedAtMs),
        totalHits: 0,
        malformedLineCount: 0,
      };
    }
    return {
      status: "http_error",
      httpStatus: 0,
      error: {
        error: err instanceof Error ? err.message : "Network request failed",
        code: "network_error",
      },
    };
  }

  if (!response.ok) {
    const error = await parseHttpErrorResponse(response);
    if (signal.aborted) {
      return {
        status: "stopped",
        elapsedMs: Math.max(0, nowMs() - startedAtMs),
        totalHits: 0,
        malformedLineCount: 0,
      };
    }
    return {
      status: "http_error",
      httpStatus: response.status,
      error,
    };
  }

  if (signal.aborted) {
    void response.body?.cancel().catch(() => {});
    return {
      status: "stopped",
      elapsedMs: Math.max(0, nowMs() - startedAtMs),
      totalHits: 0,
      malformedLineCount: 0,
    };
  }

  if (!isNdjsonContentType(response.headers)) {
    void response.body?.cancel().catch(() => {});
    return {
      status: "http_error",
      httpStatus: response.status,
      error: {
        error: "Unexpected response Content-Type (expected application/x-ndjson)",
        code: "invalid_content_type",
      },
    };
  }

  if (response.body === null) {
    return {
      status: signal.aborted ? "stopped" : "eof",
      elapsedMs: Math.max(0, nowMs() - startedAtMs),
      totalHits: 0,
      malformedLineCount: 0,
    };
  }

  const reader = response.body.getReader();
  const decoder = new NdjsonLineDecoder();
  let pendingBatch: TorrentDto[] = [];
  let flushTimer: ReturnType<typeof setTimeout> | null = null;
  let totalHits = 0;
  let malformedLineCount = 0;
  let streamError: ApiErrorDto | null = null;
  let stopped: boolean = signal.aborted;

  const clearTimer = (): void => {
    if (flushTimer !== null) {
      clearTimeout(flushTimer);
      flushTimer = null;
    }
  };

  const flushPending = (): void => {
    clearTimer();
    if (pendingBatch.length > 0) {
      const batch = pendingBatch;
      pendingBatch = [];
      onBatch(batch);
    }
  };

  const scheduleFlush = (): void => {
    if (pendingBatch.length >= batchMaxSize) {
      flushPending();
    } else if (flushTimer === null) {
      flushTimer = setTimeout(() => {
        flushTimer = null;
        flushPending();
      }, batchIntervalMs);
    }
  };

  const processLine = (rawLine: string): boolean => {
    const parsed = parseNdjsonLine(rawLine);
    switch (parsed.kind) {
      case "hit":
        totalHits += 1;
        pendingBatch.push(parsed.torrent);
        scheduleFlush();
        return true;
      case "stream_error":
        streamError = parsed.error;
        return false;
      case "malformed":
        malformedLineCount += 1;
        onMalformedLine?.(parsed.raw);
        return true;
    }
  };

  const onAbort = (): void => {
    stopped = true;
    void reader.cancel().catch(() => {});
  };
  if (!stopped) {
    signal.addEventListener("abort", onAbort, { once: true });
  }

  try {
    if (!stopped) {
      readLoop: while (true) {
        const chunk = await reader.read();
        if (chunk.done) {
          break;
        }
        if (stopped || signal.aborted) {
          stopped = true;
          break;
        }
        const lines = decoder.push(chunk.value);
        for (const line of lines) {
          if (stopped || signal.aborted) {
            stopped = true;
            break readLoop;
          }
          if (!processLine(line)) {
            break readLoop;
          }
        }
      }

      if (!stopped && !signal.aborted && streamError === null) {
        for (const line of decoder.finish()) {
          if (stopped || signal.aborted) {
            stopped = true;
            break;
          }
          if (!processLine(line)) {
            break;
          }
        }
      }
    }
  } catch (err) {
    if (signal.aborted || stopped || isAbortError(err)) {
      stopped = true;
    } else if (streamError === null) {
      streamError = {
        error: err instanceof Error ? err.message : "Search stream read failed",
        code: "stream_read_error",
      };
    }
  } finally {
    signal.removeEventListener("abort", onAbort);
    try {
      flushPending();
    } finally {
      try {
        await reader.cancel().catch(() => {});
      } finally {
        reader.releaseLock();
      }
    }
  }

  const elapsedMs = Math.max(0, nowMs() - startedAtMs);
  if (streamError !== null) {
    return {
      status: "stream_error",
      elapsedMs,
      totalHits,
      malformedLineCount,
      error: streamError,
    };
  }
  return {
    status: stopped || signal.aborted ? "stopped" : "eof",
    elapsedMs,
    totalHits,
    malformedLineCount,
  };
}
