import { afterEach, describe, expect, it, vi } from "vitest";
import { NdjsonLineDecoder, buildSearchUrl, streamSearch } from "../../src/api/searchStream";
import type { TorrentDto } from "../../src/api/types";

const encoder = new TextEncoder();

function makeTorrentJson(id: number, name = `torrent-${id}`): string {
  const hex = id.toString(16).padStart(40, "0");
  return JSON.stringify({
    id,
    v1_hash: hex,
    v2_hash: null,
    magnet: `magnet:?xt=urn:btih:${hex}`,
    name,
    total_size: 1000 + id,
    file_count: 1,
    source: "dht",
    private: false,
    files_truncated: false,
    files_unknown: false,
    discovered_at: 1_700_000_000 + id,
  });
}

function makeByteStream(chunks: Uint8Array[]): ReadableStream<Uint8Array> {
  return new ReadableStream<Uint8Array>({
    start(controller) {
      for (const chunk of chunks) {
        controller.enqueue(chunk);
      }
      controller.close();
    },
  });
}

describe("NdjsonLineDecoder", () => {
  it("handles mid-line splits, split multi-byte UTF-8 CJK/emoji, CRLF, LF, and trailing line without newline", () => {
    const decoder = new NdjsonLineDecoder();
    const full = encoder.encode('{"name":"测试🚀"}\r\n\n{"name":"second"}');

    // Split right inside the 4-byte rocket emoji and across CRLF.
    const splitPoints = [10, 13, 18, 22];
    const chunks: Uint8Array[] = [];
    let prev = 0;
    for (const pt of splitPoints) {
      chunks.push(full.slice(prev, pt));
      prev = pt;
    }
    chunks.push(full.slice(prev));

    const lines: string[] = [];
    for (const chunk of chunks) {
      lines.push(...decoder.push(chunk));
    }
    lines.push(...decoder.finish());

    expect(lines).toEqual(['{"name":"测试🚀"}', '{"name":"second"}']);
  });

  it("flushes trailing incomplete UTF-8 bytes cleanly with replacement char on finish()", () => {
    const decoder = new NdjsonLineDecoder();
    // Valid ASCII prefix + truncated first 2 bytes of a 4-byte UTF-8 emoji (F0 9F 9A 80)
    const prefix = encoder.encode('{"name":"ok');
    const truncatedEmoji = new Uint8Array([0xf0, 0x9f]);
    const combined = new Uint8Array(prefix.length + truncatedEmoji.length);
    combined.set(prefix, 0);
    combined.set(truncatedEmoji, prefix.length);

    expect(decoder.push(combined)).toEqual([]);
    const finalLines = decoder.finish();
    expect(finalLines).toHaveLength(1);
    expect(finalLines[0]).toContain("\uFFFD");
  });

  it("strips leading UTF-8 BOM (including split across chunks) and makes double finish() and push-after-finish idempotent", () => {
    const decoder = new NdjsonLineDecoder();
    const bomBytes = new Uint8Array([0xef, 0xbb, 0xbf]);
    const rest = encoder.encode('{"id":1}\n{"id":2}');

    // Split BOM 2 bytes + 1 byte across chunks.
    expect(decoder.push(bomBytes.slice(0, 2))).toEqual([]);
    const chunk2 = new Uint8Array(1 + rest.length);
    chunk2.set(bomBytes.slice(2), 0);
    chunk2.set(rest, 1);

    expect(decoder.push(chunk2)).toEqual(['{"id":1}']);
    expect(decoder.finish()).toEqual(['{"id":2}']);
    // Double finish and push after finish must return [].
    expect(decoder.finish()).toEqual([]);
    expect(decoder.push(encoder.encode('{"id":3}\n'))).toEqual([]);
  });
});

describe("buildSearchUrl", () => {
  it("builds URL with encoded query, mode, optional limit, and include_files", () => {
    expect(
      buildSearchUrl({
        q: "  ubuntu 24.04 +iso  ",
        mode: "stream",
        limit: null,
        includeFiles: false,
      }),
    ).toBe("/v1/search?q=ubuntu+24.04+%2Biso&mode=stream");

    expect(
      buildSearchUrl({
        q: "arch",
        mode: "ranked",
        limit: 50,
        includeFiles: true,
      }),
    ).toBe("/v1/search?q=arch&mode=ranked&limit=50&include_files=true");
  });

  it("rejects empty queries and non-positive/non-integer limits", () => {
    expect(() =>
      buildSearchUrl({ q: "   ", mode: "stream", limit: null, includeFiles: false }),
    ).toThrow();
    expect(() =>
      buildSearchUrl({ q: "test", mode: "ranked", limit: 0, includeFiles: false }),
    ).toThrow();
  });
});

describe("streamSearch", () => {
  afterEach(() => {
    vi.useRealTimers();
  });

  it("streams empty NDJSON response cleanly into eof with 0 hits", async () => {
    const batches: TorrentDto[][] = [];
    const controller = new AbortController();
    let tick = 100;

    const result = await streamSearch(
      { q: "nothing", mode: "stream", limit: null, includeFiles: false },
      {
        signal: controller.signal,
        nowMs: () => (tick += 15),
        onBatch: (hits) => batches.push(hits),
        fetchFn: async () =>
          new Response(makeByteStream([]), {
            status: 200,
            headers: { "Content-Type": "application/x-ndjson" },
          }),
      },
    );

    expect(batches).toEqual([]);
    expect(result).toEqual({
      status: "eof",
      elapsedMs: 15,
      totalHits: 0,
      malformedLineCount: 0,
    });
  });

  it("reports malformed lines and continues decoding valid lines", async () => {
    const hits: TorrentDto[] = [];
    const malformed: string[] = [];
    const controller = new AbortController();

    const payload = `${makeTorrentJson(1)}\n{corrupt-json\n${makeTorrentJson(2)}\n`;
    const result = await streamSearch(
      { q: "linux", mode: "stream", limit: null, includeFiles: false },
      {
        signal: controller.signal,
        nowMs: () => 500,
        onBatch: (batch) => hits.push(...batch),
        onMalformedLine: (raw) => malformed.push(raw),
        fetchFn: async () =>
          new Response(makeByteStream([encoder.encode(payload)]), {
            status: 200,
            headers: { "Content-Type": "application/x-ndjson" },
          }),
      },
    );

    expect(result).toEqual({
      status: "eof",
      elapsedMs: 0,
      totalHits: 2,
      malformedLineCount: 1,
    });
    expect(hits.map((h) => h.id)).toEqual([1, 2]);
    expect(malformed).toEqual(["{corrupt-json"]);
  });

  it("handles pre-stream JSON ApiErrorDto (400/503) and non-JSON proxy fallback (502)", async () => {
    const controller = new AbortController();

    const badRequest = await streamSearch(
      { q: "bad", mode: "stream", limit: null, includeFiles: false },
      {
        signal: controller.signal,
        onBatch: () => {},
        fetchFn: async () =>
          new Response(JSON.stringify({ error: "unbalanced quotes", code: "invalid_query" }), {
            status: 400,
            headers: { "Content-Type": "application/json" },
          }),
      },
    );
    expect(badRequest).toEqual({
      status: "http_error",
      httpStatus: 400,
      error: { error: "unbalanced quotes", code: "invalid_query" },
    });

    const badGateway = await streamSearch(
      { q: "ubuntu", mode: "stream", limit: null, includeFiles: false },
      {
        signal: controller.signal,
        onBatch: () => {},
        fetchFn: async () =>
          new Response("<html>502 Bad Gateway</html>", {
            status: 502,
            statusText: "Bad Gateway",
            headers: { "Content-Type": "text/html" },
          }),
      },
    );
    expect(badGateway).toEqual({
      status: "http_error",
      httpStatus: 502,
      error: { error: "<html>502 Bad Gateway</html>", code: "http_502" },
    });
  });

  it("preserves hits emitted before a mid-stream stream_error line", async () => {
    const hits: TorrentDto[] = [];
    const controller = new AbortController();

    const payload =
      `${makeTorrentJson(10)}\n` +
      `${JSON.stringify({ error: "search stream failed", code: "stream_error" })}\n` +
      `${makeTorrentJson(11)}\n`;

    const result = await streamSearch(
      { q: "debian", mode: "linear", limit: null, includeFiles: false },
      {
        signal: controller.signal,
        nowMs: () => 1000,
        onBatch: (batch) => hits.push(...batch),
        fetchFn: async () =>
          new Response(makeByteStream([encoder.encode(payload)]), {
            status: 200,
            headers: { "Content-Type": "application/x-ndjson" },
          }),
      },
    );

    expect(hits.map((h) => h.id)).toEqual([10]);
    expect(result).toEqual({
      status: "stream_error",
      elapsedMs: 0,
      totalHits: 1,
      malformedLineCount: 0,
      error: { error: "search stream failed", code: "stream_error" },
    });
  });

  it("flushes buffered hits and clears throttle timer when aborted mid-stream", async () => {
    vi.useFakeTimers();

    const batches: TorrentDto[][] = [];
    const abortController = new AbortController();
    let streamController: ReadableStreamDefaultController<Uint8Array> | null = null;

    const stream = new ReadableStream<Uint8Array>({
      start(ctrl) {
        streamController = ctrl;
      },
    });

    const searchPromise = streamSearch(
      { q: "fedora", mode: "stream", limit: null, includeFiles: false },
      {
        signal: abortController.signal,
        batchIntervalMs: 60,
        batchMaxSize: 250,
        nowMs: () => Date.now(),
        onBatch: (hits) => batches.push(hits),
        fetchFn: async () =>
          new Response(stream, {
            status: 200,
            headers: { "Content-Type": "application/x-ndjson" },
          }),
      },
    );

    // Let fetch resolve and reader.read() begin awaiting the first chunk.
    await vi.advanceTimersByTimeAsync(0);

    streamController!.enqueue(encoder.encode(`${makeTorrentJson(1)}\n${makeTorrentJson(2)}\n`));
    // Advance less than batchIntervalMs (60ms): hits must still be buffered.
    await vi.advanceTimersByTimeAsync(20);
    expect(batches).toEqual([]);
    expect(vi.getTimerCount()).toBe(1);

    // Abort while buffered hits are awaiting the throttle timer.
    abortController.abort();
    const result = await searchPromise;

    expect(result).toMatchObject({
      status: "stopped",
      totalHits: 2,
      malformedLineCount: 0,
    });
    expect(batches).toHaveLength(1);
    expect(batches[0]?.map((t) => t.id)).toEqual([1, 2]);
    // Ensure throttle timer was cleared on exit.
    expect(vi.getTimerCount()).toBe(0);
  });

  it("flushes immediately on batchMaxSize and on 60ms interval under fake timers", async () => {
    vi.useFakeTimers();

    const batches: number[][] = [];
    const abortController = new AbortController();
    let streamController: ReadableStreamDefaultController<Uint8Array> | null = null;

    const stream = new ReadableStream<Uint8Array>({
      start(ctrl) {
        streamController = ctrl;
      },
    });

    const searchPromise = streamSearch(
      { q: "arch", mode: "stream", limit: null, includeFiles: false },
      {
        signal: abortController.signal,
        batchIntervalMs: 60,
        batchMaxSize: 3,
        nowMs: () => Date.now(),
        onBatch: (hits) => batches.push(hits.map((h) => h.id)),
        fetchFn: async () =>
          new Response(stream, {
            status: 200,
            headers: { "Content-Type": "application/x-ndjson" },
          }),
      },
    );

    await vi.advanceTimersByTimeAsync(0);

    // 4 hits: first 3 trigger immediate batchMaxSize flush; 4th waits for 60ms timer.
    streamController!.enqueue(
      encoder.encode(
        `${makeTorrentJson(1)}\n${makeTorrentJson(2)}\n${makeTorrentJson(3)}\n${makeTorrentJson(4)}\n`,
      ),
    );
    await vi.advanceTimersByTimeAsync(0);
    expect(batches).toEqual([[1, 2, 3]]);

    await vi.advanceTimersByTimeAsync(60);
    expect(batches).toEqual([[1, 2, 3], [4]]);

    streamController!.close();
    const result = await searchPromise;
    expect(result.status).toBe("eof");
    expect(result).toMatchObject({
      status: "eof",
      totalHits: 4,
      malformedLineCount: 0,
    });
    expect(vi.getTimerCount()).toBe(0);
  });

  it("returns stopped immediately on pre-aborted signal without calling fetchFn", async () => {
    const controller = new AbortController();
    controller.abort();
    const fetchSpy = vi.fn();
    let clock = 100;

    const result = await streamSearch(
      { q: "ubuntu", mode: "stream", limit: null, includeFiles: false },
      {
        signal: controller.signal,
        fetchFn: fetchSpy,
        nowMs: () => (clock += 5),
        onBatch: () => {},
      },
    );

    expect(fetchSpy).not.toHaveBeenCalled();
    expect(result).toEqual({
      status: "stopped",
      elapsedMs: 5,
      totalHits: 0,
      malformedLineCount: 0,
    });
  });

  it("handles abort while fetchFn resolves without hanging on reader.read()", async () => {
    const controller = new AbortController();
    const neverEndingStream = new ReadableStream<Uint8Array>({
      start() {
        // Intentionally never enqueue or close.
      },
    });

    const result = await streamSearch(
      { q: "ubuntu", mode: "stream", limit: null, includeFiles: false },
      {
        signal: controller.signal,
        nowMs: () => 100,
        onBatch: () => {},
        fetchFn: async () => {
          controller.abort();
          return new Response(neverEndingStream, {
            status: 200,
            headers: { "Content-Type": "application/x-ndjson" },
          });
        },
      },
    );

    expect(result).toEqual({
      status: "stopped",
      elapsedMs: 0,
      totalHits: 0,
      malformedLineCount: 0,
    });
  });

  it("returns http_error with httpStatus 0 on fetch network failure and stopped if aborted during !response.ok body read", async () => {
    const controller1 = new AbortController();
    const netErr = await streamSearch(
      { q: "ubuntu", mode: "stream", limit: null, includeFiles: false },
      {
        signal: controller1.signal,
        onBatch: () => {},
        fetchFn: async () => {
          throw new TypeError("Failed to fetch");
        },
      },
    );
    expect(netErr).toEqual({
      status: "http_error",
      httpStatus: 0,
      error: { error: "Failed to fetch", code: "network_error" },
    });

    const controller2 = new AbortController();
    const fakeNonOkResponse = {
      ok: false,
      status: 503,
      statusText: "Service Unavailable",
      text: async () => {
        controller2.abort();
        return "aborted mid-body";
      },
    } as unknown as Response;

    const abortedNonOk = await streamSearch(
      { q: "ubuntu", mode: "stream", limit: null, includeFiles: false },
      {
        signal: controller2.signal,
        nowMs: () => 50,
        onBatch: () => {},
        fetchFn: async () => fakeNonOkResponse,
      },
    );
    expect(abortedNonOk).toEqual({
      status: "stopped",
      elapsedMs: 0,
      totalHits: 0,
      malformedLineCount: 0,
    });
  });

  it("handles mid-stream reader.read() rejection while flushing prior hits and clearing timers", async () => {
    vi.useFakeTimers();

    const batches: number[][] = [];
    const controller = new AbortController();
    let readCount = 0;

    const failingStream = new ReadableStream<Uint8Array>({
      pull(ctrl) {
        readCount += 1;
        if (readCount === 1) {
          ctrl.enqueue(encoder.encode(`${makeTorrentJson(7)}\n`));
        } else {
          ctrl.error(new Error("socket reset"));
        }
      },
    });

    const result = await streamSearch(
      { q: "debian", mode: "stream", limit: null, includeFiles: false },
      {
        signal: controller.signal,
        batchIntervalMs: 60,
        nowMs: () => Date.now(),
        onBatch: (hits) => batches.push(hits.map((h) => h.id)),
        fetchFn: async () =>
          new Response(failingStream, {
            status: 200,
            headers: { "Content-Type": "application/x-ndjson" },
          }),
      },
    );

    expect(batches).toEqual([[7]]);
    expect(vi.getTimerCount()).toBe(0);
    expect(result).toMatchObject({
      status: "stream_error",
      totalHits: 1,
      malformedLineCount: 0,
      error: { error: "socket reset", code: "stream_read_error" },
    });
  });

  it("decodes trailing unterminated NDJSON line at EOF and clamps backward nowMs clock skew to 0", async () => {
    const hits: number[] = [];
    const controller = new AbortController();
    const calls = [1000, 900];
    let idx = 0;

    const result = await streamSearch(
      { q: "alpine", mode: "stream", limit: null, includeFiles: false },
      {
        signal: controller.signal,
        nowMs: () => calls[idx++] ?? 900,
        onBatch: (batch) => hits.push(...batch.map((h) => h.id)),
        // No trailing newline!
        fetchFn: async () =>
          new Response(makeByteStream([encoder.encode(makeTorrentJson(99))]), {
            status: 200,
            headers: { "Content-Type": "application/x-ndjson" },
          }),
      },
    );

    expect(hits).toEqual([99]);
    expect(result).toEqual({
      status: "eof",
      elapsedMs: 0,
      totalHits: 1,
      malformedLineCount: 0,
    });
  });

  it("accepts application/x-ndjson Content-Type case-insensitively with optional parameters", async () => {
    for (const contentType of [
      "application/x-ndjson",
      "Application/X-NDJSON; charset=utf-8",
      " application/x-ndjson ; charset=utf-8 ",
    ]) {
      const hits: number[] = [];
      const controller = new AbortController();

      const result = await streamSearch(
        { q: "ubuntu", mode: "stream", limit: null, includeFiles: false },
        {
          signal: controller.signal,
          nowMs: () => 100,
          onBatch: (batch) => hits.push(...batch.map((h) => h.id)),
          fetchFn: async () =>
            new Response(makeByteStream([encoder.encode(`${makeTorrentJson(42)}\n`)]), {
              status: 200,
              headers: { "Content-Type": contentType },
            }),
        },
      );

      expect(hits).toEqual([42]);
      expect(result).toEqual({
        status: "eof",
        elapsedMs: 0,
        totalHits: 1,
        malformedLineCount: 0,
      });
    }
  });

  it("rejects missing or non-ndjson Content-Type on 200 OK, cancels body, and fires zero callbacks", async () => {
    for (const contentType of [
      null,
      "text/html",
      "text/html; charset=utf-8",
      "application/json",
      "text/plain",
    ]) {
      const controller = new AbortController();
      const onBatch = vi.fn();
      const onMalformedLine = vi.fn();
      const stream = makeByteStream([encoder.encode(`${makeTorrentJson(1)}\n{corrupt\n`)]);
      const cancelSpy = vi.spyOn(stream, "cancel");

      const response =
        contentType === null
          ? new Response(stream, { status: 200 })
          : new Response(stream, { status: 200, headers: { "Content-Type": contentType } });

      const result = await streamSearch(
        { q: "ubuntu", mode: "stream", limit: null, includeFiles: false },
        {
          signal: controller.signal,
          onBatch,
          onMalformedLine,
          fetchFn: async () => response,
        },
      );

      expect(result).toEqual({
        status: "http_error",
        httpStatus: 200,
        error: {
          error: "Unexpected response Content-Type (expected application/x-ndjson)",
          code: "invalid_content_type",
        },
      });
      expect(cancelSpy).toHaveBeenCalledTimes(1);
      expect(onBatch).not.toHaveBeenCalled();
      expect(onMalformedLine).not.toHaveBeenCalled();
    }
  });
});
