import { describe, expect, it } from "vitest";
import {
  isAbortError,
  isSafeMagnetUri,
  isValidInfoHash,
  isValidTorrentId,
  parseApiErrorDto,
  parseHttpErrorResponse,
  parseLimitInput,
  parseNdjsonLine,
  parseTorrentDto,
} from "../../src/api/types";

const VALID_V1 = "0123456789abcdef0123456789abcdef01234567";
const VALID_V2 = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";

function makeValidPayload(overrides: Record<string, unknown> = {}): Record<string, unknown> {
  return {
    id: 42,
    v1_hash: VALID_V1,
    v2_hash: null,
    magnet: `magnet:?xt=urn:btih:${VALID_V1}&dn=Ubuntu`,
    name: "ubuntu-24.04.iso",
    total_size: 4_800_000_000,
    file_count: 1,
    source: "dht",
    private: false,
    files_truncated: false,
    files_unknown: false,
    discovered_at: 1_700_000_000,
    ...overrides,
  };
}

describe("parseLimitInput", () => {
  it("accepts positive safe integers including whitespace trimming", () => {
    expect(parseLimitInput("1")).toBe(1);
    expect(parseLimitInput("200")).toBe(200);
    expect(parseLimitInput("  450  ")).toBe(450);
    expect(parseLimitInput(String(Number.MAX_SAFE_INTEGER))).toBe(Number.MAX_SAFE_INTEGER);
  });

  it("rejects zero, negative, non-numeric, scientific notation, signs, and unsafe integers", () => {
    expect(parseLimitInput("")).toBeNull();
    expect(parseLimitInput("   ")).toBeNull();
    expect(parseLimitInput("0")).toBeNull();
    expect(parseLimitInput("00")).toBeNull();
    expect(parseLimitInput("012")).toBeNull();
    expect(parseLimitInput("-5")).toBeNull();
    expect(parseLimitInput("+5")).toBeNull();
    expect(parseLimitInput("200abc")).toBeNull();
    expect(parseLimitInput("1e5")).toBeNull();
    expect(parseLimitInput("12.5")).toBeNull();
    expect(parseLimitInput("9007199254740992")).toBeNull(); // MAX_SAFE_INTEGER + 1
  });
});

describe("isValidTorrentId", () => {
  it("accepts positive safe integers from 1 through Number.MAX_SAFE_INTEGER", () => {
    expect(isValidTorrentId(1)).toBe(true);
    expect(isValidTorrentId(42)).toBe(true);
    expect(isValidTorrentId(Number.MAX_SAFE_INTEGER)).toBe(true);
  });

  it("rejects zero, negative, fractional, non-finite, unsafe integers, and non-numbers", () => {
    expect(isValidTorrentId(0)).toBe(false);
    expect(isValidTorrentId(-1)).toBe(false);
    expect(isValidTorrentId(1.5)).toBe(false);
    expect(isValidTorrentId(Number.NaN)).toBe(false);
    expect(isValidTorrentId(Number.POSITIVE_INFINITY)).toBe(false);
    expect(isValidTorrentId(Number.NEGATIVE_INFINITY)).toBe(false);
    expect(isValidTorrentId(Number.MAX_SAFE_INTEGER + 1)).toBe(false);
    expect(isValidTorrentId("1")).toBe(false);
    expect(isValidTorrentId(null)).toBe(false);
    expect(isValidTorrentId(undefined)).toBe(false);
    expect(isValidTorrentId(true)).toBe(false);
    expect(isValidTorrentId(1n)).toBe(false);
    expect(isValidTorrentId({})).toBe(false);
  });
});

describe("isValidInfoHash", () => {
  it("accepts 40-hex v1 and 64-hex v2 hashes in lower or upper case", () => {
    expect(isValidInfoHash(VALID_V1)).toBe(true);
    expect(isValidInfoHash(VALID_V1.toUpperCase())).toBe(true);
    expect(isValidInfoHash(VALID_V2)).toBe(true);
    expect(isValidInfoHash(VALID_V2.toUpperCase())).toBe(true);
  });

  it("rejects invalid lengths and non-hex characters", () => {
    expect(isValidInfoHash("")).toBe(false);
    expect(isValidInfoHash(VALID_V1.slice(0, 39))).toBe(false);
    expect(isValidInfoHash(VALID_V1 + "a")).toBe(false);
    expect(isValidInfoHash(VALID_V2.slice(0, 63))).toBe(false);
    expect(isValidInfoHash("g".repeat(40))).toBe(false);
    expect(isValidInfoHash("0123456789abcdef0123456789abcdef0123456 ")).toBe(false);
  });
});

describe("isSafeMagnetUri", () => {
  it("accepts valid magnet URIs", () => {
    expect(isSafeMagnetUri(`magnet:?xt=urn:btih:${VALID_V1}`)).toBe(true);
    expect(isSafeMagnetUri(`magnet:?xt=urn:btmh:1220${VALID_V2}&dn=Test%20File`)).toBe(true);
  });

  it("rejects adversarial schemes, bare prefix, whitespace, and control characters", () => {
    expect(isSafeMagnetUri("javascript:alert(1)")).toBe(false);
    expect(isSafeMagnetUri("data:text/html,<script>alert(1)</script>")).toBe(false);
    expect(isSafeMagnetUri("http://example.com/file.torrent")).toBe(false);
    expect(isSafeMagnetUri("https://example.com")).toBe(false);
    expect(isSafeMagnetUri("magnet:?")).toBe(false);
    expect(isSafeMagnetUri("magnet:?xt=urn:btih:abc def")).toBe(false);
    expect(isSafeMagnetUri("magnet:?xt=urn:btih:abc\ndef")).toBe(false);
    expect(isSafeMagnetUri("magnet:?xt=urn:btih:abc\rdef")).toBe(false);
    expect(isSafeMagnetUri("magnet:?xt=urn:btih:abc\tdef")).toBe(false);
    expect(isSafeMagnetUri("magnet:?xt=urn:btih:abc\x00def")).toBe(false);
    expect(isSafeMagnetUri("magnet:?xt=urn:btih:abc\x7fdef")).toBe(false);
  });
});

describe("parseTorrentDto & parseNdjsonLine", () => {
  it("parses valid v1-only, v2-only, and hybrid payloads including files, stats, and unknown fields", () => {
    const v1Only = parseTorrentDto(makeValidPayload());
    expect(v1Only).not.toBeNull();
    expect(v1Only?.v1_hash).toBe(VALID_V1);
    expect(v1Only?.v2_hash).toBeNull();

    const v2Only = parseTorrentDto(
      makeValidPayload({
        v1_hash: null,
        v2_hash: VALID_V2,
        source: null,
        files: [{ path: "dir/file.bin", size: 1024 }],
        stats: {
          last_seen_at: 1_700_000_500,
          discovery_peers: 12,
          passive_hits_total: 40,
          recent_activity_milli: 3500,
        },
        future_field: "ignored-for-forward-compatibility",
      }),
    );
    expect(v2Only).not.toBeNull();
    expect(v2Only?.v2_hash).toBe(VALID_V2);
    expect(v2Only?.files).toEqual([{ path: "dir/file.bin", size: 1024 }]);
    expect(v2Only?.stats?.recent_activity_milli).toBe(3500);

    const hybrid = parseTorrentDto(makeValidPayload({ v1_hash: VALID_V1, v2_hash: VALID_V2 }));
    expect(hybrid?.v1_hash).toBe(VALID_V1);
    expect(hybrid?.v2_hash).toBe(VALID_V2);

    // Explicitly null optional fields and empty files array are accepted cleanly.
    const nullOptionals = parseTorrentDto(
      makeValidPayload({ files: null, stats: null }),
    );
    expect(nullOptionals).not.toBeNull();
    expect("files" in nullOptionals!).toBe(false);
    expect("stats" in nullOptionals!).toBe(false);

    const emptyFiles = parseTorrentDto(makeValidPayload({ files: [] }));
    expect(emptyFiles?.files).toEqual([]);
  });

  it("accepts Rust u64 integers larger than MAX_SAFE_INTEGER while rejecting negatives, floats, and non-finite numbers", () => {
    const jsonWithHugeU64 = JSON.stringify(makeValidPayload()).replace(
      '"total_size":4800000000',
      '"total_size":18446744073709551615',
    );
    const parsed = parseTorrentDto(JSON.parse(jsonWithHugeU64));
    expect(parsed).not.toBeNull();
    expect(parsed?.total_size).toBe(18446744073709551616);

    // Unlike total_size, id must be a positive safe integer (>= 1, <= MAX_SAFE_INTEGER).
    expect(parseTorrentDto(makeValidPayload({ id: 0 }))).toBeNull();
    const jsonWithUnsafeId = JSON.stringify(makeValidPayload()).replace(
      '"id":42',
      '"id":9007199254740992',
    );
    expect(parseTorrentDto(JSON.parse(jsonWithUnsafeId))).toBeNull();

    expect(parseTorrentDto(makeValidPayload({ total_size: -1 }))).toBeNull();
    expect(parseTorrentDto(makeValidPayload({ total_size: 1.5 }))).toBeNull();
    expect(parseTorrentDto(makeValidPayload({ total_size: Number.NaN }))).toBeNull();
    expect(parseTorrentDto(makeValidPayload({ total_size: Number.POSITIVE_INFINITY }))).toBeNull();
    expect(parseTorrentDto(makeValidPayload({ files: [{ path: "a", size: 1.25 }] }))).toBeNull();
    expect(
      parseTorrentDto(
        makeValidPayload({
          stats: {
            last_seen_at: 1,
            discovery_peers: 1.5,
            passive_hits_total: 1,
            recent_activity_milli: 1,
          },
        }),
      ),
    ).toBeNull();
  });

  it("rejects payloads where neither v1_hash nor v2_hash is valid or wrong-length hashes appear", () => {
    expect(parseTorrentDto(makeValidPayload({ v1_hash: null, v2_hash: null }))).toBeNull();
    expect(parseTorrentDto(makeValidPayload({ v1_hash: "bad", v2_hash: null }))).toBeNull();
    expect(parseTorrentDto(makeValidPayload({ v1_hash: VALID_V2, v2_hash: null }))).toBeNull();
    expect(parseTorrentDto(makeValidPayload({ v1_hash: null, v2_hash: VALID_V1 }))).toBeNull();
    expect(parseTorrentDto(makeValidPayload({ v1_hash: VALID_V1, v2_hash: "bad" }))).toBeNull();
  });

  it("rejects missing or wrong-typed required and optional fields", () => {
    expect(parseTorrentDto(null)).toBeNull();
    expect(parseTorrentDto([])).toBeNull();
    expect(parseTorrentDto(makeValidPayload({ id: "42" }))).toBeNull();
    expect(parseTorrentDto(makeValidPayload({ id: -1 }))).toBeNull();
    expect(parseTorrentDto(makeValidPayload({ name: 123 }))).toBeNull();
    expect(parseTorrentDto(makeValidPayload({ private: "false" }))).toBeNull();
    expect(parseTorrentDto(makeValidPayload({ files: "not-an-array" }))).toBeNull();
    expect(parseTorrentDto(makeValidPayload({ files: [{ path: 12, size: 1 }] }))).toBeNull();
    expect(parseTorrentDto(makeValidPayload({ stats: { last_seen_at: 1 } }))).toBeNull();
  });

  it("parses ApiErrorDto and distinguishes hit, stream_error, and malformed NDJSON lines", () => {
    expect(parseApiErrorDto({ error: "bad query", code: "invalid_query" })).toEqual({
      error: "bad query",
      code: "invalid_query",
    });
    expect(parseApiErrorDto({ error: "bad", code: "" })).toBeNull();

    const hitLine = JSON.stringify(makeValidPayload());
    expect(parseNdjsonLine(hitLine)).toMatchObject({ kind: "hit", torrent: { id: 42 } });

    const errorLine = JSON.stringify({ error: "search stream failed", code: "stream_error" });
    expect(parseNdjsonLine(errorLine)).toEqual({
      kind: "stream_error",
      error: { error: "search stream failed", code: "stream_error" },
    });

    expect(parseNdjsonLine("{not json")).toEqual({ kind: "malformed", raw: "{not json" });
    expect(parseNdjsonLine('{"id":1}')).toEqual({ kind: "malformed", raw: '{"id":1}' });
  });
});

describe("isAbortError", () => {
  it("recognizes cross-realm plain-object AbortError and DOMException", () => {
    expect(isAbortError({ name: "AbortError" })).toBe(true);
    expect(isAbortError(new DOMException("Aborted", "AbortError"))).toBe(true);
    expect(isAbortError(null)).toBe(false);
    expect(isAbortError({})).toBe(false);
    expect(isAbortError({ name: "TypeError" })).toBe(false);
  });
});

describe("parseHttpErrorResponse", () => {
  it("parses ApiErrorDto JSON, truncates >512-char fallback bodies, and handles empty/rejecting bodies", async () => {
    expect(
      await parseHttpErrorResponse(
        new Response(JSON.stringify({ error: "bad", code: "bad_code" }), { status: 400 }),
      ),
    ).toEqual({ error: "bad", code: "bad_code" });

    expect(
      await parseHttpErrorResponse(new Response("", { status: 503, statusText: "Service Unavailable" })),
    ).toEqual({ error: "HTTP 503 Service Unavailable", code: "http_503" });

    expect(
      await parseHttpErrorResponse(new Response("   ", { status: 500, statusText: "" })),
    ).toEqual({ error: "HTTP 500", code: "http_500" });

    // Valid JSON that is not an ApiErrorDto falls back to raw text.
    expect(
      await parseHttpErrorResponse(new Response(JSON.stringify({ foo: "bar" }), { status: 502 })),
    ).toEqual({ error: '{"foo":"bar"}', code: "http_502" });

    const longHtml = "x".repeat(600);
    const truncated = await parseHttpErrorResponse(new Response(longHtml, { status: 502 }));
    expect(truncated).toEqual({ error: `${"x".repeat(512)}…`, code: "http_502" });

    const rejectingResponse = {
      status: 504,
      statusText: "Gateway Timeout",
      text: async () => {
        throw new Error("stream broken");
      },
    } as unknown as Response;
    expect(await parseHttpErrorResponse(rejectingResponse)).toEqual({
      error: "HTTP 504 Gateway Timeout",
      code: "http_504",
    });
  });
});
