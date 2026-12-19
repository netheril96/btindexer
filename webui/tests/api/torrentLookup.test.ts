import { describe, expect, it, vi } from "vitest";
import {
  DetailCache,
  MAX_DETAIL_CACHE_ENTRIES,
  fetchTorrentDetail,
  primaryLookupHash,
} from "../../src/api/torrentLookup";
import type { TorrentDto } from "../../src/api/types";

const V1 = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
const V2 = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";

function makeTorrent(overrides: Partial<TorrentDto> = {}): TorrentDto {
  return {
    id: 1,
    v1_hash: V1,
    v2_hash: null,
    magnet: `magnet:?xt=urn:btih:${V1}`,
    name: "sample.tar.zst",
    total_size: 2048,
    file_count: 1,
    source: "dht",
    private: false,
    files_truncated: false,
    files_unknown: false,
    discovered_at: 1_700_000_000,
    ...overrides,
  };
}

describe("primaryLookupHash", () => {
  it("prefers valid v1_hash, falls back to v2_hash, and returns null when neither is valid", () => {
    expect(primaryLookupHash(makeTorrent({ v1_hash: V1, v2_hash: V2 }))).toBe(V1);
    expect(primaryLookupHash(makeTorrent({ v1_hash: null, v2_hash: V2 }))).toBe(V2);
    expect(primaryLookupHash(makeTorrent({ v1_hash: "short", v2_hash: V2 }))).toBe(V2);
    expect(primaryLookupHash(makeTorrent({ v1_hash: null, v2_hash: null }))).toBeNull();
  });
});

describe("fetchTorrentDetail", () => {
  it("rejects invalid info-hash locally without calling fetch", async () => {
    const fetchSpy = vi.fn();
    const res = await fetchTorrentDetail("not-a-hash", { fetchFn: fetchSpy });
    expect(fetchSpy).not.toHaveBeenCalled();
    expect(res).toEqual({
      kind: "error",
      error: { error: "Invalid info-hash format", code: "invalid_infohash" },
    });
  });

  it("handles 200 OK, 404, 501, 503, invalid payload, and abort", async () => {
    const fullTorrent = makeTorrent({
      v1_hash: null,
      v2_hash: V2,
      files: [{ path: "README.md", size: 512 }],
    });

    const okRes = await fetchTorrentDetail(V2, {
      fetchFn: async (url) => {
        expect(url).toBe(`/v1/torrents/${V2}`);
        return new Response(JSON.stringify(fullTorrent), { status: 200 });
      },
    });
    expect(okRes).toEqual({ kind: "ok", torrent: fullTorrent });

    for (const [status, code] of [
      [404, "not_found"],
      [501, "lookup_unavailable"],
      [503, "service_unavailable"],
    ] as const) {
      const errRes = await fetchTorrentDetail(V1, {
        fetchFn: async () =>
          new Response(JSON.stringify({ error: `err ${status}`, code }), { status }),
      });
      expect(errRes).toEqual({
        kind: "error",
        httpStatus: status,
        error: { error: `err ${status}`, code },
      });
    }

    const badPayload = await fetchTorrentDetail(V1, {
      fetchFn: async () => new Response(JSON.stringify({ id: 1 }), { status: 200 }),
    });
    expect(badPayload).toMatchObject({
      kind: "error",
      httpStatus: 200,
      error: { code: "invalid_payload" },
    });

    const abortController = new AbortController();
    abortController.abort();
    const abortedRes = await fetchTorrentDetail(V1, {
      signal: abortController.signal,
      fetchFn: async () => {
        throw new Error("should not run");
      },
    });
    expect(abortedRes).toEqual({ kind: "aborted" });
  });

  it("handles network failure, unparseable 200 JSON, and in-flight aborts during fetch/json/non-ok body read", async () => {
    const netErr = await fetchTorrentDetail(V1, {
      fetchFn: async () => {
        throw new TypeError("offline");
      },
    });
    expect(netErr).toEqual({
      kind: "error",
      error: { error: "offline", code: "network_error" },
    });

    const badJson = await fetchTorrentDetail(V1, {
      fetchFn: async () => new Response("not-json", { status: 200 }),
    });
    expect(badJson).toEqual({
      kind: "error",
      httpStatus: 200,
      error: { error: "Invalid JSON response from server", code: "invalid_payload" },
    });

    // In-flight abort during fetchFn
    const c1 = new AbortController();
    const abortDuringFetch = await fetchTorrentDetail(V1, {
      signal: c1.signal,
      fetchFn: async () => {
        c1.abort();
        throw { name: "AbortError" };
      },
    });
    expect(abortDuringFetch).toEqual({ kind: "aborted" });

    // In-flight abort during response.json()
    const c2 = new AbortController();
    const abortDuringJson = await fetchTorrentDetail(V1, {
      signal: c2.signal,
      fetchFn: async () =>
        ({
          ok: true,
          status: 200,
          json: async () => {
            c2.abort();
            throw { name: "AbortError" };
          },
        }) as unknown as Response,
    });
    expect(abortDuringJson).toEqual({ kind: "aborted" });

    // In-flight abort during !response.ok body read
    const c3 = new AbortController();
    const abortDuringErrorBody = await fetchTorrentDetail(V1, {
      signal: c3.signal,
      fetchFn: async () =>
        ({
          ok: false,
          status: 503,
          statusText: "Service Unavailable",
          text: async () => {
            c3.abort();
            return "partial";
          },
        }) as unknown as Response,
    });
    expect(abortDuringErrorBody).toEqual({ kind: "aborted" });
  });
});

describe("DetailCache", () => {
  it("defaults to 256 max entries and enforces bounded LRU eviction + hit promotion", () => {
    expect(MAX_DETAIL_CACHE_ENTRIES).toBe(256);

    const cache = new DetailCache(3);
    const t1 = makeTorrent({ id: 1 });
    const t2 = makeTorrent({ id: 2 });
    const t3 = makeTorrent({ id: 3 });
    const t4 = makeTorrent({ id: 4 });

    cache.set("k1", t1);
    cache.set("k2", t2);
    cache.set("k3", t3);
    expect(cache.size).toBe(3);

    // Access k1 so k2 becomes the oldest least-recently-used entry.
    expect(cache.get("k1")).toBe(t1);

    cache.set("k4", t4);
    expect(cache.size).toBe(3);
    expect(cache.has("k2")).toBe(false);
    expect(cache.has("k1")).toBe(true);
    expect(cache.has("k3")).toBe(true);
    expect(cache.has("k4")).toBe(true);

    // Updating an existing key refreshes recency so the OTHER older key is evicted next.
    const t1Updated = makeTorrent({ id: 10 });
    cache.set("k1", t1Updated);
    cache.set("k5", makeTorrent({ id: 5 }));
    expect(cache.get("k1")).toBe(t1Updated);
    expect(cache.has("k3")).toBe(false);
    expect(cache.has("k4")).toBe(true);
    expect(cache.has("k5")).toBe(true);
    expect(cache.size).toBe(3);

    cache.clear();
    expect(cache.size).toBe(0);
    expect(cache.get("k1")).toBeUndefined();
  });

  it("rejects invalid cache capacities and enforces capacity-1 boundary", () => {
    for (const bad of [0, -1, 1.5, Number.NaN]) {
      expect(() => new DetailCache(bad)).toThrow();
    }

    const cap1 = new DetailCache(1);
    const a = makeTorrent({ id: 1 });
    const b = makeTorrent({ id: 2 });
    cap1.set("a", a);
    expect(cap1.size).toBe(1);
    cap1.set("b", b);
    expect(cap1.size).toBe(1);
    expect(cap1.has("a")).toBe(false);
    expect(cap1.get("b")).toBe(b);
  });
});
