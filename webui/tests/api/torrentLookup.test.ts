import { describe, expect, it, vi } from "vitest";
import {
  DetailCache,
  MAX_DETAIL_CACHE_ENTRIES,
  fetchTorrentDetailById,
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

describe("fetchTorrentDetailById", () => {
  it("rejects invalid torrent IDs locally without calling fetch", async () => {
    const fetchSpy = vi.fn();
    for (const badId of [
      0,
      -1,
      1.5,
      Number.NaN,
      Number.POSITIVE_INFINITY,
      Number.MAX_SAFE_INTEGER + 1,
    ]) {
      const res = await fetchTorrentDetailById(badId, { fetchFn: fetchSpy });
      expect(res).toEqual({
        kind: "error",
        error: { error: "Invalid torrent ID", code: "invalid_torrent_id" },
      });
    }
    expect(fetchSpy).not.toHaveBeenCalled();
  });

  it("handles 200 OK, 400, 404, 501, 503, invalid payload, ID mismatch, and pre-aborted signal", async () => {
    const fullTorrent = makeTorrent({
      id: 42,
      v1_hash: null,
      v2_hash: V2,
      files: [{ path: "README.md", size: 512 }],
    });

    const okRes = await fetchTorrentDetailById(42, {
      fetchFn: async (url, init) => {
        expect(url).toBe("/v1/torrents/by-id/42");
        expect(init?.method).toBe("GET");
        return new Response(JSON.stringify(fullTorrent), { status: 200 });
      },
    });
    expect(okRes).toEqual({ kind: "ok", torrent: fullTorrent });

    for (const [status, code] of [
      [400, "invalid_torrent_id"],
      [404, "not_found"],
      [501, "lookup_unavailable"],
      [503, "service_unavailable"],
    ] as const) {
      const errRes = await fetchTorrentDetailById(42, {
        fetchFn: async () =>
          new Response(JSON.stringify({ error: `err ${status}`, code }), { status }),
      });
      expect(errRes).toEqual({
        kind: "error",
        httpStatus: status,
        error: { error: `err ${status}`, code },
      });
    }

    const badPayload = await fetchTorrentDetailById(1, {
      fetchFn: async () => new Response(JSON.stringify({ id: 1 }), { status: 200 }),
    });
    expect(badPayload).toMatchObject({
      kind: "error",
      httpStatus: 200,
      error: { code: "invalid_payload" },
    });

    const mismatchedId = await fetchTorrentDetailById(42, {
      fetchFn: async () =>
        new Response(JSON.stringify(makeTorrent({ id: 99 })), { status: 200 }),
    });
    expect(mismatchedId).toEqual({
      kind: "error",
      httpStatus: 200,
      error: {
        error: "Torrent ID mismatch in server response",
        code: "invalid_payload",
      },
    });

    const abortController = new AbortController();
    abortController.abort();
    const abortedRes = await fetchTorrentDetailById(42, {
      signal: abortController.signal,
      fetchFn: async () => {
        throw new Error("should not run");
      },
    });
    expect(abortedRes).toEqual({ kind: "aborted" });
  });

  it("handles network failure, unparseable 200 JSON, and in-flight aborts during fetch/json/concurrent settle/non-ok body read", async () => {
    const netErr = await fetchTorrentDetailById(7, {
      fetchFn: async () => {
        throw new TypeError("offline");
      },
    });
    expect(netErr).toEqual({
      kind: "error",
      error: { error: "offline", code: "network_error" },
    });

    const badJson = await fetchTorrentDetailById(7, {
      fetchFn: async () => new Response("not-json", { status: 200 }),
    });
    expect(badJson).toEqual({
      kind: "error",
      httpStatus: 200,
      error: { error: "Invalid JSON response from server", code: "invalid_payload" },
    });

    // In-flight abort during fetchFn
    const c1 = new AbortController();
    const abortDuringFetch = await fetchTorrentDetailById(7, {
      signal: c1.signal,
      fetchFn: async () => {
        c1.abort();
        throw { name: "AbortError" };
      },
    });
    expect(abortDuringFetch).toEqual({ kind: "aborted" });

    // In-flight abort during response.json() rejection
    const c2 = new AbortController();
    const abortDuringJson = await fetchTorrentDetailById(7, {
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

    // In-flight abort settling concurrently right after response.json() resolves
    const cConcurrent = new AbortController();
    const abortRightAfterJsonResolve = await fetchTorrentDetailById(7, {
      signal: cConcurrent.signal,
      fetchFn: async () =>
        ({
          ok: true,
          status: 200,
          json: async () => {
            cConcurrent.abort();
            return makeTorrent({ id: 7 });
          },
        }) as unknown as Response,
    });
    expect(abortRightAfterJsonResolve).toEqual({ kind: "aborted" });

    // In-flight abort during !response.ok body read
    const c3 = new AbortController();
    const abortDuringErrorBody = await fetchTorrentDetailById(7, {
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
  it("defaults to 256 max entries and enforces bounded LRU eviction + hit promotion by numeric id", () => {
    expect(MAX_DETAIL_CACHE_ENTRIES).toBe(256);

    const cache = new DetailCache(3);
    const t1 = makeTorrent({ id: 1, name: "one" });
    const t2 = makeTorrent({ id: 2, name: "two" });
    const t3 = makeTorrent({ id: 3, name: "three" });
    const t4 = makeTorrent({ id: 4, name: "four" });

    cache.set(t1);
    cache.set(t2);
    cache.set(t3);
    expect(cache.size).toBe(3);

    // Access 1 so 2 becomes the oldest least-recently-used entry.
    expect(cache.get(1)).toBe(t1);

    cache.set(t4);
    expect(cache.size).toBe(3);
    expect(cache.has(2)).toBe(false);
    expect(cache.has(1)).toBe(true);
    expect(cache.has(3)).toBe(true);
    expect(cache.has(4)).toBe(true);

    // Updating an existing id refreshes recency so the OTHER older key (3) is evicted next.
    const t1Updated = makeTorrent({ id: 1, name: "one-updated" });
    cache.set(t1Updated);
    cache.set(makeTorrent({ id: 5, name: "five" }));
    expect(cache.get(1)).toBe(t1Updated);
    expect(cache.has(3)).toBe(false);
    expect(cache.has(4)).toBe(true);
    expect(cache.has(5)).toBe(true);
    expect(cache.size).toBe(3);

    cache.clear();
    expect(cache.size).toBe(0);
    expect(cache.get(1)).toBeUndefined();
    expect(cache.has(1)).toBe(false);
  });

  it("rejects invalid torrent.id on set, rejects invalid capacities, and enforces capacity-1 boundary", () => {
    for (const bad of [0, -1, 1.5, Number.NaN]) {
      expect(() => new DetailCache(bad)).toThrow();
    }

    const cache = new DetailCache(2);
    for (const badId of [
      0,
      -1,
      1.5,
      Number.NaN,
      Number.POSITIVE_INFINITY,
      Number.MAX_SAFE_INTEGER + 1,
    ]) {
      expect(() => cache.set(makeTorrent({ id: badId }))).toThrow(RangeError);
    }
    expect(cache.size).toBe(0);

    const cap1 = new DetailCache(1);
    const a = makeTorrent({ id: 10 });
    const b = makeTorrent({ id: 20 });
    cap1.set(a);
    expect(cap1.size).toBe(1);
    cap1.set(b);
    expect(cap1.size).toBe(1);
    expect(cap1.has(10)).toBe(false);
    expect(cap1.get(20)).toBe(b);
  });
});
