import { describe, expect, it } from "vitest";
import type { TorrentDto } from "../../src/api/types";
import {
  type IndexedTorrent,
  type SortField,
  defaultDirectionForField,
  sortIndexedTorrents,
} from "../../src/state/sort";

function makeIndexed(
  arrivalIndex: number,
  overrides: Partial<TorrentDto> = {},
): IndexedTorrent {
  const id = overrides.id ?? arrivalIndex + 100;
  const hex = id.toString(16).padStart(40, "0");
  return {
    arrivalIndex,
    torrent: {
      id,
      v1_hash: hex,
      v2_hash: null,
      magnet: `magnet:?xt=urn:btih:${hex}`,
      name: `Torrent ${id}`,
      total_size: 1000,
      file_count: 1,
      source: "dht",
      private: false,
      files_truncated: false,
      files_unknown: false,
      discovered_at: 1_700_000_000,
      ...overrides,
    },
  };
}

describe("defaultDirectionForField", () => {
  it("returns asc for default/name/id and desc for metric/recency fields", () => {
    expect(defaultDirectionForField("default")).toBe("asc");
    expect(defaultDirectionForField("name")).toBe("asc");
    expect(defaultDirectionForField("id")).toBe("asc");

    for (const field of [
      "recent_activity",
      "last_seen",
      "passive_hits",
      "discovery_peers",
      "total_size",
      "file_count",
      "discovered_at",
    ] satisfies SortField[]) {
      expect(defaultDirectionForField(field)).toBe("desc");
    }
  });
});

describe("sortIndexedTorrents", () => {
  it("does not mutate input array and restores original arrival order with default", () => {
    const items = [
      makeIndexed(0, { id: 30, name: "Charlie" }),
      makeIndexed(1, { id: 10, name: "alpha" }),
      makeIndexed(2, { id: 20, name: "Bravo" }),
    ];
    const snapshotIds = items.map((i) => i.torrent.id);

    const byName = sortIndexedTorrents(items, { field: "name", direction: "asc" });
    expect(items.map((i) => i.torrent.id)).toEqual(snapshotIds);
    expect(byName.map((i) => i.torrent.id)).toEqual([10, 20, 30]);

    const restoredAsc = sortIndexedTorrents(byName, { field: "default", direction: "asc" });
    expect(restoredAsc.map((i) => i.arrivalIndex)).toEqual([0, 1, 2]);

    const restoredDesc = sortIndexedTorrents(byName, { field: "default", direction: "desc" });
    expect(restoredDesc.map((i) => i.arrivalIndex)).toEqual([2, 1, 0]);
  });

  it("sorts all torrent fields asc/desc and breaks ties deterministically by arrivalIndex", () => {
    const items = [
      makeIndexed(0, { id: 2, name: "same", total_size: 200, file_count: 5, discovered_at: 20 }),
      makeIndexed(1, { id: 1, name: "Beta", total_size: 100, file_count: 10, discovered_at: 10 }),
      makeIndexed(2, { id: 3, name: "Same", total_size: 200, file_count: 1, discovered_at: 30 }),
    ];

    expect(
      sortIndexedTorrents(items, { field: "total_size", direction: "asc" }).map(
        (x) => x.arrivalIndex,
      ),
    ).toEqual([1, 0, 2]);
    expect(
      sortIndexedTorrents(items, { field: "total_size", direction: "desc" }).map(
        (x) => x.arrivalIndex,
      ),
    ).toEqual([0, 2, 1]);

    expect(
      sortIndexedTorrents(items, { field: "file_count", direction: "asc" }).map(
        (x) => x.arrivalIndex,
      ),
    ).toEqual([2, 0, 1]);
    expect(
      sortIndexedTorrents(items, { field: "file_count", direction: "desc" }).map(
        (x) => x.arrivalIndex,
      ),
    ).toEqual([1, 0, 2]);

    expect(
      sortIndexedTorrents(items, { field: "discovered_at", direction: "asc" }).map(
        (x) => x.arrivalIndex,
      ),
    ).toEqual([1, 0, 2]);
    expect(
      sortIndexedTorrents(items, { field: "discovered_at", direction: "desc" }).map(
        (x) => x.arrivalIndex,
      ),
    ).toEqual([2, 0, 1]);

    expect(
      sortIndexedTorrents(items, { field: "id", direction: "asc" }).map((x) => x.torrent.id),
    ).toEqual([1, 2, 3]);
    expect(
      sortIndexedTorrents(items, { field: "id", direction: "desc" }).map((x) => x.torrent.id),
    ).toEqual([3, 2, 1]);

    // Case-insensitive name tie-breaks on arrivalIndex (0 before 2).
    expect(
      sortIndexedTorrents(items, { field: "name", direction: "asc" }).map((x) => x.arrivalIndex),
    ).toEqual([1, 0, 2]);
    expect(
      sortIndexedTorrents(items, { field: "name", direction: "desc" }).map((x) => x.arrivalIndex),
    ).toEqual([0, 2, 1]);
  });

  it("sorts all swarm stat fields asc/desc with missing stats ALWAYS sorted last", () => {
    const items = [
      makeIndexed(0, { id: 1 }), // no stats
      makeIndexed(1, {
        id: 2,
        stats: {
          recent_activity_milli: 500,
          last_seen_at: 200,
          passive_hits_total: 10,
          discovery_peers: 30,
        },
      }),
      makeIndexed(2, { id: 3 }), // no stats
      makeIndexed(3, {
        id: 4,
        stats: {
          recent_activity_milli: 1500,
          last_seen_at: 100,
          passive_hits_total: 20,
          discovery_peers: 5,
        },
      }),
    ];

    const expectations: Array<{ field: SortField; asc: number[]; desc: number[] }> = [
      { field: "recent_activity", asc: [1, 3, 0, 2], desc: [3, 1, 0, 2] },
      { field: "last_seen", asc: [3, 1, 0, 2], desc: [1, 3, 0, 2] },
      { field: "passive_hits", asc: [1, 3, 0, 2], desc: [3, 1, 0, 2] },
      { field: "discovery_peers", asc: [3, 1, 0, 2], desc: [1, 3, 0, 2] },
    ];

    for (const { field, asc, desc } of expectations) {
      expect(
        sortIndexedTorrents(items, { field, direction: "asc" }).map((x) => x.arrivalIndex),
      ).toEqual(asc);
      expect(
        sortIndexedTorrents(items, { field, direction: "desc" }).map((x) => x.arrivalIndex),
      ).toEqual(desc);
    }
  });

  it("handles empty and single-item baselines and breaks equal swarm-stat ties by ascending arrivalIndex", () => {
    expect(sortIndexedTorrents([], { field: "recent_activity", direction: "desc" })).toEqual([]);
    const single = [makeIndexed(0, { id: 42 })];
    expect(sortIndexedTorrents(single, { field: "name", direction: "asc" })).toEqual(single);

    const tiedStats = [
      makeIndexed(0, {
        id: 1,
        stats: {
          recent_activity_milli: 1000,
          last_seen_at: 500,
          passive_hits_total: 10,
          discovery_peers: 3,
        },
      }),
      makeIndexed(1, {
        id: 2,
        stats: {
          recent_activity_milli: 1000,
          last_seen_at: 500,
          passive_hits_total: 10,
          discovery_peers: 3,
        },
      }),
    ];

    expect(
      sortIndexedTorrents(tiedStats, { field: "recent_activity", direction: "asc" }).map(
        (x) => x.arrivalIndex,
      ),
    ).toEqual([0, 1]);
    expect(
      sortIndexedTorrents(tiedStats, { field: "recent_activity", direction: "desc" }).map(
        (x) => x.arrivalIndex,
      ),
    ).toEqual([0, 1]);
  });
});
