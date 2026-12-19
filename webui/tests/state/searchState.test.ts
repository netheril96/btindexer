import { describe, expect, it } from "vitest";
import type { SearchRequestParams, TorrentDto } from "../../src/api/types";
import { INITIAL_SEARCH_STATE, canSort, searchReducer } from "../../src/state/searchState";

function makeTorrent(id: number, name = `item-${id}`): TorrentDto {
  const hex = id.toString(16).padStart(40, "0");
  return {
    id,
    v1_hash: hex,
    v2_hash: null,
    magnet: `magnet:?xt=urn:btih:${hex}`,
    name,
    total_size: id * 1000,
    file_count: id,
    source: "dht",
    private: false,
    files_truncated: false,
    files_unknown: false,
    discovered_at: 1_700_000_000 + id,
  };
}

const QUERY: SearchRequestParams = {
  q: "ubuntu",
  mode: "stream",
  limit: null,
  includeFiles: false,
};

describe("searchReducer", () => {
  it("disallows sorting while idle, streaming, or error, and unlocks on all completed terminations", () => {
    expect(canSort(INITIAL_SEARCH_STATE.phase)).toBe(false);

    let state = searchReducer(INITIAL_SEARCH_STATE, {
      type: "START_SEARCH",
      runId: 1,
      query: QUERY,
      startedAtMs: 100,
    });
    expect(state.phase.kind).toBe("streaming");
    expect(canSort(state.phase)).toBe(false);

    state = searchReducer(state, {
      type: "APPEND_BATCH",
      runId: 1,
      hits: [makeTorrent(1, "zeta"), makeTorrent(2, "alpha")],
    });
    state = searchReducer(state, { type: "SELECT_TORRENT", id: 1 });

    // Illegal sort while streaming must be ignored completely.
    const duringStreamSort = searchReducer(state, {
      type: "SET_SORT",
      sort: { field: "name", direction: "asc" },
    });
    expect(duringStreamSort).toBe(state);
    expect(duringStreamSort.sort).toEqual({ field: "default", direction: "asc" });

    for (const termination of ["eof", "stopped", "stream_error"] as const) {
      let s = searchReducer(INITIAL_SEARCH_STATE, {
        type: "START_SEARCH",
        runId: 1,
        query: QUERY,
        startedAtMs: 100,
      });
      s = searchReducer(s, {
        type: "APPEND_BATCH",
        runId: 1,
        hits: [makeTorrent(1, "zeta"), makeTorrent(2, "alpha")],
      });
      s = searchReducer(s, { type: "SELECT_TORRENT", id: 1 });
      s = searchReducer(s, {
        type: "FINISH_SEARCH",
        runId: 1,
        elapsedMs: 42,
        termination,
        ...(termination === "stream_error"
          ? { warning: { error: "search stream failed", code: "stream_error" } }
          : {}),
      });

      expect(canSort(s.phase)).toBe(true);
      const sorted = searchReducer(s, {
        type: "SET_SORT",
        sort: { field: "name", direction: "asc" },
      });
      expect(sorted.results.map((r) => r.torrent.id)).toEqual([2, 1]);
      // Selected torrent ID must be preserved across sort transitions.
      expect(sorted.selectedId).toBe(1);
    }

    // Error phase must not allow sorting.
    let errState = searchReducer(INITIAL_SEARCH_STATE, {
      type: "START_SEARCH",
      runId: 1,
      query: QUERY,
      startedAtMs: 100,
    });
    errState = searchReducer(errState, {
      type: "FAIL_SEARCH",
      runId: 1,
      httpStatus: 400,
      error: { error: "bad query", code: "invalid_query" },
    });
    expect(canSort(errState.phase)).toBe(false);
    expect(
      searchReducer(errState, {
        type: "SET_SORT",
        sort: { field: "id", direction: "asc" },
      }),
    ).toBe(errState);
  });

  it("strictly ignores stale runId actions and resets state on START_SEARCH", () => {
    let state = searchReducer(INITIAL_SEARCH_STATE, {
      type: "START_SEARCH",
      runId: 1,
      query: QUERY,
      startedAtMs: 100,
    });
    state = searchReducer(state, {
      type: "APPEND_BATCH",
      runId: 1,
      hits: [makeTorrent(1)],
    });
    state = searchReducer(state, { type: "SELECT_TORRENT", id: 1 });

    // Start a second search -> runId becomes 2, selection and results reset.
    state = searchReducer(state, {
      type: "START_SEARCH",
      runId: 2,
      query: QUERY,
      startedAtMs: 200,
    });
    expect(state.phase).toMatchObject({ kind: "streaming", runId: 2 });
    expect(state.results).toEqual([]);
    expect(state.selectedId).toBeNull();
    expect(state.sort).toEqual({ field: "default", direction: "asc" });

    // Stale runId=1 events must all be ignored.
    expect(
      searchReducer(state, { type: "APPEND_BATCH", runId: 1, hits: [makeTorrent(99)] }),
    ).toBe(state);
    expect(searchReducer(state, { type: "RECORD_MALFORMED", runId: 1 })).toBe(state);
    expect(
      searchReducer(state, {
        type: "FINISH_SEARCH",
        runId: 1,
        elapsedMs: 10,
        termination: "eof",
      }),
    ).toBe(state);
    expect(
      searchReducer(state, {
        type: "FAIL_SEARCH",
        runId: 1,
        error: { error: "stale", code: "stale" },
      }),
    ).toBe(state);

    // Current runId=2 updates work cleanly.
    state = searchReducer(state, { type: "RECORD_MALFORMED", runId: 2, count: 2 });
    state = searchReducer(state, {
      type: "APPEND_BATCH",
      runId: 2,
      hits: [makeTorrent(5)],
    });
    state = searchReducer(state, {
      type: "FINISH_SEARCH",
      runId: 2,
      elapsedMs: 35,
      termination: "eof",
    });
    expect(state.phase).toMatchObject({
      kind: "completed",
      runId: 2,
      malformedLineCount: 2,
      elapsedMs: 35,
    });
    expect(state.results.map((r) => r.arrivalIndex)).toEqual([0]);
  });

  it("enforces idempotency, empty-batch/multi-batch indexing, late same-runId rejection, selection, and malformed counts", () => {
    // SET_SORT ignored in idle
    expect(
      searchReducer(INITIAL_SEARCH_STATE, {
        type: "SET_SORT",
        sort: { field: "id", direction: "asc" },
      }),
    ).toBe(INITIAL_SEARCH_STATE);

    let state = searchReducer(INITIAL_SEARCH_STATE, {
      type: "START_SEARCH",
      runId: 1,
      query: QUERY,
      startedAtMs: 10,
    });

    // Empty hits batch is a reference-preserving no-op
    expect(searchReducer(state, { type: "APPEND_BATCH", runId: 1, hits: [] })).toBe(state);

    // Multi-batch continuous arrivalIndex
    state = searchReducer(state, {
      type: "APPEND_BATCH",
      runId: 1,
      hits: [makeTorrent(10), makeTorrent(20)],
    });
    state = searchReducer(state, {
      type: "APPEND_BATCH",
      runId: 1,
      hits: [makeTorrent(30)],
    });
    expect(state.results.map((r) => r.arrivalIndex)).toEqual([0, 1, 2]);

    // RECORD_MALFORMED default count, <=0, and NaN no-ops
    state = searchReducer(state, { type: "RECORD_MALFORMED", runId: 1 });
    expect(state.phase).toMatchObject({ malformedLineCount: 1 });
    expect(searchReducer(state, { type: "RECORD_MALFORMED", runId: 1, count: 0 })).toBe(state);
    expect(searchReducer(state, { type: "RECORD_MALFORMED", runId: 1, count: -3 })).toBe(state);
    expect(searchReducer(state, { type: "RECORD_MALFORMED", runId: 1, count: Number.NaN })).toBe(
      state,
    );

    // SELECT_TORRENT idempotency and deselection
    state = searchReducer(state, { type: "SELECT_TORRENT", id: 20 });
    expect(state.selectedId).toBe(20);
    expect(searchReducer(state, { type: "SELECT_TORRENT", id: 20 })).toBe(state);
    state = searchReducer(state, { type: "SELECT_TORRENT", id: null });
    expect(state.selectedId).toBeNull();

    // Finish run 1
    state = searchReducer(state, {
      type: "FINISH_SEARCH",
      runId: 1,
      elapsedMs: 50,
      termination: "eof",
    });

    // Late/duplicate actions with same runId=1 are ignored once terminal completed
    expect(searchReducer(state, { type: "APPEND_BATCH", runId: 1, hits: [makeTorrent(40)] })).toBe(
      state,
    );
    expect(searchReducer(state, { type: "RECORD_MALFORMED", runId: 1 })).toBe(state);
    expect(
      searchReducer(state, {
        type: "FINISH_SEARCH",
        runId: 1,
        elapsedMs: 99,
        termination: "stopped",
      }),
    ).toBe(state);
    expect(
      searchReducer(state, {
        type: "FAIL_SEARCH",
        runId: 1,
        error: { error: "late", code: "late" },
      }),
    ).toBe(state);

    // SET_SORT idempotency when sort is unchanged in completed
    const sorted = searchReducer(state, {
      type: "SET_SORT",
      sort: { field: "id", direction: "desc" },
    });
    expect(
      searchReducer(sorted, {
        type: "SET_SORT",
        sort: { field: "id", direction: "desc" },
      }),
    ).toBe(sorted);
  });

  it("uses caller-supplied non-sequential runIds as the single source of truth", () => {
    let state = searchReducer(INITIAL_SEARCH_STATE, {
      type: "START_SEARCH",
      runId: 42,
      query: QUERY,
      startedAtMs: 100,
    });
    expect(state.phase).toMatchObject({ kind: "streaming", runId: 42 });

    state = searchReducer(state, {
      type: "APPEND_BATCH",
      runId: 42,
      hits: [makeTorrent(1)],
    });
    state = searchReducer(state, { type: "RECORD_MALFORMED", runId: 42 });
    expect(state.results.map((r) => r.torrent.id)).toEqual([1]);
    expect(state.phase).toMatchObject({ kind: "streaming", runId: 42, malformedLineCount: 1 });

    // Starting run 100 replaces run 42 even though runIds are non-sequential.
    state = searchReducer(state, {
      type: "START_SEARCH",
      runId: 100,
      query: QUERY,
      startedAtMs: 200,
    });
    expect(state.phase).toMatchObject({
      kind: "streaming",
      runId: 100,
      malformedLineCount: 0,
    });
    expect(state.results).toEqual([]);

    // Stale events carrying prior runId=42 are silently dropped.
    expect(
      searchReducer(state, { type: "APPEND_BATCH", runId: 42, hits: [makeTorrent(99)] }),
    ).toBe(state);
    expect(searchReducer(state, { type: "RECORD_MALFORMED", runId: 42 })).toBe(state);
    expect(
      searchReducer(state, {
        type: "FINISH_SEARCH",
        runId: 42,
        elapsedMs: 10,
        termination: "eof",
      }),
    ).toBe(state);
    expect(
      searchReducer(state, {
        type: "FAIL_SEARCH",
        runId: 42,
        error: { error: "stale", code: "stale" },
      }),
    ).toBe(state);

    // Matching events for runId=100 are accepted through FINISH_SEARCH.
    state = searchReducer(state, {
      type: "APPEND_BATCH",
      runId: 100,
      hits: [makeTorrent(2)],
    });
    state = searchReducer(state, { type: "RECORD_MALFORMED", runId: 100, count: 3 });
    state = searchReducer(state, {
      type: "FINISH_SEARCH",
      runId: 100,
      elapsedMs: 25,
      termination: "eof",
    });
    expect(state.phase).toMatchObject({
      kind: "completed",
      runId: 100,
      malformedLineCount: 3,
      elapsedMs: 25,
    });
    expect(state.results.map((r) => r.torrent.id)).toEqual([2]);

    // Matching FAIL_SEARCH is also accepted for an arbitrary non-sequential runId while stale runId=100 is dropped.
    state = searchReducer(state, {
      type: "START_SEARCH",
      runId: 250,
      query: QUERY,
      startedAtMs: 300,
    });
    expect(state.phase).toMatchObject({ kind: "streaming", runId: 250 });
    expect(
      searchReducer(state, {
        type: "FAIL_SEARCH",
        runId: 100,
        error: { error: "stale", code: "stale" },
      }),
    ).toBe(state);
    state = searchReducer(state, {
      type: "FAIL_SEARCH",
      runId: 250,
      httpStatus: 500,
      error: { error: "boom", code: "internal_error" },
    });
    expect(state.phase).toMatchObject({
      kind: "error",
      runId: 250,
      httpStatus: 500,
      error: { error: "boom", code: "internal_error" },
    });
  });
});
