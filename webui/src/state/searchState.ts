import type { ApiErrorDto, SearchRequestParams, TorrentDto } from "../api/types";
import { type IndexedTorrent, type SortSpec, sortIndexedTorrents } from "./sort";

export type { IndexedTorrent } from "./sort";

export type SearchPhase =
  | { kind: "idle" }
  | {
      kind: "streaming";
      runId: number;
      startedAtMs: number;
      query: SearchRequestParams;
      malformedLineCount: number;
    }
  | {
      kind: "completed";
      runId: number;
      elapsedMs: number;
      query: SearchRequestParams;
      termination: "eof" | "stopped" | "stream_error";
      malformedLineCount: number;
      warning?: ApiErrorDto;
    }
  | {
      kind: "error";
      runId: number;
      query: SearchRequestParams;
      error: ApiErrorDto;
      httpStatus?: number;
    };

export type DetailLoadState =
  | { kind: "idle" }
  | { kind: "loading"; torrentId: number }
  | { kind: "loaded"; torrent: TorrentDto }
  | { kind: "error"; torrentId: number; error: ApiErrorDto; httpStatus?: number };

export interface SearchState {
  phase: SearchPhase;
  results: IndexedTorrent[];
  sort: SortSpec;
  selectedId: number | null;
  nextRunId: number;
}

export type SearchAction =
  | { type: "START_SEARCH"; query: SearchRequestParams; startedAtMs: number }
  | { type: "APPEND_BATCH"; runId: number; hits: readonly TorrentDto[] }
  | { type: "RECORD_MALFORMED"; runId: number; count?: number }
  | {
      type: "FINISH_SEARCH";
      runId: number;
      elapsedMs: number;
      termination: "eof" | "stopped" | "stream_error";
      warning?: ApiErrorDto;
    }
  | { type: "FAIL_SEARCH"; runId: number; error: ApiErrorDto; httpStatus?: number }
  | { type: "SET_SORT"; sort: SortSpec }
  | { type: "SELECT_TORRENT"; id: number | null };

export const INITIAL_SEARCH_STATE: SearchState = {
  phase: { kind: "idle" },
  results: [],
  sort: { field: "default", direction: "asc" },
  selectedId: null,
  nextRunId: 1,
};

/** Sorting is unlocked only once the active search has reached a completed terminal state. */
export function canSort(phase: SearchPhase): boolean {
  return phase.kind === "completed";
}

/** Pure state reducer enforcing runId isolation, post-completion sorting, and selection persistence. */
export function searchReducer(state: SearchState, action: SearchAction): SearchState {
  switch (action.type) {
    case "START_SEARCH": {
      const runId = state.nextRunId;
      return {
        phase: {
          kind: "streaming",
          runId,
          startedAtMs: action.startedAtMs,
          query: action.query,
          malformedLineCount: 0,
        },
        results: [],
        sort: { field: "default", direction: "asc" },
        selectedId: null,
        nextRunId: runId + 1,
      };
    }

    case "APPEND_BATCH": {
      if (state.phase.kind !== "streaming" || state.phase.runId !== action.runId) {
        return state;
      }
      if (action.hits.length === 0) {
        return state;
      }
      const baseIndex = state.results.length;
      const appended: IndexedTorrent[] = action.hits.map((torrent, idx) => ({
        arrivalIndex: baseIndex + idx,
        torrent,
      }));
      return {
        ...state,
        results: state.results.concat(appended),
      };
    }

    case "RECORD_MALFORMED": {
      if (state.phase.kind !== "streaming" || state.phase.runId !== action.runId) {
        return state;
      }
      const increment = action.count ?? 1;
      if (!Number.isSafeInteger(increment) || increment <= 0) {
        return state;
      }
      return {
        ...state,
        phase: {
          ...state.phase,
          malformedLineCount: state.phase.malformedLineCount + increment,
        },
      };
    }

    case "FINISH_SEARCH": {
      if (state.phase.kind !== "streaming" || state.phase.runId !== action.runId) {
        return state;
      }
      return {
        ...state,
        phase: {
          kind: "completed",
          runId: state.phase.runId,
          elapsedMs: action.elapsedMs,
          query: state.phase.query,
          termination: action.termination,
          malformedLineCount: state.phase.malformedLineCount,
          ...(action.warning !== undefined ? { warning: action.warning } : {}),
        },
      };
    }

    case "FAIL_SEARCH": {
      if (state.phase.kind !== "streaming" || state.phase.runId !== action.runId) {
        return state;
      }
      return {
        ...state,
        phase: {
          kind: "error",
          runId: state.phase.runId,
          query: state.phase.query,
          error: action.error,
          ...(action.httpStatus !== undefined ? { httpStatus: action.httpStatus } : {}),
        },
      };
    }

    case "SET_SORT": {
      if (!canSort(state.phase)) {
        return state;
      }
      if (
        state.sort.field === action.sort.field &&
        state.sort.direction === action.sort.direction
      ) {
        return state;
      }
      return {
        ...state,
        sort: action.sort,
        results: sortIndexedTorrents(state.results, action.sort),
      };
    }

    case "SELECT_TORRENT": {
      if (state.selectedId === action.id) {
        return state;
      }
      return {
        ...state,
        selectedId: action.id,
      };
    }
  }
}
