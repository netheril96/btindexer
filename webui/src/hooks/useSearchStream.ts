import { useCallback, useEffect, useMemo, useReducer, useRef } from "react";
import { streamSearch } from "../api/searchStream";
import type { FetchLike, SearchRequestParams, TorrentDto } from "../api/types";
import { INITIAL_SEARCH_STATE, type SearchState, searchReducer } from "../state/searchState";
import type { SortSpec } from "../state/sort";

const defaultFetchFn: FetchLike = (input, init) => fetch(input, init);
const defaultNowMs = (): number => performance.now();

export interface UseSearchStreamOptions {
  fetchFn?: FetchLike;
  nowMs?: () => number;
  onBeforeStartSearch?: () => void;
  onRetrySearch?: (retryParams: SearchRequestParams) => void;
}

export interface UseSearchStreamResult {
  searchState: SearchState;
  selectedTorrent: TorrentDto | null;
  executeSearch: (params: SearchRequestParams) => void;
  stopSearch: () => void;
  handleSortChange: (nextSort: SortSpec) => void;
  handleSelectTorrent: (id: number) => void;
  handleRetryLinear: () => void;
  handleRetryStream: () => void;
}

/**
 * Manages streaming search execution, monotonic runId tracking, reducer state,
 * mode retries, and abort cleanup on replacement or unmount.
 */
export function useSearchStream({
  fetchFn = defaultFetchFn,
  nowMs = defaultNowMs,
  onBeforeStartSearch,
  onRetrySearch,
}: UseSearchStreamOptions): UseSearchStreamResult {
  const [searchState, dispatch] = useReducer(searchReducer, INITIAL_SEARCH_STATE);

  const fetchFnRef = useRef(fetchFn);
  fetchFnRef.current = fetchFn;

  const nowMsRef = useRef(nowMs);
  nowMsRef.current = nowMs;

  const onBeforeStartSearchRef = useRef(onBeforeStartSearch);
  onBeforeStartSearchRef.current = onBeforeStartSearch;

  const onRetrySearchRef = useRef(onRetrySearch);
  onRetrySearchRef.current = onRetrySearch;

  const streamAbortRef = useRef<AbortController | null>(null);
  const activeRunIdRef = useRef(0);
  const nextRunIdRef = useRef(1);

  useEffect(() => {
    return () => {
      activeRunIdRef.current = 0;
      if (streamAbortRef.current !== null) {
        streamAbortRef.current.abort();
        streamAbortRef.current = null;
      }
    };
  }, []);

  const selectedTorrent = useMemo(() => {
    if (searchState.selectedId === null) {
      return null;
    }
    return searchState.results.find((r) => r.torrent.id === searchState.selectedId)?.torrent ?? null;
  }, [searchState.results, searchState.selectedId]);

  const executeSearch = useCallback((params: SearchRequestParams): void => {
    if (streamAbortRef.current !== null) {
      streamAbortRef.current.abort();
    }
    onBeforeStartSearchRef.current?.();

    const controller = new AbortController();
    streamAbortRef.current = controller;

    const runId = nextRunIdRef.current;
    nextRunIdRef.current += 1;
    activeRunIdRef.current = runId;

    dispatch({
      type: "START_SEARCH",
      runId,
      query: params,
      startedAtMs: nowMsRef.current(),
    });

    void streamSearch(params, {
      fetchFn: fetchFnRef.current,
      signal: controller.signal,
      nowMs: () => nowMsRef.current(),
      onBatch: (hits) => {
        if (activeRunIdRef.current === runId) {
          dispatch({ type: "APPEND_BATCH", runId, hits });
        }
      },
      onMalformedLine: () => {
        if (activeRunIdRef.current === runId) {
          dispatch({ type: "RECORD_MALFORMED", runId });
        }
      },
    }).then((res) => {
      if (activeRunIdRef.current !== runId) {
        return;
      }
      if (streamAbortRef.current === controller) {
        streamAbortRef.current = null;
      }
      if (res.status === "http_error") {
        dispatch({
          type: "FAIL_SEARCH",
          runId,
          error: res.error,
          ...(res.httpStatus > 0 ? { httpStatus: res.httpStatus } : {}),
        });
      } else if (res.status === "stream_error") {
        dispatch({
          type: "FINISH_SEARCH",
          runId,
          elapsedMs: res.elapsedMs,
          termination: "stream_error",
          warning: res.error,
        });
      } else {
        dispatch({
          type: "FINISH_SEARCH",
          runId,
          elapsedMs: res.elapsedMs,
          termination: res.status,
        });
      }
    });
  }, []);

  const stopSearch = useCallback((): void => {
    if (streamAbortRef.current !== null) {
      streamAbortRef.current.abort();
    }
  }, []);

  const handleSortChange = useCallback((nextSort: SortSpec): void => {
    dispatch({ type: "SET_SORT", sort: nextSort });
  }, []);

  const handleSelectTorrent = useCallback((id: number): void => {
    dispatch({ type: "SELECT_TORRENT", id });
  }, []);

  const retryMode = useCallback(
    (targetMode: "linear" | "stream"): void => {
      if (searchState.phase.kind !== "error") {
        return;
      }
      const failedQuery = searchState.phase.query;
      const retryParams: SearchRequestParams = {
        q: failedQuery.q,
        mode: targetMode,
        limit: failedQuery.limit,
        includeFiles: failedQuery.includeFiles,
      };
      onRetrySearchRef.current?.(retryParams);
      executeSearch(retryParams);
    },
    [searchState.phase, executeSearch],
  );

  const handleRetryLinear = useCallback((): void => {
    retryMode("linear");
  }, [retryMode]);

  const handleRetryStream = useCallback((): void => {
    retryMode("stream");
  }, [retryMode]);

  return {
    searchState,
    selectedTorrent,
    executeSearch,
    stopSearch,
    handleSortChange,
    handleSelectTorrent,
    handleRetryLinear,
    handleRetryStream,
  };
}
