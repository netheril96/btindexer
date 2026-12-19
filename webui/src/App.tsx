import {
  type ReactElement,
  useCallback,
  useEffect,
  useMemo,
  useReducer,
  useRef,
  useState,
} from "react";
import { fetchParsedQuery } from "./api/queryParse";
import { streamSearch } from "./api/searchStream";
import { DetailCache, fetchTorrentDetailById } from "./api/torrentLookup";
import {
  type FetchLike,
  type SearchRequestParams,
  type TorrentDto,
  isValidTorrentId,
} from "./api/types";
import { DetailsPane } from "./components/DetailsPane";
import { QueryAstPanel, type QueryAstState } from "./components/QueryAstPanel";
import { ResultListPane } from "./components/ResultListPane";
import {
  INITIAL_FORM_DRAFT,
  type SearchFormDraft,
  SearchHeader,
} from "./components/SearchHeader";
import { SplitPane } from "./components/SplitPane";
import { StatusSortBar } from "./components/StatusSortBar";
import {
  type StorageLike,
  type ThemePreference,
  applyTheme,
  loadSplitRatio,
  loadTheme,
  saveSplitRatio,
  saveTheme,
} from "./state/preferences";
import {
  type DetailLoadState,
  INITIAL_SEARCH_STATE,
  searchReducer,
} from "./state/searchState";
import type { SortSpec } from "./state/sort";
import { copyToClipboard } from "./utils/clipboard";

const DEFAULT_DETAIL_DEBOUNCE_MS = 80;
const DEFAULT_AST_DEBOUNCE_MS = 200;

const defaultFetchFn: FetchLike = (input, init) => fetch(input, init);
const defaultNowMs = (): number => performance.now();
const defaultNowSecs = (): number => Math.floor(Date.now() / 1000);

export interface AppProps {
  fetchFn?: FetchLike;
  nowMs?: () => number;
  nowSecs?: () => number;
  storage?: StorageLike | null;
  copyFn?: (text: string) => Promise<boolean>;
  detailDebounceMs?: number;
  astDebounceMs?: number;
}

export function App({
  fetchFn = defaultFetchFn,
  nowMs = defaultNowMs,
  nowSecs = defaultNowSecs,
  storage,
  copyFn = copyToClipboard,
  detailDebounceMs = DEFAULT_DETAIL_DEBOUNCE_MS,
  astDebounceMs = DEFAULT_AST_DEBOUNCE_MS,
}: AppProps): ReactElement {
  const [theme, setTheme] = useState<ThemePreference>(() =>
    storage !== undefined ? loadTheme(storage) : loadTheme(),
  );
  const [splitRatio, setSplitRatio] = useState<number>(() =>
    storage !== undefined ? loadSplitRatio(storage) : loadSplitRatio(),
  );
  const [draft, setDraft] = useState<SearchFormDraft>(INITIAL_FORM_DRAFT);
  const [validationError, setValidationError] = useState<string | null>(null);
  const [searchState, dispatch] = useReducer(searchReducer, INITIAL_SEARCH_STATE);
  const [detailState, setDetailState] = useState<DetailLoadState>({ kind: "idle" });
  const [astOpen, setAstOpen] = useState(false);
  const [astState, setAstState] = useState<QueryAstState>({ kind: "empty" });

  const fetchFnRef = useRef(fetchFn);
  fetchFnRef.current = fetchFn;

  const nowMsRef = useRef(nowMs);
  nowMsRef.current = nowMs;

  const storageRef = useRef(storage);
  storageRef.current = storage;

  const astOpenRef = useRef(astOpen);
  astOpenRef.current = astOpen;

  const draftQueryRef = useRef(draft.q);
  draftQueryRef.current = draft.q;

  const searchAbortRef = useRef<AbortController | null>(null);
  const activeRunIdRef = useRef(0);
  const nextRunIdRef = useRef(1);

  const detailCacheRef = useRef<DetailCache>(new DetailCache());
  const detailAbortRef = useRef<AbortController | null>(null);
  const detailTimerRef = useRef<ReturnType<typeof setTimeout> | null>(null);
  const lookupSeqRef = useRef(0);

  const astAbortRef = useRef<AbortController | null>(null);
  const astTimerRef = useRef<ReturnType<typeof setTimeout> | null>(null);
  const astSeqRef = useRef(0);
  const astForceImmediateRef = useRef(false);

  useEffect(() => {
    applyTheme(theme);
    if (storageRef.current !== undefined) {
      saveTheme(theme, storageRef.current);
    } else {
      saveTheme(theme);
    }
  }, [theme]);

  useEffect(() => {
    return () => {
      activeRunIdRef.current = 0;
      if (searchAbortRef.current !== null) {
        searchAbortRef.current.abort();
        searchAbortRef.current = null;
      }
      lookupSeqRef.current += 1;
      if (detailTimerRef.current !== null) {
        clearTimeout(detailTimerRef.current);
        detailTimerRef.current = null;
      }
      if (detailAbortRef.current !== null) {
        detailAbortRef.current.abort();
        detailAbortRef.current = null;
      }
      astSeqRef.current += 1;
      if (astTimerRef.current !== null) {
        clearTimeout(astTimerRef.current);
        astTimerRef.current = null;
      }
      if (astAbortRef.current !== null) {
        astAbortRef.current.abort();
        astAbortRef.current = null;
      }
    };
  }, []);

  const selectedTorrent = useMemo(() => {
    if (searchState.selectedId === null) {
      return null;
    }
    return searchState.results.find((r) => r.torrent.id === searchState.selectedId)?.torrent ?? null;
  }, [searchState.results, searchState.selectedId]);

  const selectedTorrentRef = useRef<TorrentDto | null>(null);
  selectedTorrentRef.current = selectedTorrent;

  const cancelPendingDetailLookup = useCallback((): void => {
    if (detailTimerRef.current !== null) {
      clearTimeout(detailTimerRef.current);
      detailTimerRef.current = null;
    }
    if (detailAbortRef.current !== null) {
      detailAbortRef.current.abort();
      detailAbortRef.current = null;
    }
    lookupSeqRef.current += 1;
  }, []);

  const triggerDetailFetch = useCallback(
    (torrent: TorrentDto, bypassDebounce: boolean): void => {
      cancelPendingDetailLookup();
      const seq = lookupSeqRef.current;

      if (torrent.files !== undefined || torrent.files_unknown) {
        setDetailState({ kind: "loaded", torrent });
        return;
      }

      if (!isValidTorrentId(torrent.id)) {
        setDetailState({
          kind: "error",
          torrentId: torrent.id,
          error: { error: "Invalid torrent ID", code: "invalid_torrent_id" },
        });
        return;
      }

      const cached = detailCacheRef.current.get(torrent.id);
      if (cached !== undefined) {
        setDetailState({ kind: "loaded", torrent: cached });
        return;
      }

      setDetailState({ kind: "loading", torrentId: torrent.id });

      const runFetch = (): void => {
        if (seq !== lookupSeqRef.current) {
          return;
        }
        const controller = new AbortController();
        detailAbortRef.current = controller;
        void fetchTorrentDetailById(torrent.id, {
          fetchFn: fetchFnRef.current,
          signal: controller.signal,
        }).then((res) => {
          if (seq !== lookupSeqRef.current) {
            return;
          }
          if (detailAbortRef.current === controller) {
            detailAbortRef.current = null;
          }
          if (res.kind === "aborted") {
            return;
          }
          if (res.kind === "ok") {
            detailCacheRef.current.set(res.torrent);
            setDetailState({ kind: "loaded", torrent: res.torrent });
          } else {
            setDetailState({
              kind: "error",
              torrentId: torrent.id,
              error: res.error,
              ...(res.httpStatus !== undefined ? { httpStatus: res.httpStatus } : {}),
            });
          }
        });
      };

      if (bypassDebounce || detailDebounceMs <= 0) {
        runFetch();
      } else {
        detailTimerRef.current = setTimeout(() => {
          detailTimerRef.current = null;
          runFetch();
        }, detailDebounceMs);
      }
    },
    [cancelPendingDetailLookup, detailDebounceMs],
  );

  useEffect(() => {
    const torrent = selectedTorrentRef.current;
    if (torrent === null) {
      cancelPendingDetailLookup();
      setDetailState({ kind: "idle" });
      return;
    }
    triggerDetailFetch(torrent, false);
    return () => {
      cancelPendingDetailLookup();
    };
  }, [searchState.selectedId, cancelPendingDetailLookup, triggerDetailFetch]);

  const cancelPendingAstParse = useCallback((): void => {
    if (astTimerRef.current !== null) {
      clearTimeout(astTimerRef.current);
      astTimerRef.current = null;
    }
    if (astAbortRef.current !== null) {
      astAbortRef.current.abort();
      astAbortRef.current = null;
    }
    astSeqRef.current += 1;
  }, []);

  const triggerAstParse = useCallback(
    (query: string, bypassDebounce: boolean): void => {
      cancelPendingAstParse();
      const seq = astSeqRef.current;

      if (query.trim().length === 0) {
        setAstState({ kind: "empty" });
        return;
      }

      setAstState({ kind: "loading" });

      const runParse = (): void => {
        if (seq !== astSeqRef.current) {
          return;
        }
        const controller = new AbortController();
        astAbortRef.current = controller;
        void fetchParsedQuery(query, {
          fetchFn: fetchFnRef.current,
          signal: controller.signal,
        }).then((res) => {
          if (seq !== astSeqRef.current) {
            return;
          }
          if (astAbortRef.current === controller) {
            astAbortRef.current = null;
          }
          if (res.kind === "aborted") {
            return;
          }
          if (res.kind === "ok") {
            setAstState({ kind: "loaded", ast: res.ast });
          } else {
            setAstState({
              kind: "error",
              error: res.error,
              ...(res.httpStatus !== undefined ? { httpStatus: res.httpStatus } : {}),
            });
          }
        });
      };

      if (bypassDebounce || astDebounceMs <= 0) {
        runParse();
      } else {
        astTimerRef.current = setTimeout(() => {
          astTimerRef.current = null;
          runParse();
        }, astDebounceMs);
      }
    },
    [cancelPendingAstParse, astDebounceMs],
  );

  useEffect(() => {
    if (!astOpen) {
      astForceImmediateRef.current = false;
      cancelPendingAstParse();
      return;
    }
    const immediate = astForceImmediateRef.current;
    astForceImmediateRef.current = false;
    triggerAstParse(draft.q, immediate);
    return () => {
      cancelPendingAstParse();
    };
  }, [astOpen, draft.q, cancelPendingAstParse, triggerAstParse]);

  const executeSearch = useCallback(
    (params: SearchRequestParams): void => {
      if (searchAbortRef.current !== null) {
        searchAbortRef.current.abort();
      }
      cancelPendingDetailLookup();
      setDetailState({ kind: "idle" });

      if (
        astOpenRef.current &&
        !astForceImmediateRef.current &&
        draftQueryRef.current.trim().length > 0
      ) {
        triggerAstParse(draftQueryRef.current, true);
      }

      const controller = new AbortController();
      searchAbortRef.current = controller;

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
        if (searchAbortRef.current === controller) {
          searchAbortRef.current = null;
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
    },
    [cancelPendingDetailLookup, triggerAstParse],
  );

  const handleStop = useCallback((): void => {
    if (searchAbortRef.current !== null) {
      searchAbortRef.current.abort();
    }
  }, []);

  const handleSortChange = useCallback((nextSort: SortSpec): void => {
    dispatch({ type: "SET_SORT", sort: nextSort });
  }, []);

  const handleSelectTorrent = useCallback((id: number): void => {
    dispatch({ type: "SELECT_TORRENT", id });
  }, []);

  const handleRetryMode = useCallback(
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
      if (astOpenRef.current && draftQueryRef.current !== failedQuery.q) {
        astForceImmediateRef.current = true;
      }
      setDraft((prev) => ({
        q: failedQuery.q,
        mode: targetMode,
        limitInput: failedQuery.limit !== null ? String(failedQuery.limit) : prev.limitInput,
        unlimited: failedQuery.limit === null,
        includeFiles: failedQuery.includeFiles,
      }));
      setValidationError(null);
      executeSearch(retryParams);
    },
    [searchState.phase, executeSearch],
  );

  const handleRetryLinear = useCallback((): void => {
    handleRetryMode("linear");
  }, [handleRetryMode]);

  const handleRetryStream = useCallback((): void => {
    handleRetryMode("stream");
  }, [handleRetryMode]);

  const handleToggleAst = useCallback((): void => {
    setAstOpen((prev) => !prev);
  }, []);

  const handleRetryLookup = useCallback((): void => {
    if (selectedTorrentRef.current !== null) {
      triggerDetailFetch(selectedTorrentRef.current, true);
    }
  }, [triggerDetailFetch]);

  const handleRatioChange = useCallback((nextRatio: number): void => {
    const clamped =
      storageRef.current !== undefined
        ? saveSplitRatio(nextRatio, storageRef.current)
        : saveSplitRatio(nextRatio);
    setSplitRatio(clamped);
  }, []);

  return (
    <div className="app-shell">
      <SearchHeader
        draft={draft}
        onDraftChange={setDraft}
        onSubmitSearch={executeSearch}
        validationError={validationError}
        onValidationErrorChange={setValidationError}
        theme={theme}
        onThemeChange={setTheme}
        astOpen={astOpen}
        onToggleAst={handleToggleAst}
      />

      {astOpen && <QueryAstPanel state={astState} mode={draft.mode} />}

      <StatusSortBar
        phase={searchState.phase}
        resultsCount={searchState.results.length}
        sort={searchState.sort}
        onStop={handleStop}
        onSortChange={handleSortChange}
        onRetryLinear={handleRetryLinear}
        onRetryStream={handleRetryStream}
        nowMs={nowMs}
      />

      <SplitPane
        ratio={splitRatio}
        onRatioChange={handleRatioChange}
        left={
          <ResultListPane
            phase={searchState.phase}
            results={searchState.results}
            selectedId={searchState.selectedId}
            onSelect={handleSelectTorrent}
            copyFn={copyFn}
            nowSecs={nowSecs}
          />
        }
        right={
          <DetailsPane
            selectedTorrent={selectedTorrent}
            detailState={detailState}
            onRetryLookup={handleRetryLookup}
            copyFn={copyFn}
            nowSecs={nowSecs}
          />
        }
      />
    </div>
  );
}
