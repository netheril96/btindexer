import { type ReactElement, useCallback, useEffect, useRef, useState } from "react";
import type { FetchLike, SearchRequestParams } from "./api/types";
import { DetailsPane } from "./components/DetailsPane";
import { QueryAstPanel } from "./components/QueryAstPanel";
import { ResultListPane } from "./components/ResultListPane";
import {
  INITIAL_FORM_DRAFT,
  type SearchFormDraft,
  SearchHeader,
} from "./components/SearchHeader";
import { SplitPane } from "./components/SplitPane";
import { StatusSortBar } from "./components/StatusSortBar";
import { DEFAULT_AST_DEBOUNCE_MS, useQueryAst } from "./hooks/useQueryAst";
import { useSearchStream } from "./hooks/useSearchStream";
import { DEFAULT_DETAIL_DEBOUNCE_MS, useTorrentDetail } from "./hooks/useTorrentDetail";
import {
  type StorageLike,
  type ThemePreference,
  applyTheme,
  loadSplitRatio,
  loadTheme,
  saveSplitRatio,
  saveTheme,
} from "./state/preferences";
import { copyToClipboard } from "./utils/clipboard";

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

  const storageRef = useRef(storage);
  storageRef.current = storage;

  useEffect(() => {
    applyTheme(theme);
    if (storageRef.current !== undefined) {
      saveTheme(theme, storageRef.current);
    } else {
      saveTheme(theme);
    }
  }, [theme]);

  const { astOpen, astState, toggleAst, refreshAstOnSubmit, prepareAstRetry } = useQueryAst({
    query: draft.q,
    fetchFn,
    astDebounceMs,
  });

  const resetDetailRef = useRef<() => void>(() => {});

  const handleBeforeStartSearch = useCallback((): void => {
    resetDetailRef.current();
    refreshAstOnSubmit();
  }, [refreshAstOnSubmit]);

  const handleRetrySearch = useCallback(
    (retryParams: SearchRequestParams): void => {
      prepareAstRetry(retryParams.q);
      setDraft((prev) => ({
        q: retryParams.q,
        mode: retryParams.mode,
        limitInput: retryParams.limit !== null ? String(retryParams.limit) : prev.limitInput,
        unlimited: retryParams.limit === null,
        includeFiles: retryParams.includeFiles,
      }));
      setValidationError(null);
    },
    [prepareAstRetry],
  );

  const {
    searchState,
    selectedTorrent,
    executeSearch,
    stopSearch,
    handleSortChange,
    handleSelectTorrent,
    handleRetryLinear,
    handleRetryStream,
  } = useSearchStream({
    fetchFn,
    nowMs,
    onBeforeStartSearch: handleBeforeStartSearch,
    onRetrySearch: handleRetrySearch,
  });

  const { detailState, resetDetail, retryDetailLookup } = useTorrentDetail({
    selectedId: searchState.selectedId,
    selectedTorrent,
    fetchFn,
    detailDebounceMs,
  });
  resetDetailRef.current = resetDetail;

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
        onToggleAst={toggleAst}
      />

      {astOpen && <QueryAstPanel state={astState} mode={draft.mode} />}

      <StatusSortBar
        phase={searchState.phase}
        resultsCount={searchState.results.length}
        sort={searchState.sort}
        onStop={stopSearch}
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
            onRetryLookup={retryDetailLookup}
            copyFn={copyFn}
            nowSecs={nowSecs}
          />
        }
      />
    </div>
  );
}
