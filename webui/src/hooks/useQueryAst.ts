import { useCallback, useEffect, useRef, useState } from "react";
import { fetchParsedQuery } from "../api/queryParse";
import type { FetchLike } from "../api/types";
import type { QueryAstState } from "../components/QueryAstPanel";

export const DEFAULT_AST_DEBOUNCE_MS = 200;

const defaultFetchFn: FetchLike = (input, init) => fetch(input, init);

export interface UseQueryAstOptions {
  query: string;
  fetchFn?: FetchLike;
  astDebounceMs?: number;
}

export interface UseQueryAstResult {
  astOpen: boolean;
  astState: QueryAstState;
  toggleAst: () => void;
  refreshAstOnSubmit: () => void;
  prepareAstRetry: (retryQuery: string) => void;
}

/**
 * Manages the Query AST inspector panel state, debounced live query parsing,
 * immediate refresh on submit/retry without duplicate fetches, and abort cleanup.
 */
export function useQueryAst({
  query,
  fetchFn = defaultFetchFn,
  astDebounceMs = DEFAULT_AST_DEBOUNCE_MS,
}: UseQueryAstOptions): UseQueryAstResult {
  const [astOpen, setAstOpen] = useState(false);
  const [astState, setAstState] = useState<QueryAstState>({ kind: "empty" });

  const fetchFnRef = useRef(fetchFn);
  fetchFnRef.current = fetchFn;

  const astOpenRef = useRef(astOpen);
  astOpenRef.current = astOpen;

  const queryRef = useRef(query);
  queryRef.current = query;

  const astAbortRef = useRef<AbortController | null>(null);
  const astTimerRef = useRef<ReturnType<typeof setTimeout> | null>(null);
  const astSeqRef = useRef(0);
  const astForceImmediateRef = useRef(false);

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

  useEffect(() => cancelPendingAstParse, [cancelPendingAstParse]);

  const triggerAstParse = useCallback(
    (targetQuery: string, bypassDebounce: boolean): void => {
      cancelPendingAstParse();
      const seq = astSeqRef.current;

      if (targetQuery.trim().length === 0) {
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
        void fetchParsedQuery(targetQuery, {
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
    triggerAstParse(query, immediate);
    return () => {
      cancelPendingAstParse();
    };
  }, [astOpen, query, cancelPendingAstParse, triggerAstParse]);

  const toggleAst = useCallback((): void => {
    setAstOpen((prev) => !prev);
  }, []);

  const refreshAstOnSubmit = useCallback((): void => {
    if (
      astOpenRef.current &&
      !astForceImmediateRef.current &&
      queryRef.current.trim().length > 0
    ) {
      triggerAstParse(queryRef.current, true);
    }
  }, [triggerAstParse]);

  const prepareAstRetry = useCallback((retryQuery: string): void => {
    if (astOpenRef.current && queryRef.current !== retryQuery) {
      astForceImmediateRef.current = true;
    }
  }, []);

  return {
    astOpen,
    astState,
    toggleAst,
    refreshAstOnSubmit,
    prepareAstRetry,
  };
}
