import { useCallback, useEffect, useRef, useState } from "react";
import { DetailCache, fetchTorrentDetailById } from "../api/torrentLookup";
import { type FetchLike, type TorrentDto, isValidTorrentId } from "../api/types";
import type { DetailLoadState } from "../state/searchState";

export const DEFAULT_DETAIL_DEBOUNCE_MS = 80;

const defaultFetchFn: FetchLike = (input, init) => fetch(input, init);

export interface UseTorrentDetailOptions {
  selectedId: number | null;
  selectedTorrent: TorrentDto | null;
  fetchFn?: FetchLike;
  detailDebounceMs?: number;
}

export interface UseTorrentDetailResult {
  detailState: DetailLoadState;
  resetDetail: () => void;
  retryDetailLookup: () => void;
}

/**
 * Manages debounced torrent detail lookups with a lazily initialized DetailCache,
 * stale-response sequence guards, and abort cleanup on selection/search changes or unmount.
 */
export function useTorrentDetail({
  selectedId,
  selectedTorrent,
  fetchFn = defaultFetchFn,
  detailDebounceMs = DEFAULT_DETAIL_DEBOUNCE_MS,
}: UseTorrentDetailOptions): UseTorrentDetailResult {
  const [detailState, setDetailState] = useState<DetailLoadState>({ kind: "idle" });
  const [detailCache] = useState(() => new DetailCache());

  const fetchFnRef = useRef(fetchFn);
  fetchFnRef.current = fetchFn;

  const selectedTorrentRef = useRef<TorrentDto | null>(null);
  selectedTorrentRef.current = selectedTorrent;

  const detailAbortRef = useRef<AbortController | null>(null);
  const detailTimerRef = useRef<ReturnType<typeof setTimeout> | null>(null);
  const detailSeqRef = useRef(0);

  const cancelPendingDetailLookup = useCallback((): void => {
    if (detailTimerRef.current !== null) {
      clearTimeout(detailTimerRef.current);
      detailTimerRef.current = null;
    }
    if (detailAbortRef.current !== null) {
      detailAbortRef.current.abort();
      detailAbortRef.current = null;
    }
    detailSeqRef.current += 1;
  }, []);

  useEffect(() => cancelPendingDetailLookup, [cancelPendingDetailLookup]);

  const triggerDetailFetch = useCallback(
    (torrent: TorrentDto, bypassDebounce: boolean): void => {
      cancelPendingDetailLookup();
      const seq = detailSeqRef.current;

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

      const cached = detailCache.get(torrent.id);
      if (cached !== undefined) {
        setDetailState({ kind: "loaded", torrent: cached });
        return;
      }

      setDetailState({ kind: "loading", torrentId: torrent.id });

      const runFetch = (): void => {
        if (seq !== detailSeqRef.current) {
          return;
        }
        const controller = new AbortController();
        detailAbortRef.current = controller;
        void fetchTorrentDetailById(torrent.id, {
          fetchFn: fetchFnRef.current,
          signal: controller.signal,
        }).then((res) => {
          if (seq !== detailSeqRef.current) {
            return;
          }
          if (detailAbortRef.current === controller) {
            detailAbortRef.current = null;
          }
          if (res.kind === "aborted") {
            return;
          }
          if (res.kind === "ok") {
            detailCache.set(res.torrent);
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
    [cancelPendingDetailLookup, detailCache, detailDebounceMs],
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
  }, [selectedId, cancelPendingDetailLookup, triggerDetailFetch]);

  const resetDetail = useCallback((): void => {
    cancelPendingDetailLookup();
    setDetailState({ kind: "idle" });
  }, [cancelPendingDetailLookup]);

  const retryDetailLookup = useCallback((): void => {
    if (selectedTorrentRef.current !== null) {
      triggerDetailFetch(selectedTorrentRef.current, true);
    }
  }, [triggerDetailFetch]);

  return {
    detailState,
    resetDetail,
    retryDetailLookup,
  };
}
