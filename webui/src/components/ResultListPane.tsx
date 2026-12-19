import { useVirtualizer } from "@tanstack/react-virtual";
import { type ReactElement, useEffect, useRef } from "react";
import { isSafeMagnetUri } from "../api/types";
import type { SearchPhase } from "../state/searchState";
import type { IndexedTorrent } from "../state/sort";
import { isEditableEventTarget } from "../utils/dom";
import {
  activityTier,
  formatActivity,
  formatBytes,
  formatCompactDate,
  formatRelativeTime,
  formatUtcTimestamp,
} from "../utils/format";
import { useCopyFeedback } from "./useCopyFeedback";

const ROW_HEIGHT_PX = 64;

export interface ResultListPaneProps {
  phase: SearchPhase;
  results: readonly IndexedTorrent[];
  selectedId: number | null;
  onSelect: (id: number) => void;
  copyFn: (text: string) => Promise<boolean>;
  nowSecs: () => number;
}

export function ResultListPane({
  phase,
  results,
  selectedId,
  onSelect,
  copyFn,
  nowSecs,
}: ResultListPaneProps): ReactElement {
  const scrollParentRef = useRef<HTMLDivElement | null>(null);
  const copyFeedback = useCopyFeedback(copyFn);

  const virtualizer = useVirtualizer({
    count: results.length,
    getScrollElement: () => scrollParentRef.current,
    estimateSize: () => ROW_HEIGHT_PX,
    overscan: 10,
    initialRect: { width: 640, height: 640 },
  });

  useEffect(() => {
    const handleKeyDown = (event: KeyboardEvent): void => {
      if (event.key !== "ArrowDown" && event.key !== "ArrowUp") {
        return;
      }
      if (event.ctrlKey || event.metaKey || event.altKey || event.shiftKey) {
        return;
      }
      if (isEditableEventTarget(event.target) || results.length === 0) {
        return;
      }
      event.preventDefault();
      const currentIdx =
        selectedId === null ? -1 : results.findIndex((item) => item.torrent.id === selectedId);

      let nextIdx: number;
      if (event.key === "ArrowDown") {
        nextIdx = currentIdx === -1 ? 0 : Math.min(results.length - 1, currentIdx + 1);
      } else {
        nextIdx = currentIdx === -1 ? results.length - 1 : Math.max(0, currentIdx - 1);
      }

      const targetItem = results[nextIdx];
      if (targetItem !== undefined) {
        onSelect(targetItem.torrent.id);
        virtualizer.scrollToIndex(nextIdx, { align: "auto" });
      }
    };

    window.addEventListener("keydown", handleKeyDown);
    return () => window.removeEventListener("keydown", handleKeyDown);
  }, [results, selectedId, onSelect, virtualizer]);

  if (results.length === 0) {
    if (phase.kind === "idle") {
      return (
        <div className="empty-state">
          Enter a boolean search query above to stream indexed torrents.
        </div>
      );
    }
    if (phase.kind === "completed") {
      const emptyMessage =
        phase.termination === "stopped"
          ? "Search stopped with 0 results."
          : phase.termination === "stream_error"
            ? "Search stream was interrupted before any results arrived."
            : "No matching torrents found.";
      return <div className="empty-state">{emptyMessage}</div>;
    }
    if (phase.kind === "error") {
      return <div className="empty-state">Search did not return results due to an error.</div>;
    }
  }

  const now = nowSecs();
  const virtualItems = virtualizer.getVirtualItems();

  return (
    <div
      ref={scrollParentRef}
      className="result-list-scroll"
      role="listbox"
      aria-label="Search results"
    >
      <div
        className="result-list-inner"
        style={{ height: `${virtualizer.getTotalSize()}px` }}
      >
        {virtualItems.map((virtualRow) => {
          const item = results[virtualRow.index];
          if (item === undefined) {
            return null;
          }
          const { torrent } = item;
          const isSelected = selectedId === torrent.id;
          const copyKey = `magnet-${torrent.id}`;
          const copyLabel =
            copyFeedback.activeKey === copyKey
              ? copyFeedback.status === "copied"
                ? "Copied"
                : "Copy failed"
              : "Copy Magnet";

          return (
            <div
              key={torrent.id}
              role="option"
              aria-selected={isSelected}
              className={`result-row${isSelected ? " result-row--selected" : ""}`}
              style={{ transform: `translateY(${virtualRow.start}px)` }}
              onClick={() => onSelect(torrent.id)}
            >
              <div className="result-row__line1">
                <span className="result-name" title={torrent.name}>
                  {torrent.name}
                </span>

                <div className="result-actions" onClick={(e) => e.stopPropagation()}>
                  {isSafeMagnetUri(torrent.magnet) && (
                    <a
                      href={torrent.magnet}
                      className="action-link"
                      title="Open magnet link"
                      onClick={(e) => e.stopPropagation()}
                    >
                      Magnet
                    </a>
                  )}
                  <button
                    type="button"
                    className="btn-ghost btn-xs"
                    onClick={(e) => {
                      e.stopPropagation();
                      void copyFeedback.triggerCopy(copyKey, torrent.magnet);
                    }}
                  >
                    {copyLabel}
                  </button>
                </div>
              </div>

              <div className="result-row__line2">
                <span className="result-meta-left mono-num">
                  {formatBytes(torrent.total_size)} · {torrent.file_count}{" "}
                  {torrent.file_count === 1 ? "file" : "files"} ·{" "}
                  {formatCompactDate(torrent.discovered_at)}
                </span>

                {torrent.stats !== undefined ? (
                  <span className="swarm-strip mono-num">
                    <span
                      className={`activity-pill activity-pill--${activityTier(
                        torrent.stats.recent_activity_milli,
                        torrent.stats.last_seen_at,
                        now,
                      )}`}
                      title="Time-decayed recent passive DHT activity"
                    >
                      Act {formatActivity(torrent.stats.recent_activity_milli)}
                    </span>
                    <span title={formatUtcTimestamp(torrent.stats.last_seen_at)}>
                      {formatRelativeTime(torrent.stats.last_seen_at, now)}
                    </span>
                    <span title="Cumulative passive DHT hits">
                      {torrent.stats.passive_hits_total} hits
                    </span>
                    <span title="Unique peers observed at discovery">
                      {torrent.stats.discovery_peers} peers
                    </span>
                  </span>
                ) : (
                  <span className="swarm-muted">No swarm stats</span>
                )}
              </div>
            </div>
          );
        })}
      </div>
    </div>
  );
}
