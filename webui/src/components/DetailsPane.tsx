import { useVirtualizer } from "@tanstack/react-virtual";
import { type ReactElement, useEffect, useMemo, useRef, useState } from "react";
import { primaryLookupHash } from "../api/torrentLookup";
import { type TorrentDto, isSafeMagnetUri } from "../api/types";
import type { DetailLoadState } from "../state/searchState";
import {
  activityTier,
  formatActivity,
  formatBytes,
  formatRelativeTime,
  formatUtcTimestamp,
} from "../utils/format";
import { useCopyFeedback } from "./useCopyFeedback";

const FILE_ROW_HEIGHT_PX = 32;

type FileSortField = "path" | "size";
type FileSortDir = "asc" | "desc";

export interface DetailsPaneProps {
  selectedTorrent: TorrentDto | null;
  detailState: DetailLoadState;
  onRetryLookup: () => void;
  copyFn: (text: string) => Promise<boolean>;
  nowSecs: () => number;
}

export function DetailsPane({
  selectedTorrent,
  detailState,
  onRetryLookup,
  copyFn,
  nowSecs,
}: DetailsPaneProps): ReactElement {
  const [fileFilter, setFileFilter] = useState("");
  const [fileSortField, setFileSortField] = useState<FileSortField>("path");
  const [fileSortDir, setFileSortDir] = useState<FileSortDir>("asc");
  const filesScrollRef = useRef<HTMLDivElement | null>(null);
  const copyFeedback = useCopyFeedback(copyFn);

  const selectedId = selectedTorrent?.id ?? null;
  useEffect(() => {
    setFileFilter("");
    setFileSortField("path");
    setFileSortDir("asc");
    if (filesScrollRef.current !== null) {
      filesScrollRef.current.scrollTop = 0;
    }
  }, [selectedId]);

  const effectiveTorrent =
    selectedTorrent !== null &&
    detailState.kind === "loaded" &&
    detailState.torrent.id === selectedTorrent.id
      ? detailState.torrent
      : selectedTorrent;

  const rawFiles = effectiveTorrent?.files;
  const filteredSortedFiles = useMemo(() => {
    if (rawFiles === undefined || rawFiles.length === 0) {
      return [];
    }
    const needle = fileFilter.trim().toLowerCase();
    const filtered =
      needle.length === 0
        ? [...rawFiles]
        : rawFiles.filter((f) => f.path.toLowerCase().includes(needle));

    const dirSign = fileSortDir === "asc" ? 1 : -1;
    filtered.sort((a, b) => {
      if (fileSortField === "size") {
        const diff = (a.size - b.size) * dirSign;
        if (diff !== 0) {
          return diff;
        }
      }
      const pa = a.path.toLowerCase();
      const pb = b.path.toLowerCase();
      if (pa < pb) return -1 * dirSign;
      if (pa > pb) return 1 * dirSign;
      return 0;
    });
    return filtered;
  }, [rawFiles, fileFilter, fileSortField, fileSortDir]);

  const fileVirtualizer = useVirtualizer({
    count: filteredSortedFiles.length,
    getScrollElement: () => filesScrollRef.current,
    estimateSize: () => FILE_ROW_HEIGHT_PX,
    overscan: 10,
    initialRect: { width: 480, height: 320 },
  });

  if (effectiveTorrent === null) {
    return (
      <div className="empty-state">
        Select a torrent to inspect metadata, swarm metrics, and files.
      </div>
    );
  }

  const now = nowSecs();
  const selectedHash = primaryLookupHash(effectiveTorrent);
  const getCopyLabel = (key: string, defaultLabel: string): string => {
    if (copyFeedback.activeKey !== key) {
      return defaultLabel;
    }
    return copyFeedback.status === "copied" ? "Copied" : "Copy failed";
  };

  const renderFileSection = (): ReactElement => {
    if (detailState.kind === "loading" && selectedHash !== null && detailState.hash === selectedHash) {
      return <div className="banner banner--info">Loading file list…</div>;
    }

    if (
      detailState.kind === "error" &&
      (detailState.hash === selectedHash || (detailState.hash === "" && selectedHash === null))
    ) {
      const isLookupUnavailable =
        detailState.error.code === "lookup_unavailable" || detailState.httpStatus === 501;
      return (
        <div className="details-card">
          <div className="banner banner--error" role="alert">
            <span>
              {detailState.httpStatus !== undefined && detailState.httpStatus > 0
                ? `HTTP ${detailState.httpStatus} `
                : ""}
              [{detailState.error.code}] {detailState.error.error}
            </span>
            <button type="button" className="btn-secondary btn-xs" onClick={onRetryLookup}>
              Retry
            </button>
          </div>
          {isLookupUnavailable && (
            <div className="banner banner--info">
              Point lookup is unavailable in search-only mode. Enable <code>include_files</code> and
              re-run the search to inspect file lists.
            </div>
          )}
        </div>
      );
    }

    if (effectiveTorrent.files_unknown) {
      return <div className="banner banner--info">File list unavailable</div>;
    }

    const files = effectiveTorrent.files;
    if (files === undefined) {
      return <div className="banner banner--info">File list not loaded.</div>;
    }

    // Single-file torrent representation in bt-store: files is empty, file_count === 1, !files_truncated.
    if (files.length === 0 && effectiveTorrent.file_count === 1 && !effectiveTorrent.files_truncated) {
      return (
        <div className="details-card">
          <div className="files-toolbar">
            <span className="badge-single-file">Single-file torrent</span>
          </div>
          <div className="file-row file-row--static">
            <span className="file-path" title={effectiveTorrent.name}>
              {effectiveTorrent.name}
            </span>
            <span className="file-size mono-num">{formatBytes(effectiveTorrent.total_size)}</span>
          </div>
        </div>
      );
    }

    const truncationBanner = effectiveTorrent.files_truncated ? (
      <div className="banner banner--warn">
        {files.length === 0
          ? `File list truncated (0 stored files out of ${effectiveTorrent.file_count} total)`
          : `Showing top ${files.length} largest files out of ${effectiveTorrent.file_count} total`}
      </div>
    ) : null;

    if (files.length === 0) {
      return (
        <div className="details-card">
          {truncationBanner}
          {!effectiveTorrent.files_truncated && (
            <div className="banner banner--info">No files recorded.</div>
          )}
        </div>
      );
    }

    const virtualFiles = fileVirtualizer.getVirtualItems();

    return (
      <div className="details-card">
        {truncationBanner}

        <div className="files-toolbar">
          <input
            type="search"
            aria-label="Filter files"
            className="file-filter-input"
            placeholder="Filter files by path…"
            value={fileFilter}
            onChange={(e) => setFileFilter(e.target.value)}
          />

          <select
            aria-label="Sort files by"
            className="select-control"
            value={fileSortField}
            onChange={(e) => {
              const nextField = e.target.value as FileSortField;
              setFileSortField(nextField);
              setFileSortDir(nextField === "size" ? "desc" : "asc");
            }}
          >
            <option value="path">Path</option>
            <option value="size">Size</option>
          </select>

          <button
            type="button"
            className="btn-secondary btn-xs mono-num"
            aria-label="File sort direction"
            onClick={() => setFileSortDir((prev) => (prev === "asc" ? "desc" : "asc"))}
          >
            {fileSortDir === "asc" ? "↑ Asc" : "↓ Desc"}
          </button>
        </div>

        {filteredSortedFiles.length === 0 ? (
          <div className="banner banner--info">No files match filter.</div>
        ) : (
          <div ref={filesScrollRef} className="files-scroll" aria-label="Torrent files">
            <div
              className="files-inner"
              style={{ height: `${fileVirtualizer.getTotalSize()}px` }}
            >
              {virtualFiles.map((virtualRow) => {
                const file = filteredSortedFiles[virtualRow.index];
                if (file === undefined) {
                  return null;
                }
                return (
                  <div
                    key={`${virtualRow.index}:${file.path}`}
                    className="file-row"
                    style={{ transform: `translateY(${virtualRow.start}px)` }}
                  >
                    <span className="file-path" title={file.path}>
                      {file.path}
                    </span>
                    <span className="file-size mono-num">{formatBytes(file.size)}</span>
                  </div>
                );
              })}
            </div>
          </div>
        )}
      </div>
    );
  };

  const tier =
    effectiveTorrent.stats !== undefined
      ? activityTier(
          effectiveTorrent.stats.recent_activity_milli,
          effectiveTorrent.stats.last_seen_at,
          now,
        )
      : "none";

  return (
    <div className="details-pane">
      <div className="details-header">
        <h2 className="details-title">{effectiveTorrent.name}</h2>
        <div className="details-actions">
          {isSafeMagnetUri(effectiveTorrent.magnet) && (
            <a href={effectiveTorrent.magnet} className="action-link action-link--prominent">
              Open Magnet
            </a>
          )}
          <button
            type="button"
            className="btn-secondary"
            onClick={() =>
              void copyFeedback.triggerCopy(
                `detail-magnet-${effectiveTorrent.id}`,
                effectiveTorrent.magnet,
              )
            }
          >
            {getCopyLabel(`detail-magnet-${effectiveTorrent.id}`, "Copy Magnet")}
          </button>
          {effectiveTorrent.private && <span className="badge-private">Private</span>}
        </div>
      </div>

      <section className="details-card" aria-label="Torrent metadata">
        <h3 className="section-heading">Metadata</h3>
        <div className="meta-grid">
          <span className="meta-label">Size</span>
          <span className="meta-value mono-num">
            {formatBytes(effectiveTorrent.total_size)} ({effectiveTorrent.total_size} B)
          </span>

          <span className="meta-label">Files</span>
          <span className="meta-value mono-num">{effectiveTorrent.file_count}</span>

          <span className="meta-label">Discovered</span>
          <span className="meta-value mono-num">
            {formatUtcTimestamp(effectiveTorrent.discovered_at)} (
            {formatRelativeTime(effectiveTorrent.discovered_at, now)})
          </span>

          {effectiveTorrent.source !== null && (
            <>
              <span className="meta-label">Source</span>
              <span className="meta-value mono-num">{effectiveTorrent.source}</span>
            </>
          )}

          <span className="meta-label">ID</span>
          <span className="meta-value mono-num">{effectiveTorrent.id}</span>

          {effectiveTorrent.v1_hash !== null && (
            <>
              <span className="meta-label">v1 Hash</span>
              <div className="hash-row">
                <code className="hash-code">{effectiveTorrent.v1_hash}</code>
                <button
                  type="button"
                  className="btn-ghost btn-xs"
                  onClick={() =>
                    void copyFeedback.triggerCopy(
                      `detail-v1-${effectiveTorrent.id}`,
                      effectiveTorrent.v1_hash!,
                    )
                  }
                >
                  {getCopyLabel(`detail-v1-${effectiveTorrent.id}`, "Copy")}
                </button>
              </div>
            </>
          )}

          {effectiveTorrent.v2_hash !== null && (
            <>
              <span className="meta-label">v2 Hash</span>
              <div className="hash-row">
                <code className="hash-code">{effectiveTorrent.v2_hash}</code>
                <button
                  type="button"
                  className="btn-ghost btn-xs"
                  onClick={() =>
                    void copyFeedback.triggerCopy(
                      `detail-v2-${effectiveTorrent.id}`,
                      effectiveTorrent.v2_hash!,
                    )
                  }
                >
                  {getCopyLabel(`detail-v2-${effectiveTorrent.id}`, "Copy")}
                </button>
              </div>
            </>
          )}
        </div>
      </section>

      <section className="details-card" aria-label="Swarm statistics">
        <h3 className="section-heading">Swarm Activity</h3>
        {effectiveTorrent.stats !== undefined ? (
          <div className="meta-grid">
            <span className="meta-label">Recent Activity</span>
            <span className="meta-value mono-num">
              <span className={`activity-pill activity-pill--${tier}`}>
                {formatActivity(effectiveTorrent.stats.recent_activity_milli)} ({tier})
              </span>{" "}
              <span className="swarm-muted">
                Decayed passive DHT activity (1.0 = 1 recent hit)
              </span>
            </span>

            <span className="meta-label">Last Seen</span>
            <span className="meta-value mono-num">
              {formatRelativeTime(effectiveTorrent.stats.last_seen_at, now)} (
              {formatUtcTimestamp(effectiveTorrent.stats.last_seen_at)})
            </span>

            <span className="meta-label">Passive Hits</span>
            <span className="meta-value mono-num">{effectiveTorrent.stats.passive_hits_total}</span>

            <span className="meta-label">Discovery Peers</span>
            <span className="meta-value mono-num">{effectiveTorrent.stats.discovery_peers}</span>
          </div>
        ) : (
          <div className="swarm-muted">No swarm statistics recorded</div>
        )}
      </section>

      <section aria-label="File list">
        <h3 className="section-heading">Files</h3>
        {renderFileSection()}
      </section>
    </div>
  );
}
