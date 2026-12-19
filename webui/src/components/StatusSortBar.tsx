import { type ReactElement, useEffect, useState } from "react";
import { type SearchPhase, canSort } from "../state/searchState";
import {
  type SortField,
  type SortSpec,
  defaultDirectionForField,
} from "../state/sort";

const UNLIMITED_SOFT_WARNING_THRESHOLD = 100_000;
const SORT_DISABLED_TOOLTIP = "Available once streaming finishes or is stopped";

const SORT_FIELD_OPTIONS: ReadonlyArray<{ value: SortField; label: string }> = [
  { value: "default", label: "Default / Relevance" },
  { value: "recent_activity", label: "Activity" },
  { value: "last_seen", label: "Last Seen" },
  { value: "passive_hits", label: "Passive Hits" },
  { value: "discovery_peers", label: "Discovery Peers" },
  { value: "total_size", label: "Size" },
  { value: "file_count", label: "Files" },
  { value: "discovered_at", label: "Discovered" },
  { value: "name", label: "Name" },
  { value: "id", label: "ID" },
];

function formatResultCount(count: number): string {
  return `${count} ${count === 1 ? "result" : "results"}`;
}

export interface StatusSortBarProps {
  phase: SearchPhase;
  resultsCount: number;
  sort: SortSpec;
  onStop: () => void;
  onSortChange: (next: SortSpec) => void;
  onRetryLinear: () => void;
  onRetryStream: () => void;
  nowMs: () => number;
}

export function StatusSortBar({
  phase,
  resultsCount,
  sort,
  onStop,
  onSortChange,
  onRetryLinear,
  onRetryStream,
  nowMs,
}: StatusSortBarProps): ReactElement {
  const [tickMs, setTickMs] = useState<number>(() => nowMs());
  const streamingRunId = phase.kind === "streaming" ? phase.runId : null;
  const streamingStartedAtMs = phase.kind === "streaming" ? phase.startedAtMs : null;

  useEffect(() => {
    if (streamingRunId === null || streamingStartedAtMs === null) {
      return;
    }
    setTickMs(nowMs());
    const id = setInterval(() => {
      setTickMs(nowMs());
    }, 100);
    return () => clearInterval(id);
  }, [streamingRunId, streamingStartedAtMs, nowMs]);

  const sortEnabled = canSort(phase);
  const sortTitle = sortEnabled ? undefined : SORT_DISABLED_TOOLTIP;
  const malformedCount =
    phase.kind === "streaming" || phase.kind === "completed" ? phase.malformedLineCount : 0;

  const canRetryLinear =
    phase.kind === "error" &&
    (phase.error.code === "unindexable_query" || phase.error.code === "search_index_disabled");
  const canRetryStream =
    phase.kind === "error" && phase.error.code === "unsupported_in_linear_mode";

  const showUnlimitedSoftWarning =
    phase.kind === "streaming" &&
    phase.query.limit === null &&
    resultsCount > UNLIMITED_SOFT_WARNING_THRESHOLD;

  const renderStatusLeft = (): ReactElement => {
    switch (phase.kind) {
      case "idle":
        return <span className="status-text">Ready</span>;

      case "streaming": {
        const elapsedSec = Math.max(0, (tickMs - phase.startedAtMs) / 1000);
        return (
          <>
            <span className="status-dot status-dot--streaming" aria-hidden="true" />
            <span className="status-text mono-num">
              Streaming… {formatResultCount(resultsCount)} ({elapsedSec.toFixed(1)}s)
            </span>
            <button type="button" className="btn-danger btn-xs" onClick={onStop}>
              Stop
            </button>
          </>
        );
      }

      case "completed": {
        const elapsedSec = (phase.elapsedMs / 1000).toFixed(2);
        if (phase.termination === "stopped") {
          return (
            <>
              <span className="status-dot status-dot--stopped" aria-hidden="true" />
              <span className="status-text mono-num">
                Stopped at {formatResultCount(resultsCount)} ({elapsedSec}s)
              </span>
            </>
          );
        }
        if (phase.termination === "stream_error") {
          return (
            <>
              <span className="status-dot status-dot--error" aria-hidden="true" />
              <span className="status-text mono-num">
                Interrupted at {formatResultCount(resultsCount)} ({elapsedSec}s)
              </span>
            </>
          );
        }
        const limitReached =
          phase.query.limit !== null && resultsCount >= phase.query.limit;
        return (
          <>
            <span className="status-dot status-dot--ok" aria-hidden="true" />
            <span className="status-text mono-num">
              {formatResultCount(resultsCount)}
              {limitReached ? " (limit reached)" : ""} ({elapsedSec}s)
            </span>
          </>
        );
      }

      case "error":
        return (
          <>
            <span className="status-dot status-dot--error" aria-hidden="true" />
            <span className="status-text">Search failed</span>
          </>
        );
    }
  };

  return (
    <section className="status-sort-bar" aria-label="Search status and sort controls">
      <div className="status-sort-row">
        <div className="status-group" aria-live="polite">
          {renderStatusLeft()}
          {malformedCount > 0 && (
            <span className="badge-private mono-num">
              {malformedCount} malformed {malformedCount === 1 ? "line" : "lines"} skipped
            </span>
          )}
        </div>

        <div className="sort-group">
          <label className="field-label-inline">
            <span>Sort</span>
            <select
              aria-label="Sort by"
              className="select-control"
              disabled={!sortEnabled}
              title={sortTitle}
              value={sort.field}
              onChange={(e) => {
                const nextField = e.target.value as SortField;
                onSortChange({
                  field: nextField,
                  direction: defaultDirectionForField(nextField),
                });
              }}
            >
              {SORT_FIELD_OPTIONS.map((opt) => (
                <option key={opt.value} value={opt.value}>
                  {opt.label}
                </option>
              ))}
            </select>
          </label>

          <button
            type="button"
            className="btn-secondary btn-xs mono-num"
            aria-label="Sort direction"
            disabled={!sortEnabled}
            title={sortTitle}
            onClick={() =>
              onSortChange({
                field: sort.field,
                direction: sort.direction === "asc" ? "desc" : "asc",
              })
            }
          >
            {sort.direction === "asc" ? "↑ Asc" : "↓ Desc"}
          </button>
        </div>
      </div>

      {showUnlimitedSoftWarning && (
        <div className="banner banner--warn" role="status">
          <span>
            Over 100,000 results received in unlimited mode. Consider pressing Stop if you already
            see what you need.
          </span>
        </div>
      )}

      {phase.kind === "completed" && phase.termination === "stream_error" && (
        <div className="banner banner--warn" role="alert">
          <span>
            Stream interrupted ({phase.warning?.code ?? "stream_error"}):{" "}
            {phase.warning?.error ?? "search stream failed"}. Partial results above were preserved.
          </span>
        </div>
      )}

      {phase.kind === "error" && (
        <div className="banner banner--error" role="alert">
          <span>
            {phase.httpStatus !== undefined && phase.httpStatus > 0
              ? `HTTP ${phase.httpStatus} `
              : ""}
            [{phase.error.code}] {phase.error.error}
          </span>
          {canRetryLinear && (
            <button type="button" className="btn-secondary btn-xs" onClick={onRetryLinear}>
              Retry in linear mode
            </button>
          )}
          {canRetryStream && (
            <button type="button" className="btn-secondary btn-xs" onClick={onRetryStream}>
              Retry in stream mode
            </button>
          )}
        </div>
      )}
    </section>
  );
}
