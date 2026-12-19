import { type FormEvent, type ReactElement, useEffect, useRef, useState } from "react";
import { type SearchMode, type SearchRequestParams, parseLimitInput } from "../api/types";
import type { ThemePreference } from "../state/preferences";
import { isEditableEventTarget } from "../utils/dom";
import { QUERY_AST_PANEL_ID } from "./QueryAstPanel";

export const QUERY_HELP_PANEL_ID = "query-syntax-help-panel";

export const DEFAULT_LIMIT_INPUT = "200";

export interface SearchFormDraft {
  q: string;
  mode: SearchMode;
  limitInput: string;
  unlimited: boolean;
  includeFiles: boolean;
}

export const INITIAL_FORM_DRAFT: SearchFormDraft = {
  q: "",
  mode: "stream",
  limitInput: DEFAULT_LIMIT_INPUT,
  unlimited: false,
  includeFiles: false,
};

const MODE_DESCRIPTIONS: Record<SearchMode, string> = {
  stream: "Unranked live NDJSON stream from Tantivy index",
  ranked: "BM25 relevance top-K search (always bounded)",
  linear: "Case-insensitive literal substring scan over metadata DB",
};

/** Validates a form draft into a compile-time safe `SearchRequestParams` union. */
export function buildSearchParamsFromDraft(
  draft: SearchFormDraft,
): { ok: true; params: SearchRequestParams } | { ok: false; error: string } {
  const q = draft.q.trim();
  if (q.length === 0) {
    return { ok: false, error: "Enter a search query." };
  }

  if (draft.mode === "ranked") {
    const limit = parseLimitInput(draft.limitInput);
    if (limit === null) {
      return { ok: false, error: "Limit must be a positive integer." };
    }
    return {
      ok: true,
      params: { q, mode: "ranked", limit, includeFiles: draft.includeFiles },
    };
  }

  if (draft.unlimited) {
    return {
      ok: true,
      params: { q, mode: draft.mode, limit: null, includeFiles: draft.includeFiles },
    };
  }

  const limit = parseLimitInput(draft.limitInput);
  if (limit === null) {
    return { ok: false, error: "Limit must be a positive integer." };
  }
  return {
    ok: true,
    params: { q, mode: draft.mode, limit, includeFiles: draft.includeFiles },
  };
}

export interface SearchHeaderProps {
  draft: SearchFormDraft;
  onDraftChange: (next: SearchFormDraft) => void;
  onSubmitSearch: (params: SearchRequestParams) => void;
  validationError: string | null;
  onValidationErrorChange: (error: string | null) => void;
  theme: ThemePreference;
  onThemeChange: (next: ThemePreference) => void;
  astOpen: boolean;
  onToggleAst: () => void;
}

export function SearchHeader({
  draft,
  onDraftChange,
  onSubmitSearch,
  validationError,
  onValidationErrorChange,
  theme,
  onThemeChange,
  astOpen,
  onToggleAst,
}: SearchHeaderProps): ReactElement {
  const [helpOpen, setHelpOpen] = useState(false);
  const queryInputRef = useRef<HTMLInputElement | null>(null);

  useEffect(() => {
    const handleKeyDown = (event: KeyboardEvent): void => {
      if (event.key !== "/" || event.ctrlKey || event.metaKey || event.altKey) {
        return;
      }
      if (isEditableEventTarget(event.target)) {
        return;
      }
      event.preventDefault();
      queryInputRef.current?.focus();
    };

    window.addEventListener("keydown", handleKeyDown);
    return () => window.removeEventListener("keydown", handleKeyDown);
  }, []);

  const handleSubmit = (event: FormEvent<HTMLFormElement>): void => {
    event.preventDefault();
    const built = buildSearchParamsFromDraft(draft);
    if (!built.ok) {
      onValidationErrorChange(built.error);
      return;
    }
    onValidationErrorChange(null);
    onSubmitSearch(built.params);
  };

  const handleModeChange = (nextMode: SearchMode): void => {
    if (nextMode === "ranked" && draft.unlimited) {
      const preservedValid = parseLimitInput(draft.limitInput) !== null;
      onDraftChange({
        ...draft,
        mode: nextMode,
        unlimited: false,
        limitInput: preservedValid ? draft.limitInput : DEFAULT_LIMIT_INPUT,
      });
    } else {
      onDraftChange({ ...draft, mode: nextMode });
    }
    onValidationErrorChange(null);
  };

  const isRanked = draft.mode === "ranked";
  const isUnlimitedEffective = !isRanked && draft.unlimited;

  return (
    <header className="search-header">
      <div className="header-top">
        <div className="brand-group">
          <h1 className="brand-title">btindexer</h1>
          <span className="brand-badge">DHT Metadata Search</span>
        </div>

        <div className="header-right">
          <button
            type="button"
            className="btn-ghost btn-xs"
            aria-expanded={astOpen}
            aria-controls={QUERY_AST_PANEL_ID}
            onClick={onToggleAst}
          >
            Query AST
          </button>

          <button
            type="button"
            className="btn-ghost btn-xs"
            aria-expanded={helpOpen}
            aria-controls={QUERY_HELP_PANEL_ID}
            onClick={() => setHelpOpen((prev) => !prev)}
          >
            Query Syntax Help
          </button>

          <label className="field-label-inline">
            <span>Theme</span>
            <select
              aria-label="Theme"
              className="select-control"
              value={theme}
              onChange={(e) => onThemeChange(e.target.value as ThemePreference)}
            >
              <option value="system">System</option>
              <option value="dark">Dark</option>
              <option value="light">Light</option>
            </select>
          </label>
        </div>
      </div>

      <form className="search-form" onSubmit={handleSubmit} noValidate>
        <div className="search-primary-row">
          <input
            ref={queryInputRef}
            type="search"
            aria-label="Search query"
            className="query-input"
            placeholder="Search torrents (press / to focus)… e.g. ubuntu AND &quot;24.04&quot; NOT beta"
            value={draft.q}
            onChange={(e) => {
              onDraftChange({ ...draft, q: e.target.value });
              if (validationError !== null) {
                onValidationErrorChange(null);
              }
            }}
          />
          <button type="submit" className="btn-primary">
            Search
          </button>
        </div>

        <div className="search-options-row">
          <label className="field-label-inline">
            <span>Mode</span>
            <select
              aria-label="Search mode"
              className="select-control"
              value={draft.mode}
              onChange={(e) => handleModeChange(e.target.value as SearchMode)}
            >
              <option value="stream">stream</option>
              <option value="ranked">ranked</option>
              <option value="linear">linear</option>
            </select>
          </label>

          <span className="mode-description">{MODE_DESCRIPTIONS[draft.mode]}</span>

          <label className="field-label-inline">
            <span>Limit</span>
            <input
              type="text"
              inputMode="numeric"
              aria-label="Result limit"
              className="limit-input mono-num"
              value={draft.limitInput}
              disabled={isUnlimitedEffective}
              onChange={(e) => {
                onDraftChange({ ...draft, limitInput: e.target.value });
                if (validationError !== null) {
                  onValidationErrorChange(null);
                }
              }}
            />
          </label>

          <label
            className={`checkbox-label${isRanked ? " checkbox-label--disabled" : ""}`}
            title={
              isRanked
                ? "Ranked mode is always a bounded top-K search (default_ranked_limit / max_ranked_limit)"
                : "Stream all matching results without a limit"
            }
          >
            <input
              type="checkbox"
              aria-label="Unlimited"
              checked={isUnlimitedEffective}
              disabled={isRanked}
              onChange={(e) => {
                onDraftChange({ ...draft, unlimited: e.target.checked });
                if (validationError !== null) {
                  onValidationErrorChange(null);
                }
              }}
            />
            <span>Unlimited</span>
          </label>

          <label className="checkbox-label">
            <input
              type="checkbox"
              aria-label="Include files"
              checked={draft.includeFiles}
              onChange={(e) => onDraftChange({ ...draft, includeFiles: e.target.checked })}
            />
            <span>include_files</span>
          </label>
        </div>
      </form>

      {validationError !== null && (
        <div className="banner banner--error" role="alert">
          <span>{validationError}</span>
        </div>
      )}

      {helpOpen && (
        <section
          id={QUERY_HELP_PANEL_ID}
          className="syntax-help-panel"
          aria-label="Query syntax help"
        >
          <strong>Query syntax &amp; search modes</strong>
          <ul>
            <li>
              Boolean operators <code>AND</code>, <code>OR</code>, and <code>NOT</code> are{" "}
              <strong>uppercase only</strong> (lowercase <code>and</code>/<code>or</code>/
              <code>not</code> match literal words). Use <code>(...)</code> for grouping and{" "}
              <code>&quot;exact phrase&quot;</code> for phrase matching.
            </li>
            <li>
              <strong>Field scopes:</strong> <code>name:&lt;expr&gt;</code> and{" "}
              <code>files:&lt;expr&gt;</code> (exact lowercase prefix) restrict matching to torrent
              name or stored file paths across all modes.
            </li>
            <li>
              <strong>Proximity:</strong> <code>NEAR@N(t1 t2 ...)</code> (<code>0..=20</code>)
              matches terms within token slop <code>N</code> in <code>stream</code> and{" "}
              <code>ranked</code> modes only (rejected in <code>linear</code> mode).
            </li>
            <li>
              <strong>Threshold:</strong> <code>ANY@N(c1 c2 ...)</code> (<code>1..=64</code>, 2+
              clauses) requires at least <code>N</code> clauses to match across all modes.
            </li>
            <li>
              <strong>Boost:</strong> <code>&lt;expr&gt;^weight</code> (<code>0 &lt; weight &lt;= 100</code>)
              scales BM25 relevance in <code>ranked</code> mode only (ignored in <code>stream</code>{" "}
              and <code>linear</code>).
            </li>
            <li>
              <strong>Non-negation rule:</strong> <code>NOT</code> cannot wrap or appear inside{" "}
              <code>name:</code>, <code>files:</code>, <code>NEAR@N(...)</code>, or{" "}
              <code>ANY@N(...)</code>, and <code>NOT</code> cannot be boosted (use top-level
              exclusions like <code>name:ubuntu NOT cam</code> or <code>(a NOT b)^2</code>).
            </li>
            <li>
              <strong>Literal quoting:</strong> Wrap literal <code>^</code>, <code>name:</code>,{" "}
              <code>files:</code>, <code>NEAR@</code>, or <code>ANY@</code> in double quotes (e.g.{" "}
              <code>&quot;a^b&quot;</code>, <code>&quot;name:foo&quot;</code>,{" "}
              <code>&quot;files:bar&quot;</code>, <code>&quot;NEAR@2&quot;</code>,{" "}
              <code>&quot;ANY@2&quot;</code>).
            </li>
            <li>
              Indexed modes (<code>stream</code> / <code>ranked</code>) apply Unicode accent/case
              folding and CJK character segmentation. Use <code>linear</code> mode for literal
              substring matching, punctuation/short unindexable queries, or when the search index
              is disabled.
            </li>
          </ul>
        </section>
      )}
    </header>
  );
}
