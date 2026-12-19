import type { ReactElement, ReactNode } from "react";
import { astContainsBoost, astContainsNear } from "../api/queryParse";
import type { ApiErrorDto, QueryAstNode, SearchMode } from "../api/types";

export const QUERY_AST_PANEL_ID = "query-ast-panel";

export type QueryAstState =
  | { readonly kind: "empty" }
  | { readonly kind: "loading" }
  | { readonly kind: "loaded"; readonly ast: QueryAstNode }
  | { readonly kind: "error"; readonly error: ApiErrorDto; readonly httpStatus?: number };

export interface QueryAstPanelProps {
  id?: string;
  state: QueryAstState;
  mode: SearchMode;
}

function renderTermRow(value: string, quoted: boolean): ReactElement {
  return (
    <span className="ast-node__row">
      <span className="ast-badge ast-badge--term">TERM</span>
      <code className="ast-term-value">{quoted ? `"${value}"` : value}</code>
      <span className="ast-meta-badge">{quoted ? "quoted" : "unquoted"}</span>
    </span>
  );
}

function renderBranchNode(
  key: string,
  badgeLabel: string,
  badgeClass: string,
  metaLabel: string | null,
  children: ReactNode,
): ReactElement {
  return (
    <li key={key} className="ast-node ast-node--branch" role="treeitem">
      <span className="ast-node__row">
        <span className={`ast-badge ${badgeClass}`}>{badgeLabel}</span>
        {metaLabel !== null && <span className="ast-meta-badge">{metaLabel}</span>}
      </span>
      <ul className="ast-group" role="group">
        {children}
      </ul>
    </li>
  );
}

function renderAstNode(node: QueryAstNode, key: string): ReactElement {
  switch (node.type) {
    case "term":
      return (
        <li key={key} className="ast-node ast-node--leaf" role="treeitem">
          {renderTermRow(node.value, node.quoted)}
        </li>
      );

    case "near":
      return renderBranchNode(
        key,
        `NEAR@${node.slop}`,
        "ast-badge--near",
        `slop ${node.slop}`,
        node.terms.map((term, idx) => (
          <li key={`${key}-near-${idx}`} className="ast-node ast-node--leaf" role="treeitem">
            {renderTermRow(term.value, term.quoted)}
          </li>
        )),
      );

    case "field":
      return renderBranchNode(
        key,
        `${node.field}:`,
        "ast-badge--field",
        "field",
        renderAstNode(node.child, `${key}-child`),
      );

    case "boost":
      return renderBranchNode(
        key,
        `^${node.weight}`,
        "ast-badge--boost",
        "boost",
        renderAstNode(node.child, `${key}-child`),
      );

    case "not":
      return renderBranchNode(
        key,
        "NOT",
        "ast-badge--not",
        null,
        renderAstNode(node.child, `${key}-child`),
      );

    case "and":
      return renderBranchNode(
        key,
        "AND",
        "ast-badge--op",
        `${node.children.length} clauses`,
        node.children.map((child, idx) => renderAstNode(child, `${key}-${idx}`)),
      );

    case "or":
      return renderBranchNode(
        key,
        "OR",
        "ast-badge--op",
        `${node.children.length} clauses`,
        node.children.map((child, idx) => renderAstNode(child, `${key}-${idx}`)),
      );

    case "any":
      return renderBranchNode(
        key,
        `ANY@${node.min_match}`,
        "ast-badge--any",
        `${node.min_match} of ${node.children.length}`,
        node.children.map((child, idx) => renderAstNode(child, `${key}-${idx}`)),
      );

    default: {
      const exhaustive: never = node;
      return exhaustive;
    }
  }
}

/** Collapsible inspector displaying the parsed query AST and mode-contextual notices. */
export function QueryAstPanel({
  id = QUERY_AST_PANEL_ID,
  state,
  mode,
}: QueryAstPanelProps): ReactElement {
  const showBoostIgnoredNotice =
    state.kind === "loaded" && astContainsBoost(state.ast) && mode !== "ranked";
  const showNearLinearNotice =
    state.kind === "loaded" && astContainsNear(state.ast) && mode === "linear";

  return (
    <section id={id} className="ast-panel" aria-label="Query AST inspector">
      <div className="ast-panel__header">
        <strong className="ast-panel__title">Parsed Query AST</strong>
      </div>

      {state.kind === "empty" && (
        <p className="ast-panel__empty">Type a query to inspect its parsed AST.</p>
      )}

      {state.kind === "loading" && (
        <p className="ast-panel__loading" role="status">
          Parsing query…
        </p>
      )}

      {state.kind === "error" && (
        <div className="banner banner--error" role="alert">
          <span>
            {state.httpStatus !== undefined && state.httpStatus > 0
              ? `HTTP ${state.httpStatus} `
              : ""}
            [{state.error.code}] {state.error.error}
          </span>
        </div>
      )}

      {showBoostIgnoredNotice && (
        <div className="banner banner--info" role="status">
          <span>
            Per-clause boosts (<code>^weight</code>) are ignored outside <code>ranked</code> mode.
          </span>
        </div>
      )}

      {showNearLinearNotice && (
        <div className="banner banner--warn" role="status">
          <span>
            <code>NEAR@N(...)</code> requires <code>stream</code> or <code>ranked</code> mode (not
            supported in <code>linear</code> mode).
          </span>
        </div>
      )}

      {state.kind === "loaded" && (
        <ul className="ast-tree" role="tree" aria-label="Parsed query AST">
          {renderAstNode(state.ast, "root")}
        </ul>
      )}
    </section>
  );
}
