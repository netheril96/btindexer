import "@testing-library/jest-dom/vitest";
import { cleanup, render, screen, within } from "@testing-library/react";
import { afterEach, describe, expect, it } from "vitest";
import type { QueryAstNode } from "../../src/api/types";
import { QUERY_AST_PANEL_ID, QueryAstPanel } from "../../src/components/QueryAstPanel";

afterEach(() => {
  cleanup();
});

describe("QueryAstPanel", () => {
  it("renders all 8 QueryAstNode variants inside a semantic role='tree' list without inline styles", () => {
    const ast: QueryAstNode = {
      type: "and",
      children: [
        { type: "term", value: "ubuntu", quoted: false },
        {
          type: "field",
          field: "name",
          child: { type: "term", value: "24.04 lts", quoted: true },
        },
        {
          type: "field",
          field: "files",
          child: {
            type: "boost",
            weight: 3.5,
            child: {
              type: "near",
              slop: 2,
              terms: [
                { value: "amd64", quoted: false },
                { value: "server", quoted: true },
              ],
            },
          },
        },
        {
          type: "or",
          children: [
            { type: "not", child: { type: "term", value: "beta", quoted: false } },
            {
              type: "any",
              min_match: 2,
              children: [
                { type: "term", value: "iso", quoted: false },
                { type: "term", value: "img", quoted: false },
                { type: "term", value: "tar", quoted: false },
              ],
            },
          ],
        },
      ],
    };

    const { container } = render(
      <QueryAstPanel state={{ kind: "loaded", ast }} mode="ranked" />,
    );

    const section = document.getElementById(QUERY_AST_PANEL_ID);
    expect(section).not.toBeNull();
    expect(container.querySelectorAll("[style]")).toHaveLength(0);

    const tree = screen.getByRole("tree", { name: "Parsed query AST" });
    expect(tree.tagName).toBe("UL");

    const treeItems = within(tree).getAllByRole("treeitem");
    expect(treeItems.length).toBeGreaterThanOrEqual(14);
    const groups = within(tree).getAllByRole("group");
    expect(groups.length).toBeGreaterThanOrEqual(7);
    for (const group of groups) {
      expect(group.tagName).toBe("UL");
    }

    expect(within(tree).getByText("AND")).toBeInTheDocument();
    expect(within(tree).getByText("OR")).toBeInTheDocument();
    expect(within(tree).getByText("NOT")).toBeInTheDocument();
    expect(within(tree).getByText("name:")).toBeInTheDocument();
    expect(within(tree).getByText("files:")).toBeInTheDocument();
    expect(within(tree).getByText("^3.5")).toBeInTheDocument();
    expect(within(tree).getByText("NEAR@2")).toBeInTheDocument();
    expect(within(tree).getByText("ANY@2")).toBeInTheDocument();
    expect(within(tree).getByText("2 of 3")).toBeInTheDocument();
    expect(within(tree).getByText("ubuntu")).toBeInTheDocument();
    expect(within(tree).getByText('"24.04 lts"')).toBeInTheDocument();
    expect(within(tree).getByText('"server"')).toBeInTheDocument();
    expect(within(tree).getAllByText("quoted")).toHaveLength(2);
    expect(within(tree).getAllByText("unquoted").length).toBeGreaterThanOrEqual(6);
  });

  it("escapes adversarial HTML payloads as plain text and enforces zero inline styles across all states", () => {
    const xssPayload = '<img src=x onerror=alert(1)>';
    const xssAst: QueryAstNode = { type: "term", value: xssPayload, quoted: false };

    const { container, rerender } = render(
      <QueryAstPanel state={{ kind: "loaded", ast: xssAst }} mode="stream" />,
    );
    expect(container.querySelector("img")).toBeNull();
    expect(screen.getByText(xssPayload)).toBeInTheDocument();
    expect(container.querySelectorAll("[style]")).toHaveLength(0);

    rerender(<QueryAstPanel state={{ kind: "empty" }} mode="stream" />);
    expect(screen.getByText("Type a query to inspect its parsed AST.")).toBeInTheDocument();
    expect(container.querySelectorAll("[style]")).toHaveLength(0);

    rerender(<QueryAstPanel state={{ kind: "loading" }} mode="stream" />);
    expect(screen.getByRole("status")).toHaveTextContent("Parsing query…");
    expect(container.querySelectorAll("[style]")).toHaveLength(0);

    rerender(
      <QueryAstPanel
        state={{
          kind: "error",
          httpStatus: 400,
          error: { error: `unexpected token ${xssPayload}`, code: "invalid_query" },
        }}
        mode="stream"
      />,
    );
    expect(container.querySelector("img")).toBeNull();
    expect(screen.getByRole("alert")).toHaveTextContent(
      `HTTP 400 [invalid_query] unexpected token ${xssPayload}`,
    );
    expect(container.querySelectorAll("[style]")).toHaveLength(0);
  });

  it("displays mode-contextual notices for boost and NEAR@N across stream, ranked, and linear", () => {
    const boostAndNearAst: QueryAstNode = {
      type: "boost",
      weight: 2,
      child: {
        type: "near",
        slop: 1,
        terms: [
          { value: "ubuntu", quoted: false },
          { value: "server", quoted: false },
        ],
      },
    };

    const { rerender } = render(
      <QueryAstPanel state={{ kind: "loaded", ast: boostAndNearAst }} mode="stream" />,
    );
    expect(screen.getByText(/Per-clause boosts/i)).toBeInTheDocument();
    expect(screen.queryByText(/not supported in/i)).toBeNull();

    rerender(<QueryAstPanel state={{ kind: "loaded", ast: boostAndNearAst }} mode="ranked" />);
    expect(screen.queryByText(/Per-clause boosts/i)).toBeNull();
    expect(screen.queryByText(/not supported in/i)).toBeNull();

    rerender(<QueryAstPanel state={{ kind: "loaded", ast: boostAndNearAst }} mode="linear" />);
    expect(screen.getByText(/Per-clause boosts/i)).toBeInTheDocument();
    expect(screen.getByText(/requires/i)).toHaveTextContent(
      /NEAR@N\(\.\.\.\) requires stream or ranked mode \(not supported in linear mode\)/i,
    );
  });
});
