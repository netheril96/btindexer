import { describe, expect, it, vi } from "vitest";
import {
  MAX_AST_PARSE_DEPTH,
  astContainsBoost,
  astContainsNear,
  fetchParsedQuery,
  parseQueryAstNode,
  parseQueryResponseDto,
} from "../../src/api/queryParse";
import type { QueryAstNode } from "../../src/api/types";

function makeNestedNotAst(depth: number, leaf: QueryAstNode = { type: "term", value: "linux", quoted: false }): QueryAstNode {
  let node: QueryAstNode = leaf;
  for (let i = 0; i < depth; i += 1) {
    node = { type: "not", child: node };
  }
  return node;
}

describe("parseQueryAstNode & parseQueryResponseDto", () => {
  it("parses all 8 QueryAstNode variants and ignores extra unknown fields for forward compatibility", () => {
    const complexAst = {
      type: "and",
      extra_root_field: "ignored",
      children: [
        { type: "term", value: "ubuntu", quoted: false, future_flag: true },
        {
          type: "field",
          field: "name",
          child: { type: "term", value: "lts release", quoted: true },
        },
        {
          type: "field",
          field: "files",
          child: {
            type: "boost",
            weight: 2.5,
            child: {
              type: "near",
              slop: 3,
              extra_near: 42,
              terms: [
                { value: "amd64", quoted: false, extra_term: 1 },
                { value: "desktop iso", quoted: true },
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
                { type: "term", value: "24.04", quoted: false },
                { type: "term", value: "24.10", quoted: false },
                { type: "term", value: "22.04", quoted: false },
              ],
            },
          ],
        },
      ],
    };

    const parsedNode = parseQueryAstNode(complexAst);
    expect(parsedNode).toEqual({
      type: "and",
      children: [
        { type: "term", value: "ubuntu", quoted: false },
        {
          type: "field",
          field: "name",
          child: { type: "term", value: "lts release", quoted: true },
        },
        {
          type: "field",
          field: "files",
          child: {
            type: "boost",
            weight: 2.5,
            child: {
              type: "near",
              slop: 3,
              terms: [
                { value: "amd64", quoted: false },
                { value: "desktop iso", quoted: true },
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
                { type: "term", value: "24.04", quoted: false },
                { type: "term", value: "24.10", quoted: false },
                { type: "term", value: "22.04", quoted: false },
              ],
            },
          ],
        },
      ],
    });

    const parsedDto = parseQueryResponseDto({
      ast: complexAst,
      future_top_level: "ignored",
    });
    expect(parsedDto).toEqual({ ast: parsedNode });
  });

  it("enforces MAX_AST_PARSE_DEPTH = 128 (accepts 100-deep and 128-deep, rejects 129-deep)", () => {
    expect(MAX_AST_PARSE_DEPTH).toBe(128);

    const depth100 = makeNestedNotAst(100);
    expect(parseQueryAstNode(depth100)).not.toBeNull();
    expect(parseQueryResponseDto({ ast: depth100 })).not.toBeNull();

    const depth128 = makeNestedNotAst(128);
    expect(parseQueryAstNode(depth128)).not.toBeNull();

    const depth129 = makeNestedNotAst(129);
    expect(parseQueryAstNode(depth129)).toBeNull();
    expect(parseQueryResponseDto({ ast: depth129 })).toBeNull();
  });

  it("fails closed on malformed and adversarial payloads across every variant", () => {
    const invalidPayloads: unknown[] = [
      null,
      undefined,
      "term",
      42,
      true,
      [],
      {},
      { type: 123 },
      { type: "unknown_variant" },
      // term
      { type: "term", value: 123, quoted: false },
      { type: "term", value: "abc", quoted: "false" },
      { type: "term", value: "abc" },
      // field
      { type: "field", field: "path", child: { type: "term", value: "a", quoted: false } },
      { type: "field", field: 1, child: { type: "term", value: "a", quoted: false } },
      { type: "field", field: "name" },
      { type: "field", field: "name", child: { type: "unknown" } },
      // boost
      { type: "boost", weight: 0, child: { type: "term", value: "a", quoted: false } },
      { type: "boost", weight: -1.5, child: { type: "term", value: "a", quoted: false } },
      { type: "boost", weight: Number.NaN, child: { type: "term", value: "a", quoted: false } },
      {
        type: "boost",
        weight: Number.POSITIVE_INFINITY,
        child: { type: "term", value: "a", quoted: false },
      },
      { type: "boost", weight: "2", child: { type: "term", value: "a", quoted: false } },
      { type: "boost", weight: 2 },
      // not
      { type: "not" },
      { type: "not", child: null },
      // near
      {
        type: "near",
        slop: -1,
        terms: [
          { value: "a", quoted: false },
          { value: "b", quoted: false },
        ],
      },
      {
        type: "near",
        slop: 1.5,
        terms: [
          { value: "a", quoted: false },
          { value: "b", quoted: false },
        ],
      },
      {
        type: "near",
        slop: Number.MAX_SAFE_INTEGER + 1,
        terms: [
          { value: "a", quoted: false },
          { value: "b", quoted: false },
        ],
      },
      { type: "near", slop: 0, terms: [] },
      { type: "near", slop: 0, terms: [{ value: "a", quoted: false }] },
      { type: "near", slop: 0, terms: "ab" },
      {
        type: "near",
        slop: 0,
        terms: [{ value: "a", quoted: false }, { value: 1, quoted: false }],
      },
      {
        type: "near",
        slop: 0,
        terms: [{ value: "a", quoted: false }, { value: "b" }],
      },
      // and / or
      { type: "and", children: [] },
      { type: "and", children: [{ type: "term", value: "a", quoted: false }] },
      { type: "and", children: "bad" },
      {
        type: "and",
        children: [{ type: "term", value: "a", quoted: false }, { type: "bad" }],
      },
      { type: "or", children: [{ type: "term", value: "a", quoted: false }] },
      {
        type: "or",
        children: [{ type: "term", value: "a", quoted: false }, null],
      },
      // any
      {
        type: "any",
        min_match: 0,
        children: [
          { type: "term", value: "a", quoted: false },
          { type: "term", value: "b", quoted: false },
        ],
      },
      {
        type: "any",
        min_match: -1,
        children: [
          { type: "term", value: "a", quoted: false },
          { type: "term", value: "b", quoted: false },
        ],
      },
      {
        type: "any",
        min_match: 3,
        children: [
          { type: "term", value: "a", quoted: false },
          { type: "term", value: "b", quoted: false },
        ],
      },
      {
        type: "any",
        min_match: 1.5,
        children: [
          { type: "term", value: "a", quoted: false },
          { type: "term", value: "b", quoted: false },
        ],
      },
      {
        type: "any",
        min_match: 1,
        children: [{ type: "term", value: "a", quoted: false }],
      },
      {
        type: "any",
        min_match: 1,
        children: [{ type: "term", value: "a", quoted: false }, { type: "bad" }],
      },
    ];

    for (const payload of invalidPayloads) {
      expect(parseQueryAstNode(payload)).toBeNull();
      expect(parseQueryResponseDto({ ast: payload })).toBeNull();
    }

    expect(parseQueryResponseDto(null)).toBeNull();
    expect(parseQueryResponseDto([])).toBeNull();
    expect(parseQueryResponseDto({})).toBeNull();
    expect(parseQueryAstNode({ type: "term", value: "a", quoted: false }, -1)).toBeNull();
  });
});

describe("astContainsBoost & astContainsNear", () => {
  it("detects boost and near nodes across shallow, nested, and deep ASTs", () => {
    const plainTerm: QueryAstNode = { type: "term", value: "ubuntu", quoted: false };
    expect(astContainsBoost(plainTerm)).toBe(false);
    expect(astContainsNear(plainTerm)).toBe(false);

    const directBoost: QueryAstNode = { type: "boost", weight: 2, child: plainTerm };
    expect(astContainsBoost(directBoost)).toBe(true);
    expect(astContainsNear(directBoost)).toBe(false);

    const directNear: QueryAstNode = {
      type: "near",
      slop: 2,
      terms: [
        { value: "ubuntu", quoted: false },
        { value: "server", quoted: false },
      ],
    };
    expect(astContainsBoost(directNear)).toBe(false);
    expect(astContainsNear(directNear)).toBe(true);

    const nestedTree: QueryAstNode = {
      type: "and",
      children: [
        { type: "field", field: "name", child: plainTerm },
        {
          type: "or",
          children: [
            { type: "not", child: plainTerm },
            {
              type: "any",
              min_match: 1,
              children: [
                plainTerm,
                { type: "boost", weight: 3, child: directNear },
              ],
            },
          ],
        },
      ],
    };
    expect(astContainsBoost(nestedTree)).toBe(true);
    expect(astContainsNear(nestedTree)).toBe(true);

    // Verify 100-deep and 10,000-deep iterative traversal without recursion stack overflow.
    const deep100NoSpecial = makeNestedNotAst(100, plainTerm);
    expect(astContainsBoost(deep100NoSpecial)).toBe(false);
    expect(astContainsNear(deep100NoSpecial)).toBe(false);

    const deep100WithBoost = makeNestedNotAst(100, directBoost);
    expect(astContainsBoost(deep100WithBoost)).toBe(true);
    expect(astContainsNear(deep100WithBoost)).toBe(false);

    const deep100WithNear = makeNestedNotAst(100, directNear);
    expect(astContainsBoost(deep100WithNear)).toBe(false);
    expect(astContainsNear(deep100WithNear)).toBe(true);

    const deep10000WithNear = makeNestedNotAst(10_000, directNear);
    expect(astContainsNear(deep10000WithNear)).toBe(true);
    expect(astContainsBoost(deep10000WithNear)).toBe(false);
  });
});

describe("fetchParsedQuery", () => {
  it("requests GET /v1/search/parse with URL-encoded query and Accept: application/json", async () => {
    const rawQuery = 'name:"a+b & c#1" 日本語';
    const expectedAst: QueryAstNode = {
      type: "and",
      children: [
        { type: "field", field: "name", child: { type: "term", value: "a+b & c#1", quoted: true } },
        { type: "term", value: "日本語", quoted: false },
      ],
    };

    const result = await fetchParsedQuery(rawQuery, {
      fetchFn: async (input, init) => {
        expect(input).toBe(`/v1/search/parse?q=${encodeURIComponent(rawQuery)}`);
        expect(init?.method).toBe("GET");
        expect(init?.headers).toEqual({ Accept: "application/json" });
        return new Response(JSON.stringify({ ast: expectedAst }), { status: 200 });
      },
    });

    expect(result).toEqual({ kind: "ok", ast: expectedAst });
  });

  it("handles 200 invalid JSON, 200 invalid AST shape, 400 invalid_query, non-JSON 502, and network errors", async () => {
    const invalidJson = await fetchParsedQuery("ubuntu", {
      fetchFn: async () => new Response("{bad json", { status: 200 }),
    });
    expect(invalidJson).toEqual({
      kind: "error",
      httpStatus: 200,
      error: { error: "Invalid JSON response from server", code: "invalid_payload" },
    });

    const invalidAst = await fetchParsedQuery("ubuntu", {
      fetchFn: async () => new Response(JSON.stringify({ ast: { type: "bogus" } }), { status: 200 }),
    });
    expect(invalidAst).toEqual({
      kind: "error",
      httpStatus: 200,
      error: { error: "Invalid query AST payload from server", code: "invalid_payload" },
    });

    const badQuery = await fetchParsedQuery("AND", {
      fetchFn: async () =>
        new Response(
          JSON.stringify({ error: "unexpected operator AND", code: "invalid_query" }),
          { status: 400 },
        ),
    });
    expect(badQuery).toEqual({
      kind: "error",
      httpStatus: 400,
      error: { error: "unexpected operator AND", code: "invalid_query" },
    });

    const badGateway = await fetchParsedQuery("ubuntu", {
      fetchFn: async () =>
        new Response("<html>502 Bad Gateway</html>", { status: 502, statusText: "Bad Gateway" }),
    });
    expect(badGateway).toEqual({
      kind: "error",
      httpStatus: 502,
      error: { error: "<html>502 Bad Gateway</html>", code: "http_502" },
    });

    const netError = await fetchParsedQuery("ubuntu", {
      fetchFn: async () => {
        throw new TypeError("connection refused");
      },
    });
    expect(netError).toEqual({
      kind: "error",
      error: { error: "connection refused", code: "network_error" },
    });

    const nonErrorThrow = await fetchParsedQuery("ubuntu", {
      fetchFn: async () => {
        throw "boom";
      },
    });
    expect(nonErrorThrow).toEqual({
      kind: "error",
      error: { error: "Network request failed", code: "network_error" },
    });
  });

  it("handles pre-aborted signal and in-flight aborts at all async boundaries", async () => {
    const preAborted = new AbortController();
    preAborted.abort();
    const fetchSpy = vi.fn();
    const preResult = await fetchParsedQuery("ubuntu", {
      signal: preAborted.signal,
      fetchFn: fetchSpy,
    });
    expect(preResult).toEqual({ kind: "aborted" });
    expect(fetchSpy).not.toHaveBeenCalled();

    // In-flight abort during fetch rejection
    const cFetchReject = new AbortController();
    const fetchRejectResult = await fetchParsedQuery("ubuntu", {
      signal: cFetchReject.signal,
      fetchFn: async () => {
        cFetchReject.abort();
        throw { name: "AbortError" };
      },
    });
    expect(fetchRejectResult).toEqual({ kind: "aborted" });

    // In-flight abort settling concurrently as fetch resolves
    const cFetchResolve = new AbortController();
    const fetchResolveResult = await fetchParsedQuery("ubuntu", {
      signal: cFetchResolve.signal,
      fetchFn: async () => {
        cFetchResolve.abort();
        return new Response(JSON.stringify({ ast: { type: "term", value: "ubuntu", quoted: false } }), {
          status: 200,
        });
      },
    });
    expect(fetchResolveResult).toEqual({ kind: "aborted" });

    // In-flight abort during error-body read
    const cErrorBody = new AbortController();
    const errorBodyResult = await fetchParsedQuery("ubuntu", {
      signal: cErrorBody.signal,
      fetchFn: async () =>
        ({
          ok: false,
          status: 400,
          statusText: "Bad Request",
          text: async () => {
            cErrorBody.abort();
            return JSON.stringify({ error: "bad", code: "invalid_query" });
          },
        }) as unknown as Response,
    });
    expect(errorBodyResult).toEqual({ kind: "aborted" });

    // In-flight abort during 200 OK response.json() rejection
    const cJsonReject = new AbortController();
    const jsonRejectResult = await fetchParsedQuery("ubuntu", {
      signal: cJsonReject.signal,
      fetchFn: async () =>
        ({
          ok: true,
          status: 200,
          json: async () => {
            cJsonReject.abort();
            throw { name: "AbortError" };
          },
        }) as unknown as Response,
    });
    expect(jsonRejectResult).toEqual({ kind: "aborted" });

    // In-flight abort settling concurrently right after 200 OK response.json() resolves
    const cJsonResolve = new AbortController();
    const jsonResolveResult = await fetchParsedQuery("ubuntu", {
      signal: cJsonResolve.signal,
      fetchFn: async () =>
        ({
          ok: true,
          status: 200,
          json: async () => {
            cJsonResolve.abort();
            return { ast: { type: "term", value: "ubuntu", quoted: false } };
          },
        }) as unknown as Response,
    });
    expect(jsonResolveResult).toEqual({ kind: "aborted" });
  });
});
