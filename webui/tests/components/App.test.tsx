import "@testing-library/jest-dom/vitest";
import { act, cleanup, fireEvent, render, screen, waitFor, within } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { App } from "../../src/App";
import type { TorrentDto } from "../../src/api/types";
import type { StorageLike } from "../../src/state/preferences";
import { copyToClipboard } from "../../src/utils/clipboard";

const encoder = new TextEncoder();
const NOW_SECS = 1_700_000_600;

function makeTorrent(id: number, overrides: Partial<TorrentDto> = {}): TorrentDto {
  const hex = id.toString(16).padStart(40, "0");
  return {
    id,
    v1_hash: hex,
    v2_hash: null,
    magnet: `magnet:?xt=urn:btih:${hex}&dn=item-${id}`,
    name: `torrent-${id}.iso`,
    total_size: id * 1024 * 1024,
    file_count: 2,
    source: "dht",
    private: false,
    files_truncated: false,
    files_unknown: false,
    discovered_at: NOW_SECS - 86400,
    ...overrides,
  };
}

function makeMemoryStorage(initial: Record<string, string> = {}): StorageLike & {
  dump(): Record<string, string>;
} {
  const map = new Map<string, string>(Object.entries(initial));
  return {
    getItem: (key) => map.get(key) ?? null,
    setItem: (key, value) => {
      map.set(key, value);
    },
    dump: () => Object.fromEntries(map.entries()),
  };
}

function makeNdjsonResponse(torrents: TorrentDto[]): Response {
  const body = torrents.map((t) => `${JSON.stringify(t)}\n`).join("");
  const stream = new ReadableStream<Uint8Array>({
    start(ctrl) {
      if (body.length > 0) {
        ctrl.enqueue(encoder.encode(body));
      }
      ctrl.close();
    },
  });
  return new Response(stream, {
    status: 200,
    headers: { "Content-Type": "application/x-ndjson" },
  });
}

describe("App", () => {
  beforeEach(() => {
    vi.spyOn(HTMLElement.prototype, "clientHeight", "get").mockReturnValue(640);
    vi.spyOn(HTMLElement.prototype, "clientWidth", "get").mockReturnValue(640);
  });

  afterEach(() => {
    cleanup();
    vi.useRealTimers();
    vi.restoreAllMocks();
    vi.unstubAllGlobals();
    delete document.documentElement.dataset.theme;
    document.body.innerHTML = "";
  });

  it("streams hits, keeps sort disabled until Stop flushes buffered hits, and preserves selectedId across sort", async () => {
    const user = userEvent.setup();
    let streamController: ReadableStreamDefaultController<Uint8Array> | null = null;
    const stream = new ReadableStream<Uint8Array>({
      start(ctrl) {
        streamController = ctrl;
      },
    });

    const t1 = makeTorrent(1, { name: "zeta-release.iso", total_size: 1000 });
    const t2 = makeTorrent(2, { name: "alpha-release.iso", total_size: 5000 });

    const fetchFn = vi.fn(async (input: RequestInfo | URL) => {
      const url = String(input);
      if (url.startsWith("/v1/search")) {
        return new Response(stream, {
          status: 200,
          headers: { "Content-Type": "application/x-ndjson" },
        });
      }
      return new Response(JSON.stringify({ ...t1, files: [{ path: "z.iso", size: 1000 }] }), {
        status: 200,
      });
    });

    render(
      <App
        fetchFn={fetchFn}
        nowMs={() => 1000}
        nowSecs={() => NOW_SECS}
        storage={makeMemoryStorage()}
        detailDebounceMs={0}
      />,
    );

    const sortBy = screen.getByLabelText("Sort by");
    const sortDir = screen.getByLabelText("Sort direction");
    expect(sortBy).toBeDisabled();
    expect(sortDir).toBeDisabled();

    await user.type(screen.getByLabelText("Search query"), "release");
    await user.click(screen.getByRole("button", { name: "Search" }));

    await waitFor(() => expect(streamController).not.toBeNull());
    expect(screen.getByRole("button", { name: "Stop" })).toBeInTheDocument();
    expect(sortBy).toBeDisabled();
    expect(sortBy).toHaveAttribute("title", "Available once streaming finishes or is stopped");

    // Push two hits inside the 60ms batch window, then click Stop before the timer fires.
    streamController!.enqueue(encoder.encode(`${JSON.stringify(t1)}\n${JSON.stringify(t2)}\n`));
    await user.click(screen.getByRole("button", { name: "Stop" }));

    await waitFor(() => {
      expect(screen.getByText(/Stopped at 2 results/i)).toBeInTheDocument();
    });

    expect(sortBy).toBeEnabled();
    expect(sortDir).toBeEnabled();

    const listbox = screen.getByRole("listbox", { name: "Search results" });
    let options = within(listbox).getAllByRole("option");
    expect(options.map((o) => o.textContent)).toHaveLength(2);
    expect(options[0]).toHaveTextContent("zeta-release.iso");

    // Select zeta-release.iso, then sort by Name ascending -> alpha comes first, zeta remains selected.
    await user.click(options[0]!);
    expect(options[0]).toHaveAttribute("aria-selected", "true");

    await user.selectOptions(sortBy, "name");
    options = within(listbox).getAllByRole("option");
    expect(options[0]).toHaveTextContent("alpha-release.iso");
    expect(options[0]).toHaveAttribute("aria-selected", "false");
    expect(options[1]).toHaveTextContent("zeta-release.iso");
    expect(options[1]).toHaveAttribute("aria-selected", "true");
  });

  it("disables Unlimited in ranked mode, restores bounded limit, and supports Retry in linear mode on unindexable_query", async () => {
    const user = userEvent.setup();
    const tLinear = makeTorrent(10, { name: "c++-reference.tar.gz" });

    const fetchFn = vi.fn(async (input: RequestInfo | URL) => {
      const url = String(input);
      if (url.includes("mode=ranked")) {
        return new Response(
          JSON.stringify({
            error: "query contains no indexable terms",
            code: "unindexable_query",
          }),
          { status: 400 },
        );
      }
      if (url.includes("mode=linear")) {
        return makeNdjsonResponse([tLinear]);
      }
      return new Response(JSON.stringify(tLinear), { status: 200 });
    });

    render(
      <App
        fetchFn={fetchFn}
        nowMs={() => 100}
        nowSecs={() => NOW_SECS}
        storage={makeMemoryStorage()}
        detailDebounceMs={0}
      />,
    );

    const limitInput = screen.getByLabelText("Result limit");
    const unlimitedCheckbox = screen.getByLabelText("Unlimited");
    const modeSelect = screen.getByLabelText("Search mode");

    await user.clear(limitInput);
    await user.type(limitInput, "75");
    await user.click(unlimitedCheckbox);
    expect(unlimitedCheckbox).toBeChecked();
    expect(limitInput).toBeDisabled();

    // Switching to ranked must disable Unlimited and switch back to bounded preserving 75.
    await user.selectOptions(modeSelect, "ranked");
    expect(unlimitedCheckbox).toBeDisabled();
    expect(unlimitedCheckbox).not.toBeChecked();
    expect(limitInput).toBeEnabled();
    expect(limitInput).toHaveValue("75");

    await user.type(screen.getByLabelText("Search query"), "c++");
    await user.click(screen.getByRole("button", { name: "Search" }));

    const retryBtn = await screen.findByRole("button", { name: "Retry in linear mode" });
    await user.click(retryBtn);

    await waitFor(() => {
      expect(screen.getByText("c++-reference.tar.gz")).toBeInTheDocument();
    });
    expect(modeSelect).toHaveValue("linear");
    expect(fetchFn).toHaveBeenCalledWith(
      expect.stringContaining("/v1/search?q=c%2B%2B&mode=linear&limit=75"),
      expect.anything(),
    );
  });

  it("renders all 4 swarm stats, safe magnet link, Copy Magnet stopPropagation + HTTP fallback, and keyboard navigation", async () => {
    const user = userEvent.setup();
    // Simulate plain HTTP where navigator.clipboard is undefined.
    vi.stubGlobal("navigator", {});
    const execCommand = vi.fn().mockReturnValue(true);
    Object.defineProperty(document, "execCommand", {
      value: execCommand,
      configurable: true,
      writable: true,
    });

    const t1 = makeTorrent(1, {
      name: "first-distro.iso",
      stats: {
        last_seen_at: NOW_SECS - 120,
        discovery_peers: 14,
        passive_hits_total: 88,
        recent_activity_milli: 6500,
      },
    });
    const t2 = makeTorrent(2, {
      name: "second-distro.iso",
      v2_hash: "b".repeat(64), // hybrid v1+v2 torrent still looks up by id
      magnet: "javascript:alert(1)", // adversarial scheme must NOT render an <a> link
    });

    const detailUrls: string[] = [];
    const fetchFn = vi.fn(async (input: RequestInfo | URL) => {
      const url = String(input);
      if (url.startsWith("/v1/search")) {
        return makeNdjsonResponse([t1, t2]);
      }
      detailUrls.push(url);
      const item = url === `/v1/torrents/by-id/${t1.id}` ? t1 : t2;
      return new Response(
        JSON.stringify({ ...item, files: [{ path: `file-${item.id}.iso`, size: 100 }] }),
        { status: 200 },
      );
    });

    render(
      <App
        fetchFn={fetchFn}
        nowMs={() => 100}
        nowSecs={() => NOW_SECS}
        storage={makeMemoryStorage()}
        copyFn={copyToClipboard}
        detailDebounceMs={0}
      />,
    );

    const queryInput = screen.getByLabelText("Search query");
    await user.type(queryInput, "distro");
    await user.click(screen.getByRole("button", { name: "Search" }));

    await waitFor(() => {
      expect(screen.getByText("first-distro.iso")).toBeInTheDocument();
    });

    const listbox = screen.getByRole("listbox", { name: "Search results" });
    const rows = within(listbox).getAllByRole("option");
    expect(rows).toHaveLength(2);

    // Row 1 displays all 4 swarm stats and safe magnet link.
    expect(rows[0]).toHaveTextContent("Act 6.5");
    expect(rows[0]).toHaveTextContent("2m ago");
    expect(rows[0]).toHaveTextContent("88 hits");
    expect(rows[0]).toHaveTextContent("14 peers");
    const magnetLink = within(rows[0]!).getByRole("link", { name: "Magnet" });
    expect(magnetLink).toHaveAttribute("href", t1.magnet);

    // Row 2 has unsafe magnet URI -> link suppressed, "No swarm stats" shown.
    expect(within(rows[1]!).queryByRole("link", { name: "Magnet" })).toBeNull();
    expect(rows[1]).toHaveTextContent("No swarm stats");

    // Clicking Copy Magnet on row 2 must stopPropagation and NOT select row 2.
    await user.click(within(rows[1]!).getByRole("button", { name: "Copy Magnet" }));
    expect(execCommand).toHaveBeenCalledWith("copy");
    expect(rows[1]).toHaveAttribute("aria-selected", "false");
    expect(within(rows[1]!).getByRole("button", { name: "Copied" })).toBeInTheDocument();

    // Global '/' focuses search input when focus is on body, and ArrowDown is ignored inside input/select.
    queryInput.blur();
    fireEvent.keyDown(document.body, { key: "/" });
    expect(document.activeElement).toBe(queryInput);

    fireEvent.keyDown(queryInput, { key: "ArrowDown" });
    expect(rows[0]).toHaveAttribute("aria-selected", "false");

    const sortSelect = screen.getByLabelText("Sort by");
    fireEvent.keyDown(sortSelect, { key: "ArrowDown" });
    expect(rows[0]).toHaveAttribute("aria-selected", "false");

    // ArrowDown / ArrowUp on body navigates selection across results and requests /v1/torrents/by-id/{id}.
    queryInput.blur();
    fireEvent.keyDown(document.body, { key: "ArrowDown" });
    await waitFor(() => expect(rows[0]).toHaveAttribute("aria-selected", "true"));
    await waitFor(() => expect(screen.getByText("file-1.iso")).toBeInTheDocument());

    fireEvent.keyDown(document.body, { key: "ArrowDown" });
    await waitFor(() => expect(rows[1]).toHaveAttribute("aria-selected", "true"));
    await waitFor(() => expect(screen.getByText("file-2.iso")).toBeInTheDocument());

    fireEvent.keyDown(document.body, { key: "ArrowUp" });
    await waitFor(() => expect(rows[0]).toHaveAttribute("aria-selected", "true"));
    expect(detailUrls).toEqual([
      `/v1/torrents/by-id/${t1.id}`,
      `/v1/torrents/by-id/${t2.id}`,
    ]);
  });

  it("caches detail lookups, guards stale slow responses, aborts on selection/search change, handles 501 + Retry, and skips lookup when files present or files_unknown", async () => {
    const user = userEvent.setup();
    const tA = makeTorrent(1, { name: "torrent-A" });
    const tB = makeTorrent(2, { name: "torrent-B" });
    const tUnknown = makeTorrent(3, { name: "torrent-unknown", files_unknown: true });
    const tPreloaded = makeTorrent(4, {
      name: "torrent-preloaded",
      files: [{ path: "preloaded.bin", size: 500 }],
    });

    let resolveSlowA: ((res: Response) => void) | null = null;
    let bCalls = 0;
    let bFailOnce = true;
    const abortedSignals: boolean[] = [];

    const fetchFn = vi.fn((input: RequestInfo | URL, init?: RequestInit) => {
      const url = String(input);
      if (url.startsWith("/v1/search")) {
        return Promise.resolve(makeNdjsonResponse([tA, tB, tUnknown, tPreloaded]));
      }
      if (url === `/v1/torrents/by-id/${tA.id}`) {
        init?.signal?.addEventListener("abort", () => abortedSignals.push(true));
        return new Promise<Response>((resolve) => {
          resolveSlowA = resolve;
        });
      }
      if (url === `/v1/torrents/by-id/${tB.id}`) {
        bCalls += 1;
        if (bFailOnce) {
          bFailOnce = false;
          return Promise.resolve(
            new Response(
              JSON.stringify({
                error: "point lookup is unavailable",
                code: "lookup_unavailable",
              }),
              { status: 501 },
            ),
          );
        }
        return Promise.resolve(
          new Response(
            JSON.stringify({ ...tB, files: [{ path: "b/main.bin", size: 999 }] }),
            { status: 200 },
          ),
        );
      }
      return Promise.reject(new Error(`unexpected URL: ${url}`));
    });

    render(
      <App
        fetchFn={fetchFn}
        nowMs={() => 100}
        nowSecs={() => NOW_SECS}
        storage={makeMemoryStorage()}
        detailDebounceMs={0}
      />,
    );

    await user.type(screen.getByLabelText("Search query"), "test");
    await user.click(screen.getByRole("button", { name: "Search" }));

    await waitFor(() => expect(screen.getByText("torrent-A")).toBeInTheDocument());

    const listbox = screen.getByRole("listbox", { name: "Search results" });
    const rows = within(listbox).getAllByRole("option");

    // Click A (starts slow lookup), then immediately switch to B (aborts A).
    await user.click(rows[0]!);
    await waitFor(() => expect(resolveSlowA).not.toBeNull());
    await user.click(rows[1]!);

    expect(abortedSignals).toEqual([true]);

    // First B lookup returns 501 lookup_unavailable with explicit include_files hint & Retry button.
    await waitFor(() => {
      expect(screen.getByText(/lookup_unavailable/)).toBeInTheDocument();
      expect(screen.getByText(/Point lookup is unavailable on this server/i)).toBeInTheDocument();
      expect(screen.getByText(/re-run the search to inspect file lists/i)).toBeInTheDocument();
    });

    // Even if slow A resolves now after switching to B, stale response must NOT overwrite B!
    resolveSlowA!(
      new Response(
        JSON.stringify({ ...tA, files: [{ path: "stale-A.bin", size: 1 }] }),
        { status: 200 },
      ),
    );
    await waitFor(() => {
      expect(screen.queryByText("stale-A.bin")).toBeNull();
      expect(screen.getByText(/lookup_unavailable/)).toBeInTheDocument();
    });

    // Retry B succeeds, then switching away and back to B hits DetailCache with 0 extra network calls.
    await user.click(screen.getByRole("button", { name: "Retry" }));
    await waitFor(() => {
      expect(screen.getByText("b/main.bin")).toBeInTheDocument();
    });
    expect(bCalls).toBe(2);

    // Selecting files_unknown torrent skips /v1/torrents lookup.
    await user.click(rows[2]!);
    await waitFor(() => {
      expect(screen.getByText("File list unavailable")).toBeInTheDocument();
    });

    // Selecting torrent with pre-populated files skips /v1/torrents lookup.
    await user.click(rows[3]!);
    await waitFor(() => {
      expect(screen.getByText("preloaded.bin")).toBeInTheDocument();
    });

    // Re-selecting B serves from DetailCache without another network call.
    await user.click(rows[1]!);
    await waitFor(() => {
      expect(screen.getByText("b/main.bin")).toBeInTheDocument();
    });
    expect(bCalls).toBe(2);
    expect(
      fetchFn.mock.calls.filter(([u]) => String(u) === `/v1/torrents/by-id/${tUnknown.id}`),
    ).toHaveLength(0);
    expect(
      fetchFn.mock.calls.filter(([u]) => String(u) === `/v1/torrents/by-id/${tPreloaded.id}`),
    ).toHaveLength(0);

    // Selecting A again starts slow lookup; submitting a new search must abort it.
    await user.click(rows[0]!);
    await waitFor(() => expect(abortedSignals).toHaveLength(1));
    await user.click(screen.getByRole("button", { name: "Search" }));
    await waitFor(() => expect(abortedSignals).toHaveLength(2));
  });

  it("persists theme toggle, updates dataset.theme, handles validation, syntax help, and keyboard split resize", async () => {
    const user = userEvent.setup();
    const storage = makeMemoryStorage();

    render(
      <App
        fetchFn={vi.fn(async () => makeNdjsonResponse([]))}
        nowMs={() => 100}
        nowSecs={() => NOW_SECS}
        storage={storage}
      />,
    );

    expect(document.documentElement.dataset.theme).toBe("system");

    const themeSelect = screen.getByLabelText("Theme");
    await user.selectOptions(themeSelect, "dark");
    expect(document.documentElement.dataset.theme).toBe("dark");
    expect(storage.dump()["btindexer.theme"]).toBe("dark");

    await user.selectOptions(themeSelect, "light");
    expect(document.documentElement.dataset.theme).toBe("light");
    expect(storage.dump()["btindexer.theme"]).toBe("light");

    // Validation on empty query
    await user.click(screen.getByRole("button", { name: "Search" }));
    expect(screen.getByRole("alert")).toHaveTextContent("Enter a search query.");

    // Toggle Query Syntax Help
    const helpBtn = screen.getByRole("button", { name: "Query Syntax Help" });
    await user.click(helpBtn);
    expect(screen.getByRole("region", { name: "Query syntax help" })).toBeInTheDocument();

    // Keyboard resize on SplitPane separator persists ratio
    const separator = screen.getByRole("separator");
    expect(separator).toHaveAttribute("aria-valuenow", "56");
    fireEvent.keyDown(separator, { key: "ArrowRight" });
    expect(separator).toHaveAttribute("aria-valuenow", "59");
    expect(Number(storage.dump()["btindexer.splitRatio"])).toBeCloseTo(0.59, 5);
  });

  it("debounces detail lookups on rapid A->B selection, cancels timers on unmount, and aborts active stream + detail on unmount", async () => {
    vi.useFakeTimers();
    const tA = makeTorrent(1, { name: "debounce-A" });
    const tB = makeTorrent(2, { name: "debounce-B" });
    const detailCalls: string[] = [];

    const fetchFn = vi.fn(async (input: RequestInfo | URL) => {
      const url = String(input);
      if (url.startsWith("/v1/search")) {
        return makeNdjsonResponse([tA, tB]);
      }
      detailCalls.push(url);
      const item = url === `/v1/torrents/by-id/${tA.id}` ? tA : tB;
      return new Response(JSON.stringify({ ...item, files: [{ path: "f.bin", size: 10 }] }), {
        status: 200,
      });
    });

    const { unmount } = render(
      <App
        fetchFn={fetchFn}
        nowMs={() => Date.now()}
        nowSecs={() => NOW_SECS}
        storage={makeMemoryStorage()}
        detailDebounceMs={80}
      />,
    );

    fireEvent.change(screen.getByLabelText("Search query"), { target: { value: "debounce" } });
    fireEvent.submit(screen.getByRole("button", { name: "Search" }).closest("form")!);

    await act(async () => {
      await vi.advanceTimersByTimeAsync(10);
    });

    const rows = within(screen.getByRole("listbox", { name: "Search results" })).getAllByRole(
      "option",
    );

    // Click A, wait 30ms (< 80ms), switch to B -> A must never be fetched.
    fireEvent.click(rows[0]!);
    await act(async () => {
      await vi.advanceTimersByTimeAsync(30);
    });
    expect(detailCalls).toEqual([]);

    fireEvent.click(rows[1]!);
    await act(async () => {
      await vi.advanceTimersByTimeAsync(40);
    });
    expect(detailCalls).toEqual([]);

    await act(async () => {
      await vi.advanceTimersByTimeAsync(50);
    });
    expect(detailCalls).toEqual([`/v1/torrents/by-id/${tB.id}`]);

    // Select A again and unmount before 80ms debounce fires -> timer cancelled, A never fetched.
    fireEvent.click(rows[0]!);
    unmount();
    await act(async () => {
      await vi.advanceTimersByTimeAsync(120);
    });
    expect(detailCalls).toEqual([`/v1/torrents/by-id/${tB.id}`]);
  });

  it("rejects 200 OK mismatched torrent.id as [invalid_payload] without caching and allows Retry", async () => {
    const user = userEvent.setup();
    const tTarget = makeTorrent(15, { name: "target-item", v2_hash: "c".repeat(64) });
    const tOther = makeTorrent(16, { name: "other-item" });

    let lookupCalls = 0;
    const fetchFn = vi.fn(async (input: RequestInfo | URL) => {
      const url = String(input);
      if (url.startsWith("/v1/search")) {
        return makeNdjsonResponse([tTarget, tOther]);
      }
      if (url === `/v1/torrents/by-id/${tTarget.id}`) {
        lookupCalls += 1;
        if (lookupCalls === 1) {
          // Server erroneously returns a different torrent's id on 200 OK.
          return new Response(
            JSON.stringify({
              ...tTarget,
              id: 999,
              files: [{ path: "wrong-torrent.bin", size: 123 }],
            }),
            { status: 200 },
          );
        }
        return new Response(
          JSON.stringify({
            ...tTarget,
            files: [{ path: "verified-target.bin", size: 456 }],
          }),
          { status: 200 },
        );
      }
      return new Response(JSON.stringify({ ...tOther, files: [{ path: "other.bin", size: 10 }] }), {
        status: 200,
      });
    });

    render(
      <App
        fetchFn={fetchFn}
        nowMs={() => 100}
        nowSecs={() => NOW_SECS}
        storage={makeMemoryStorage()}
        detailDebounceMs={0}
      />,
    );

    await user.type(screen.getByLabelText("Search query"), "mismatch");
    await user.click(screen.getByRole("button", { name: "Search" }));
    await waitFor(() => expect(screen.getByText("target-item")).toBeInTheDocument());

    const rows = within(screen.getByRole("listbox", { name: "Search results" })).getAllByRole(
      "option",
    );
    await user.click(rows[0]!);

    await waitFor(() => {
      expect(screen.getByRole("alert")).toHaveTextContent(
        /HTTP 200 \[invalid_payload\] Torrent ID mismatch in server response/,
      );
    });
    expect(screen.queryByText("wrong-torrent.bin")).toBeNull();
    expect(lookupCalls).toBe(1);

    // Switching away and back must NOT serve a cached entry because errors are never cached.
    await user.click(rows[1]!);
    await waitFor(() => expect(screen.getByText("other.bin")).toBeInTheDocument());

    // Clicking target again issues a fresh lookup (call #2).
    await user.click(rows[0]!);
    await waitFor(() => expect(screen.getByText("verified-target.bin")).toBeInTheDocument());
    expect(lookupCalls).toBe(2);
  });

  it("retries directly via Retry button after 200 OK mismatched torrent.id [invalid_payload]", async () => {
    const user = userEvent.setup();
    const tTarget = makeTorrent(21, { name: "retry-mismatch" });

    let lookupCalls = 0;
    const fetchFn = vi.fn(async (input: RequestInfo | URL) => {
      const url = String(input);
      if (url.startsWith("/v1/search")) {
        return makeNdjsonResponse([tTarget]);
      }
      if (url === `/v1/torrents/by-id/${tTarget.id}`) {
        lookupCalls += 1;
        if (lookupCalls === 1) {
          return new Response(
            JSON.stringify({
              ...tTarget,
              id: 22,
              files: [{ path: "mismatched.bin", size: 50 }],
            }),
            { status: 200 },
          );
        }
        return new Response(
          JSON.stringify({
            ...tTarget,
            files: [{ path: "recovered.bin", size: 50 }],
          }),
          { status: 200 },
        );
      }
      return Promise.reject(new Error(`unexpected URL: ${url}`));
    });

    render(
      <App
        fetchFn={fetchFn}
        nowMs={() => 100}
        nowSecs={() => NOW_SECS}
        storage={makeMemoryStorage()}
        detailDebounceMs={0}
      />,
    );

    await user.type(screen.getByLabelText("Search query"), "retry");
    await user.click(screen.getByRole("button", { name: "Search" }));
    await waitFor(() => expect(screen.getByText("retry-mismatch")).toBeInTheDocument());

    await user.click(
      within(screen.getByRole("listbox", { name: "Search results" })).getByRole("option"),
    );
    await waitFor(() => {
      expect(screen.getByRole("alert")).toHaveTextContent(/\[invalid_payload\]/);
    });
    expect(lookupCalls).toBe(1);

    await user.click(screen.getByRole("button", { name: "Retry" }));
    await waitFor(() => {
      expect(screen.getByText("recovered.bin")).toBeInTheDocument();
    });
    expect(lookupCalls).toBe(2);
  });

  it("aborts both in-flight search stream and detail lookup on unmount, and aborts prior search on concurrent replacement", async () => {
    const user = userEvent.setup();
    const t1 = makeTorrent(1, { name: "stream1-item" });
    const t2 = makeTorrent(2, { name: "stream2-item" });

    let stream1Ctrl: ReadableStreamDefaultController<Uint8Array> | null = null;
    let search1Signal: AbortSignal | null | undefined;
    let search2Signal: AbortSignal | null | undefined;
    let detailSignal: AbortSignal | null | undefined;
    let searchCount = 0;

    const fetchFn = vi.fn((input: RequestInfo | URL, init?: RequestInit) => {
      const url = String(input);
      if (url.startsWith("/v1/search")) {
        searchCount += 1;
        if (searchCount === 1) {
          search1Signal = init?.signal;
          const s1 = new ReadableStream<Uint8Array>({
            start(ctrl) {
              stream1Ctrl = ctrl;
              ctrl.enqueue(encoder.encode(`${JSON.stringify(t1)}\n`));
            },
          });
          return Promise.resolve(
            new Response(s1, {
              status: 200,
              headers: { "Content-Type": "application/x-ndjson" },
            }),
          );
        }
        search2Signal = init?.signal;
        const s2 = new ReadableStream<Uint8Array>({
          start(ctrl) {
            ctrl.enqueue(encoder.encode(`${JSON.stringify(t2)}\n`));
          },
        });
        return Promise.resolve(
          new Response(s2, {
            status: 200,
            headers: { "Content-Type": "application/x-ndjson" },
          }),
        );
      }
      detailSignal = init?.signal;
      return new Promise<Response>(() => {
        // Pending detail request until aborted.
      });
    });

    const { unmount } = render(
      <App
        fetchFn={fetchFn}
        nowMs={() => 100}
        nowSecs={() => NOW_SECS}
        storage={makeMemoryStorage()}
        detailDebounceMs={0}
      />,
    );

    await user.type(screen.getByLabelText("Search query"), "q1");
    await user.click(screen.getByRole("button", { name: "Search" }));
    await waitFor(() => expect(screen.getByText("stream1-item")).toBeInTheDocument());
    expect(search1Signal?.aborted).toBe(false);

    // Submit Search 2 while Search 1 is still streaming -> Search 1 is aborted and replaced.
    await user.clear(screen.getByLabelText("Search query"));
    await user.type(screen.getByLabelText("Search query"), "q2");
    await user.click(screen.getByRole("button", { name: "Search" }));

    await waitFor(() => expect(screen.getByText("stream2-item")).toBeInTheDocument());
    expect(search1Signal?.aborted).toBe(true);
    expect(screen.queryByText("stream1-item")).toBeNull();
    expect(stream1Ctrl).not.toBeNull();

    // Select stream2-item to start an in-flight detail request, then unmount App.
    const row2 = within(screen.getByRole("listbox", { name: "Search results" })).getByRole(
      "option",
    );
    await user.click(row2);
    await waitFor(() => expect(detailSignal).toBeDefined());
    expect(detailSignal?.aborted).toBe(false);
    expect(search2Signal?.aborted).toBe(false);

    unmount();
    expect(search2Signal?.aborted).toBe(true);
    expect(detailSignal?.aborted).toBe(true);
  });

  it("handles 503 search_index_disabled, B3 retry after invalid draft edit, mid-stream/zero-hit stream_error, malformed badge, limit validation, and SplitPane pointer drag", async () => {
    const user = userEvent.setup();
    const storage = makeMemoryStorage();
    const tPartial = makeTorrent(5, { name: "partial-hit" });
    const tLinear = makeTorrent(6, { name: "linear-recovered" });

    let modeToServe: "disabled" | "stream_err_partial" | "stream_err_zero" | "ok" = "disabled";

    const fetchFn = vi.fn(async (input: RequestInfo | URL) => {
      const url = String(input);
      if (url.includes("mode=linear")) {
        return makeNdjsonResponse([tLinear]);
      }
      if (modeToServe === "disabled") {
        return new Response(
          JSON.stringify({ error: "search index disabled", code: "search_index_disabled" }),
          { status: 503 },
        );
      }
      if (modeToServe === "stream_err_partial") {
        const body =
          `${JSON.stringify(tPartial)}\n` +
          `{corrupt-ndjson\n` +
          `${JSON.stringify({ error: "search stream failed", code: "stream_error" })}\n`;
        return new Response(
          new ReadableStream<Uint8Array>({
            start(ctrl) {
              ctrl.enqueue(encoder.encode(body));
              ctrl.close();
            },
          }),
          { status: 200, headers: { "Content-Type": "application/x-ndjson" } },
        );
      }
      if (modeToServe === "stream_err_zero") {
        const body = `${JSON.stringify({ error: "search stream failed", code: "stream_error" })}\n`;
        return new Response(
          new ReadableStream<Uint8Array>({
            start(ctrl) {
              ctrl.enqueue(encoder.encode(body));
              ctrl.close();
            },
          }),
          { status: 200, headers: { "Content-Type": "application/x-ndjson" } },
        );
      }
      return makeNdjsonResponse([]);
    });

    render(
      <App
        fetchFn={fetchFn}
        nowMs={() => 100}
        nowSecs={() => NOW_SECS}
        storage={storage}
        detailDebounceMs={0}
      />,
    );

    // Invalid limit validation ("0" / "abc")
    const queryInput = screen.getByLabelText("Search query");
    const limitInput = screen.getByLabelText("Result limit");
    await user.type(queryInput, "ubuntu");
    await user.clear(limitInput);
    await user.type(limitInput, "0");
    await user.click(screen.getByRole("button", { name: "Search" }));
    expect(screen.getByRole("alert")).toHaveTextContent("Limit must be a positive integer.");

    await user.clear(limitInput);
    await user.type(limitInput, "abc");
    await user.click(screen.getByRole("button", { name: "Search" }));
    expect(screen.getByRole("alert")).toHaveTextContent("Limit must be a positive integer.");

    // Valid limit -> 503 search_index_disabled -> edit draft to invalid/empty -> Retry in linear mode still uses failed query!
    await user.clear(limitInput);
    await user.type(limitInput, "50");
    await user.click(screen.getByRole("button", { name: "Search" }));
    const retryBtn = await screen.findByRole("button", { name: "Retry in linear mode" });

    // B3 regression: corrupt draft before clicking Retry in linear mode
    await user.clear(queryInput);
    await user.clear(limitInput);
    await user.type(limitInput, "0");
    await user.click(retryBtn);

    await waitFor(() => expect(screen.getByText("linear-recovered")).toBeInTheDocument());
    expect(queryInput).toHaveValue("ubuntu");
    expect(limitInput).toHaveValue("50");
    expect(screen.getByLabelText("Search mode")).toHaveValue("linear");
    expect(fetchFn).toHaveBeenLastCalledWith(
      expect.stringContaining("/v1/search?q=ubuntu&mode=linear&limit=50"),
      expect.anything(),
    );

    // Mid-stream stream_error preserves partial hits, displays malformed badge and warning banner.
    modeToServe = "stream_err_partial";
    await user.selectOptions(screen.getByLabelText("Search mode"), "stream");
    await user.click(screen.getByRole("button", { name: "Search" }));
    await waitFor(() => {
      expect(screen.getByText("partial-hit")).toBeInTheDocument();
      expect(screen.getByText("1 malformed line skipped")).toBeInTheDocument();
      expect(screen.getByText(/Stream interrupted \(stream_error\)/i)).toBeInTheDocument();
    });

    // Zero-hit stream_error displays interrupted empty-state message.
    modeToServe = "stream_err_zero";
    await user.click(screen.getByRole("button", { name: "Search" }));
    await waitFor(() => {
      expect(
        screen.getByText("Search stream was interrupted before any results arrived."),
      ).toBeInTheDocument();
    });

    // SplitPane pointer drag clamping at [25, 75]
    if (typeof window.PointerEvent === "undefined") {
      class FakePointerEvent extends MouseEvent {
        readonly pointerId: number;
        constructor(type: string, init: PointerEventInit = {}) {
          super(type, init);
          this.pointerId = init.pointerId ?? 0;
        }
      }
      vi.stubGlobal("PointerEvent", FakePointerEvent);
    }

    const separator = screen.getByRole("separator");
    const splitContainer = separator.parentElement!;
    vi.spyOn(splitContainer, "getBoundingClientRect").mockReturnValue({
      left: 0,
      width: 1000,
      top: 0,
      right: 1000,
      bottom: 640,
      height: 640,
      x: 0,
      y: 0,
      toJSON: () => ({}),
    });

    fireEvent.pointerDown(separator, { button: 0, clientX: 500, pointerId: 1 });
    expect(separator).toHaveAttribute("aria-valuenow", "50");

    fireEvent.pointerMove(separator, { clientX: 100, pointerId: 1 });
    expect(separator).toHaveAttribute("aria-valuenow", "25");

    fireEvent.pointerMove(separator, { clientX: 900, pointerId: 1 });
    expect(separator).toHaveAttribute("aria-valuenow", "75");

    fireEvent.pointerMove(separator, { clientX: 400, pointerId: 1 });
    expect(separator).toHaveAttribute("aria-valuenow", "40");
    fireEvent.pointerUp(separator, { pointerId: 1 });
    expect(Number(storage.dump()["btindexer.splitRatio"])).toBeCloseTo(0.4, 5);
  });

  it("emits zero /v1/search/parse requests when AST panel is collapsed or query is empty/whitespace, and documents new syntax in Query Syntax Help", async () => {
    const user = userEvent.setup();
    const parseCalls: string[] = [];

    const fetchFn = vi.fn(async (input: RequestInfo | URL) => {
      const url = String(input);
      if (url.startsWith("/v1/search/parse")) {
        parseCalls.push(url);
        return new Response(
          JSON.stringify({ ast: { type: "term", value: "ubuntu", quoted: false } }),
          { status: 200 },
        );
      }
      return makeNdjsonResponse([]);
    });

    render(
      <App
        fetchFn={fetchFn}
        nowMs={() => 100}
        nowSecs={() => NOW_SECS}
        storage={makeMemoryStorage()}
        astDebounceMs={50}
      />,
    );

    const astToggle = screen.getByRole("button", { name: "Query AST" });
    expect(astToggle).toHaveAttribute("aria-expanded", "false");
    expect(astToggle).toHaveAttribute("aria-controls", "query-ast-panel");

    // Typing and submitting while collapsed emits zero /v1/search/parse calls.
    const queryInput = screen.getByLabelText("Search query");
    await user.type(queryInput, "ubuntu");
    await user.click(screen.getByRole("button", { name: "Search" }));
    await new Promise((r) => setTimeout(r, 80));
    expect(parseCalls).toEqual([]);

    // Clear query to whitespace, then expand Query AST -> still 0 parse requests and shows empty prompt.
    await user.clear(queryInput);
    await user.type(queryInput, "   ");
    await user.click(astToggle);
    expect(astToggle).toHaveAttribute("aria-expanded", "true");
    expect(screen.getByRole("region", { name: "Query AST inspector" })).toHaveTextContent(
      "Type a query to inspect its parsed AST.",
    );
    await new Promise((r) => setTimeout(r, 80));
    expect(parseCalls).toEqual([]);

    // Query Syntax Help documents new syntax rules.
    await user.click(screen.getByRole("button", { name: "Query Syntax Help" }));
    const helpRegion = screen.getByRole("region", { name: "Query syntax help" });
    expect(helpRegion).toHaveTextContent(/name:<expr>/);
    expect(helpRegion).toHaveTextContent(/files:<expr>/);
    expect(helpRegion).toHaveTextContent(/NEAR@N\(t1 t2 \.\.\.\)/);
    expect(helpRegion).toHaveTextContent(/ANY@N\(c1 c2 \.\.\.\)/);
    expect(helpRegion).toHaveTextContent(/\^weight/);
    expect(helpRegion).toHaveTextContent(/Non-negation rule/i);
    expect(helpRegion).toHaveTextContent(/"name:foo"/);
  });

  it("debounces /v1/search/parse while typing, refreshes immediately on submit without duplicate request, discards stale responses, and updates mode notices", async () => {
    vi.useFakeTimers();
    const parseUrls: string[] = [];
    let resolveDelayedFirst: ((res: Response) => void) | null = null;
    let firstParse = true;

    const fetchFn = vi.fn((input: RequestInfo | URL) => {
      const url = String(input);
      if (url.startsWith("/v1/search/parse")) {
        parseUrls.push(url);
        if (firstParse) {
          firstParse = false;
          return new Promise<Response>((resolve) => {
            resolveDelayedFirst = resolve;
          });
        }
        return Promise.resolve(
          new Response(
            JSON.stringify({
              ast: {
                type: "boost",
                weight: 3,
                child: {
                  type: "near",
                  slop: 2,
                  terms: [
                    { value: "ubuntu", quoted: false },
                    { value: "24.04", quoted: true },
                  ],
                },
              },
            }),
            { status: 200 },
          ),
        );
      }
      return Promise.resolve(makeNdjsonResponse([]));
    });

    render(
      <App
        fetchFn={fetchFn}
        nowMs={() => Date.now()}
        nowSecs={() => NOW_SECS}
        storage={makeMemoryStorage()}
        astDebounceMs={200}
      />,
    );

    fireEvent.click(screen.getByRole("button", { name: "Query AST" }));
    const queryInput = screen.getByLabelText("Search query");

    // 1. Typing while open debounces /v1/search/parse by 200ms.
    fireEvent.change(queryInput, { target: { value: "first" } });
    await act(async () => {
      await vi.advanceTimersByTimeAsync(150);
    });
    expect(parseUrls).toEqual([]);

    await act(async () => {
      await vi.advanceTimersByTimeAsync(60);
    });
    expect(parseUrls).toEqual(["/v1/search/parse?q=first"]);
    expect(resolveDelayedFirst).not.toBeNull();

    // 2. While first request is still pending, type new query and immediately submit Search
    //    before 200ms debounce expires -> cancels pending timer and fires immediate parse with no duplicate.
    fireEvent.change(queryInput, { target: { value: 'NEAR@2(ubuntu "24.04")^3' } });
    await act(async () => {
      await vi.advanceTimersByTimeAsync(50);
    });
    expect(parseUrls).toEqual(["/v1/search/parse?q=first"]);

    fireEvent.submit(screen.getByRole("button", { name: "Search" }).closest("form")!);
    await act(async () => {
      await vi.advanceTimersByTimeAsync(10);
    });
    expect(parseUrls).toEqual([
      "/v1/search/parse?q=first",
      `/v1/search/parse?q=${encodeURIComponent('NEAR@2(ubuntu "24.04")^3')}`,
    ]);

    // Advance well past 200ms debounce to prove no duplicate debounced parse fires.
    await act(async () => {
      await vi.advanceTimersByTimeAsync(300);
    });
    expect(parseUrls).toHaveLength(2);

    const astRegion = screen.getByRole("region", { name: "Query AST inspector" });
    expect(within(astRegion).getByText("^3")).toBeInTheDocument();
    expect(within(astRegion).getByText("NEAR@2")).toBeInTheDocument();

    // 3. Out-of-order delayed response from first request must be discarded by astSeqRef.
    await act(async () => {
      resolveDelayedFirst!(
        new Response(
          JSON.stringify({ ast: { type: "term", value: "stale-first", quoted: false } }),
          { status: 200 },
        ),
      );
      await Promise.resolve();
    });
    expect(within(astRegion).queryByText("stale-first")).toBeNull();
    expect(within(astRegion).getByText("NEAR@2")).toBeInTheDocument();

    // 4. Switching draft.mode updates mode-contextual notices without firing extra parse calls.
    expect(within(astRegion).getByText(/Per-clause boosts/i)).toBeInTheDocument();
    expect(within(astRegion).queryByText(/not supported in/i)).toBeNull();

    const modeSelect = screen.getByLabelText("Search mode");
    fireEvent.change(modeSelect, { target: { value: "ranked" } });
    expect(within(astRegion).queryByText(/Per-clause boosts/i)).toBeNull();
    expect(within(astRegion).queryByText(/not supported in/i)).toBeNull();

    fireEvent.change(modeSelect, { target: { value: "linear" } });
    expect(within(astRegion).getByText(/Per-clause boosts/i)).toBeInTheDocument();
    expect(within(astRegion).getByText(/not supported in/i)).toBeInTheDocument();
    expect(parseUrls).toHaveLength(2);
  });

  it("shows inline 400 invalid_query errors and aborts in-flight /v1/search/parse on panel close and unmount", async () => {
    const user = userEvent.setup();
    const parseSignals: AbortSignal[] = [];
    let mode: "invalid" | "hang" = "invalid";

    const fetchFn = vi.fn((input: RequestInfo | URL, init?: RequestInit) => {
      const url = String(input);
      if (url.startsWith("/v1/search/parse")) {
        if (init?.signal) {
          parseSignals.push(init.signal);
        }
        if (mode === "invalid") {
          return Promise.resolve(
            new Response(
              JSON.stringify({ error: "unexpected operator AND", code: "invalid_query" }),
              { status: 400 },
            ),
          );
        }
        return new Promise<Response>(() => {
          // Hang until aborted.
        });
      }
      return Promise.resolve(makeNdjsonResponse([]));
    });

    const { unmount } = render(
      <App
        fetchFn={fetchFn}
        nowMs={() => 100}
        nowSecs={() => NOW_SECS}
        storage={makeMemoryStorage()}
        astDebounceMs={0}
      />,
    );

    const astToggle = screen.getByRole("button", { name: "Query AST" });
    await user.click(astToggle);
    const queryInput = screen.getByLabelText("Search query");

    await user.type(queryInput, "AND");
    const astRegion = screen.getByRole("region", { name: "Query AST inspector" });
    await waitFor(() => {
      expect(within(astRegion).getByRole("alert")).toHaveTextContent(
        "HTTP 400 [invalid_query] unexpected operator AND",
      );
    });

    // Closing the AST panel aborts an in-flight parse request.
    mode = "hang";
    await user.type(queryInput, " foo");
    await waitFor(() => expect(parseSignals.at(-1)?.aborted).toBe(false));
    const signalOnClose = parseSignals.at(-1)!;
    await user.click(astToggle);
    expect(signalOnClose.aborted).toBe(true);

    // Reopening starts a new parse request; unmounting App aborts it.
    await user.click(astToggle);
    await waitFor(() => expect(parseSignals.length).toBeGreaterThan(1));
    const signalOnUnmount = parseSignals.at(-1)!;
    expect(signalOnUnmount.aborted).toBe(false);
    unmount();
    expect(signalOnUnmount.aborted).toBe(true);
  });

  it("shows 'Retry in stream mode' on 400 unsupported_in_linear_mode, retries using the failed submitted query, and syncs draft.mode", async () => {
    const user = userEvent.setup();
    const hit = makeTorrent(88, { name: "near-stream-hit.iso" });

    const fetchFn = vi.fn(async (input: RequestInfo | URL) => {
      const url = String(input);
      if (url.includes("mode=linear")) {
        return new Response(
          JSON.stringify({
            error: "NEAR@N is not supported in linear mode",
            code: "unsupported_in_linear_mode",
          }),
          { status: 400 },
        );
      }
      if (url.includes("mode=stream")) {
        return makeNdjsonResponse([hit]);
      }
      return new Response(JSON.stringify({ ast: { type: "term", value: "x", quoted: false } }), {
        status: 200,
      });
    });

    render(
      <App
        fetchFn={fetchFn}
        nowMs={() => 100}
        nowSecs={() => NOW_SECS}
        storage={makeMemoryStorage()}
      />,
    );

    const queryInput = screen.getByLabelText("Search query");
    const limitInput = screen.getByLabelText("Result limit");
    const modeSelect = screen.getByLabelText("Search mode");

    await user.selectOptions(modeSelect, "linear");
    await user.clear(limitInput);
    await user.type(limitInput, "35");
    await user.type(queryInput, "NEAR@2(ubuntu focal)");
    await user.click(screen.getByRole("button", { name: "Search" }));

    const retryStreamBtn = await screen.findByRole("button", { name: "Retry in stream mode" });
    expect(screen.queryByRole("button", { name: "Retry in linear mode" })).toBeNull();

    // Edit draft to invalid/different values before clicking Retry in stream mode.
    await user.clear(queryInput);
    await user.clear(limitInput);
    await user.type(limitInput, "0");
    await user.click(retryStreamBtn);

    await waitFor(() => {
      expect(screen.getByText("near-stream-hit.iso")).toBeInTheDocument();
    });
    expect(modeSelect).toHaveValue("stream");
    expect(queryInput).toHaveValue("NEAR@2(ubuntu focal)");
    expect(limitInput).toHaveValue("35");
    expect(fetchFn).toHaveBeenLastCalledWith(
      `/v1/search?${new URLSearchParams({
        q: "NEAR@2(ubuntu focal)",
        mode: "stream",
        limit: "35",
      }).toString()}`,
      expect.anything(),
    );
  });
});
