import "@testing-library/jest-dom/vitest";
import { cleanup, render, screen } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import type { TorrentDto } from "../../src/api/types";
import { DetailsPane } from "../../src/components/DetailsPane";
import type { DetailLoadState } from "../../src/state/searchState";

const NOW_SECS = 1_700_000_600;
const V1 = "1111111111111111111111111111111111111111";
const V2 = "2222222222222222222222222222222222222222222222222222222222222222";

function makeTorrent(overrides: Partial<TorrentDto> = {}): TorrentDto {
  return {
    id: 77,
    v1_hash: V1,
    v2_hash: V2,
    magnet: `magnet:?xt=urn:btih:${V1}`,
    name: "ubuntu-24.04-desktop.iso",
    total_size: 4_194_304,
    file_count: 1,
    source: "dht_crawl",
    private: false,
    files_truncated: false,
    files_unknown: false,
    discovered_at: NOW_SECS - 3600,
    ...overrides,
  };
}

describe("DetailsPane", () => {
  beforeEach(() => {
    vi.spyOn(HTMLElement.prototype, "clientHeight", "get").mockReturnValue(640);
    vi.spyOn(HTMLElement.prototype, "clientWidth", "get").mockReturnValue(640);
  });

  afterEach(() => {
    cleanup();
    vi.restoreAllMocks();
  });

  it("renders clean empty state when no torrent is selected", () => {
    render(
      <DetailsPane
        selectedTorrent={null}
        detailState={{ kind: "idle" }}
        onRetryLookup={vi.fn()}
        copyFn={vi.fn(async () => true)}
        nowSecs={() => NOW_SECS}
      />,
    );
    expect(screen.getByText(/Select a torrent to inspect/i)).toBeInTheDocument();
  });

  it("renders single-file torrent row when files is empty, file_count === 1, and !files_truncated", async () => {
    const user = userEvent.setup();
    const copyFn = vi.fn(async () => true);
    const torrent = makeTorrent({
      private: true,
      files: [],
      file_count: 1,
      files_truncated: false,
    });
    const detailState: DetailLoadState = { kind: "loaded", torrent };

    render(
      <DetailsPane
        selectedTorrent={torrent}
        detailState={detailState}
        onRetryLookup={vi.fn()}
        copyFn={copyFn}
        nowSecs={() => NOW_SECS}
      />,
    );

    expect(screen.getByText("Single-file torrent")).toBeInTheDocument();
    expect(screen.getByText("Private")).toBeInTheDocument();
    expect(screen.getByText("dht_crawl")).toBeInTheDocument();
    expect(screen.getByText("No swarm statistics recorded")).toBeInTheDocument();

    const filesSection = screen.getByRole("region", { name: "File list" });
    expect(filesSection).toHaveTextContent("ubuntu-24.04-desktop.iso");
    expect(filesSection).toHaveTextContent("4.00 MiB");

    // Verify copy buttons for magnet, v1, and v2 hashes
    const copyButtons = screen.getAllByRole("button", { name: "Copy" });
    await user.click(copyButtons[0]!);
    expect(copyFn).toHaveBeenCalledWith(V1);
    await user.click(copyButtons[1]!);
    expect(copyFn).toHaveBeenCalledWith(V2);
  });

  it("renders files_unknown and files_truncated banners including 0-stored-files truncation", () => {
    const unknownTorrent = makeTorrent({ files_unknown: true, file_count: 0 });
    const { rerender } = render(
      <DetailsPane
        selectedTorrent={unknownTorrent}
        detailState={{ kind: "loaded", torrent: unknownTorrent }}
        onRetryLookup={vi.fn()}
        copyFn={vi.fn(async () => true)}
        nowSecs={() => NOW_SECS}
      />,
    );
    expect(screen.getByText("File list unavailable")).toBeInTheDocument();

    const truncatedZero = makeTorrent({
      files_truncated: true,
      file_count: 42,
      files: [],
    });
    rerender(
      <DetailsPane
        selectedTorrent={truncatedZero}
        detailState={{ kind: "loaded", torrent: truncatedZero }}
        onRetryLookup={vi.fn()}
        copyFn={vi.fn(async () => true)}
        nowSecs={() => NOW_SECS}
      />,
    );
    expect(
      screen.getByText("File list truncated (0 stored files out of 42 total)"),
    ).toBeInTheDocument();

    const truncatedTop = makeTorrent({
      files_truncated: true,
      file_count: 100,
      files: [
        { path: "a/big.mkv", size: 5000 },
        { path: "b/small.txt", size: 100 },
      ],
    });
    rerender(
      <DetailsPane
        selectedTorrent={truncatedTop}
        detailState={{ kind: "loaded", torrent: truncatedTop }}
        onRetryLookup={vi.fn()}
        copyFn={vi.fn(async () => true)}
        nowSecs={() => NOW_SECS}
      />,
    );
    expect(screen.getByText("Showing top 2 largest files out of 100 total")).toBeInTheDocument();
  });

  it("supports local file filtering and sorting on multi-file virtualized list", async () => {
    const user = userEvent.setup();
    const torrent = makeTorrent({
      file_count: 3,
      files: [
        { path: "docs/readme.md", size: 1024 },
        { path: "src/main.rs", size: 4096 },
        { path: "assets/logo.svg", size: 512 },
      ],
    });

    const { rerender } = render(
      <DetailsPane
        selectedTorrent={torrent}
        detailState={{ kind: "loaded", torrent }}
        onRetryLookup={vi.fn()}
        copyFn={vi.fn(async () => true)}
        nowSecs={() => NOW_SECS}
      />,
    );

    const filesBox = screen.getByLabelText("Torrent files");
    expect(filesBox).toHaveTextContent("assets/logo.svg");
    expect(filesBox).toHaveTextContent("docs/readme.md");
    expect(filesBox).toHaveTextContent("src/main.rs");

    // Sort by Size (defaults to desc -> main.rs 4 KiB first)
    await user.selectOptions(screen.getByLabelText("Sort files by"), "size");
    const rowsDesc = filesBox.querySelectorAll(".file-row");
    expect(rowsDesc[0]).toHaveTextContent("src/main.rs");

    // Toggle direction to asc -> logo.svg 512 B first
    await user.click(screen.getByLabelText("File sort direction"));
    const rowsAsc = filesBox.querySelectorAll(".file-row");
    expect(rowsAsc[0]).toHaveTextContent("assets/logo.svg");

    // Filter files locally
    const filterInput = screen.getByLabelText("Filter files");
    await user.type(filterInput, "main");
    expect(screen.getByLabelText("Torrent files")).toHaveTextContent("src/main.rs");
    expect(screen.getByLabelText("Torrent files")).not.toHaveTextContent("assets/logo.svg");

    await user.type(filterInput, "nonexistent");
    expect(screen.getByText("No files match filter.")).toBeInTheDocument();

    // Switching to another torrent resets file filter and sort state.
    const nextTorrent = makeTorrent({
      id: 88,
      name: "other.tar",
      file_count: 2,
      files: [
        { path: "z/last.txt", size: 10 },
        { path: "a/first.txt", size: 200 },
      ],
    });
    rerender(
      <DetailsPane
        selectedTorrent={nextTorrent}
        detailState={{ kind: "loaded", torrent: nextTorrent }}
        onRetryLookup={vi.fn()}
        copyFn={vi.fn(async () => true)}
        nowSecs={() => NOW_SECS}
      />,
    );
    expect(screen.getByLabelText("Filter files")).toHaveValue("");
    expect(screen.getByLabelText("Sort files by")).toHaveValue("path");
    expect(screen.getByLabelText("File sort direction")).toHaveTextContent("↑ Asc");
  });

  it("guards unsafe magnet URIs, renders all swarm metrics, enforces torrentId matching, and scopes copy feedback", async () => {
    const user = userEvent.setup();
    const tA = makeTorrent({
      id: 101,
      v1_hash: V1,
      v2_hash: null,
      magnet: "javascript:alert(1)",
      stats: {
        last_seen_at: NOW_SECS - 120,
        discovery_peers: 9,
        passive_hits_total: 44,
        recent_activity_milli: 7200,
      },
      files: [{ path: "a.bin", size: 100 }],
    });
    const tBHash = "3333333333333333333333333333333333333333";
    const tB = makeTorrent({
      id: 102,
      v1_hash: tBHash,
      v2_hash: null,
      name: "torrent-b",
      files: [{ path: "b.bin", size: 200 }],
    });

    const onRetry = vi.fn();
    let copyShouldSucceed = true;
    const copyFn = vi.fn(async () => copyShouldSucceed);

    // Loading state matching tA
    const { rerender } = render(
      <DetailsPane
        selectedTorrent={tA}
        detailState={{ kind: "loading", torrentId: tA.id }}
        onRetryLookup={onRetry}
        copyFn={copyFn}
        nowSecs={() => NOW_SECS}
      />,
    );

    expect(screen.queryByRole("link", { name: "Open Magnet" })).toBeNull();
    expect(screen.getByText("Loading file list…")).toBeInTheDocument();

    // Mismatched loading detailState (tA's torrentId while tB is selected) must NOT render stale loading banner.
    rerender(
      <DetailsPane
        selectedTorrent={tB}
        detailState={{ kind: "loading", torrentId: tA.id }}
        onRetryLookup={onRetry}
        copyFn={copyFn}
        nowSecs={() => NOW_SECS}
      />,
    );
    expect(screen.queryByText("Loading file list…")).toBeNull();
    expect(screen.getByText("b.bin")).toBeInTheDocument();

    // Restore loading state on tA to verify swarm stats + Copy Magnet feedback scope (B2).
    rerender(
      <DetailsPane
        selectedTorrent={tA}
        detailState={{ kind: "loading", torrentId: tA.id }}
        onRetryLookup={onRetry}
        copyFn={copyFn}
        nowSecs={() => NOW_SECS}
      />,
    );

    const swarmSection = screen.getByRole("region", { name: "Swarm statistics" });
    expect(swarmSection).toHaveTextContent("7.2 (high)");
    expect(swarmSection).toHaveTextContent("2m ago");
    expect(swarmSection).toHaveTextContent("44");
    expect(swarmSection).toHaveTextContent("9");

    // Copy Magnet succeeds on tA, then switching to tB must NOT leak "Copied" label (B2).
    await user.click(screen.getByRole("button", { name: "Copy Magnet" }));
    expect(screen.getByRole("button", { name: "Copied" })).toBeInTheDocument();

    // Mismatched detailState (tA's torrentId error while tB is selected) must NOT render stale error (B1)!
    rerender(
      <DetailsPane
        selectedTorrent={tB}
        detailState={{
          kind: "error",
          torrentId: tA.id,
          httpStatus: 501,
          error: { error: "stale error for A", code: "lookup_unavailable" },
        }}
        onRetryLookup={onRetry}
        copyFn={copyFn}
        nowSecs={() => NOW_SECS}
      />,
    );
    expect(screen.queryByText(/stale error for A/)).toBeNull();
    expect(screen.getByText("b.bin")).toBeInTheDocument();
    expect(screen.getByRole("button", { name: "Copy Magnet" })).toBeInTheDocument();

    // Matching error state for tB renders error + 501 hint + Retry button.
    rerender(
      <DetailsPane
        selectedTorrent={tB}
        detailState={{
          kind: "error",
          torrentId: tB.id,
          httpStatus: 501,
          error: { error: "point lookup unavailable", code: "lookup_unavailable" },
        }}
        onRetryLookup={onRetry}
        copyFn={copyFn}
        nowSecs={() => NOW_SECS}
      />,
    );
    expect(screen.getByText(/HTTP 501 \[lookup_unavailable\]/)).toBeInTheDocument();
    expect(screen.getByText(/Point lookup is unavailable on this server/i)).toBeInTheDocument();
    expect(screen.getByText(/re-run the search to inspect file lists/i)).toBeInTheDocument();
    await user.click(screen.getByRole("button", { name: "Retry" }));
    expect(onRetry).toHaveBeenCalledTimes(1);

    // Copy failed feedback when copyFn returns false
    copyShouldSucceed = false;
    await user.click(screen.getByRole("button", { name: "Copy Magnet" }));
    expect(screen.getByRole("button", { name: "Copy failed" })).toBeInTheDocument();
  });
});
