import { describe, expect, it } from "vitest";
import {
  DEFAULT_SPLIT_RATIO,
  MAX_SPLIT_RATIO,
  MIN_SPLIT_RATIO,
  type StorageLike,
  loadSplitRatio,
  loadTheme,
  saveSplitRatio,
  saveTheme,
} from "../../src/state/preferences";

function makeMemoryStorage(initial: Record<string, string> = {}): StorageLike {
  const map = new Map<string, string>(Object.entries(initial));
  return {
    getItem: (key) => map.get(key) ?? null,
    setItem: (key, value) => {
      map.set(key, value);
    },
  };
}

function makeThrowingStorage(): StorageLike {
  return {
    getItem: () => {
      throw new DOMException("Access denied", "SecurityError");
    },
    setItem: () => {
      throw new DOMException("Quota exceeded", "QuotaExceededError");
    },
  };
}

describe("preferences", () => {
  it("loads and saves valid themes and fails open on corrupt or throwing storage", () => {
    const mem = makeMemoryStorage();
    expect(loadTheme(mem)).toBe("system");

    saveTheme("dark", mem);
    expect(loadTheme(mem)).toBe("dark");

    saveTheme("light", mem);
    expect(loadTheme(mem)).toBe("light");

    const corrupt = makeMemoryStorage({ "btindexer.theme": "neon" });
    expect(loadTheme(corrupt)).toBe("system");

    const broken = makeThrowingStorage();
    expect(loadTheme(broken)).toBe("system");
    expect(() => saveTheme("dark", broken)).not.toThrow();
    expect(loadTheme(null)).toBe("system");
    expect(() => saveTheme("dark", null)).not.toThrow();
  });

  it("clamps split ratio to [0.25, 0.75] on both read and write and handles corrupt/non-finite values", () => {
    const mem = makeMemoryStorage();
    expect(loadSplitRatio(mem)).toBe(DEFAULT_SPLIT_RATIO);

    expect(saveSplitRatio(0.45, mem)).toBe(0.45);
    expect(loadSplitRatio(mem)).toBe(0.45);

    expect(saveSplitRatio(MIN_SPLIT_RATIO, mem)).toBe(MIN_SPLIT_RATIO);
    expect(loadSplitRatio(mem)).toBe(MIN_SPLIT_RATIO);
    expect(saveSplitRatio(MAX_SPLIT_RATIO, mem)).toBe(MAX_SPLIT_RATIO);
    expect(loadSplitRatio(mem)).toBe(MAX_SPLIT_RATIO);

    expect(saveSplitRatio(0.1, mem)).toBe(MIN_SPLIT_RATIO);
    expect(loadSplitRatio(mem)).toBe(MIN_SPLIT_RATIO);

    expect(saveSplitRatio(0.95, mem)).toBe(MAX_SPLIT_RATIO);
    expect(loadSplitRatio(mem)).toBe(MAX_SPLIT_RATIO);

    expect(saveSplitRatio(Number.NaN, mem)).toBe(DEFAULT_SPLIT_RATIO);
    expect(saveSplitRatio(Number.POSITIVE_INFINITY, mem)).toBe(DEFAULT_SPLIT_RATIO);
    expect(saveSplitRatio(Number.NEGATIVE_INFINITY, mem)).toBe(DEFAULT_SPLIT_RATIO);
    expect(loadSplitRatio(null)).toBe(DEFAULT_SPLIT_RATIO);
    expect(saveSplitRatio(0.4, null)).toBe(0.4);

    expect(loadSplitRatio(makeMemoryStorage({ "btindexer.splitRatio": "0.05" }))).toBe(
      MIN_SPLIT_RATIO,
    );
    expect(loadSplitRatio(makeMemoryStorage({ "btindexer.splitRatio": "0.99" }))).toBe(
      MAX_SPLIT_RATIO,
    );
    expect(loadSplitRatio(makeMemoryStorage({ "btindexer.splitRatio": "not-a-number" }))).toBe(
      DEFAULT_SPLIT_RATIO,
    );
    expect(loadSplitRatio(makeMemoryStorage({ "btindexer.splitRatio": "Infinity" }))).toBe(
      DEFAULT_SPLIT_RATIO,
    );
    expect(loadSplitRatio(makeMemoryStorage({ "btindexer.splitRatio": "   " }))).toBe(
      DEFAULT_SPLIT_RATIO,
    );

    const broken = makeThrowingStorage();
    expect(loadSplitRatio(broken)).toBe(DEFAULT_SPLIT_RATIO);
    expect(saveSplitRatio(0.5, broken)).toBe(0.5);
  });
});
