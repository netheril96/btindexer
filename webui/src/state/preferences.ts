export type ThemePreference = "system" | "dark" | "light";

export const MIN_SPLIT_RATIO = 0.25;
export const MAX_SPLIT_RATIO = 0.75;
export const DEFAULT_SPLIT_RATIO = 0.56;

const THEME_STORAGE_KEY = "btindexer.theme";
const SPLIT_RATIO_STORAGE_KEY = "btindexer.splitRatio";

/** Narrow browser storage interface injected for deterministic fail-open tests. */
export interface StorageLike {
  getItem(key: string): string | null;
  setItem(key: string, value: string): void;
}

function resolveDefaultStorage(): StorageLike | null {
  try {
    if (typeof window !== "undefined" && window.localStorage) {
      return window.localStorage;
    }
  } catch {
    // Accessing window.localStorage can throw SecurityError in restricted contexts.
  }
  return null;
}

function isThemePreference(value: string | null): value is ThemePreference {
  return value === "system" || value === "dark" || value === "light";
}

/** Clamps finite split ratios to `[MIN_SPLIT_RATIO, MAX_SPLIT_RATIO]`; non-finite inputs fall back to default. */
export function clampSplitRatio(ratio: number): number {
  if (!Number.isFinite(ratio)) {
    return DEFAULT_SPLIT_RATIO;
  }
  return Math.min(MAX_SPLIT_RATIO, Math.max(MIN_SPLIT_RATIO, ratio));
}

/** Applies the theme preference synchronously to `document.documentElement.dataset.theme`. */
export function applyTheme(theme: ThemePreference): void {
  if (typeof document !== "undefined") {
    document.documentElement.dataset.theme = theme;
  }
}

/** Loads the persisted theme preference, failing open to `"system"` on corrupt or unreadable storage. */
export function loadTheme(storage: StorageLike | null = resolveDefaultStorage()): ThemePreference {
  if (storage === null) {
    return "system";
  }
  try {
    const raw = storage.getItem(THEME_STORAGE_KEY);
    return isThemePreference(raw) ? raw : "system";
  } catch {
    return "system";
  }
}

/** Persists the theme preference, silently ignoring storage quota or security errors. */
export function saveTheme(
  theme: ThemePreference,
  storage: StorageLike | null = resolveDefaultStorage(),
): void {
  if (storage === null) {
    return;
  }
  try {
    storage.setItem(THEME_STORAGE_KEY, theme);
  } catch {
    // Fail-open: preferences must never break UI interactions.
  }
}

/** Loads and clamps the persisted split ratio, falling back to `DEFAULT_SPLIT_RATIO` on error or corruption. */
export function loadSplitRatio(storage: StorageLike | null = resolveDefaultStorage()): number {
  if (storage === null) {
    return DEFAULT_SPLIT_RATIO;
  }
  try {
    const raw = storage.getItem(SPLIT_RATIO_STORAGE_KEY);
    if (raw === null || raw.trim().length === 0) {
      return DEFAULT_SPLIT_RATIO;
    }
    const parsed = Number(raw.trim());
    return clampSplitRatio(parsed);
  } catch {
    return DEFAULT_SPLIT_RATIO;
  }
}

/** Clamps and persists the split ratio, returning the clamped value and failing open on storage errors. */
export function saveSplitRatio(
  ratio: number,
  storage: StorageLike | null = resolveDefaultStorage(),
): number {
  const clamped = clampSplitRatio(ratio);
  if (storage !== null) {
    try {
      storage.setItem(SPLIT_RATIO_STORAGE_KEY, String(clamped));
    } catch {
      // Fail-open on storage exceptions.
    }
  }
  return clamped;
}
