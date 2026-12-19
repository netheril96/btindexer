import { describe, expect, it } from "vitest";
import {
  activityTier,
  formatActivity,
  formatBytes,
  formatCompactDate,
  formatRelativeTime,
  formatUtcTimestamp,
} from "../../src/utils/format";

describe("formatBytes", () => {
  it("formats zero, negative/non-finite, and IEC unit boundaries accurately", () => {
    expect(formatBytes(0)).toBe("0 B");
    expect(formatBytes(-10)).toBe("0 B");
    expect(formatBytes(Number.NaN)).toBe("0 B");
    expect(formatBytes(1023)).toBe("1023 B");
    expect(formatBytes(1024)).toBe("1.00 KiB");
    expect(formatBytes(1536)).toBe("1.50 KiB");
    expect(formatBytes(1024 * 1024)).toBe("1.00 MiB");
    expect(formatBytes(15 * 1024 * 1024)).toBe("15.0 MiB");
    expect(formatBytes(200 * 1024 * 1024 * 1024)).toBe("200 GiB");
    expect(formatBytes(2 * 1024 ** 4)).toBe("2.00 TiB");
    expect(formatBytes(3 * 1024 ** 5)).toBe("3.00 PiB");
  });
});

describe("formatActivity & activityTier", () => {
  it("formats milli-hits into human-readable activity scores", () => {
    expect(formatActivity(0)).toBe("0");
    expect(formatActivity(-5)).toBe("0");
    expect(formatActivity(5)).toBe("<0.01");
    expect(formatActivity(50)).toBe("0.05");
    expect(formatActivity(500)).toBe("0.5");
    expect(formatActivity(1000)).toBe("1");
    expect(formatActivity(4200)).toBe("4.2");
    expect(formatActivity(120_000)).toBe("120");
  });

  it("classifies activity tiers using injected nowSecs and staleness", () => {
    const now = 1_700_000_000;
    expect(activityTier(0, now, now)).toBe("none");
    expect(activityTier(500, now - 60, now)).toBe("low");
    expect(activityTier(2000, now - 3600, now)).toBe("medium");
    expect(activityTier(5000, now - 3600, now)).toBe("high");
    // Clock skew (lastSeenAt > now) still classifies high when score is high.
    expect(activityTier(8000, now + 120, now)).toBe("high");
    // Exact staleness boundaries: 1d, 7d, 30d
    expect(activityTier(5000, now - 86400, now)).toBe("high");
    expect(activityTier(5000, now - 86401, now)).toBe("medium");
    expect(activityTier(5000, now - 7 * 86400, now)).toBe("medium");
    expect(activityTier(5000, now - (7 * 86400 + 1), now)).toBe("low");
    expect(activityTier(5000, now - 30 * 86400, now)).toBe("low");
    expect(activityTier(5000, now - (30 * 86400 + 1), now)).toBe("none");

    // Non-finite inputs
    expect(activityTier(Number.NaN, now, now)).toBe("none");
    expect(activityTier(5000, Number.NaN, now)).toBe("none");
    expect(activityTier(5000, now, Number.POSITIVE_INFINITY)).toBe("none");
  });
});

describe("formatRelativeTime", () => {
  it("handles backward clock skew, future timestamps, and exact unit boundaries", () => {
    const now = 1_700_000_000;
    expect(formatRelativeTime(now + 120, now)).toBe("just now");
    expect(formatRelativeTime(now, now)).toBe("just now");
    expect(formatRelativeTime(now - 1, now)).toBe("1s ago");
    expect(formatRelativeTime(now - 59, now)).toBe("59s ago");
    expect(formatRelativeTime(now - 60, now)).toBe("1m ago");
    expect(formatRelativeTime(now - 3599, now)).toBe("59m ago");
    expect(formatRelativeTime(now - 3600, now)).toBe("1h ago");
    expect(formatRelativeTime(now - 86399, now)).toBe("23h ago");
    expect(formatRelativeTime(now - 86400, now)).toBe("1d ago");
    expect(formatRelativeTime(now - 29 * 86400, now)).toBe("29d ago");
    expect(formatRelativeTime(now - 30 * 86400, now)).toBe("1mo ago");
    expect(formatRelativeTime(now - 364 * 86400, now)).toBe("12mo ago");
    expect(formatRelativeTime(now - 365 * 86400, now)).toBe("1y ago");
    expect(formatRelativeTime(Number.NaN, now)).toBe("unknown");
  });
});

describe("formatUtcTimestamp & formatCompactDate", () => {
  it("formats Unix seconds deterministically in UTC", () => {
    // 2023-11-14 22:13:20 UTC
    const ts = 1_700_000_000;
    expect(formatUtcTimestamp(ts)).toBe("2023-11-14 22:13:20 UTC");
    expect(formatCompactDate(ts)).toBe("2023-11-14");
    expect(formatUtcTimestamp(0)).toBe("1970-01-01 00:00:00 UTC");
    expect(formatCompactDate(0)).toBe("1970-01-01");
    expect(formatUtcTimestamp(Number.NaN)).toBe("Invalid date");
    expect(formatCompactDate(Number.POSITIVE_INFINITY)).toBe("Invalid date");
    expect(formatUtcTimestamp(1e16)).toBe("Invalid date");
    expect(formatCompactDate(1e16)).toBe("Invalid date");
  });
});
