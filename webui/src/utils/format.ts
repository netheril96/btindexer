const BYTE_UNITS = ["B", "KiB", "MiB", "GiB", "TiB", "PiB"] as const;

const SECS_PER_MINUTE = 60;
const SECS_PER_HOUR = 3600;
const SECS_PER_DAY = 86400;
const SECS_PER_MONTH = 30 * SECS_PER_DAY;
const SECS_PER_YEAR = 365 * SECS_PER_DAY;

export type ActivityTier = "high" | "medium" | "low" | "none";

/** Formats a byte count using binary IEC prefixes (`B`, `KiB`, `MiB`, `GiB`, `TiB`, `PiB`). */
export function formatBytes(bytes: number): string {
  if (!Number.isFinite(bytes) || bytes <= 0) {
    return "0 B";
  }
  if (bytes < 1024) {
    return `${Math.round(bytes)} B`;
  }

  let value = bytes;
  let unitIndex = 0;
  while (value >= 1024 && unitIndex < BYTE_UNITS.length - 1) {
    value /= 1024;
    unitIndex += 1;
  }

  const unit = BYTE_UNITS[unitIndex] ?? "PiB";
  const formatted =
    value >= 100 ? value.toFixed(0) : value >= 10 ? value.toFixed(1) : value.toFixed(2);
  return `${formatted} ${unit}`;
}

/** Formats time-decayed recent DHT activity (`1000` milli-hits = `1` hit) for compact display. */
export function formatActivity(recentActivityMilli: number): string {
  if (!Number.isFinite(recentActivityMilli) || recentActivityMilli <= 0) {
    return "0";
  }
  const hits = recentActivityMilli / 1000;
  if (hits >= 100) {
    return String(Math.round(hits));
  }
  if (hits >= 0.1) {
    return hits.toFixed(1).replace(/\.0$/, "");
  }
  if (hits >= 0.01) {
    return hits.toFixed(2).replace(/0+$/, "").replace(/\.$/, "");
  }
  return "<0.01";
}

/** Classifies recent swarm activity relative to an injected `nowSecs` clock. */
export function activityTier(
  recentActivityMilli: number,
  lastSeenAt: number,
  nowSecs: number,
): ActivityTier {
  if (!Number.isFinite(recentActivityMilli) || recentActivityMilli <= 0) {
    return "none";
  }
  if (!Number.isFinite(lastSeenAt) || !Number.isFinite(nowSecs)) {
    return "none";
  }
  const ageSecs = Math.max(0, nowSecs - lastSeenAt);
  if (ageSecs > SECS_PER_MONTH) {
    return "none";
  }
  if (recentActivityMilli >= 5000 && ageSecs <= SECS_PER_DAY) {
    return "high";
  }
  if (recentActivityMilli >= 1000 && ageSecs <= 7 * SECS_PER_DAY) {
    return "medium";
  }
  return "low";
}

/**
 * Formats a Unix timestamp (seconds) relative to `nowSecs`.
 * Handles backward clock skew (`unixSecs > nowSecs`) as `"just now"`.
 */
export function formatRelativeTime(unixSecs: number, nowSecs: number): string {
  if (!Number.isFinite(unixSecs) || !Number.isFinite(nowSecs)) {
    return "unknown";
  }
  const delta = Math.floor(nowSecs - unixSecs);
  if (delta <= 0) {
    return "just now";
  }
  if (delta < SECS_PER_MINUTE) {
    return `${delta}s ago`;
  }
  if (delta < SECS_PER_HOUR) {
    return `${Math.floor(delta / SECS_PER_MINUTE)}m ago`;
  }
  if (delta < SECS_PER_DAY) {
    return `${Math.floor(delta / SECS_PER_HOUR)}h ago`;
  }
  if (delta < SECS_PER_MONTH) {
    return `${Math.floor(delta / SECS_PER_DAY)}d ago`;
  }
  if (delta < SECS_PER_YEAR) {
    return `${Math.floor(delta / SECS_PER_MONTH)}mo ago`;
  }
  return `${Math.floor(delta / SECS_PER_YEAR)}y ago`;
}

function pad2(n: number): string {
  return String(n).padStart(2, "0");
}

function toUtcParts(unixSecs: number): {
  year: string;
  month: string;
  day: string;
  hours: string;
  minutes: string;
  seconds: string;
} | null {
  if (!Number.isFinite(unixSecs)) {
    return null;
  }
  const date = new Date(Math.trunc(unixSecs) * 1000);
  if (Number.isNaN(date.getTime())) {
    return null;
  }
  return {
    year: String(date.getUTCFullYear()).padStart(4, "0"),
    month: pad2(date.getUTCMonth() + 1),
    day: pad2(date.getUTCDate()),
    hours: pad2(date.getUTCHours()),
    minutes: pad2(date.getUTCMinutes()),
    seconds: pad2(date.getUTCSeconds()),
  };
}

/** Formats a Unix timestamp (seconds) as `YYYY-MM-DD HH:MM:SS UTC`. */
export function formatUtcTimestamp(unixSecs: number): string {
  const parts = toUtcParts(unixSecs);
  if (parts === null) {
    return "Invalid date";
  }
  return `${parts.year}-${parts.month}-${parts.day} ${parts.hours}:${parts.minutes}:${parts.seconds} UTC`;
}

/** Formats a Unix timestamp (seconds) as `YYYY-MM-DD` in UTC. */
export function formatCompactDate(unixSecs: number): string {
  const parts = toUtcParts(unixSecs);
  if (parts === null) {
    return "Invalid date";
  }
  return `${parts.year}-${parts.month}-${parts.day}`;
}
