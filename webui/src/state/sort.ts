import type { TorrentDto } from "../api/types";

/** Search result paired with its original 0-based arrival index from the NDJSON stream. */
export interface IndexedTorrent {
  arrivalIndex: number;
  torrent: TorrentDto;
}

export type SortField =
  | "default"
  | "recent_activity"
  | "last_seen"
  | "passive_hits"
  | "discovery_peers"
  | "total_size"
  | "file_count"
  | "discovered_at"
  | "name"
  | "id";

export type SortDirection = "asc" | "desc";

export interface SortSpec {
  field: SortField;
  direction: SortDirection;
}

type SwarmStatField = "recent_activity" | "last_seen" | "passive_hits" | "discovery_peers";

const DEFAULT_ASC_FIELDS: ReadonlySet<SortField> = new Set<SortField>(["default", "name", "id"]);

/** Returns the default sort direction for a given field (`asc` for default/name/id, `desc` otherwise). */
export function defaultDirectionForField(field: SortField): SortDirection {
  return DEFAULT_ASC_FIELDS.has(field) ? "asc" : "desc";
}

function extractSwarmMetric(torrent: TorrentDto, field: SwarmStatField): number | null {
  const stats = torrent.stats;
  if (stats === undefined) {
    return null;
  }
  switch (field) {
    case "recent_activity":
      return stats.recent_activity_milli;
    case "last_seen":
      return stats.last_seen_at;
    case "passive_hits":
      return stats.passive_hits_total;
    case "discovery_peers":
      return stats.discovery_peers;
    default: {
      const _exhaustive: never = field;
      return _exhaustive;
    }
  }
}

function compareSwarmField(
  a: IndexedTorrent,
  b: IndexedTorrent,
  field: SwarmStatField,
  dirSign: number,
): number {
  const va = extractSwarmMetric(a.torrent, field);
  const vb = extractSwarmMetric(b.torrent, field);
  // Items missing swarm stats always sort last regardless of ascending/descending direction.
  if (va === null && vb === null) {
    return a.arrivalIndex - b.arrivalIndex;
  }
  if (va === null) {
    return 1;
  }
  if (vb === null) {
    return -1;
  }
  const primary = (va - vb) * dirSign;
  return primary !== 0 ? primary : a.arrivalIndex - b.arrivalIndex;
}

function compareTorrents(a: IndexedTorrent, b: IndexedTorrent, spec: SortSpec): number {
  const dirSign = spec.direction === "asc" ? 1 : -1;
  let primary = 0;

  switch (spec.field) {
    case "default":
      return (a.arrivalIndex - b.arrivalIndex) * dirSign;
    case "recent_activity":
    case "last_seen":
    case "passive_hits":
    case "discovery_peers":
      return compareSwarmField(a, b, spec.field, dirSign);
    case "total_size":
      primary = (a.torrent.total_size - b.torrent.total_size) * dirSign;
      break;
    case "file_count":
      primary = (a.torrent.file_count - b.torrent.file_count) * dirSign;
      break;
    case "discovered_at":
      primary = (a.torrent.discovered_at - b.torrent.discovered_at) * dirSign;
      break;
    case "id":
      primary = (a.torrent.id - b.torrent.id) * dirSign;
      break;
    case "name": {
      const na = a.torrent.name.toLowerCase();
      const nb = b.torrent.name.toLowerCase();
      if (na < nb) {
        primary = -1 * dirSign;
      } else if (na > nb) {
        primary = 1 * dirSign;
      }
      break;
    }
    default: {
      const _exhaustive: never = spec.field;
      return _exhaustive;
    }
  }

  return primary !== 0 ? primary : a.arrivalIndex - b.arrivalIndex;
}

/**
 * Returns a new sorted array of `IndexedTorrent` items without mutating `items`.
 * Ties always break deterministically on `arrivalIndex`.
 */
export function sortIndexedTorrents(
  items: readonly IndexedTorrent[],
  spec: SortSpec,
): IndexedTorrent[] {
  const copy = [...items];
  copy.sort((a, b) => compareTorrents(a, b, spec));
  return copy;
}
