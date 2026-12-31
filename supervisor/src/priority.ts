/**
 * Job-type preference when a slot frees up (issue #797).
 *
 * When workers are scarce, the type that answers its long-poll first used to win
 * the slot, so new feature work could take the slots that open pull requests
 * need. This module ranks job types by a CONFIGURED order (tiers of type
 * patterns; the scheduler core names no type itself) so that, among the jobs a
 * round collected, the ones that finish open work are dispatched first.
 *
 * - A pattern matches the full job type (`senior:fix-ci`) or its task segment
 *   (`fix-ci`, the part after the last `:`). A trailing `*` is a prefix match.
 * - The bare `*` entry places every UNLISTED type in its tier. Without it,
 *   unlisted types share one tier after every listed one. With an empty order
 *   every type has the same rank: today's first-come behaviour.
 * - Starvation guard (aging): a type's rank improves by one tier for every
 *   `agingMs` its work has been waiting (a job of that type was activated but
 *   lost the slot), so a low type under constant higher load still moves up and is
 *   served. A type with no known waiting work does not age: a quiet hour must not
 *   let the next background job overtake open work.
 * - A type can only be known to wait once a job of it arrived. One that always answers
 *   after the gather window (and whose poll is then cancelled) would never be known, so a
 *   round now and then listens longer (`unheard`). A job it finds is ordered like any other.
 */

export interface PriorityConfig {
  /** Tiers, best first. Each tier is a list of type patterns. */
  readonly order: ReadonlyArray<ReadonlyArray<string>>;
  /** A waiting type moves up one tier per this many ms its work has waited. <= 0 (or an empty order) disables aging. */
  readonly agingMs: number;
  /**
   * How long a round keeps collecting other types' answers after the first
   * non-empty batch before it interrupts the remaining polls (ms). Lets a
   * higher type that answers a moment later still be compared. 0 = only what
   * already arrived. Capped at a third of the initial job lock, so the jobs
   * already collected keep their lease.
   */
  readonly gatherWindowMs: number;
}

/** Suggested default: finish open work first, then implementation, then background analysis. */
export const defaultPriorityConfig: PriorityConfig = {
  order: [
    ["rebase", "fix-ci"],
    ["pr-review", "review", "review-*", "scope-classify"],
    ["feature", "implement*"],
    ["*"],
    ["analysis", "analyze*", "triage", "friction*", "background*"],
  ],
  agingMs: 120_000,
  gatherWindowMs: 50,
};

const taskSegment = (type: string): string => {
  const i = type.lastIndexOf(":");
  return i === -1 ? type : type.slice(i + 1);
};

const patternMatches = (pattern: string, type: string): boolean => {
  const seg = taskSegment(type);
  if (pattern.endsWith("*")) {
    const prefix = pattern.slice(0, -1);
    return type.startsWith(prefix) || seg.startsWith(prefix);
  }
  return pattern === type || pattern === seg;
};

/** Base tier of `type` (0 = best). Pure. */
export const baseRank = (type: string, cfg: PriorityConfig): number => {
  let wildcard = -1;
  for (let i = 0; i < cfg.order.length; i++) {
    for (const p of cfg.order[i]!) {
      if (p === "*") {
        wildcard = i;
        continue;
      }
      if (patternMatches(p, type)) return i;
    }
  }
  return wildcard >= 0 ? wildcard : cfg.order.length;
};

/** Rank after aging: one tier better per `agingMs` waited. Pure. */
export const effectiveRank = (type: string, waitedMs: number, cfg: PriorityConfig): number => {
  const base = baseRank(type, cfg);
  // An empty order is first come, first served: aging would reorder arrivals.
  if (cfg.order.length === 0 || cfg.agingMs <= 0 || waitedMs <= 0) return base;
  return base - Math.floor(waitedMs / cfg.agingMs);
};

/** Normalize a user-supplied config value (config.json `jobTypePriority`). Never throws. */
export const resolvePriorityConfig = (raw: unknown): PriorityConfig => {
  if (raw === false || raw === "off") return { order: [], agingMs: 0, gatherWindowMs: 0 };
  if (!raw || typeof raw !== "object") return defaultPriorityConfig;
  const r = raw as Record<string, unknown>;
  let order = defaultPriorityConfig.order;
  if (Array.isArray(r.order)) {
    order = r.order
      .map((tier) => (Array.isArray(tier) ? tier : typeof tier === "string" ? tier.split(",") : []))
      .map((tier) => tier.filter((p): p is string => typeof p === "string").map((p) => p.trim()).filter(Boolean))
      .filter((tier) => tier.length > 0);
  }
  const num = (v: unknown, d: number) => (typeof v === "number" && Number.isFinite(v) && v >= 0 ? v : d);
  return {
    order,
    agingMs: num(r.agingMs, defaultPriorityConfig.agingMs),
    gatherWindowMs: num(r.gatherWindowMs, defaultPriorityConfig.gatherWindowMs),
  };
};

/** One-line description of the order for logs / status. */
export const describePriority = (cfg: PriorityConfig): string =>
  cfg.order.length === 0
    ? "off (first come, first served)"
    : `${cfg.order.map((t) => t.join("|")).join(" > ")}${cfg.order.some((t) => t.includes("*")) ? "" : " > (unlisted)"}; aging ${cfg.agingMs}ms/tier`;

/**
 * Shortest interval between two long listens for one type (ms). A long listen can keep a
 * slot waiting for up to a second, so a tiny `agingMs` must not turn it into the normal case.
 */
export const MIN_LISTEN_INTERVAL_MS = 30_000;

/**
 * Tracks since when each type has work waiting, so waiting types age upward.
 * The mark survives the job being handed back to the engine (the work still
 * waits); if another host then ran it, the type is ahead of its tier at most once.
 * Every `now` is on the monotonic clock (`monotonic.ts`).
 */
export interface PriorityTracker {
  rank(type: string, now: number): number;
  /**
   * The types of `types` that waited so long they now rank ahead of every type the
   * configured order prefers among them; empty while the configured order still decides.
   */
  overdue(types: ReadonlyArray<string>, now: number): ReadonlyArray<string>;
  /**
   * True when a type of `types` has been polled for a whole aging step without `heard`: its
   * polls may all have been cut off before they could answer. The first call starts the clock.
   */
  unheard(types: ReadonlyArray<string>, now: number): boolean;
  /** These types had a fair chance to answer (a job arrived, or a round listened long enough). */
  heard(types: ReadonlyArray<string>, now: number): void;
  /** A job of `type` is waiting for a slot. Starts its wait unless one is already running. */
  waiting(type: string, now: number): void;
  /** `type` got a slot: its wait is over. */
  served(type: string): void;
  /** A point in the sequence of `waiting` calls, for `noAnswer`. Not a time: two events can share a millisecond. */
  mark(): number;
  /**
   * `type` was asked from `asked` (a `mark`) on and gave no job: its wait is over, unless a job
   * of it was seen waiting since (a late delivery that was handed back).
   */
  noAnswer(type: string, asked: number): void;
  /** Stable sort of `items` by effective rank (best first). On equal rank the `first` types win. */
  order<T>(items: ReadonlyArray<T>, typeOf: (t: T) => string, now: number, first?: ReadonlyArray<string>): T[];
  /** Why `type` was chosen over `others`, for the log. */
  explain(type: string, others: ReadonlyArray<string>, now: number): string;
}

export const makePriorityTracker = (cfg: PriorityConfig): PriorityTracker => {
  const waitingSince = new Map<string, number>();
  /** Counts `waiting` calls; `lastSeen` keeps the latest one per type. */
  let seq = 0;
  const lastSeen = new Map<string, number>();
  const heardAt = new Map<string, number>();
  const listenEveryMs = Math.max(cfg.agingMs, MIN_LISTEN_INTERVAL_MS);
  const waited = (type: string, now: number): number => now - (waitingSince.get(type) ?? now);
  const rank = (type: string, now: number) => effectiveRank(type, waited(type, now), cfg);
  return {
    rank,
    overdue: (types, now) => {
      // A type that ranks first AND has waited at least one aging step. Its base tier does
      // not matter: a type sharing the best tier with a type that always answers first
      // would otherwise lose every gather window and never be asked alone.
      if (cfg.agingMs <= 0 || cfg.order.length === 0) return [];
      const top = Math.min(...types.map((t) => rank(t, now)));
      const first = types.filter((t) => rank(t, now) === top && waited(t, now) >= cfg.agingMs);
      return first.length === types.length ? [] : first;
    },
    unheard: (types, now) => {
      // Without aging a known wait changes nothing, so there is nothing to listen for.
      if (cfg.agingMs <= 0 || cfg.order.length === 0) return false;
      for (const t of types) if (!heardAt.has(t)) heardAt.set(t, now);
      return types.some((t) => now - heardAt.get(t)! >= listenEveryMs);
    },
    heard: (types, now) => {
      for (const t of types) heardAt.set(t, now);
    },
    waiting: (type, now) => {
      lastSeen.set(type, ++seq);
      if (!waitingSince.has(type)) waitingSince.set(type, now);
    },
    served: (type) => {
      waitingSince.delete(type);
    },
    mark: () => seq,
    noAnswer: (type, asked) => {
      if ((lastSeen.get(type) ?? 0) <= asked) waitingSince.delete(type);
    },
    order: (items, typeOf, now, first = []) =>
      items
        .map((item, i) => ({ item, i, r: rank(typeOf(item), now), tie: first.includes(typeOf(item)) ? 0 : 1 }))
        .sort((a, b) => a.r - b.r || a.tie - b.tie || a.i - b.i)
        .map((x) => x.item),
    explain: (type, others, now) => {
      const base = baseRank(type, cfg);
      const r = rank(type, now);
      const aged = r < base ? `, aged up from tier ${base} after waiting ${waited(type, now)}ms` : "";
      const rest = [...new Set(others.filter((o) => o !== type))];
      return `chose ${type} (tier ${r}${aged})${rest.length ? ` over ${rest.map((o) => `${o} (tier ${rank(o, now)})`).join(", ")}` : ""}`;
    },
  };
};
