/**
 * rateLimitManager/tokenBuckets — per-connection TPM / TPD token buckets.
 *
 * The Bottleneck limiter only counts requests, so the `tpm` and `tpd` fields of
 * a connection's rate-limit overrides need buckets of their own. Each limited
 * connection gets one rolling window per configured limit:
 *
 *   - tpm: 60 s window, 1 s slots (at most 60 slots)
 *   - tpd: 24 h window, 1 min slots (at most 1440 slots)
 *
 * The cost of a request is only known once the provider reports usage, so the
 * buckets are debited after the response (`recordConnectionTokens`) and checked
 * before dispatch (`awaitTokenCapacity`). A request is admitted while usage is
 * below the limit, so the last admitted request can overshoot it; the next one
 * then waits until enough slots roll out of the window. Tokens stay counted
 * until the end of the slot they landed in plus the window, which errs on the
 * side of waiting slightly longer than the provider would.
 *
 * Buckets are scoped to the connection, not to the model limiter key, because
 * the overrides are set per connection. Only connections with a positive tpm or
 * tpd hold any state. 0 or a missing value means no limit, as for rpm.
 *
 * @module services/rateLimitManager/tokenBuckets
 */

import type { ConnectionRateLimitOverrides } from "@/lib/db/providers/columns";
import { LEGACY_RATE_LIMIT_QUEUE_TIMEOUT_CODE, markLocalRateLimitError } from "./errors";

export const TPM_WINDOW_MS = 60_000;
export const TPM_SLOT_MS = 1_000;
export const TPD_WINDOW_MS = 24 * 60 * 60 * 1000;
export const TPD_SLOT_MS = 60_000;

/**
 * Longest wait without a queue deadline (requestQueue.maxWaitMs = 0). Beyond
 * it the request fails fast instead of hanging for hours on a spent TPD.
 */
export const TOKEN_WAIT_CAP_WITHOUT_DEADLINE_MS = TPM_WINDOW_MS;

export type TokenLimitKind = "tpm" | "tpd";

export interface TokenCapacityWait {
  kind: TokenLimitKind;
  limit: number;
  used: number;
  waitMs: number;
}

/** Rolling window of token counts, stored in fixed-width time slots. */
export class SlottedTokenWindow {
  private readonly slots = new Map<number, number>();

  constructor(
    readonly windowMs: number,
    readonly slotMs: number
  ) {}

  add(tokens: number, now: number): void {
    if (!(tokens > 0)) return;
    this.prune(now);
    const slot = Math.floor(now / this.slotMs);
    this.slots.set(slot, (this.slots.get(slot) ?? 0) + tokens);
  }

  used(now: number): number {
    this.prune(now);
    let total = 0;
    for (const tokens of this.slots.values()) total += tokens;
    return total;
  }

  /** Milliseconds until usage drops below `limit`; 0 when it already is. */
  msUntilBelow(limit: number, now: number): number {
    let remaining = this.used(now);
    if (remaining < limit) return 0;
    for (const slot of [...this.slots.keys()].sort((a, b) => a - b)) {
      remaining -= this.slots.get(slot) ?? 0;
      if (remaining < limit) return Math.max(1, this.slotExpiresAt(slot) - now);
    }
    return 0;
  }

  get size(): number {
    return this.slots.size;
  }

  private slotExpiresAt(slot: number): number {
    return (slot + 1) * this.slotMs + this.windowMs;
  }

  private prune(now: number): void {
    for (const slot of this.slots.keys()) {
      if (this.slotExpiresAt(slot) <= now) this.slots.delete(slot);
    }
  }
}

interface ConnectionTokenState {
  tpm?: { limit: number; window: SlottedTokenWindow };
  tpd?: { limit: number; window: SlottedTokenWindow };
}

const states = new Map<string, ConnectionTokenState>();

function positive(value: unknown): number | null {
  return typeof value === "number" && Number.isFinite(value) && value > 0 ? value : null;
}

/**
 * Apply a connection's tpm/tpd overrides. A limit that is kept keeps its
 * recorded usage (it is a fact about the provider, not about the setting); a
 * limit that is removed drops its window.
 */
export function setConnectionTokenLimits(
  connectionId: string,
  overrides: ConnectionRateLimitOverrides | null | undefined
): void {
  const tpm = positive(overrides?.tpm);
  const tpd = positive(overrides?.tpd);
  if (!tpm && !tpd) {
    states.delete(connectionId);
    return;
  }
  const prev = states.get(connectionId) ?? {};
  const next: ConnectionTokenState = {};
  if (tpm) {
    next.tpm = {
      limit: tpm,
      window: prev.tpm?.window ?? new SlottedTokenWindow(TPM_WINDOW_MS, TPM_SLOT_MS),
    };
  }
  if (tpd) {
    next.tpd = {
      limit: tpd,
      window: prev.tpd?.window ?? new SlottedTokenWindow(TPD_WINDOW_MS, TPD_SLOT_MS),
    };
  }
  states.set(connectionId, next);
}

/** Replace every connection's limits from the loaded overrides map. */
export function loadConnectionTokenLimits(
  overrides: ReadonlyMap<string, ConnectionRateLimitOverrides>
): void {
  for (const connectionId of [...states.keys()]) {
    if (!overrides.has(connectionId)) states.delete(connectionId);
  }
  for (const [connectionId, value] of overrides) setConnectionTokenLimits(connectionId, value);
}

/**
 * Debit tokens a finished request used. No-op for a connection without a
 * tpm/tpd limit, so unlimited connections never hold state.
 */
export function recordConnectionTokens(
  connectionId: string | null | undefined,
  tokens: number,
  now = Date.now()
): void {
  if (!connectionId || !(tokens > 0) || !Number.isFinite(tokens)) return;
  const state = states.get(connectionId);
  if (!state) return;
  state.tpm?.window.add(tokens, now);
  state.tpd?.window.add(tokens, now);
}

/**
 * The longest wait among the connection's spent buckets, or null when every
 * bucket has room (or the connection has no token limits).
 */
export function getTokenCapacityWait(
  connectionId: string | null | undefined,
  now = Date.now()
): TokenCapacityWait | null {
  if (!connectionId) return null;
  const state = states.get(connectionId);
  if (!state) return null;
  let worst: TokenCapacityWait | null = null;
  for (const kind of ["tpm", "tpd"] as const) {
    const bucket = state[kind];
    if (!bucket) continue;
    const waitMs = bucket.window.msUntilBelow(bucket.limit, now);
    if (waitMs > 0 && (!worst || waitMs > worst.waitMs)) {
      worst = { kind, limit: bucket.limit, used: bucket.window.used(now), waitMs };
    }
  }
  return worst;
}

/** Current usage per bucket, for status reporting and tests. */
export function getConnectionTokenUsage(
  connectionId: string,
  now = Date.now()
): { tpm?: { used: number; limit: number }; tpd?: { used: number; limit: number } } | null {
  const state = states.get(connectionId);
  if (!state) return null;
  const out: { tpm?: { used: number; limit: number }; tpd?: { used: number; limit: number } } = {};
  if (state.tpm) out.tpm = { used: state.tpm.window.used(now), limit: state.tpm.limit };
  if (state.tpd) out.tpd = { used: state.tpd.window.used(now), limit: state.tpd.limit };
  return out;
}

function sleepOrAbort(ms: number, signal: AbortSignal | null): Promise<void> {
  return new Promise((resolve, reject) => {
    let onAbort: (() => void) | null = null;
    const timer = setTimeout(() => {
      if (signal && onAbort) signal.removeEventListener("abort", onAbort);
      resolve();
    }, ms);
    if (signal) {
      onAbort = () => {
        clearTimeout(timer);
        const reason = signal.reason;
        if (reason instanceof Error) {
          reject(reason);
          return;
        }
        const err = new Error(typeof reason === "string" ? reason : "The operation was aborted");
        err.name = "AbortError";
        reject(err);
      };
      signal.addEventListener("abort", onAbort, { once: true });
    }
  });
}

function formatWait(ms: number): string {
  if (ms < 120_000) return `${Math.ceil(ms / 1000)}s`;
  if (ms < 2 * 60 * 60 * 1000) return `${Math.ceil(ms / 60_000)}m`;
  return `${Math.ceil(ms / (60 * 60 * 1000))}h`;
}

/**
 * Wait until the connection's token buckets have room. Waits only as long as
 * the request's queue budget (or TOKEN_WAIT_CAP_WITHOUT_DEADLINE_MS when the
 * queue has no deadline); a longer wait fails fast with a local rate-limit
 * error, like a provider-default slot that cannot be had in time.
 */
export async function awaitTokenCapacity(
  connectionId: string | null | undefined,
  target: string,
  signal: AbortSignal | null,
  remainingBudgetMs?: number
): Promise<void> {
  const budget =
    typeof remainingBudgetMs === "number" && Number.isFinite(remainingBudgetMs)
      ? remainingBudgetMs
      : TOKEN_WAIT_CAP_WITHOUT_DEADLINE_MS;
  const start = Date.now();
  for (;;) {
    const wait = getTokenCapacityWait(connectionId);
    if (!wait) return;
    const left = budget - (Date.now() - start);
    if (wait.waitMs > left) {
      throw markLocalRateLimitError(
        new Error(
          `Connection ${wait.kind.toUpperCase()} limit reached for ${target} ` +
            `(${wait.used}/${wait.limit} tokens); capacity frees in ${formatWait(wait.waitMs)}, ` +
            `beyond the ${Math.max(0, Math.ceil(left / 1000))}s left to wait.`
        ),
        LEGACY_RATE_LIMIT_QUEUE_TIMEOUT_CODE
      );
    }
    await sleepOrAbort(wait.waitMs, signal);
  }
}

export function __resetTokenBucketsForTests(): void {
  states.clear();
}
