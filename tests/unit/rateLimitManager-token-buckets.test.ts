import test from "node:test";
import assert from "node:assert/strict";

const buckets = await import("../../open-sse/services/rateLimitManager/tokenBuckets.ts");
const rlm = await import("../../open-sse/services/rateLimitManager.ts");
const { recordNonStreamingConnectionTokens } =
  await import("../../open-sse/handlers/chatCore/nonStreamingUsageStats.ts");

const {
  SlottedTokenWindow,
  setConnectionTokenLimits,
  recordConnectionTokens,
  getTokenCapacityWait,
  getConnectionTokenUsage,
  loadConnectionTokenLimits,
  TPM_WINDOW_MS,
  TPD_WINDOW_MS,
  TPD_SLOT_MS,
} = buckets;
const {
  enableRateLimitProtection,
  refreshConnectionRateLimits,
  withRateLimit,
  __resetRateLimitManagerForTests,
} = rlm;

test.beforeEach(async () => {
  await __resetRateLimitManagerForTests();
});

test.after(async () => {
  await __resetRateLimitManagerForTests();
});

test("SlottedTokenWindow sums slots and expires them after the window", () => {
  const w = new SlottedTokenWindow(60_000, 1_000);
  const t0 = 1_000_000;
  w.add(40, t0);
  w.add(30, t0 + 500); // same slot
  w.add(50, t0 + 10_000);
  assert.equal(w.used(t0 + 10_000), 120);
  assert.equal(w.size, 2);
  // First slot [t0, t0+1000) expires at t0 + 1000 + 60000.
  assert.equal(w.used(t0 + 61_000), 50);
  assert.equal(w.used(t0 + 71_000), 0);
  assert.equal(w.size, 0);
});

test("SlottedTokenWindow.msUntilBelow waits for just enough slots to roll out", () => {
  const w = new SlottedTokenWindow(60_000, 1_000);
  const t0 = 2_000_000;
  w.add(60, t0);
  w.add(60, t0 + 5_000);
  assert.equal(w.msUntilBelow(200, t0 + 5_000), 0);
  // limit 100: dropping the first slot leaves 60 < 100.
  assert.equal(w.msUntilBelow(100, t0 + 5_000), t0 + 61_000 - (t0 + 5_000));
  // limit 50: both slots must go.
  assert.equal(w.msUntilBelow(50, t0 + 5_000), t0 + 66_000 - (t0 + 5_000));
});

test("connections without tpm/tpd hold no state and are never limited", () => {
  setConnectionTokenLimits("c-none", { rpm: 10, tpm: 0 });
  recordConnectionTokens("c-none", 1_000_000);
  assert.equal(getConnectionTokenUsage("c-none"), null);
  assert.equal(getTokenCapacityWait("c-none"), null);
});

test("tpm bucket admits below the limit and asks to wait once spent", () => {
  const now = 5_000_000;
  setConnectionTokenLimits("c-tpm", { tpm: 1000 });
  recordConnectionTokens("c-tpm", 999, now);
  assert.equal(getTokenCapacityWait("c-tpm", now), null);
  recordConnectionTokens("c-tpm", 500, now);
  const wait = getTokenCapacityWait("c-tpm", now);
  assert.equal(wait?.kind, "tpm");
  assert.equal(wait?.used, 1499);
  assert.equal(wait?.limit, 1000);
  assert.equal(wait?.waitMs, 1_000 + TPM_WINDOW_MS);
  assert.equal(getTokenCapacityWait("c-tpm", now + 1_000 + TPM_WINDOW_MS), null);
});

test("tpd bucket is independent of tpm and reports the longer wait", () => {
  const now = 7_200_000;
  setConnectionTokenLimits("c-both", { tpm: 10_000, tpd: 2_000 });
  recordConnectionTokens("c-both", 2_500, now);
  const wait = getTokenCapacityWait("c-both", now);
  assert.equal(wait?.kind, "tpd");
  assert.equal(wait?.waitMs, TPD_SLOT_MS + TPD_WINDOW_MS);
  // Still spent after the tpm window has long passed.
  assert.equal(getTokenCapacityWait("c-both", now + 10 * TPM_WINDOW_MS)?.kind, "tpd");
});

test("changing a limit keeps recorded usage; removing it drops the bucket", () => {
  const now = 9_000_000;
  setConnectionTokenLimits("c-change", { tpm: 1000, tpd: 5000 });
  recordConnectionTokens("c-change", 800, now);
  setConnectionTokenLimits("c-change", { tpm: 500, tpd: 5000 });
  assert.deepEqual(getConnectionTokenUsage("c-change", now), {
    tpm: { used: 800, limit: 500 },
    tpd: { used: 800, limit: 5000 },
  });
  setConnectionTokenLimits("c-change", { tpd: 5000 });
  assert.deepEqual(getConnectionTokenUsage("c-change", now), {
    tpd: { used: 800, limit: 5000 },
  });
  loadConnectionTokenLimits(new Map());
  assert.equal(getConnectionTokenUsage("c-change", now), null);
});

test("withRateLimit fails fast when the tpm bucket cannot refill within the budget", async () => {
  enableRateLimitProtection("c-rl-fail");
  refreshConnectionRateLimits("c-rl-fail", { tpm: 100 });
  recordConnectionTokens("c-rl-fail", 150);
  let called = false;
  await assert.rejects(
    withRateLimit(
      "openai",
      "c-rl-fail",
      "gpt-x",
      async () => {
        called = true;
        return "ok";
      },
      null,
      200
    ),
    (err: Error & { code?: string; status?: number }) => {
      assert.equal(err.code, "RATE_LIMIT_QUEUE_TIMEOUT");
      assert.equal(err.status, 503);
      assert.match(err.message, /TPM limit reached for openai\/gpt-x \(150\/100 tokens\)/);
      return true;
    }
  );
  assert.equal(called, false);
});

test("withRateLimit waits for the tpm bucket when it refills within the budget", async () => {
  enableRateLimitProtection("c-rl-wait");
  refreshConnectionRateLimits("c-rl-wait", { tpm: 100 });
  // Recorded a full window ago: its slot rolls out within the next second.
  recordConnectionTokens("c-rl-wait", 150, Date.now() - TPM_WINDOW_MS);
  assert.ok(getTokenCapacityWait("c-rl-wait"));
  const started = Date.now();
  const result = await withRateLimit("openai", "c-rl-wait", "gpt-x", async () => "ok", null, 5_000);
  assert.equal(result, "ok");
  assert.ok(Date.now() - started <= 2_000);
  assert.equal(getTokenCapacityWait("c-rl-wait"), null);
});

test("withRateLimit abort cancels a token-bucket wait", async () => {
  enableRateLimitProtection("c-rl-abort");
  refreshConnectionRateLimits("c-rl-abort", { tpm: 100 });
  recordConnectionTokens("c-rl-abort", 150, Date.now() - TPM_WINDOW_MS + 900);
  const controller = new AbortController();
  setTimeout(() => controller.abort(new Error("client went away")), 20);
  await assert.rejects(
    withRateLimit("openai", "c-rl-abort", "gpt-x", async () => "ok", controller.signal, 5_000),
    /client went away/
  );
});

test("refreshConnectionRateLimits(null) lifts the token limit", async () => {
  enableRateLimitProtection("c-rl-clear");
  refreshConnectionRateLimits("c-rl-clear", { tpd: 10 });
  recordConnectionTokens("c-rl-clear", 50);
  refreshConnectionRateLimits("c-rl-clear", null);
  const result = await withRateLimit("openai", "c-rl-clear", null, async () => "ok", null, 200);
  assert.equal(result, "ok");
});

test("non-streaming usage debits the connection buckets with billable tokens", () => {
  setConnectionTokenLimits("c-usage", { tpm: 10_000 });
  recordNonStreamingConnectionTokens({ prompt_tokens: 120, completion_tokens: 30 }, "c-usage");
  assert.equal(getConnectionTokenUsage("c-usage")?.tpm?.used, 150);
  recordNonStreamingConnectionTokens(null, "c-usage");
  recordNonStreamingConnectionTokens({ prompt_tokens: 5 }, null);
  assert.equal(getConnectionTokenUsage("c-usage")?.tpm?.used, 150);
});
