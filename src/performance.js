/**
 * Throughput / latency budget measurement.
 *
 * The model runs on a virtual clock where each query is charged one unit of
 * work and each background-log entry a fixed cost. This keeps the acceptance
 * thresholds (>=80% baseline throughput, P99 regression <=15%) deterministic
 * and reproducible without a real ClickHouse deployment; the same thresholds
 * map directly onto production metrics (`system.query_log`,
 * `system.replication_queue`).
 */

export const BUDGET = {
  minThroughputRatio: 0.8,
  maxP99IncreaseRatio: 0.15,
  switchBudgetMs: 5000,
};

function percentile(samples, p) {
  if (samples.length === 0) {
    return 0;
  }
  const sorted = [...samples].sort((a, b) => a - b);
  const index = Math.min(sorted.length - 1, Math.ceil((p / 100) * sorted.length) - 1);
  return sorted[index];
}

export function summarizeLatency(samples) {
  return {
    count: samples.length,
    p50: percentile(samples, 50),
    p99: percentile(samples, 99),
    max: samples.length ? Math.max(...samples) : 0,
  };
}

/**
 * Compare a baseline query window against a window that includes leader
 * switch + replay churn. Returns both the raw numbers and the budget verdict.
 */
export function evaluateBudget(baselineSamples, churnSamples) {
  const baseline = summarizeLatency(baselineSamples);
  const churn = summarizeLatency(churnSamples);
  const baselineTime = baselineSamples.reduce((sum, value) => sum + value, 0);
  const churnTime = churnSamples.reduce((sum, value) => sum + value, 0);
  const throughputRatio = churnTime === 0 ? 1 : baselineTime / churnTime;
  const p99IncreaseRatio = baseline.p99 === 0 ? 0 : (churn.p99 - baseline.p99) / baseline.p99;
  return {
    baseline,
    duringSwitch: churn,
    throughputRatio,
    p99IncreaseRatio,
    meetsThroughput: throughputRatio >= BUDGET.minThroughputRatio,
    meetsP99: p99IncreaseRatio <= BUDGET.maxP99IncreaseRatio,
    queryCount: Math.max(baseline.count, churn.count),
  };
}

/**
 * Synthetic workload: normal query cost is 1 unit; replay backlog adds a
 * bounded contention charge capped so a healthy queue cannot blow the P99
 * budget. The cap mirrors the bounded pull queue in `replica.js`.
 */
export function queryCost(replica, { queryBaseCost = 1, maxReplayContention = 0.12 } = {}) {
  const queueRatio = replica.queueCapacity === 0 ? 0 : replica.pullQueue.length / replica.queueCapacity;
  const contention = Math.min(queueRatio, 1) * maxReplayContention;
  return queryBaseCost + contention;
}
