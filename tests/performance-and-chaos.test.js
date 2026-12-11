import { test } from 'node:test';
import assert from 'node:assert/strict';
import { BUDGET, evaluateBudget, queryCost, runChaosScenario, runBacklogScenario } from '../src/index.js';

test('performance budget: >=80% throughput and <=15% P99 regression', () => {
  const baseline = Array.from({ length: 1000 }, () => 1);
  const churn = Array.from({ length: 1000 }, () => 1 + 0.1);
  const report = evaluateBudget(baseline, churn);
  assert.ok(report.meetsThroughput);
  assert.ok(report.throughputRatio >= BUDGET.minThroughputRatio);
  assert.ok(report.p99IncreaseRatio <= BUDGET.maxP99IncreaseRatio);
});

test('replay contention is capped by the bounded queue', () => {
  const fakeReplica = { pullQueue: { length: 10_000 }, queueCapacity: 1024 };
  const cost = queryCost(fakeReplica);
  assert.ok(cost <= 1.12 + 1e-9);
  const empty = queryCost({ pullQueue: { length: 0 }, queueCapacity: 1024 });
  assert.equal(empty, 1);
});

test('saturated replay backlog still keeps throughput >=80% and P99 regression <=15%', () => {
  const capacity = 1024;
  const saturated = { pullQueue: { length: capacity }, queueCapacity: capacity };
  const baseline = Array.from({ length: 2000 }, () => 1);
  const churn = Array.from({ length: 2000 }, () => queryCost(saturated));
  const report = evaluateBudget(baseline, churn);
  assert.ok(Math.abs(report.throughputRatio - 1 / 1.12) < 1e-12);
  assert.ok(report.meetsThroughput, `throughput ${report.throughputRatio}`);
  assert.ok(Math.abs(report.p99IncreaseRatio - 0.12) < 1e-12);
  assert.ok(report.meetsP99, `p99 regression ${report.p99IncreaseRatio}`);
});

test('chaos scenario: all safety properties hold across many interleavings and seeds', () => {
  for (const seed of [1, 7, 42, 99, 2026]) {
    const report = runChaosScenario(seed, 150);
    assert.equal(report.safety.passed, true,
      `seed ${seed} failures: ${report.safety.failures.map((f) => f.property).join('; ')}`);
    assert.ok(report.budget.meetsThroughput, `seed ${seed} throughput budget`);
    assert.ok(report.budget.meetsP99, `seed ${seed} p99 budget`);
    assert.ok(report.switches.every((switchInfo) => switchInfo.withinBudget));

    const first = report.finalQueries[0].rows;
    for (const snapshot of report.finalQueries.slice(1)) {
      assert.deepEqual(snapshot.rows, first, `seed ${seed} converged row sets differ`);
    }
    for (const mark of Object.values(report.watermarks)) {
      assert.ok(mark.queueDepth <= mark.queueCapacity);
      assert.ok(mark.activeParts <= mark.maxActiveParts);
    }
  }
});

test('backlog scenario: safety holds and performance budget survives saturated queues', () => {
  const report = runBacklogScenario({ capacity: 64, rounds: 30 });
  assert.equal(report.safety.passed, true,
    report.safety.failures.map((failure) => `${failure.property}: ${failure.detail}`).join('; '));
  assert.ok(report.maxQueueDepth > 0, 'scenario must actually create backlog');
  assert.ok(report.maxQueueDepth <= 64);
  assert.ok(report.budget.meetsThroughput, `throughput ${report.budget.throughputRatio}`);
  assert.ok(report.budget.meetsP99, `p99 ${report.budget.p99IncreaseRatio}`);
  assert.ok(report.cluster.switchHistory.every((switchInfo) => switchInfo.withinBudget));
});
