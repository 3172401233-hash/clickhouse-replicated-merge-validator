import { Cluster } from './cluster.js';
import { Validator } from './validator.js';
import { BUDGET, evaluateBudget, queryCost } from './performance.js';

function mulberry32(seed) {
  let state = seed;
  return () => {
    state += 0x6d2b79f5;
    let value = state;
    value = Math.imul(value ^ (value >>> 15), value | 1);
    value ^= value + Math.imul(value ^ (value >>> 7), value | 61);
    return ((value ^ (value >>> 14)) >>> 0) / 4294967296;
  };
}

const PREDICATES = ['deleteEven', 'deleteOdd', 'deleteNone'];

/**
 * Deterministic randomized scenario: interleave inserts, merges, mutations,
 * leader switches and partial syncs, then assert every safety property and
 * the performance budget. `seed` makes every run reproducible.
 */
export function runChaosScenario(seed = 42, iterations = 200) {
  const random = mulberry32(seed);
  const cluster = new Cluster(['r1', 'r2', 'r3'], { switchDeadlineMs: BUDGET.switchBudgetMs });
  const partNames = [];
  let nextRow = 1;
  const churnCosts = [];
  let maxQueueDepth = 0;

  const pickReplica = () => cluster.replicaIds[Math.floor(random() * cluster.replicaIds.length)];
  const visibleParts = () => partNames.filter((name) => {
    const part = cluster.leader.parts.get(name);
    return part && part.visible;
  });

  for (let step = 0; step < iterations; step += 1) {
    const roll = random();
    cluster.syncReplica(cluster.leaderId);
    if (roll < 0.45) {
      const rows = [];
      const width = 1 + Math.floor(random() * 4);
      for (let i = 0; i < width; i += 1) {
        rows.push(nextRow);
        nextRow += 1;
      }
      partNames.push(cluster.insert(rows));
    } else if (roll < 0.65 && partNames.length >= 2) {
      const candidates = visibleParts();
      if (candidates.length >= 2) {
        const first = candidates[Math.floor(random() * candidates.length)];
        const rest = candidates.filter((name) => name !== first);
        const second = rest[Math.floor(random() * rest.length)];
        const { resultName } = cluster.merge([first, second]);
        partNames.push(resultName);
      }
    } else if (roll < 0.82 && partNames.length > 0) {
      const candidates = visibleParts();
      if (candidates.length > 0) {
        const target = candidates[Math.floor(random() * candidates.length)];
        cluster.mutate(PREDICATES[Math.floor(random() * PREDICATES.length)], [target]);
      }
    } else if (roll < 0.92) {
      cluster.advance(50 + Math.floor(random() * 200));
      cluster.switchLeader(pickReplica());
    }
    cluster.syncReplica(pickReplica(), 1 + Math.floor(random() * 3));
    if (random() < 0.3) {
      cluster.syncAll();
    }
    for (const id of cluster.replicaIds) {
      const replica = cluster.replicas.get(id);
      churnCosts.push(queryCost(replica));
      maxQueueDepth = Math.max(maxQueueDepth, replica.pullQueue.length);
    }
  }

  cluster.advance(100);
  cluster.switchLeader(pickReplica());

  const baselineSamples = Array.from({ length: churnCosts.length }, () => 1);
  const churnSamples = churnCosts;

  cluster.syncAll();
  const safety = Validator.checkAll(cluster);
  const budget = evaluateBudget(baselineSamples, churnSamples);

  return {
    seed,
    iterations,
    logLength: cluster.log.length,
    switches: cluster.switchHistory,
    watermarks: cluster.watermarks(),
    maxQueueDepth,
    safety,
    budget,
    finalQueries: cluster.replicaIds.map((id) => cluster.query(id)),
  };
}

/**
 * Backlog-heavy scenario: followers intentionally lag while the leader keeps
 * appending, then drain under repeated leader switches. Produces non-trivial
 * queue depths so the throughput/P99 budget is measured under pressure.
 */
export function runBacklogScenario({ capacity = 128, leaders = ['r1', 'r2', 'r3'], rounds = 40 } = {}) {
  const cluster = new Cluster(leaders, { queueCapacity: capacity, switchDeadlineMs: 5000 });
  const churnCosts = [];
  let maxQueueDepth = 0;
  for (let round = 0; round < rounds; round += 1) {
    for (let insert = 0; insert < 8; insert += 1) {
      cluster.insert([round * 100 + insert]);
    }
    cluster.switchLeader(leaders[(round + 1) % leaders.length]);
    for (const id of leaders) {
      const replica = cluster.replicas.get(id);
      if (id !== cluster.leaderId) {
        replica.pull();
      }
      for (let sample = 0; sample < 4; sample += 1) {
        churnCosts.push(queryCost(replica));
      }
      maxQueueDepth = Math.max(maxQueueDepth, replica.pullQueue.length);
    }
    for (const id of leaders) {
      cluster.syncReplica(id, 2);
    }
  }
  cluster.syncAll();
  const baselineSamples = Array.from({ length: churnCosts.length }, () => 1);
  const budget = evaluateBudget(baselineSamples, churnCosts);
  const safety = Validator.checkAll(cluster);
  return { cluster, budget, safety, maxQueueDepth, watermarks: cluster.watermarks() };
}

if (import.meta.url === `file://${process.argv[1]}`) {
  const report = runChaosScenario(Number(process.argv[2] ?? 42));
  console.log(`chaos seed=${report.seed} iterations=${report.iterations} logEntries=${report.logLength}`);
  console.log(`switches=${report.switches.length}, all within 5s: ${report.switches.every((s) => s.withinBudget)}`);
  console.log('safety  :', report.safety.passed ? 'PASS' : 'FAIL');
  for (const failure of report.safety.failures) {
    console.log('  -', failure.property, failure.detail);
  }
  console.log('budget  :', {
    throughputRatio: report.budget.throughputRatio.toFixed(3),
    p99IncreaseRatio: report.budget.p99IncreaseRatio.toFixed(3),
    meetsThroughput: report.budget.meetsThroughput,
    meetsP99: report.budget.meetsP99,
    maxQueueDepth: report.maxQueueDepth,
  });
  console.log('watermarks:', JSON.stringify(report.watermarks));
  if (!report.safety.passed || !report.budget.meetsThroughput || !report.budget.meetsP99) {
    process.exitCode = 1;
  }
}
