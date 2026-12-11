import { test } from 'node:test';
import assert from 'node:assert/strict';
import { Cluster, UnsafeReplica, runChaosScenario } from '../src/index.js';

test('legacy engine reads mix two time points and has an unbounded queue', () => {
  const stale = new UnsafeReplica('stale');
  const advanced = new UnsafeReplica('advanced');
  stale.pullPointer = 3;
  advanced.mutationPointer = 9;

  const snapshot = stale.mixedSnapshot(advanced);
  assert.equal(snapshot.pullPointer, 3);
  assert.equal(snapshot.mutationPointer, 9);
  assert.notEqual(snapshot.pullPointer, snapshot.mutationPointer);

  for (let i = 0; i < 50_000; i += 1) {
    stale.enqueueUnbounded({ position: i });
  }
  assert.equal(stale.pullQueue.length, 50_000);
  assert.equal(stale.queueCapacity, undefined);
});

test('table under leader churn does not affect queries on an independent table', () => {
  const healthy = new Cluster(['h1', 'h2']);
  const healthyPart = healthy.insert([100, 200, 300]);
  healthy.syncAll();
  const healthyRows = healthy.query('h1').rows;

  const noisy = runChaosScenario(5, 120);
  assert.equal(noisy.safety.passed, true);

  healthy.mutate('deleteNone', [healthyPart]);
  healthy.syncAll();
  assert.deepEqual(healthy.query('h1').rows, healthyRows);
  assert.deepEqual(healthy.query('h2').rows, healthyRows);
  assert.equal(healthy.log.term, 0, 'healthy table never held an election');
});
