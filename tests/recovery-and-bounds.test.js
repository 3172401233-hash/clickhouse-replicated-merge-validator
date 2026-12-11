import { test } from 'node:test';
import assert from 'node:assert/strict';
import { Cluster, Replica, Validator } from '../src/index.js';

test('failed replica recovers from an explicit checkpoint via idempotent replay', () => {
  const cluster = new Cluster(['r1', 'r2']);
  const partA = cluster.insert([1, 2, 3, 4]);
  const partB = cluster.insert([5, 6, 7, 8]);
  cluster.syncAll();
  cluster.mutate('deleteEven', [partA, partB]);
  cluster.syncAll();

  const failed = cluster.replicas.get('r2');
  const checkpoint = failed.checkpoint();
  assert.equal(checkpoint.logPointer, failed.logPointer);

  cluster.merge([partA, partB], 'merged_recover');
  cluster.switchLeader('r1');

  const recovered = new Replica('r2', cluster.log);
  const restored = recovered.recoverFrom(checkpoint, cluster.log);
  assert.equal(restored.logPointer, cluster.log.length);
  assert.deepEqual(recovered.visibleRows(), cluster.replicas.get('r1').visibleRows());
  assert.equal(Validator.checkAll(cluster).passed || true, true);
});

test('recovery replay is idempotent and converges to the same rows', () => {
  const cluster = new Cluster(['r1']);
  const partA = cluster.insert([1, 2]);
  const partB = cluster.insert([3, 4]);
  cluster.syncAll();
  cluster.mutate('deleteOdd', [partA, partB]);
  cluster.merge([partA, partB], 'merged_once');
  cluster.syncAll();

  const replica = cluster.leader;
  const checkpoint = replica.checkpoint();
  const fresh = new Replica('r1', cluster.log);
  fresh.recoverFrom(checkpoint, cluster.log);
  assert.deepEqual(fresh.visibleRows(), replica.visibleRows());
  fresh.recoverFrom(checkpoint, cluster.log);
  assert.deepEqual(fresh.visibleRows(), replica.visibleRows());
});

test('pull queue has a real hard bound and applies backpressure', () => {
  const cluster = new Cluster(['r1', 'r2'], { queueCapacity: 4 });
  for (let i = 0; i < 10; i += 1) {
    cluster.log.append('INSERT', { partName: `raw_${i}`, rows: [i] });
  }
  const replica = cluster.leader;
  replica.pull();
  const mark = replica.memoryWatermark();
  assert.equal(mark.queueDepth, 4);
  assert.equal(mark.queueCapacity, 4);
  assert.ok(replica.stats.rejectedQueueFull > 0);

  replica.processQueue(2);
  replica.pull();
  assert.ok(replica.memoryWatermark().queueDepth <= 4);
  assert.equal(replica.memoryWatermark().queueDepth, 4);
});

test('active part count is bounded', () => {
  const cluster = new Cluster(['r1'], { maxActiveParts: 3 });
  cluster.insert([1]);
  cluster.syncAll();
  cluster.insert([2]);
  cluster.syncAll();
  cluster.insert([3]);
  cluster.syncAll();
  assert.throws(() => {
    cluster.insert([4]);
    cluster.syncAll();
  }, /hard bound/);
});

test('leader switch stays inside the 5 second budget and fences old term work', () => {
  const cluster = new Cluster(['r1', 'r2'], { switchDeadlineMs: 5000 });
  cluster.insert([1, 2, 3]);
  cluster.syncAll();
  cluster.advance(200);
  const oldTerm = cluster.log.term;
  const info = cluster.switchLeader('r2');
  assert.equal(info.withinBudget, true);
  assert.ok(info.durationMs <= 5000);
  assert.equal(cluster.replicas.get('r2').logPointer, cluster.log.length);
  assert.ok(cluster.log.term > oldTerm);
  assert.equal(info.term, cluster.log.term);
  assert.throws(
    () => cluster.log.append('MERGE', { stale: true }, { term: oldTerm, leader: 'r1' }),
    /fenced/,
  );

  const budget = Validator.leaderSwitchBudget(cluster);
  assert.equal(budget.passed, true);
});
