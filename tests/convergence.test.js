import { test } from 'node:test';
import assert from 'node:assert/strict';
import { Cluster, Validator } from '../src/index.js';

function buildSwitchingCluster(seed) {
  const cluster = new Cluster(['r1', 'r2', 'r3']);
  const parts = [];
  let row = 1;
  for (let round = 0; round < 6; round += 1) {
    const rows = [row, row + 1, row + 2];
    row += 3;
    parts.push(cluster.insert(rows));
    if (round % 2 === 1) {
      cluster.mutate(round % 4 === 1 ? 'deleteOdd' : 'deleteEven', [parts.at(-1)]);
    }
    if (parts.length >= 2) {
      const right = parts.pop();
      const left = parts.pop();
      const { resultName } = cluster.merge([left, right]);
      parts.push(resultName);
    }
    const nextLeader = cluster.replicaIds[(round + 1) % cluster.replicaIds.length];
    cluster.advance(60 + seed);
    cluster.switchLeader(nextLeader);
    cluster.syncAll();
  }
  return cluster;
}

test('after convergence every replica returns the identical row set', () => {
  const cluster = buildSwitchingCluster(7);
  const outcome = cluster.convergedRowSet();
  assert.equal(outcome.converged, true, outcome.reason);
  const reference = cluster.query('r1').rows;
  for (const id of ['r2', 'r3']) {
    assert.deepEqual(cluster.query(id).rows, reference);
  }
});

test('pull progress and mutation version always derive from one log position', () => {
  const cluster = buildSwitchingCluster(11);
  const result = Validator.singleTimePointReads(cluster);
  assert.equal(result.passed, true, result.detail);
  for (const replica of cluster.replicas.values()) {
    assert.ok(replica.mutationPointer <= replica.logPointer);
  }
});

test('reads during a partial-sync window never mix two time points', () => {
  const cluster = new Cluster(['r1', 'r2']);
  const partA = cluster.insert([1, 2, 3, 4]);
  cluster.syncAll();
  cluster.mutate('deleteEven', [partA]);
  cluster.syncReplica('r1');

  const r1 = cluster.query('r1');
  const r2 = cluster.query('r2');
  assert.ok(r1.mutationPointer <= r1.logPointer);
  assert.ok(r2.mutationPointer <= r2.logPointer);
  assert.notDeepEqual(r1.logPointer, r2.logPointer);

  cluster.syncAll();
  assert.deepEqual(cluster.query('r1').rows, cluster.query('r2').rows);
});

test('no committed row is lost across repeated leader switches', () => {
  const cluster = new Cluster(['r1', 'r2', 'r3']);
  const committed = [];
  const partNames = [];
  for (let i = 0; i < 4; i += 1) {
    const rows = [100 + i * 3, 101 + i * 3, 102 + i * 3];
    committed.push(...rows);
    partNames.push(cluster.insert(rows));
  }
  cluster.mutate('deleteNone', partNames);
  cluster.syncAll();
  cluster.switchLeader('r2');
  cluster.merge([partNames[0], partNames[1]], 'm1');
  cluster.switchLeader('r3');
  cluster.merge([partNames[2], partNames[3]], 'm2');
  cluster.switchLeader('r1');
  cluster.syncAll();

  const result = Validator.noLostCommittedRows(cluster, committed);
  assert.equal(result.passed, true, result.detail);
});
