import { test } from 'node:test';
import assert from 'node:assert/strict';
import { Cluster, Part, UnsafeReplica, MUTATION_PREDICATES } from '../src/index.js';

test('merge replay never produces duplicate rows (row-identity dedup)', () => {
  const cluster = new Cluster(['r1', 'r2', 'r3']);
  const partA = cluster.insert([1, 2, 3]);
  const partB = cluster.insert([4, 5, 6]);
  cluster.syncAll();
  cluster.merge([partA, partB], 'merged_1');
  cluster.switchLeader('r2');
  cluster.syncAll();

  for (const id of cluster.replicaIds) {
    const rows = cluster.query(id).rows;
    assert.equal(rows.length, new Set(rows).size, `no duplicates on ${id}`);
    assert.deepEqual(rows, [1, 2, 3, 4, 5, 6]);
  }
});

test('Part.merge rejects overlapping input instead of silently duplicating a row', () => {
  const left = new Part('a', [1, 2], { generation: 0 });
  const right = new Part('b', [2, 3], { generation: 0 });
  assert.throws(() => Part.merge('bad', [left, right], 1, 'm'), /duplicate row 2/);
});

test('merged part inherits applied mutations so replayed delete is a no-op', () => {
  const cluster = new Cluster(['r1', 'r2']);
  const partA = cluster.insert([1, 2]);
  const partB = cluster.insert([3, 4]);
  cluster.syncAll();
  const { mutationId } = cluster.mutate('deleteEven', [partA, partB]);
  cluster.syncAll();
  cluster.merge([partA, partB], 'merged_m');
  cluster.switchLeader('r2');
  cluster.syncAll();

  const merged = cluster.replicas.get('r1').parts.get('merged_m');
  assert.ok(merged.hasMutation(mutationId));
  assert.deepEqual(merged.rows, [1, 3]);

  const mutationEntry = cluster.log.entries.find((entry) => entry.type === 'MUTATION');
  cluster.replicas.get('r1').applyEntry(mutationEntry);
  assert.deepEqual(cluster.replicas.get('r1').parts.get('merged_m').rows, [1, 3]);
});

test('legacy unsafe engine demonstrably creates duplicates and double deletes', () => {
  const legacy = new UnsafeReplica('legacy');
  legacy.insert('old', [10]);
  legacy.insert('new', [10, 11]);
  legacy.merge(['old', 'new'], 'dup');
  assert.deepEqual(legacy.duplicates(), [[10, 2]]);

  legacy.insert('p1', [1, 2]);
  legacy.mutate(1, ['p1'], MUTATION_PREDICATES.deleteEven);
  assert.deepEqual(legacy.parts.get('p1').rows, [1]);
  legacy.replayOldMutation(1, 'p1', MUTATION_PREDICATES.deleteEven);
  assert.deepEqual(legacy.parts.get('p1').rows, [1]);
});
