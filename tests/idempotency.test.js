import { test } from 'node:test';
import assert from 'node:assert/strict';
import { Cluster, Validator, MUTATION_PREDICATES } from '../src/index.js';

test('mutation applied once: replaying old mutation after merge never deletes newer rows', () => {
  const cluster = new Cluster(['r1', 'r2']);
  const partA = cluster.insert([1, 2, 3, 4]);
  const partB = cluster.insert([5, 6, 7, 8]);
  cluster.syncAll();

  const { mutationId } = cluster.mutate('deleteEven', [partA, partB]);
  cluster.syncAll();

  cluster.merge([partA, partB], 'merged_1');
  cluster.advance(80);
  cluster.switchLeader('r2');
  cluster.syncAll();

  const expected = [1, 3, 5, 7];
  for (const id of cluster.replicaIds) {
    assert.deepEqual(cluster.query(id).rows, expected);
  }

  const mutationEntry = cluster.log.entries.find((entry) => entry.type === 'MUTATION');
  assert.equal(mutationEntry.payload.mutationId, mutationId);

  for (const replica of cluster.replicas.values()) {
    const before = replica.visibleRows();
    replica.applyEntry(mutationEntry);
    replica.applyEntry(mutationEntry);
    assert.deepEqual(replica.visibleRows(), before, 'replay must be an idempotent no-op');
    const merged = replica.parts.get('merged_1');
    assert.equal(merged.appliedMutations.get(mutationId) !== undefined, true);
    assert.equal(merged.appliedMutations.size, 1, 'mutation recorded exactly once on merged part');
  }

  assert.equal(Validator.checkAll(cluster).passed, true);
});

test('old mutation cannot delete rows inserted into a newer part', () => {
  const cluster = new Cluster(['r1', 'r2']);
  const oldPart = cluster.insert([2, 4]);
  cluster.syncAll();
  cluster.mutate('deleteEven', [oldPart]);
  cluster.syncAll();

  const newPart = cluster.insert([10, 12]);
  cluster.syncAll();
  const oldMutation = cluster.log.entries.find((entry) => entry.type === 'MUTATION');

  const replica = cluster.leader;
  const before = replica.visibleRows();
  replica.applyEntry(oldMutation);
  assert.deepEqual(replica.visibleRows(), before);
  assert.deepEqual(replica.parts.get(newPart).rows, [10, 12]);
  assert.equal(MUTATION_PREDICATES.deleteEven(10), true, 'predicate alone would delete - guard is idempotency');
});

test('each part name and merge job is applied at most once per replica', () => {
  const cluster = new Cluster(['r1']);
  const partA = cluster.insert([1, 2]);
  const partB = cluster.insert([3, 4]);
  cluster.syncAll();
  cluster.merge([partA, partB], 'merged_x');
  cluster.syncAll();

  const replica = cluster.leader;
  const mergeEntry = cluster.log.entries.find((entry) => entry.type === 'MERGE');
  const insertEntry = cluster.log.entries.find((entry) => entry.type === 'INSERT');
  const skipsBefore = replica.stats.skippedDuplicates;
  replica.applyEntry(mergeEntry);
  replica.applyEntry(insertEntry);
  assert.ok(replica.stats.skippedDuplicates > skipsBefore);
  assert.deepEqual(replica.visibleRows(), [1, 2, 3, 4]);
});
