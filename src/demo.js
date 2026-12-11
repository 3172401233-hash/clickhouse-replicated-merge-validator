import { Cluster } from './cluster.js';
import { Validator } from './validator.js';
import { UnsafeReplica } from './legacy-unsafe-engine.js';
import { MUTATION_PREDICATES } from './replica.js';

function section(title) {
  console.log(`\n=== ${title} ===`);
}

section('1. Legacy unsafe engine: reproduce the incident');
const legacy = new UnsafeReplica('legacy');
legacy.insert('p1', [1, 2, 3]);
legacy.insert('p2', [4, 5, 6]);
console.log('initial rows           :', legacy.visibleRows());
legacy.mutate(1, ['p1'], MUTATION_PREDICATES.deleteEven);
console.log('after delete-even on p1:', legacy.visibleRows());
legacy.merge(['p1', 'p2'], 'p_merged');
console.log('after merge            :', legacy.visibleRows());
legacy.replayOldMutation(1, 'p_merged', MUTATION_PREDICATES.deleteEven);
console.log('old mutation replayed  :', legacy.visibleRows(), '<- rows 4,6 wrongly deleted');

const legacy2 = new UnsafeReplica('legacy2');
legacy2.insert('old', [10]);
legacy2.insert('new', [10, 11]);
legacy2.merge(['old', 'new'], 'dup_merged');
console.log('unsafe merge duplicates:', legacy2.duplicates());

for (let i = 0; i < 1_000_000; i += 1) {
  legacy2.enqueueUnbounded({ position: i });
}
console.log('unbounded queue depth  :', legacy2.pullQueue.length, '<- no memory ceiling');

section('2. Safe engine: leader switch during merge + mutation');
const cluster = new Cluster(['r1', 'r2', 'r3']);
const partA = cluster.insert([1, 2, 3, 4]);
const partB = cluster.insert([5, 6, 7, 8]);
cluster.syncAll();
const { mutationId } = cluster.mutate('deleteEven', [partA, partB]);
cluster.syncAll();
cluster.merge([partA, partB], 'merged_1');
cluster.advance(120);
const switchInfo = cluster.switchLeader('r2');
console.log('leader switch          :', switchInfo);
cluster.syncAll();
console.log('mutation id applied    :', mutationId);
for (const id of cluster.replicaIds) {
  console.log(`query ${id}              :`, cluster.query(id));
}

section('3. Re-driving the same mutation after switch is a no-op');
const oldEntry = cluster.log.entries.find((entry) => entry.type === 'MUTATION');
for (const replica of cluster.replicas.values()) {
  const before = replica.visibleRows();
  replica.applyEntry(oldEntry);
  const after = replica.visibleRows();
  console.log(`${replica.id} replay unchanged     :`, JSON.stringify(before) === JSON.stringify(after));
}

section('4. Validator result');
const report = Validator.checkAll(cluster);
for (const result of report.results) {
  console.log(`${result.passed ? 'PASS' : 'FAIL'}  ${result.property} (${result.detail})`);
}
console.log('\noverall                :', report.passed ? 'ALL SAFETY PROPERTIES HOLD' : 'VIOLATION');
