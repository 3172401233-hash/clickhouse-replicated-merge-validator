import { MetadataLog } from './metadata-log.js';
import { Replica } from './replica.js';
import { nextId, assert, rangeEqual } from './util.js';

/**
 * Replicated table cluster. The leader is the only replica allowed to append
 * merge/mutation decisions; all replicas converge by replaying the same log.
 */
export class Cluster {
  constructor(replicaIds = ['r1', 'r2', 'r3'], options = {}) {
    this.log = new MetadataLog();
    this.replicaIds = [...replicaIds];
    this.replicas = new Map();
    this.options = options;
    for (const id of this.replicaIds) {
      this.replicas.set(id, new Replica(id, this.log, options));
    }
    this.leaderId = replicaIds[0];
    this.log.leader = this.leaderId;
    this.switchDeadlineMs = options.switchDeadlineMs ?? 5000;
    this.clockMs = 0;
    this.switchHistory = [];
  }

  get leader() {
    return this.replicas.get(this.leaderId);
  }

  advance(ms) {
    this.clockMs += ms;
  }

  insert(rows, partName = nextId('all_')) {
    this.catchUpLeader();
    this.append('INSERT', { partName, rows: [...rows] });
    return partName;
  }

  mutate(predicateSource, targetPartNames) {
    this.catchUpLeader();
    const mutationId = nextId('mutation');
    const version = this.leader.mutationPointer + 1;
    this.append('MUTATION', {
      mutationId,
      version,
      predicateSource,
      targetParts: [...targetPartNames],
    });
    return { mutationId, version };
  }

  merge(parentNames, resultName = nextId('all_')) {
    this.catchUpLeader();
    this.assertMergeable(parentNames);
    const mergeId = nextId('merge');
    this.append('MERGE', {
      mergeId,
      parentNames: [...parentNames],
      resultName,
      generation: this.log.term,
    });
    return { mergeId, resultName };
  }

  /**
   * Coordinator-side guard: a merge may only combine currently visible parts
   * with disjoint row sets. Re-merging a parent already covered by another
   * part would duplicate rows, so the leader rejects it before appending.
   */
  assertMergeable(parentNames) {
    const uniqueNames = new Set(parentNames);
    assert(uniqueNames.size === parentNames.length, 'merge lists a parent twice');
    const rows = new Set();
    for (const name of parentNames) {
      const part = this.leader.parts.get(name);
      assert(part, `merge parent ${name} is unknown to the leader`);
      assert(part.visible, `merge parent ${name} is already covered by a merged part`);
      for (const rowId of part.rows) {
        assert(!rows.has(rowId), `merge would duplicate row ${rowId}`);
        rows.add(rowId);
      }
    }
  }

  append(type, payload) {
    return this.log.append(type, payload);
  }

  catchUpLeader() {
    if (this.leader.logPointer < this.log.length) {
      this.leader.pull();
      this.leader.processQueue();
    }
    assert(
      this.leader.logPointer === this.log.length,
      `leader ${this.leaderId} is behind the metadata log`,
    );
  }

  /**
   * Safe leader switch:
   *  1. elect a new term in the durable log,
   *  2. fence every in-flight operation of the old term (they can no longer
   *     commit because only the current term's leader may append),
   *  3. make the new leader catch up to the end of the log before it serves
   *     any coordination decision, so its merge/mutation view is at one
   *     explicit checkpoint,
   *  4. record wall-clock duration against the 5s budget.
   */
  switchLeader(newLeaderId) {
    assert(this.replicas.has(newLeaderId), `unknown replica ${newLeaderId}`);
    const startedAt = this.clockMs;
    const previous = this.leaderId;
    const entry = this.log.elect(newLeaderId);
    this.leaderId = newLeaderId;
    const newLeader = this.replicas.get(newLeaderId);
    newLeader.pull();
    newLeader.processQueue();
    assert(
      newLeader.logPointer === this.log.length,
      `new leader ${newLeaderId} only reached ${newLeader.logPointer}/${this.log.length}`,
    );
    const durationMs = this.clockMs - startedAt;
    this.switchHistory.push({
      from: previous,
      to: newLeaderId,
      term: entry.term,
      durationMs,
      withinBudget: durationMs <= this.switchDeadlineMs,
      logPosition: this.log.length,
    });
    return this.switchHistory.at(-1);
  }

  /** Replicate queued log entries on every follower (bounded per call). */
  syncReplica(id, batchLimit = Number.POSITIVE_INFINITY) {
    const replica = this.replicas.get(id);
    replica.pull();
    return replica.processQueue(batchLimit);
  }

  syncAll(batchLimit = Number.POSITIVE_INFINITY) {
    const result = {};
    for (const id of this.replicaIds) {
      result[id] = this.syncReplica(id, batchLimit);
    }
    return result;
  }

  query(id) {
    const replica = this.replicas.get(id);
    return {
      replicaId: id,
      rows: replica.visibleRows(),
      logPointer: replica.logPointer,
      mutationPointer: replica.mutationPointer,
      generation: replica.generation,
    };
  }

  /**
   * Convergence check used by the validator: once every replica has replayed
   * the full log, identical queries must return identical row sets.
   */
  convergedRowSet() {
    const upToDate = this.replicaIds.every(
      (id) => this.replicas.get(id).logPointer === this.log.length,
    );
    if (!upToDate) {
      return { converged: false, reason: 'replicas lag the metadata log' };
    }
    const expected = new Set(this.leader.visibleRows());
    for (const id of this.replicaIds) {
      const rows = new Set(this.replicas.get(id).visibleRows());
      if (!rangeEqual(rows, expected)) {
        return { converged: false, reason: `row set mismatch on ${id}` };
      }
    }
    return { converged: true, rows: [...expected].sort((a, b) => a - b) };
  }

  watermarks() {
    const marks = {};
    for (const id of this.replicaIds) {
      marks[id] = this.replicas.get(id).memoryWatermark();
    }
    return marks;
  }
}
