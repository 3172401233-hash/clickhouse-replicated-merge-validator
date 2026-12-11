import { Part } from './part.js';
import { assert, rangeEqual, sortedUnique } from './util.js';

export const QUEUE_CAPACITY = 1024;

/**
 * One replica of a replicated table.
 *
 * All background work is driven by replaying the shared metadata log in
 * order. A single `logPointer` therefore fixes both:
 *   - which parts/mutations the replica has pulled, and
 *   - which mutation version its query answers reflect.
 * Queries can never mix progress from two different log positions.
 */
export class Replica {
  constructor(id, metadataLog, { queueCapacity = QUEUE_CAPACITY, maxActiveParts = 4096 } = {}) {
    this.id = id;
    this.log = metadataLog;
    this.queueCapacity = queueCapacity;
    this.maxActiveParts = maxActiveParts;
    this.logPointer = 0;
    this.mutationPointer = 0;
    this.parts = new Map();
    this.pullQueue = [];
    this.generation = 0;
    this.recovering = false;
    this.stats = {
      applied: 0,
      skippedDuplicates: 0,
      rejectedQueueFull: 0,
      merges: 0,
      mutations: 0,
    };
  }

  get activeParts() {
    return [...this.parts.values()].filter((part) => part.visible);
  }

  visibleRows() {
    return sortedUnique(this.activeParts.flatMap((part) => part.rows));
  }

  /**
   * Pull everything new from the shared log into the bounded work queue.
   * Returns the number of entries enqueued. When the queue is saturated the
   * replica applies backpressure: it stops advancing and the caller sees
   * `rejectedQueueFull`, so memory stays bounded instead of growing without
   * limit during a leader outage.
   */
  pull() {
    let enqueued = 0;
    for (const entry of this.log.entriesSince(this.logPointer)) {
      if (this.pullQueue.length >= this.queueCapacity) {
        this.stats.rejectedQueueFull += 1;
        break;
      }
      this.pullQueue.push(entry);
      this.logPointer += 1;
      enqueued += 1;
    }
    return enqueued;
  }

  /**
   * Apply at most `limit` queued entries in log order. Every entry is
   * idempotent: re-processing the same part name, mutation id or merge job is
   * detected and skipped rather than applied a second time.
   */
  processQueue(limit = Number.POSITIVE_INFINITY) {
    let processed = 0;
    while (this.pullQueue.length > 0 && processed < limit) {
      const entry = this.pullQueue.shift();
      this.applyEntry(entry);
      processed += 1;
      this.stats.applied += 1;
    }
    return processed;
  }

  applyEntry(entry) {
    switch (entry.type) {
      case 'INSERT':
        this.applyInsert(entry);
        break;
      case 'MUTATION':
        this.applyMutation(entry);
        break;
      case 'MERGE':
        this.applyMerge(entry);
        break;
      case 'LEADER_SWITCH':
        this.generation = entry.term;
        break;
      default:
        assert(false, `unknown log entry type ${entry.type}`);
    }
  }

  applyInsert(entry) {
    const { partName, rows } = entry.payload;
    const existing = this.parts.get(partName);
    if (existing) {
      assert(rangeEqual(new Set(existing.rows), new Set(rows)),
        `part ${partName} recreated with different content`);
      this.stats.skippedDuplicates += 1;
      return;
    }
    assert(this.activeParts.length < this.maxActiveParts,
      `part count exceeds hard bound ${this.maxActiveParts}`);
    this.parts.set(partName, new Part(partName, rows, { generation: entry.term }));
  }

  applyMutation(entry) {
    const { mutationId, version, targetParts, predicateSource } = entry.payload;
    if (version <= this.mutationPointer) {
      this.stats.skippedDuplicates += 1;
      return;
    }
    const predicate = MUTATION_PREDICATES[predicateSource];
    assert(typeof predicate === 'function', `unknown predicate ${predicateSource}`);
    for (const partName of targetParts) {
      const part = this.parts.get(partName);
      if (!part || !part.visible) {
        this.stats.skippedDuplicates += 1;
        continue;
      }
      if (part.hasMutation(mutationId)) {
        this.stats.skippedDuplicates += 1;
        continue;
      }
      const result = part.applyDelete(mutationId, predicate, entry.position);
      this.parts.set(partName, result.part);
      if (result.changed) {
        this.stats.mutations += 1;
      } else {
        this.stats.skippedDuplicates += 1;
      }
    }
    this.mutationPointer = version;
  }

  applyMerge(entry) {
    const { mergeId, parentNames, resultName, generation } = entry.payload;
    const existing = this.parts.get(resultName);
    if (existing) {
      this.stats.skippedDuplicates += 1;
      return;
    }
    const parents = parentNames.map((name) => this.parts.get(name)).filter(Boolean);
    if (parents.length !== parentNames.length) {
      throw new Error(
        `replica ${this.id} cannot merge ${mergeId}: missing parent part (checkpoint mismatch)`,
      );
    }
    const merged = Part.merge(resultName, parents, generation, mergeId);
    for (const parent of parents) {
      parent.visible = false;
    }
    this.parts.set(resultName, merged);
    this.stats.merges += 1;
  }

  /**
   * Explicit checkpoint used for crash recovery. Recovery rebuilds local
   * state by replaying the immutable log prefix strictly after the checkpoint
   * via the same idempotent path as normal replication.
   */
  checkpoint() {
    return {
      replicaId: this.id,
      logPointer: this.logPointer,
      mutationPointer: this.mutationPointer,
      generation: this.generation,
      parts: [...this.parts.values()].map((part) => part.snapshot()),
      queueDepth: this.pullQueue.length,
    };
  }

  recoverFrom(checkpoint, log) {
    this.recovering = true;
    this.parts = new Map();
    this.pullQueue = [];
    this.logPointer = checkpoint.logPointer;
    this.mutationPointer = checkpoint.mutationPointer;
    this.generation = checkpoint.generation;
    for (const snapshot of checkpoint.parts) {
      const part = new Part(snapshot.name, snapshot.rows, {
        generation: snapshot.generation,
        appliedMutations: new Map(snapshot.mutations.map((id) => [id, 0])),
        parentParts: snapshot.parents,
      });
      part.visible = snapshot.visible;
      this.parts.set(part.name, part);
    }
    const redriven = log.entriesSince(this.logPointer);
    for (const entry of redriven) {
      this.applyEntry(entry);
      this.logPointer += 1;
      this.stats.applied += 1;
    }
    this.recovering = false;
    return this.checkpoint();
  }

  memoryWatermark() {
    return {
      queueDepth: this.pullQueue.length,
      queueCapacity: this.queueCapacity,
      activeParts: this.activeParts.length,
      maxActiveParts: this.maxActiveParts,
      totalPartNames: this.parts.size,
    };
  }
}

export const MUTATION_PREDICATES = {
  deleteEven: (rowId) => rowId % 2 === 0,
  deleteOdd: (rowId) => rowId % 2 === 1,
  deleteAll: () => true,
  deleteNone: () => false,
};
