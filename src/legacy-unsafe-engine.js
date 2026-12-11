/**
 * Model of the pre-fix replication engine. It deliberately encodes the unsafe
 * behaviors described in the incident report so tests can demonstrate each
 * failure and then prove the safe engine removes it.
 *
 * Unsafe properties modeled here:
 *  - mutations carry no per-part idempotency key and are re-applied after a
 *    merge re-creates a part (double delete / deleting newer rows);
 *  - merges do not dedup by row identity, so a row present in an old and a
 *    new part survives twice;
 *  - pull progress and mutation version are advanced independently, allowing
 *    reads to mix two time points;
 *  - the pull queue is unbounded.
 */

export class UnsafePart {
  constructor(name, rows) {
    this.name = name;
    this.rows = [...rows];
    this.visible = true;
  }

  unsafeApplyDelete(predicate) {
    this.rows = this.rows.filter((rowId) => !predicate(rowId));
  }

  static unsafeMerge(name, parents) {
    const rows = parents.flatMap((part) => part.rows);
    return new UnsafePart(name, rows);
  }
}

export class UnsafeReplica {
  constructor(id) {
    this.id = id;
    this.pullPointer = 0;
    this.mutationPointer = 0;
    this.parts = new Map();
    this.pullQueue = [];
  }

  get activeParts() {
    return [...this.parts.values()].filter((part) => part.visible);
  }

  visibleRows() {
    return this.activeParts.flatMap((part) => part.rows).sort((a, b) => a - b);
  }

  insert(partName, rows) {
    this.parts.set(partName, new UnsafePart(partName, rows));
  }

  /** Re-applying the same mutation is unguarded and can delete newer rows. */
  mutate(mutationVersion, partNames, predicate) {
    for (const name of partNames) {
      const part = this.parts.get(name);
      if (part && part.visible) {
        part.unsafeApplyDelete(predicate);
      }
    }
    this.mutationPointer = mutationVersion;
  }

  /** Merge without row-identity dedup. */
  merge(parentNames, resultName) {
    const parents = parentNames.map((name) => this.parts.get(name)).filter(Boolean);
    const merged = UnsafePart.unsafeMerge(resultName, parents);
    for (const parent of parents) {
      parent.visible = false;
    }
    this.parts.set(resultName, merged);
  }

  /** Replays an old mutation onto a merged part a second time. */
  replayOldMutation(mutationVersion, partName, predicate) {
    const part = this.parts.get(partName);
    if (!part) {
      return;
    }
    part.unsafeApplyDelete(predicate);
    this.mutationPointer = mutationVersion;
  }

  /** Unbounded enqueue: no capacity guard, memory grows without a ceiling. */
  enqueueUnbounded(entry) {
    this.pullQueue.push(entry);
    this.pullPointer += 1;
  }

  /**
   * Mixed-time-point read: pull progress from one instant, mutation version
   * from another. Produces jumpy results during a switch window.
   */
  mixedSnapshot(advancedReplica) {
    return {
      rows: this.visibleRows(),
      pullPointer: this.pullPointer,
      mutationPointer: advancedReplica.mutationPointer,
    };
  }

  duplicates() {
    const counts = new Map();
    for (const rowId of this.visibleRows()) {
      counts.set(rowId, (counts.get(rowId) ?? 0) + 1);
    }
    return [...counts.entries()].filter(([, count]) => count > 1);
  }
}
