import { assert, sortedUnique } from './util.js';

/**
 * Immutable data part.
 *
 * Rows are represented by globally unique `rowId`s so that duplicate row
 * instances (the double-insert failure mode) are directly observable.
 * `rows` is always sorted and unique: any operation that would re-introduce a
 * row already present in the part is rejected at the model boundary.
 *
 * `appliedMutations` maps mutationId -> log position at which it was applied.
 * A part produced by a merge inherits the union of its parents' applied
 * mutations, which is the core idempotency guard that prevents an old
 * mutation from being replayed onto a merged part.
 */
export class Part {
  constructor(name, rows, { generation, createdBy = null, appliedMutations = new Map(), parentParts = [] } = {}) {
    this.name = name;
    this.rows = sortedUnique(rows);
    this.generation = generation;
    this.createdBy = createdBy;
    this.appliedMutations = new Map(appliedMutations);
    this.parentParts = [...parentParts];
    this.visible = true;
  }

  hasMutation(mutationId) {
    return this.appliedMutations.has(mutationId);
  }

  /**
   * Apply a delete mutation exactly once. Applying an already applied
   * mutation returns the same part unchanged (idempotent no-op) rather than
   * deleting additional rows.
   */
  applyDelete(mutationId, deletePredicate, logPosition) {
    if (this.appliedMutations.has(mutationId)) {
      return { part: this, changed: false, reason: 'already-applied' };
    }
    const kept = this.rows.filter((rowId) => !deletePredicate(rowId));
    const next = new Part(this.name, kept, {
      generation: this.generation,
      createdBy: this.createdBy,
      parentParts: this.parentParts,
    });
    for (const [id, pos] of this.appliedMutations) {
      next.appliedMutations.set(id, pos);
    }
    next.appliedMutations.set(mutationId, logPosition);
    return { part: next, changed: true, reason: 'applied' };
  }

  /**
   * Merge parts into one. Row-identity dedup makes a merge that would emit a
   * row twice impossible; an attempted duplicate is surfaced as an error
   * instead of silently producing duplicate data.
   */
  static merge(name, parents, generation, createdBy) {
    assert(parents.length >= 2, 'a merge needs at least two parent parts');
    const inherited = new Map();
    const seen = new Set();
    const mergedRows = [];
    for (const parent of parents) {
      for (const [id, pos] of parent.appliedMutations) {
        if (inherited.has(id)) {
          assert(inherited.get(id) === pos, `conflicting positions for mutation ${id}`);
        }
        inherited.set(id, pos);
      }
      for (const rowId of parent.rows) {
        assert(!seen.has(rowId), `merge of ${name} would duplicate row ${rowId}`);
        seen.add(rowId);
        mergedRows.push(rowId);
      }
    }
    return new Part(name, mergedRows, {
      generation,
      createdBy,
      appliedMutations: inherited,
      parentParts: parents.map((part) => part.name),
    });
  }

  snapshot() {
    return {
      name: this.name,
      rows: [...this.rows],
      generation: this.generation,
      mutations: [...this.appliedMutations.keys()].sort(),
      parents: [...this.parentParts],
      visible: this.visible,
    };
  }
}
