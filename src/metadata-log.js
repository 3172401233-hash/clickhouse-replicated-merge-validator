import { assert } from './util.js';

/**
 * Append-only, monotonically ordered metadata log.
 *
 * Models the durable coordination store used by ReplicatedMergeTree
 * (in real ClickHouse this role is played by ZooKeeper/Keeper paths such as
 * /log, /replicas/<id>/log_pointer, /queue and /mutation_pointer).
 *
 * Every coordination decision (insert, mutation command, merge assignment,
 * leader switch) gets exactly one log position. Replicas never combine state
 * sampled from different log positions: pull progress and mutation versions
 * are both derived from the single durable `logPointer`, which removes the
 * "two time points" class of inconsistent reads.
 */
export class MetadataLog {
  constructor() {
    this.entries = [];
    this.term = 0;
    this.leader = null;
    this.listeners = new Set();
  }

 get length() {
    return this.entries.length;
  }

  append(type, payload, { term = this.term, leader = this.leader } = {}) {
    assert(
      term >= this.term,
      `stale term ${term} cannot append after term ${this.term} (fenced)`,
    );
    const position = this.entries.length;
    const entry = { position, term, leader, type, payload, committed: true };
    this.entries.push(entry);
    for (const listener of this.listeners) {
      listener(entry);
    }
    return entry;
  }

  slice(fromPosition) {
    assert(
      Number.isInteger(fromPosition) && fromPosition >= 0 && fromPosition <= this.entries.length,
      `log slice start ${fromPosition} out of range`,
    );
    return this.entries.slice(fromPosition);
  }

  entriesSince(position) {
    return this.entries.slice(position);
  }

  elect(newLeader) {
    this.term += 1;
    this.leader = newLeader;
    return this.append('LEADER_SWITCH', { leader: newLeader }, {
      term: this.term,
      leader: newLeader,
    });
  }

  onAppend(listener) {
    this.listeners.add(listener);
    return () => this.listeners.delete(listener);
  }

  /**
   * Exact checkpoint at a log position. A failed replica restarts by applying
   * entries strictly after `logPointer` from this immutable prefix, so
   * recovery always begins at an explicit, unambiguous point.
   */
  checkpointAt(position) {
    assert(position >= 0 && position <= this.entries.length, 'bad checkpoint position');
    return {
      position,
      term: position === 0 ? 0 : this.entries[position - 1].term,
      prefix: this.entries.slice(0, position),
    };
  }
}
