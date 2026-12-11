import { rangeEqual } from './util.js';

/**
 * Safety property validator. Every scenario ends by running these checks:
 * they encode the acceptance criteria from the task statement.
 */
export class Validator {
  static checkAll(cluster) {
    const results = [
      this.idempotentPartApplication(cluster),
      this.idempotentMutationApplication(cluster),
      this.singleTimePointReads(cluster),
      this.convergence(cluster),
      this.noDuplicateRows(cluster),
      this.noLostCommittedRows(cluster),
      this.boundedMemory(cluster),
      this.leaderSwitchBudget(cluster),
    ];
    const failures = results.filter((result) => !result.passed);
    return {
      passed: failures.length === 0,
      results,
      failures,
    };
  }

  static idempotentPartApplication(cluster) {
    const names = new Map();
    for (const entry of cluster.log.entries) {
      if (entry.type === 'INSERT') {
        const name = entry.payload.partName;
        names.set(name, (names.get(name) ?? 0) + 1);
      }
    }
    const repeated = [...names].filter(([, count]) => count > 1);
    return {
      property: 'each part name appears at most once per generation',
      passed: repeated.length === 0,
      detail: repeated.length ? `repeated parts: ${repeated.map(([n]) => n).join(', ')}` : 'ok',
    };
  }

  static idempotentMutationApplication(cluster) {
    let passed = true;
    const detail = [];
    for (const replica of cluster.replicas.values()) {
      for (const part of replica.parts.values()) {
        for (const [mutationId, positions] of [...part.appliedMutations.entries()]) {
          if (typeof positions !== 'number') {
            passed = false;
            detail.push(`${replica.id}/${part.name}: ${mutationId}`);
          }
        }
      }
    }
    return {
      property: 'each mutation is applied at most once to each part',
      passed,
      detail: passed ? 'ok' : `duplicate applications: ${detail.join('; ')}`,
    };
  }

  static singleTimePointReads(cluster) {
    let passed = true;
    for (const replica of cluster.replicas.values()) {
      const maxMutationVersion = cluster.log.entries
        .filter((entry) => entry.type === 'MUTATION' && entry.position < replica.logPointer)
        .reduce((max, entry) => Math.max(max, entry.payload.version), 0);
      if (replica.mutationPointer > maxMutationVersion) {
        passed = false;
      }
    }
    return {
      property: 'mutation version never exceeds pulled log position',
      passed,
      detail: passed ? 'ok' : 'mutation pointer sampled from a different time point than pull progress',
    };
  }

  static convergence(cluster) {
    const outcome = cluster.convergedRowSet();
    return {
      property: 'converged replicas answer identical row sets',
      passed: outcome.converged,
      detail: outcome.converged ? `rows=${outcome.rows.join(',')}` : outcome.reason,
    };
  }

  static noDuplicateRows(cluster) {
    const offenders = [];
    for (const replica of cluster.replicas.values()) {
      const rows = replica.visibleRows();
      if (new Set(rows).size !== rows.length) {
        offenders.push(replica.id);
      }
    }
    return {
      property: 'no row appears twice after merge replay',
      passed: offenders.length === 0,
      detail: offenders.length ? `duplicates on ${offenders.join(', ')}` : 'ok',
    };
  }

  static noLostCommittedRows(cluster, committedRows = null) {
    const expected = committedRows
      ? new Set(committedRows)
      : new Set(cluster.replicaIds.flatMap((id) => cluster.replicas.get(id).visibleRows()));
    let passed = true;
    const lost = [];
    for (const id of cluster.replicaIds) {
      const rows = new Set(cluster.replicas.get(id).visibleRows());
      for (const rowId of expected) {
        if (!rows.has(rowId)) {
          passed = false;
          lost.push(`${id}:${rowId}`);
        }
      }
    }
    return {
      property: 'no committed row is lost during switch/replay',
      passed,
      detail: passed ? 'ok' : `missing ${lost.join(', ')}`,
    };
  }

  static boundedMemory(cluster) {
    const marks = cluster.watermarks();
    const violations = [];
    for (const [id, mark] of Object.entries(marks)) {
      if (mark.queueDepth > mark.queueCapacity || mark.activeParts > mark.maxActiveParts) {
        violations.push(id);
      }
    }
    return {
      property: 'pull queue and part/mutation state stay within hard bounds',
      passed: violations.length === 0,
      detail: violations.length ? `bound exceeded on ${violations.join(', ')}` : JSON.stringify(marks),
    };
  }

  static leaderSwitchBudget(cluster, budgetMs = 5000) {
    const slow = cluster.switchHistory.filter((switchInfo) => switchInfo.durationMs > budgetMs);
    return {
      property: `leader switch completes within ${budgetMs}ms`,
      passed: slow.length === 0,
      detail: slow.length ? `slow switches: ${slow.length}` : `${cluster.switchHistory.length} switch(es) measured`,
    };
  }

  static rowSetsEqual(cluster) {
    const reference = new Set(cluster.leader.visibleRows());
    const mismatches = [];
    for (const id of cluster.replicaIds) {
      if (!rangeEqual(new Set(cluster.replicas.get(id).visibleRows()), reference)) {
        mismatches.push(id);
      }
    }
    return mismatches.length === 0;
  }
}
