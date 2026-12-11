let sequence = 0;

export function nextId(prefix) {
  sequence += 1;
  return `${prefix}_${sequence}`;
}

export function resetIdCounter() {
  sequence = 0;
}

export function assert(condition, message) {
  if (!condition) {
    throw new Error(`invariant violated: ${message}`);
  }
}

export function rangeEqual(a, b) {
  return a.size === b.size && [...a].every((value) => b.has(value));
}

export function sortedUnique(values) {
  return [...new Set(values)].sort((x, y) => x - y);
}
