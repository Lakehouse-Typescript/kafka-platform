export function appendArray<Value>(target: Value[], source: readonly Value[]): void {
  const values = target === source ? source.slice() : source;
  for (const value of values) {
    target.push(value);
  }
}
