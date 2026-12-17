const integerLiteral = /^-?(?:0|[1-9]\d*)$/u;
const fractionalLiterals = new WeakMap<object, Set<string>>();

type JsonParseContext = { source: string };
const rawJson = (JSON as typeof JSON & { rawJSON(source: string): object }).rawJSON;

export function parseSchemaJson(source: string): unknown {
  return JSON.parse(source, function (this: object, key: string, value: unknown, context?: JsonParseContext): unknown {
    if (typeof value !== 'number' || !context) {return value;}
    if (integerLiteral.test(context.source)) {
      return Number.isSafeInteger(value) ? value : BigInt(context.source);
    }
    if (!Number.isFinite(value)) {throw new RangeError('JSON number is out of range');}
    const keys = fractionalLiterals.get(this) ?? new Set<string>();
    keys.add(key);
    fractionalLiterals.set(this, keys);
    return value;
  }) as unknown;
}

export function isSchemaJsonInteger(parent: object, key: string): boolean {
  return !fractionalLiterals.get(parent)?.has(key);
}

export function stringifySchemaJson(value: unknown): string {
  return JSON.stringify(value, (_key, entry: unknown) =>
    typeof entry === 'bigint' ? rawJson(entry.toString()) : entry);
}
