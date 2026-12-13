export function stringifyVerifiableJson(value: unknown): string {
  if (typeof value === 'bigint') {
    return value.toString();
  }
  if (value === null) {
    return 'null';
  }
  if (Array.isArray(value)) {
    return `[${value.map(stringifyVerifiableJson).join(',')}]`;
  }
  if (typeof value === 'object') {
    const fields = Object.entries(value as Record<string, unknown>)
      .filter(([, fieldValue]) => fieldValue !== undefined)
      .map(([key, fieldValue]) => `${JSON.stringify(key)}:${stringifyVerifiableJson(fieldValue)}`);
    return `{${fields.join(',')}}`;
  }
  return JSON.stringify(value) ?? 'null';
}

export function emitVerifiableEvent(name: string, fields: Readonly<Record<string, unknown>> = {}): void {
  process.stdout.write(stringifyVerifiableJson({ timestamp: Date.now(), name, ...fields }) + '\n');
}

export function verifiableErrorFields(cause: unknown): { readonly exception: string; readonly message: string } {
  if (cause instanceof Error) {
    return { exception: `class ${cause.name}`, message: cause.message };
  }
  return { exception: 'class Error', message: String(cause) };
}
