import type { SchemaMetadata } from '../domain/types.js';

function compareKeys([left]: [string, unknown], [right]: [string, unknown]): number {
  if (left < right) {
    return -1;
  }
  if (left > right) {
    return 1;
  }
  return 0;
}

export function normalizeMetadata(metadata: SchemaMetadata | undefined): SchemaMetadata | undefined {
  if (metadata === undefined || metadata === null) {return undefined;}
  const tags = metadata.tags === undefined
    ? undefined
    : Object.fromEntries(Object.entries(metadata.tags).sort(compareKeys)
      .map(([path, values]) => [path, [...new Set(values)].sort()]));
  const properties = metadata.properties === undefined
    ? undefined
    : Object.fromEntries(Object.entries(metadata.properties).sort(compareKeys));
  const sensitive = metadata.sensitive === undefined
    ? undefined
    : [...new Set(metadata.sensitive)].sort();
  return {
    ...(tags === undefined ? {} : { tags }),
    ...(properties === undefined ? {} : { properties }),
    ...(sensitive === undefined ? {} : { sensitive }),
  };
}

export function mergeMetadata(base: SchemaMetadata | undefined,
  override: SchemaMetadata | undefined): SchemaMetadata | undefined {
  if (base === undefined || base === null) {return normalizeMetadata(override);}
  if (override === undefined || override === null) {return normalizeMetadata(base);}
  return normalizeMetadata({
    ...(base.properties !== undefined || override.properties !== undefined
      ? { properties: { ...base.properties, ...override.properties } }
      : {}),
    ...(base.tags !== undefined || override.tags !== undefined
      ? { tags: { ...base.tags, ...override.tags } }
      : {}),
    ...(base.sensitive !== undefined || override.sensitive !== undefined
      ? { sensitive: [...(base.sensitive ?? []), ...(override.sensitive ?? [])] }
      : {}),
  });
}
