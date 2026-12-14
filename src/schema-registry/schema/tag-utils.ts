import { invalidSchema } from '../domain/errors.js';
import type { SchemaEntity, SchemaTags } from '../domain/types.js';

export function normalizedEntityPath(entity: SchemaEntity): string {
  return entity.entityPath.startsWith('.') ? entity.entityPath.slice(1) : entity.entityPath;
}

export function entityKey(entity: SchemaEntity): string {
  return `${entity.entityType}\0${normalizedEntityPath(entity)}`;
}

export function validateSchemaTags(value: readonly SchemaTags[] | undefined, name: string): void {
  if (value === undefined) {return;}
  if (!Array.isArray(value)) {throw invalidSchema(`${name} must be an array`);}
  for (const entry of value) {
    if (!entry || typeof entry !== 'object' || !entry.schemaEntity || typeof entry.schemaEntity !== 'object') {
      throw invalidSchema(`${name} entries require a schemaEntity`);
    }
    const { entityPath, entityType } = entry.schemaEntity;
    if (typeof entityPath !== 'string' || entityPath.trim() === '') {
      throw invalidSchema(`${name} entries require a non-empty entityPath`);
    }
    if (entityType !== 'sr_record' && entityType !== 'sr_field') {
      throw invalidSchema(`Unsupported schema entity type '${String(entityType)}'`);
    }
    if (!Array.isArray(entry.tags) || (entry.tags as readonly unknown[]).some((tag: unknown) => typeof tag !== 'string' || tag.length === 0)) {
      throw invalidSchema(`${name} tags must be an array of non-empty strings`);
    }
  }
}

export function tagsForEntity(
  existing: readonly string[],
  additions: readonly string[],
  removals: readonly string[],
): string[] {
  const remove = new Set(removals);
  const result = [...new Set(existing)].filter((tag) => !remove.has(tag));
  for (const tag of additions) {
    if (!result.includes(tag)) {result.push(tag);}
  }
  return result;
}

export function tagsFromValue(value: unknown): string[] {
  if (value === undefined) {return [];}
  if (!Array.isArray(value) || value.some((tag) => typeof tag !== 'string')) {
    throw invalidSchema("'confluent:tags' must be an array of strings");
  }
  return [...new Set(value as string[])];
}

export function groupSchemaTags(entries: readonly SchemaTags[]): Map<string, { entity: SchemaEntity; tags: string[] }> {
  const grouped = new Map<string, { entity: SchemaEntity; tags: string[] }>();
  for (const entry of entries) {
    const key = entityKey(entry.schemaEntity);
    const current = grouped.get(key);
    if (current) {current.tags.push(...entry.tags);}
    else {grouped.set(key, { entity: { ...entry.schemaEntity }, tags: [...entry.tags] });}
  }
  for (const value of grouped.values()) {value.tags = [...new Set(value.tags)];}
  return grouped;
}

export function toSchemaTags(
  entries: Iterable<{ entity: SchemaEntity; tags: readonly string[] }>,
): SchemaTags[] {
  const result: SchemaTags[] = [];
  for (const entry of entries) {
    const tags = [...new Set(entry.tags)];
    if (tags.length > 0) {result.push({ schemaEntity: entry.entity, tags });}
  }
  return result;
}
