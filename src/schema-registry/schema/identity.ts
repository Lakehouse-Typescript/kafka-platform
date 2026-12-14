import { createHash } from 'node:crypto';
import type { SchemaMetadata, SchemaReference, SchemaRule, SchemaRuleSet } from '../domain/types.js';

function updateStrings(hash: ReturnType<typeof createHash>, values: readonly (string | undefined)[]): void {
  for (const value of values) {
    if (value !== undefined) {
      hash.update(value);
    }
  }
}

function compareKeys([left]: [string, unknown], [right]: [string, unknown]): number {
  if (left < right) {
    return -1;
  }
  if (left > right) {
    return 1;
  }
  return 0;
}

function updateRule(hash: ReturnType<typeof createHash>, rule: SchemaRule): void {
  updateStrings(hash, [
    rule.name,
    rule.doc,
    rule.kind ?? 'TRANSFORM',
    rule.mode ?? 'WRITEREAD',
    rule.type,
  ]);
  updateStrings(hash, [...new Set(rule.tags ?? [])].sort());
  for (const [key, value] of Object.entries(rule.params ?? {}).sort(compareKeys)) {
    hash.update(key).update(value);
  }
  updateStrings(hash, [rule.expr, rule.onSuccess, rule.onFailure]);
  if (rule.disabled) {hash.update(Buffer.from([1]));}
}

function updateRuleSet(hash: ReturnType<typeof createHash>, ruleSet: SchemaRuleSet): void {
  for (const rule of ruleSet.migrationRules ?? []) {updateRule(hash, rule);}
  for (const rule of ruleSet.domainRules ?? []) {updateRule(hash, rule);}
  for (const rule of ruleSet.encodingRules ?? []) {updateRule(hash, rule);}
  if (ruleSet.enableAt !== undefined) {hash.update(ruleSet.enableAt);}
}

export function schemaGuid(
  canonicalSchema: string,
  references: readonly SchemaReference[],
  metadata?: SchemaMetadata,
  ruleSet?: SchemaRuleSet,
): string {
  const hash = createHash('md5').update(canonicalSchema);
  for (const reference of references) {
    hash.update(reference.name).update(reference.subject);
    const version = Buffer.alloc(4);
    version.writeInt32BE(reference.version);
    hash.update(version);
  }
  if (metadata !== undefined) {
    hash.update(Buffer.from([1]));
    for (const [key, tags] of Object.entries(metadata.tags ?? {}).sort(compareKeys)) {
      hash.update(key);
      updateStrings(hash, [...new Set(tags)].sort());
    }
    for (const [key, value] of Object.entries(metadata.properties ?? {}).sort(compareKeys)) {
      hash.update(key).update(value);
    }
    updateStrings(hash, [...new Set(metadata.sensitive ?? [])].sort());
  }
  if (ruleSet !== undefined) {
    hash.update(Buffer.from([1]));
    updateRuleSet(hash, ruleSet);
  }
  const digest = hash.digest('hex');
  return `${digest.slice(0, 8)}-${digest.slice(8, 12)}-${digest.slice(12, 16)}-${digest.slice(16, 20)}-${digest.slice(20)}`;
}
