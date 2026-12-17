import type {
  RegisterSchemaRequest,
  RegistryConfig,
  RegistrySchema,
  RegistryState,
  SchemaMetadata,
  SchemaReference,
  SchemaRuleSet,
  SchemaType,
  SubjectVersion,
} from '../domain/types.js';
import { schemaGuid } from '../schema/identity.js';
import { mergeMetadata } from '../schema/metadata.js';
import { mergeRuleSets, normalizeRuleSet } from '../schema/rules.js';
import { schemaStoreKey } from './registry-service-utils.js';

export interface LookupSchema {
  canonical: string;
  schemaType: SchemaType;
  references: readonly SchemaReference[];
  metadata: SchemaMetadata | undefined;
  ruleSet: SchemaRuleSet | undefined;
}

export type ResolvedSchemaMatcher = (schema: RegistrySchema) => boolean;

export function findRegisteredVersion(state: Readonly<RegistryState>, versions: readonly SubjectVersion[],
  candidate: LookupSchema, resolvedMatches?: ResolvedSchemaMatcher): SubjectVersion | undefined {
  return [...versions].reverse().find((version) => {
    const schema = state.schemas[schemaStoreKey(version.context, version.id)];
    return schema !== undefined && matchesRegisteredSchema(candidate, schema, version, resolvedMatches);
  });
}

export function inheritLookupSettings(candidate: LookupSchema, request: RegisterSchemaRequest, config: RegistryConfig,
  schema: RegistrySchema, version: SubjectVersion): LookupSchema {
  const metadata = request.metadata ?? mergeMetadata(schema.metadata, version.metadata);
  const rules = request.ruleSet ?? mergeRuleSets(schema.ruleSet, version.ruleSet);
  return {
    ...candidate,
    metadata: mergeMetadata(mergeMetadata(config.defaultMetadata, metadata), config.overrideMetadata),
    ruleSet: normalizeRuleSet(mergeRuleSets(mergeRuleSets(config.defaultRuleSet, rules), config.overrideRuleSet)),
  };
}

function confluentVersion(metadata: SchemaMetadata | undefined): number | undefined {
  const value = metadata?.properties?.['confluent:version'];
  if (value === undefined || !/^[+-]?\d+$/u.test(value)) {return undefined;}
  const version = Number(value);
  return Number.isInteger(version) && version >= -2_147_483_648 && version <= 2_147_483_647
    ? version : undefined;
}

function comparisonMetadata(metadata: SchemaMetadata | undefined, removeVersion: boolean): SchemaMetadata | undefined {
  if (!metadata) {return undefined;}
  const properties = { ...metadata.properties };
  if (removeVersion) {delete properties['confluent:version'];}
  const result: SchemaMetadata = {
    ...(metadata.tags && Object.keys(metadata.tags).length ? { tags: metadata.tags } : {}),
    ...(Object.keys(properties).length ? { properties } : {}),
    ...(metadata.sensitive?.length ? { sensitive: metadata.sensitive } : {}),
  };
  return Object.keys(result).length ? result : undefined;
}

export function matchesRegisteredSchema(candidate: LookupSchema, schema: RegistrySchema, version: SubjectVersion,
  resolvedMatches?: ResolvedSchemaMatcher): boolean {
  if (candidate.schemaType !== schema.schemaType) {return false;}
  const previousMetadata = mergeMetadata(schema.metadata, version.metadata);
  const candidateVersion = confluentVersion(candidate.metadata);
  const previousVersion = confluentVersion(previousMetadata);
  let removeCandidateVersion = false;
  let removePreviousVersion = false;
  // Clients may include the subject version when looking up a referenced schema.
  if (candidateVersion === undefined && previousVersion !== undefined) {
    removePreviousVersion = true;
  } else if (candidateVersion !== undefined && previousVersion === undefined) {
    if (candidateVersion !== version.version) {return false;}
    removeCandidateVersion = true;
  }
  const candidateMetadata = comparisonMetadata(candidate.metadata, removeCandidateVersion);
  const storedMetadata = comparisonMetadata(previousMetadata, removePreviousVersion);
  const storedRules = mergeRuleSets(schema.ruleSet, version.ruleSet);
  const candidateGuid = schemaGuid(candidate.canonical, candidate.references, candidateMetadata, candidate.ruleSet);
  const previousGuid = schemaGuid(schema.canonicalSchema, schema.references, storedMetadata, storedRules);
  if (candidateGuid === previousGuid) {return true;}
  if (candidate.schemaType !== 'AVRO' || candidate.references.length || !schema.references.length || !resolvedMatches) {
    return false;
  }
  // An Avro client can send the resolved schema while the registry stores its references.
  return schemaGuid('', [], candidateMetadata, candidate.ruleSet) === schemaGuid('', [], storedMetadata, storedRules) &&
    resolvedMatches(schema);
}
