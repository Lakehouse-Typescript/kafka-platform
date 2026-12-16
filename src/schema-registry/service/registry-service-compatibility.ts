import type {
  CompatibilityLevel,
  CompatibilityPolicy,
  CompatibilityResult,
  RegistryState,
  SchemaMetadata,
  SchemaReference,
  SchemaType,
  SubjectVersion,
} from '../domain/types.js';
import type { LogicalSchema } from '../schema/logical.js';
import { assertLogicalSchemaDepth, compareLogicalSchemas, validateLogicalSchema } from '../schema/logical.js';
import type { ParsedSchema, ResolvedSchemaReference, SchemaProvider } from '../schema/provider.js';
import {
  formatLogicalConversionFailure,
  formatLogicalFinding,
  reservedSchemaFields,
  schemaStoreKey,
} from './registry-service-utils.js';

interface CompatibilityDependencies {
  resolveReferences: (state: RegistryState, references: readonly SchemaReference[], context: string) => ResolvedSchemaReference[];
  logicalChecks: ReadonlySet<string>;
}

export function checkRegistryCompatibility(dependencies: CompatibilityDependencies,
  state: RegistryState, candidate: ParsedSchema, schemaType: SchemaType,
  level: CompatibilityLevel, versions: readonly SubjectVersion[], provider: SchemaProvider,
  compatibilityGroup?: string, candidateMetadata?: SchemaMetadata,
  compatibilityPolicy: CompatibilityPolicy = 'STRICT', validateFields = false,
): CompatibilityResult {
  const messages: string[] = [];
  if (validateFields) {
    messages.push(...reservedFieldMessages(state, versions, candidate, candidateMetadata));
  }
  if (compatibilityPolicy === 'LOGICAL' &&
    !(level.startsWith('BACKWARD') || level.startsWith('FULL'))) {
    messages.push(`compatibilityLevel='${level}' doesn't work with compatibilityPolicy='LOGICAL'. Use BACKWARD or FULL.`);
    return { isCompatible: false, messages };
  }
  const candidateLogical = compatibilityPolicy === 'LOGICAL' ? logicalCandidate(provider, candidate, messages) : undefined;
  for (const version of versions) {
    const previous = state.schemas[schemaStoreKey(version.context, version.id)];
    if (!previous) {continue;}
    if (compatibilityGroup) {
      const previousGroup = previous.metadata?.properties?.[compatibilityGroup];
      const candidateGroup = candidateMetadata?.properties?.[compatibilityGroup];
      if (previousGroup !== candidateGroup) {continue;}
    }
    if (previous.schemaType !== schemaType) {
      messages.push(`Version ${version.version}: schema type differs (${previous.schemaType} and ${schemaType})`);
      continue;
    }
    const existing = provider.parse(previous.schema, true,
      dependencies.resolveReferences(state, previous.references, previous.context), false);
    const nativePolicy = compatibilityPolicy === 'LOGICAL' ? 'LENIENT' : compatibilityPolicy;
    const backward = provider.checkCompatibility(existing, candidate, nativePolicy);
    const forward = provider.checkCompatibility(candidate, existing, nativePolicy);
    const needsBackward = level.startsWith('BACKWARD') || level.startsWith('FULL');
    const needsForward = level.startsWith('FORWARD') || level.startsWith('FULL');
    if (needsBackward && !backward.isCompatible) {
      messages.push(...backward.messages.map((message) => `Version ${version.version} backward: ${message}`));
    }
    if (needsForward && !forward.isCompatible) {
      messages.push(...forward.messages.map((message) => `Version ${version.version} forward: ${message}`));
    }
    if (candidateLogical) {
      appendLogicalComparison(dependencies, provider, existing, candidateLogical, schemaType, needsBackward, needsForward, messages);
    }
  }
  return { isCompatible: messages.length === 0, messages };
}

function reservedFieldMessages(state: RegistryState, versions: readonly SubjectVersion[], candidate: ParsedSchema,
  metadata: SchemaMetadata | undefined): string[] {
  const messages: string[] = [];
  const previousVersion = versions.at(-1);
  const previousSchema = previousVersion && state.schemas[schemaStoreKey(previousVersion.context, previousVersion.id)];
  const previousReserved = reservedSchemaFields(previousSchema?.metadata);
  const currentReserved = reservedSchemaFields(metadata);
  for (const reserved of previousReserved) {
    if (!currentReserved.has(reserved)) {
      messages.push(`The new schema has reserved field ${reserved} removed from its metadata which is present in the old schema's metadata.`);
    }
  }
  for (const reserved of currentReserved) {
    if (candidate.topLevelFields?.includes(reserved)) {
      messages.push(`The new schema has field that conflicts with the reserved field ${reserved}.`);
    }
  }
  return messages;
}

function logicalCandidate(provider: SchemaProvider, candidate: ParsedSchema, messages: string[]): LogicalSchema | undefined {
  try {
    const logical = provider.toLogicalSchema(candidate, 'V1');
    assertLogicalSchemaDepth(logical);
    messages.push(...validateLogicalSchema(logical).map(formatLogicalFinding));
    return logical;
  } catch (cause) {
    messages.push(formatLogicalConversionFailure(cause));
    return undefined;
  }
}

function appendLogicalComparison(dependencies: CompatibilityDependencies, provider: SchemaProvider, existing: ParsedSchema,
  candidate: LogicalSchema, schemaType: SchemaType, needsBackward: boolean, needsForward: boolean, messages: string[]): void {
  try {
    const previousLogical = provider.toLogicalSchema(existing, 'V1');
    if (needsBackward) {
      messages.push(...compareLogicalSchemas(previousLogical, candidate, schemaType,
        ['FLINK', 'ICEBERG_V2'], false, dependencies.logicalChecks)
        .map(formatLogicalFinding));
    }
    if (needsForward) {
      messages.push(...compareLogicalSchemas(candidate, previousLogical, schemaType,
        ['FLINK', 'ICEBERG_V2'], false, dependencies.logicalChecks)
        .map(formatLogicalFinding));
    }
  } catch {
    // A historical schema that no longer converts must not block a new registration.
  }
}
