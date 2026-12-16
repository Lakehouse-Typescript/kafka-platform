import { SchemaRegistryError, subjectNotFound, versionNotFound } from '../domain/errors.js';
import type {
  ProvenanceVersion,
  RegistryState,
  SchemaProvenance,
  SchemaProvenanceRequest,
  SchemaReference,
  SchemaType,
  SubjectVersion,
} from '../domain/types.js';
import type { LogicalSchema } from '../schema/logical.js';
import {
  assertLogicalSchemaDepth,
  compareLogicalSchemas,
  logicalSchemaWithProvenance,
  validateLogicalSchema,
} from '../schema/logical.js';
import { computeSchemaProvenance } from '../schema/provenance.js';
import type { ParsedSchema, ResolvedSchemaReference, SchemaProvider } from '../schema/provider.js';
import type { RegistryStore } from '../storage/store.js';
import {
  formatLogicalConversionFailure,
  formatLogicalFinding,
  schemaStoreKey,
  versionNumber,
} from './registry-service-utils.js';

interface ProvenanceDependencies {
  store: RegistryStore;
  provider: (type: SchemaType) => SchemaProvider;
  resolveReferences: (state: RegistryState, references: readonly SchemaReference[], context: string) => ResolvedSchemaReference[];
  provenanceInteriorMaxVersions: number;
  logicalChecks: ReadonlySet<string>;
}

export async function getRegistryProvenance(dependencies: ProvenanceDependencies, subject: string,
  request: SchemaProvenanceRequest): Promise<SchemaProvenance> {
  const fromByVersion = request.fromVersion !== undefined;
  const fromById = request.fromId !== undefined;
  const toByVersion = request.toVersion !== undefined;
  const toById = request.toId !== undefined;
  if (fromByVersion === fromById || toByVersion === toById) {
    throw new SchemaRegistryError(422, 42215,
      'Name each end of the range once: by version (fromVersion, toVersion) or by schema id (fromId, toId).');
  }
  const compatibilityPolicy = request.compatibilityPolicy?.trim().toUpperCase();
  if (compatibilityPolicy && compatibilityPolicy.toUpperCase() !== 'LOGICAL') {
    throw new SchemaRegistryError(422, 42215,
      `compatibilityPolicy may only be LOGICAL, not ${compatibilityPolicy}.`);
  }

  return dependencies.store.read((state) => {
    const history = [...(state.subjects[subject] ?? [])].sort((left, right) => left.version - right.version);
    if (history.length === 0) {throw subjectNotFound(subject);}

    const versionFor = (version: string): SubjectVersion => {
      if (version === 'latest' || version === '-1') {
        const latest = history.filter((entry) => !entry.deleted).at(-1);
        if (!latest) {throw versionNotFound(subject, 'latest');}
        return latest;
      }
      const number = versionNumber(version);
      const selected = history.find((entry) => entry.version === number);
      if (!selected) {throw versionNotFound(subject, version);}
      return selected;
    };
    const versionForId = (id: number): SubjectVersion => {
      if (!Number.isSafeInteger(id)) {throw new SchemaRegistryError(422, 42202, `Invalid schema id '${id}'`);}
      const selected = [...history].reverse().find((entry) => entry.id === id);
      if (!selected) {
        throw new SchemaRegistryError(404, 40411, `Schema id ${id} not found in subject '${subject}'`);
      }
      return selected;
    };

    const from = request.fromVersion !== undefined
      ? versionFor(request.fromVersion)
      : versionForId(request.fromId!);
    const to = request.toVersion !== undefined
      ? versionFor(request.toVersion)
      : versionForId(request.toId!);
    const low = Math.min(from.version, to.version);
    const high = Math.max(from.version, to.version);
    const range = history.filter((entry) => entry.version >= low && entry.version <= high);
    if (request.includeInterior && range.length > dependencies.provenanceInteriorMaxVersions) {
      throw new SchemaRegistryError(422, 42219,
        `The range from version ${low} to ${high} of subject ${subject} covers ${range.length} versions, more than ${dependencies.provenanceInteriorMaxVersions} with includeInterior`);
    }

    const parsedByVersion = new Map<number, { parsed: ParsedSchema; schemaType: SchemaType }>();
    const parseVersion = (version: SubjectVersion): { parsed: ParsedSchema; schemaType: SchemaType } => {
      const cached = parsedByVersion.get(version.version);
      if (cached) {return cached;}
      const schema = state.schemas[schemaStoreKey(version.context, version.id)];
      if (!schema) {throw new SchemaRegistryError(500, 50001, `Schema id ${version.id} is missing from the registry store`);}
      const provider = dependencies.provider(schema.schemaType);
      const parsed = provider.parse(schema.schema, false,
        dependencies.resolveReferences(state as RegistryState, schema.references, schema.context), false);
      const result = { parsed, schemaType: schema.schemaType };
      parsedByVersion.set(version.version, result);
      return result;
    };

    const provenanceHistory = range.map((version) => {
      const { parsed, schemaType } = parseVersion(version);
      return {
        version: version.version,
        id: version.id,
        schemaType,
        location: dependencies.provider(schemaType).locationTree(parsed),
      };
    });
    const provenance = computeSchemaProvenance(subject, provenanceHistory, {
      includeInterior: request.includeInterior ?? false,
      fromVersion: from.version,
      toVersion: to.version,
    });

    if (!compatibilityPolicy) {return provenance;}
    const policyProvenanceByVersion = new Map<number, ProvenanceVersion>();
    if (compatibilityPolicy === 'LOGICAL' && history.length > 0) {
      const allHistory = history.map((entry) => {
        const { parsed, schemaType } = parseVersion(entry);
        return {
          version: entry.version,
          id: entry.id,
          schemaType,
          location: dependencies.provider(schemaType).locationTree(parsed),
        };
      });
      const allProvenance = computeSchemaProvenance(subject, allHistory, {
        includeInterior: true,
        fromVersion: history[0]!.version,
        toVersion: history.at(-1)!.version,
      });
      for (const entry of allProvenance.versions) {policyProvenanceByVersion.set(entry.version, entry);}
    }
    const versions = provenance.versions.map((version): ProvenanceVersion => {
      const current = history.find((entry) => entry.version === version.version)!;
      const earlier = history.filter((entry) => entry.version < current.version);
      const firstWithId = earlier.find((entry) => entry.id === current.id);
      let messages: string[] = [];
      if (firstWithId) {
        messages = [`Version ${current.version} reuses schema id ${current.id} from version ${firstWithId.version}`];
      } else {
        const currentParsed = parseVersion(current);
        let currentLogical: LogicalSchema | undefined;
        if (compatibilityPolicy === 'LOGICAL') {
          try {
            const logical = dependencies.provider(currentParsed.schemaType).toLogicalSchema(currentParsed.parsed, 'V1');
            assertLogicalSchemaDepth(logical);
            currentLogical = logicalSchemaWithProvenance(logical,
              policyProvenanceByVersion.get(current.version)?.fields ?? []);
            messages.push(...validateLogicalSchema(currentLogical).map(formatLogicalFinding));
          } catch (cause) {
            currentLogical = undefined;
            messages.push(formatLogicalConversionFailure(cause));
          }
        }
        const previous = earlier.at(-1);
        if (previous) {
          const previousParsed = parseVersion(previous);
          if (previousParsed.schemaType !== currentParsed.schemaType) {
            messages = [`Schema type changed from ${previousParsed.schemaType} to ${currentParsed.schemaType}`];
          } else {
            const result = dependencies.provider(currentParsed.schemaType)
              .checkCompatibility(previousParsed.parsed, currentParsed.parsed, 'LENIENT');
            if (result.messages.length > 0) {
              messages.push(...result.messages);
            } else if (!result.isCompatible) {
              messages.push('Schema is not compatible with the previous version');
            }
            if (compatibilityPolicy === 'LOGICAL' && currentLogical) {
              messages.push(...logicalProvenanceMessages(dependencies, previousParsed, currentLogical,
                policyProvenanceByVersion.get(previous.version)?.fields ?? []));
            }
          }
        }
      }
      if (messages.length > 100) {
        const kept = messages.slice(0, 99);
        kept.push(`${messages.length - kept.length} more messages not listed`);
        messages = kept;
      }
      return {
        ...version,
        compatible: messages.length === 0,
        ...(messages.length > 0 ? { messages } : {}),
      };
    });
    return { ...provenance, versions };
  });
}

function logicalProvenanceMessages(dependencies: ProvenanceDependencies,
  previous: { parsed: ParsedSchema; schemaType: SchemaType }, current: LogicalSchema,
  fields: Parameters<typeof logicalSchemaWithProvenance>[1]): string[] {
  try {
    const previousLogical = logicalSchemaWithProvenance(
      dependencies.provider(previous.schemaType).toLogicalSchema(previous.parsed, 'V1'), fields);
    return compareLogicalSchemas(previousLogical, current, undefined, ['FLINK', 'ICEBERG_V2'], true,
      dependencies.logicalChecks).map(formatLogicalFinding);
  } catch {
    // An older schema that cannot be converted is skipped for this comparison.
    return [];
  }
}
