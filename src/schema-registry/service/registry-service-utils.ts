import {
  configNotFound,
  invalidSchema,
  invalidVersion,
  SchemaRegistryError,
  versionNotFound,
} from '../domain/errors.js';
import {
  compatibilityLevels,
  registryModes,
  schemaTypes,
  type Association,
  type AssociationInfo,
  type AssociationResponse,
  type CompatibilityLevel,
  type RegisterSchemaRequest,
  type RegistryAssociation,
  type RegistryConfig,
  type RegistryMode,
  type RegistryState,
  type SchemaMetadata,
  type SchemaRuleSet,
  type SchemaTags,
  type SchemaType,
  type SchemaVersionResponse,
  type SubjectVersion,
} from '../domain/types.js';
import { logicalDdlToNative } from '../schema/logical-ddl.js';
import type { LogicalFinding } from '../schema/logical.js';
import { LogicalSchemaTooDeepError, maxLogicalTypeDepth } from '../schema/logical.js';
import { mergeMetadata } from '../schema/metadata.js';
import type { ParsedSchema, ResolvedSchemaReference, SchemaProvider } from '../schema/provider.js';
import { mergeRuleSets } from '../schema/rules.js';

export function asSchemaType(value: unknown): SchemaType {
  if (value === undefined || value === null || value === '') {return 'AVRO';}
  if (typeof value === 'string' && schemaTypes.includes(value as SchemaType)) {return value as SchemaType;}
  throw invalidSchema(`Unsupported schema type '${String(value)}'`);
}
export function asCompatibility(value: unknown): CompatibilityLevel {
  if (typeof value === 'string' && compatibilityLevels.includes(value as CompatibilityLevel)) {
    return value as CompatibilityLevel;
  }
  throw new SchemaRegistryError(422, 42206, `Invalid compatibility level '${String(value)}'`);
}

export function asMode(value: unknown): RegistryMode {
  if (typeof value === 'string') {
    const normalized = value.toUpperCase();
    if (registryModes.includes(normalized as RegistryMode)) {return normalized as RegistryMode;}
  }
  throw new SchemaRegistryError(422, 42204, `Invalid mode '${String(value)}'`);
}

export function versionNumber(value: number | string): number | undefined {
  if (value === 'latest' || value === '-1' || value === -1) {return undefined;}
  const parsed = typeof value === 'number' ? value : Number(value);
  if (!Number.isSafeInteger(parsed) || parsed < 1) {throw invalidVersion(`Invalid version '${value}'`);}
  return parsed;
}

export function currentVersions(state: RegistryState, subject: string): SubjectVersion[] {
  return state.subjects[subject] ?? [];
}

export function reservedSchemaFields(metadata: SchemaMetadata | undefined): Set<string> {
  const value = metadata?.properties?.['confluent:reserved'];
  return new Set(typeof value === 'string'
    ? value.split(',').map((field) => field.trim()).filter(Boolean)
    : []);
}

export function hasRuleType(ruleSet: SchemaRuleSet | undefined, type: string): boolean {
  return [ruleSet?.domainRules, ruleSet?.migrationRules, ruleSet?.encodingRules]
    .some((rules) => rules?.some((rule) => rule.type === type) ?? false);
}

export function qualifyAliasWithParent(parent: string, alias: string): string {
  if (contextForSubject(alias) !== '.') {return alias;}
  const context = contextForSubject(parent);
  return context === '.' ? alias : `${context}${alias}`;
}

export function formatLogicalFinding(finding: LogicalFinding): string {
  const modes = finding.modes.map((mode) => JSON.stringify(mode)).join(', ');
  return `{errorType:${JSON.stringify(finding.rule)}, category:[${modes}], description:${JSON.stringify(finding.message)}, additionalInfo:${JSON.stringify(finding.path)}}`;
}

export function formatLogicalConversionFailure(cause: unknown): string {
  const message = cause instanceof Error ? cause.message : String(cause);
  const modes = ['FLINK', 'ICEBERG_V2'].map((mode) => JSON.stringify(mode)).join(', ');
  const description = cause instanceof LogicalSchemaTooDeepError
    ? `The schema nesting exceeds '${maxLogicalTypeDepth}' levels. Flatten it to '${maxLogicalTypeDepth}' levels or fewer.`
    : "This schema can't be converted to a table. " + message;
  return `{errorType:"UNREPRESENTABLE_TYPE", category:[${modes}], description:${JSON.stringify(description)}, additionalInfo:""}`;
}

export function parseSchemaSource(provider: SchemaProvider, source: string, normalize: boolean,
  references: readonly ResolvedSchemaReference[], validateAsNew: boolean, subject: string): ParsedSchema {
  try {
    return provider.parse(source, normalize, references, validateAsNew);
  } catch (nativeError) {
    const nativeSource = logicalDdlToNative(source, provider.schemaType, subject, references);
    if (nativeSource === undefined) {throw nativeError;}
    try {
      return provider.parse(nativeSource, normalize, references, validateAsNew);
    } catch (cause) {
      if (cause instanceof SchemaRegistryError) {throw cause;}
      throw invalidSchema(`Logical type schema cannot be represented as ${provider.schemaType}: ${cause instanceof Error ? cause.message : String(cause)}`);
    }
  }
}

export function parseSchemaWithTags(provider: SchemaProvider, source: string, normalize: boolean,
  references: readonly ResolvedSchemaReference[], validateAsNew: boolean, subject: string,
  tagUpdates: readonly { additions: readonly SchemaTags[]; removals: readonly SchemaTags[]; ignoreMissing?: boolean }[]): ParsedSchema {
  let parsed = parseSchemaSource(provider, source, normalize, references, validateAsNew, subject);
  for (const update of tagUpdates) {
    if (update.additions.length === 0 && update.removals.length === 0) {continue;}
    const updated = provider.updateSchemaTags(parsed.canonical, update.additions, update.removals,
      update.ignoreMissing ? { ignoreMissing: true } : undefined);
    parsed = provider.parse(updated, normalize, references, validateAsNew);
  }
  return parsed;
}

export function isContextName(value: string): boolean {
  return value === '.' || value === ':.:' || (value.startsWith(':') && value.endsWith(':') && value.length > 2);
}

export function contextForSubject(subject: string): string {
  if (subject === '.' || subject === ':.:') {return '.';}
  const match = /^:([^:]*):/u.exec(subject);
  if (!match) {return '.';}
  const context = match[1] ?? '';
  return context === '' || context === '.' ? '.' : `:${context}:`;
}

export const globalContextScope = ':.__GLOBAL:';
export const defaultCompatibilityLevel: RegistryConfig['compatibilityLevel'] = 'BACKWARD';

export function normalizeConfigScopeSubject(subject: string | undefined): string | undefined {
  if (subject === undefined || subject === '.' || subject === ':.:') {return undefined;}
  return subject.startsWith(':.:') ? subject.slice(3) : subject;
}

export function effectiveConfigInScope(state: RegistryState, subject?: string): RegistryConfig {
  let config: Partial<RegistryConfig> = {
    compatibilityLevel: defaultCompatibilityLevel,
    ...state.subjectConfigs[globalContextScope],
  };
  const globalConfig = state.globalConfigExplicit ? state.globalConfig : {};
  const scopeSubject = normalizeConfigScopeSubject(subject);
  if (scopeSubject === undefined) {
    return { ...config, ...globalConfig } as RegistryConfig;
  }

  const context = contextForSubject(scopeSubject);
  if (context === '.') {
    config = { ...config, ...globalConfig };
  } else if (context !== globalContextScope) {
    config = { ...config, ...state.subjectConfigs[context] };
  }
  return { ...config, ...state.subjectConfigs[scopeSubject] } as RegistryConfig;
}

export function exactConfigInScope(state: RegistryState, subject?: string): RegistryConfig {
  const scopeSubject = normalizeConfigScopeSubject(subject);
  if (scopeSubject === undefined) {return state.globalConfig;}
  const exact = state.subjectConfigs[scopeSubject];
  if (exact === undefined) {
    if (scopeSubject === globalContextScope) {
      return { compatibilityLevel: defaultCompatibilityLevel };
    }
    throw configNotFound(subject);
  }
  return { compatibilityLevel: defaultCompatibilityLevel, ...exact } as RegistryConfig;
}

export function qualifySubjectWithContext(parentContext: string, subject: string): string {
  const explicitContext = /^:([^:]*):/u.exec(subject);
  if (explicitContext && explicitContext[1] !== '' && explicitContext[1] !== '.') {return subject;}
  const unqualifiedSubject = explicitContext?.[1] === '.' ? subject.slice(explicitContext[0].length) : subject;
  return parentContext === '.' ? unqualifiedSubject : `${parentContext}${unqualifiedSubject}`;
}

export function normalizeContextName(context: string): string {
  if (context === '.' || context === ':.:') {return '.';}
  if (!context.startsWith(':')) {return `:${context.replaceAll(':', '')}:`;}
  const value = context.slice(1, context.endsWith(':') ? -1 : undefined);
  return value === '' || value === '.' ? '.' : `:${value}:`;
}

export function displayContextName(context: string): string {
  if (context === '.') {return '.';}
  return context.startsWith(':') && context.endsWith(':')
    ? context.slice(1, -1)
    : context;
}

export function schemaStoreKey(context: string, id: number): string {
  return JSON.stringify([context, id]);
}

export function fingerprintStoreKey(context: string, fingerprint: string): string {
  return JSON.stringify([context, fingerprint]);
}

export function liveVersions(state: RegistryState, subject: string): SubjectVersion[] {
  return currentVersions(state, subject).filter((version) => !version.deleted);
}

export function toResponse(state: RegistryState, version: SubjectVersion, includeDeleted = false): SchemaVersionResponse {
  const schema = state.schemas[schemaStoreKey(version.context, version.id)];
  if (!schema || (version.deleted && !includeDeleted)) {throw versionNotFound(version.subject, version.version);}
  const metadata = mergeMetadata(schema.metadata, version.metadata);
  const ruleSet = mergeRuleSets(schema.ruleSet, version.ruleSet);
  const timestamp = Date.parse(version.createdAt);
  const createTimestamp = Date.parse(schema.createdAt);
  return {
    subject: version.subject,
    version: version.version,
    id: schema.id,
    guid: schema.guid,
    ...(Number.isFinite(timestamp) ? { ts: timestamp } : {}),
    ...(Number.isFinite(createTimestamp) ? { createTs: createTimestamp } : {}),
    schemaType: schema.schemaType,
    references: schema.references,
    schema: schema.schema,
    ...(metadata ? { metadata } : {}),
    ...(ruleSet ? { ruleSet } : {}),
    ...(schema.schemaTags?.length ? { schemaTags: schema.schemaTags } : {}),
    ...(includeDeleted ? { deleted: version.deleted } : {}),
  };
}

export function versionsToCheck(level: CompatibilityLevel, versions: readonly SubjectVersion[]): SubjectVersion[] {
  const transitive = level.endsWith('_TRANSITIVE');
  const visible = versions.filter((version) => !version.deleted);
  return transitive ? visible : visible.slice(-1);
}

export function removeRules(ruleSet: RegisterSchemaRequest['ruleSet'], names: readonly string[]): RegisterSchemaRequest['ruleSet'] {
  if (!ruleSet || names.length === 0) {return ruleSet;}
  const removed = new Set(names);
  const migrationRules = ruleSet.migrationRules?.filter((rule) => !removed.has(rule.name));
  const domainRules = ruleSet.domainRules?.filter((rule) => !removed.has(rule.name));
  const encodingRules = ruleSet.encodingRules?.filter((rule) => !removed.has(rule.name));
  return {
    ...(migrationRules ? { migrationRules } : {}),
    ...(domainRules ? { domainRules } : {}),
    ...(encodingRules ? { encodingRules } : {}),
    ...(ruleSet.enableAt ? { enableAt: ruleSet.enableAt } : {}),
  };
}

export function associationError(property: string, detail: string): SchemaRegistryError {
  return new SchemaRegistryError(422, 42212, `Invalid association ${property}: ${detail}`);
}

export function toAssociation(record: RegistryAssociation): Association {
  const { frozen, ...rest } = record;
  return frozen === (record.lifecycle === 'STRONG') ? rest : { ...rest, frozen };
}

export function toAssociationInfo(record: RegistryAssociation, schema?: SchemaVersionResponse): AssociationInfo {
  return {
    subject: record.subject,
    associationType: record.associationType,
    lifecycle: record.lifecycle,
    ...(record.frozen === (record.lifecycle === 'STRONG') ? {} : { frozen: record.frozen }),
    ...(schema ? { schema } : {}),
  };
}

export function associationResponse(records: readonly RegistryAssociation[], resource: {
  resourceName?: string;
  resourceNamespace?: string;
  resourceId?: string;
  resourceType?: string;
} = {}, schemas: ReadonlyMap<string, SchemaVersionResponse> = new Map()): AssociationResponse {
  const first = records[0];
  return {
    resourceName: first?.resourceName ?? resource.resourceName ?? '',
    resourceNamespace: first?.resourceNamespace ?? resource.resourceNamespace ?? '',
    ...((first?.resourceId || resource.resourceId) ? { resourceId: first?.resourceId ?? resource.resourceId } : {}),
    resourceType: first?.resourceType ?? resource.resourceType ?? 'topic',
    associations: records.map((record) => toAssociationInfo(record, schemas.get(record.associationType))),
  };
}

export function associationSubject(resourceNamespace: string, resourceName: string, associationType: string): string {
  return `:.${resourceNamespace}:${resourceName}-${associationType}`;
}

export function qualifyAssociationSubject(subject: string, context?: string): string {
  if (subject.startsWith(':.')) {return subject;}
  const contextName = context === undefined ? '.' : contextForSubject(context);
  return contextName === '.' ? subject : `${contextName}${subject}`;
}

export function compareAssociations(left: RegistryAssociation, right: RegistryAssociation): number {
  return left.resourceName.localeCompare(right.resourceName) ||
    left.resourceNamespace.localeCompare(right.resourceNamespace) ||
    left.resourceType.localeCompare(right.resourceType) ||
    left.associationType.localeCompare(right.associationType) ||
    left.subject.localeCompare(right.subject);
}

export function hasSubjectControlCharacter(subject: string): boolean {
  for (let index = 0; index < subject.length; index += 1) {
    const code = subject.charCodeAt(index);
    if (code <= 0x1f || code === 0x7f) {
      return true;
    }
  }
  return false;
}
