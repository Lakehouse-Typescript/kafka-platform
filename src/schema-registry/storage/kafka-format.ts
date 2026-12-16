import {
  compatibilityLevels,
  registryModes,
  type RegistryAssociation,
  type RegistryConfig,
  type RegistryMode,
  type RegistrySchema,
  type RegistryState,
  type SchemaMetadata,
  type SchemaReference,
  type SchemaRuleSet,
  type SchemaType,
  type SubjectVersion,
} from '../domain/types.js';
import { schemaGuid } from '../schema/identity.js';
import { mergeMetadata, normalizeMetadata } from '../schema/metadata.js';
import { mergeRuleSets, normalizeRuleSet } from '../schema/rules.js';

const DEFAULT_TENANT = 'default';
const DEFAULT_CONTEXT = '.';

export interface KafkaRegistryRecord {
  key: string;
  value: string | null;
}

interface KafkaKey {
  keytype?: unknown;
  subject?: unknown;
  version?: unknown;
  tenant?: unknown;
  context?: unknown;
  resourceName?: unknown;
  resourceNamespace?: unknown;
  resourceType?: unknown;
  associationType?: unknown;
}

interface KafkaAssociationKey extends KafkaKey {
  subject: string;
  resourceName: string;
  resourceNamespace: string;
  resourceType: string;
  associationType: string;
}

function isAssociationKey(key: KafkaKey): key is KafkaAssociationKey {
  return typeof key.subject === 'string' && typeof key.resourceName === 'string' &&
    typeof key.resourceNamespace === 'string' && typeof key.resourceType === 'string' &&
    typeof key.associationType === 'string';
}

function isAssociationValue(value: unknown): value is Record<string, unknown> & { guid: string; resourceId: string } {
  return isObject(value) && typeof value.guid === 'string' && typeof value.resourceId === 'string';
}

export function diffRegistryState(before: RegistryState, after: RegistryState): KafkaRegistryRecord[] {
  const previous = recordsByKey(before);
  const current = recordsByKey(after);
  const keys = [...new Set([...previous.keys(), ...current.keys()])].sort();
  const records: KafkaRegistryRecord[] = [];
  for (const key of keys) {
    const oldValue = previous.get(key);
    const newValue = current.get(key);
    if (newValue === undefined) {records.push({ key, value: null });}
    else if (oldValue !== newValue) {records.push({ key, value: newValue });}
  }
  return records;
}

export function recordsForRegistryState(state: RegistryState): KafkaRegistryRecord[] {
  return [...recordsByKey(state)].sort(([left], [right]) => left.localeCompare(right))
    .map(([key, value]) => ({ key, value }));
}

export function isNoopRecordKey(key: string): boolean {
  try {
    return (JSON.parse(key) as KafkaKey).keytype === 'NOOP';
  } catch {
    return false;
  }
}

export function applyRegistryRecord(
  state: RegistryState,
  keyJson: string,
  valueJson: string | undefined,
  timestamp: string | undefined,
): void {
  let key: KafkaKey;
  try {
    key = JSON.parse(keyJson) as KafkaKey;
  } catch (cause) {
    throw new Error('Kafka Schema Registry key is invalid JSON', { cause });
  }
  if (key.keytype === 'NOOP' || key.keytype === undefined) {return;}
  const value = valueJson === undefined ? undefined : parseValue(valueJson);

  switch (key.keytype) {
    case 'SCHEMA':
      applySchemaRecord(state, key, value, timestamp);
      return;
    case 'CONFIG':
      applyConfigRecord(state, key, value);
      return;
    case 'MODE':
      applyModeRecord(state, key, value);
      return;
    case 'ASSOC':
      applyAssociationRecord(state, key, value, timestamp);
      return;
    case 'CONTEXT':
      applyContextRecord(state, key, value);
      return;
    case 'DELETE_SUBJECT':
      applyDeleteSubjectRecord(state, key, value);
      return;
    case 'CLEAR_SUBJECT':
      return;
    default:
      return;
  }
}

function recordsByKey(state: RegistryState): Map<string, string> {
  const records = new Map<string, string>();
  for (const subject of Object.keys(state.subjects).sort()) {
    for (const version of [...state.subjects[subject]!].sort((left, right) => left.version - right.version)) {
      const schema = state.schemas[schemaStoreKey(version.context, version.id)];
      if (!schema) {continue;}
      const value = schemaVersionValue(subject, version, schema);
      const key = JSON.stringify({ keytype: 'SCHEMA', subject, version: version.version, magic: 1 });
      records.set(key, JSON.stringify(value));
    }
  }

  if (state.globalConfigExplicit || hasConfigValue(state.globalConfig)) {
    const key = JSON.stringify({ keytype: 'CONFIG', magic: 0 });
    records.set(key, JSON.stringify(configValue(undefined, state.globalConfig)));
  }
  for (const subject of Object.keys(state.subjectConfigs).sort()) {
    const config = state.subjectConfigs[subject];
    if (!config || Object.keys(config).length === 0) {continue;}
    const key = JSON.stringify({ keytype: 'CONFIG', subject, magic: 0 });
    records.set(key, JSON.stringify(configValue(subject, config)));
  }

  if (state.globalMode !== 'READWRITE') {
    const key = JSON.stringify({ keytype: 'MODE', magic: 0 });
    records.set(key, JSON.stringify({ mode: state.globalMode }));
  }
  for (const subject of Object.keys(state.contextModes).sort()) {
    const mode = state.contextModes[subject];
    if (!mode) {continue;}
    const key = JSON.stringify({ keytype: 'MODE', subject, magic: 0 });
    records.set(key, JSON.stringify({ subject, mode }));
  }
  for (const subject of Object.keys(state.subjectModes).sort()) {
    const mode = state.subjectModes[subject];
    if (!mode) {continue;}
    const key = JSON.stringify({ keytype: 'MODE', subject, magic: 0 });
    records.set(key, JSON.stringify({ subject, mode }));
  }

  for (const context of Object.keys(state.contexts).sort()) {
    if (context === DEFAULT_CONTEXT || !state.contexts[context]) {continue;}
    const rawContext = rawContextName(context);
    const key = JSON.stringify({
      keytype: 'CONTEXT', tenant: DEFAULT_TENANT, context: rawContext, magic: 0,
    });
    records.set(key, JSON.stringify({ tenant: DEFAULT_TENANT, context: rawContext }));
  }

  for (const association of state.associations) {
    const tenant = DEFAULT_TENANT;
    const key = JSON.stringify({
      keytype: 'ASSOC',
      tenant,
      resourceName: association.resourceName,
      resourceNamespace: association.resourceNamespace,
      resourceType: association.resourceType,
      associationType: association.associationType,
      subject: association.subject,
      magic: 0,
    });
    const value: Record<string, unknown> = {
      subject: association.subject,
      guid: association.guid,
      tenant,
      resourceName: association.resourceName,
      resourceNamespace: association.resourceNamespace,
      resourceId: association.resourceId,
      resourceType: association.resourceType,
      associationType: association.associationType,
      lifecycle: association.lifecycle,
      frozen: association.frozen ?? false,
      createTs: association.createTs,
    };
    records.set(key, JSON.stringify(value));
  }

  return records;
}

function schemaVersionValue(subject: string, version: SubjectVersion, schema: RegistrySchema): Record<string, unknown> {
  const contentGuid = schema.guid || schemaGuid(schema.canonicalSchema || schema.schema,
    schema.references, schema.metadata, schema.ruleSet);
  const value: Record<string, unknown> = {
    subject,
    version: version.version,
    id: schema.id,
    md5: guidToMd5(contentGuid),
    schemaType: schema.schemaType,
    schema: schema.canonicalSchema || schema.schema,
    deleted: version.deleted,
  };
  if (schema.references.length > 0) {value.references = schema.references;}
  const metadata = mergeMetadata(schema.metadata, version.metadata);
  if (metadata) {value.metadata = metadata;}
  const ruleSet = mergeRuleSets(schema.ruleSet, version.ruleSet);
  if (ruleSet) {value.ruleSet = ruleSet;}
  const createTs = timestampValue(version.createdAt);
  if (createTs !== undefined) {value.createTs = createTs;}
  return value;
}

function configValue(subject: string | undefined, config: Partial<RegistryConfig>): Record<string, unknown> {
  return {
    ...(subject === undefined ? {} : { subject }),
    ...(config.alias === undefined ? {} : { alias: config.alias }),
    ...(config.aliasForDeks === undefined ? {} : { aliasForDeks: config.aliasForDeks }),
    ...(config.compatibilityLevel === undefined ? {} : { compatibilityLevel: config.compatibilityLevel }),
    ...(config.compatibilityPolicy === undefined ? {} : { compatibilityPolicy: config.compatibilityPolicy }),
    ...(config.compatibilityGroup === undefined ? {} : { compatibilityGroup: config.compatibilityGroup }),
    ...(config.normalize === undefined ? {} : { normalize: config.normalize }),
    ...(config.validateFields === undefined ? {} : { validateFields: config.validateFields }),
    ...(config.validateNewSchemas === undefined ? {} : { validateNewSchemas: config.validateNewSchemas }),
    ...(config.validateRules === undefined ? {} : { validateRules: config.validateRules }),
    ...(config.defaultMetadata === undefined ? {} : { defaultMetadata: config.defaultMetadata }),
    ...(config.overrideMetadata === undefined ? {} : { overrideMetadata: config.overrideMetadata }),
    ...(config.defaultRuleSet === undefined ? {} : { defaultRuleSet: config.defaultRuleSet }),
    ...(config.overrideRuleSet === undefined ? {} : { overrideRuleSet: config.overrideRuleSet }),
  };
}

function hasConfigValue(config: RegistryConfig): boolean {
  return config.compatibilityLevel !== 'BACKWARD' || Object.keys(config).some((key) => key !== 'compatibilityLevel');
}

function applySchemaRecord(state: RegistryState, key: KafkaKey, value: unknown, timestamp?: string): void {
  if (typeof key.subject !== 'string' || !Number.isSafeInteger(key.version) || Number(key.version) < 1) {return;}
  const subject = key.subject;
  const versionNumber = Number(key.version);
  const versions = state.subjects[subject] ?? [];
  const existingIndex = versions.findIndex((entry) => entry.version === versionNumber);
  if (value === undefined || value === null) {
    removeSchemaVersion(state, subject, versions, existingIndex);
    return;
  }
  if (!isObject(value) || typeof value.schema !== 'string' || !Number.isSafeInteger(value.id) || Number(value.id) < 0) {return;}

  const schemaType = isSchemaType(value.schemaType) ? value.schemaType : 'AVRO';
  const references = Array.isArray(value.references) ? value.references as SchemaReference[] : [];
  const metadata = asMetadata(value.metadata);
  const ruleSet = asRuleSet(value.ruleSet);
  const contentGuid = typeof value.md5 === 'string'
    ? guidFromMd5(value.md5)
    : schemaGuid(value.schema, references, metadata, ruleSet);
  const guid = contentGuid || schemaGuid(value.schema, references, metadata, ruleSet);
  const context = contextForSubject(subject);
  const id = Number(value.id);
  const existingVersion = existingIndex >= 0 ? versions[existingIndex] : undefined;
  const createTs = validTimestamp(value.createTs) ??
    (existingVersion ? timestampValue(existingVersion.createdAt) : undefined) ??
    validTimestamp(timestamp) ?? Date.now();
  const versionMetadata = splitVersionMetadata(metadata);
  const schema: RegistrySchema = {
    id,
    context,
    guid,
    schema: value.schema,
    canonicalSchema: value.schema,
    schemaType,
    references,
    fingerprint: guid,
    createdAt: new Date(createTs).toISOString(),
    ...(versionMetadata.schemaMetadata ? { metadata: versionMetadata.schemaMetadata } : {}),
    ...(ruleSet ? { ruleSet } : {}),
  };
  state.schemas[schemaStoreKey(context, id)] = schema;
  state.fingerprints[fingerprintStoreKey(context, guid)] = id;
  state.contexts[context] = true;
  state.nextSchemaIds[context] = Math.max(state.nextSchemaIds[context] ?? 1, id + 1);
  state.nextSchemaId = Math.max(state.nextSchemaId, id + 1);

  const version: SubjectVersion = {
    subject,
    context,
    version: versionNumber,
    id,
    deleted: value.deleted === true,
    createdAt: new Date(createTs).toISOString(),
    ...(versionMetadata.versionMetadata ? { metadata: versionMetadata.versionMetadata } : {}),
  };
  saveSchemaVersion(state, subject, versions, existingIndex, version);
  rebuildFingerprintIndex(state);
}

function saveSchemaVersion(
  state: RegistryState, subject: string, versions: SubjectVersion[], existingIndex: number, version: SubjectVersion,
): void {
  if (existingIndex >= 0) {versions.splice(existingIndex, 1, version);}
  else {versions.push(version);}
  versions.sort((left, right) => left.version - right.version);
  state.subjects[subject] = versions;
  state.deletedSubjects[subject] = versions.every((entry) => entry.deleted);
}

function removeSchemaVersion(
  state: RegistryState, subject: string, versions: SubjectVersion[], existingIndex: number,
): void {
  if (existingIndex >= 0) {versions.splice(existingIndex, 1);}
  if (versions.length === 0) {
    delete state.subjects[subject];
    delete state.deletedSubjects[subject];
  } else {
    state.subjects[subject] = versions;
    state.deletedSubjects[subject] = versions.every((entry) => entry.deleted);
  }
  removeOrphanSchemas(state);
}

function applyConfigRecord(state: RegistryState, key: KafkaKey, value: unknown): void {
  if (value === undefined || value === null) {
    if (typeof key.subject === 'string') {delete state.subjectConfigs[key.subject];}
    else {
      state.globalConfig = { compatibilityLevel: 'BACKWARD' };
      state.globalConfigExplicit = false;
    }
    return;
  }
  if (!isObject(value)) {return;}
  const config = parseConfig(value);
  if (typeof key.subject === 'string') {
    state.subjectConfigs[key.subject] = config;
    const context = contextForSubject(key.subject);
    state.contexts[context] = true;
  } else {
    state.globalConfig = { compatibilityLevel: 'BACKWARD', ...config };
    state.globalConfigExplicit = true;
  }
}

function applyModeRecord(state: RegistryState, key: KafkaKey, value: unknown): void {
  if (typeof key.subject !== 'string') {
    state.globalMode = value === undefined || value === null ? 'READWRITE' : parseMode(value);
    return;
  }
  const subject = key.subject;
  if (isContextName(subject)) {
    const context = normalizeContextName(subject);
    if (value === undefined || value === null) {delete state.contextModes[context];}
    else {state.contextModes[context] = parseMode(value);}
    if (value !== undefined && value !== null) {state.contexts[context] = true;}
    return;
  }
  if (value === undefined || value === null) {delete state.subjectModes[subject];}
  else {state.subjectModes[subject] = parseMode(value);}
}

function applyAssociationRecord(state: RegistryState, key: KafkaKey, value: unknown, timestamp?: string): void {
  if (!isAssociationKey(key)) {return;}
  const tenant = typeof key.tenant === 'string' ? key.tenant : DEFAULT_TENANT;
  if (tenant !== DEFAULT_TENANT) {return;}
  const matchesKey = (association: RegistryAssociation): boolean =>
    association.subject === key.subject && association.resourceName === key.resourceName &&
    association.resourceNamespace === key.resourceNamespace && association.resourceType === key.resourceType &&
    association.associationType === key.associationType;
  const existingIndex = state.associations.findIndex(matchesKey);
  if (value === undefined || value === null) {
    if (existingIndex >= 0) {state.associations.splice(existingIndex, 1);}
    return;
  }
  if (!isAssociationValue(value)) {return;}
  const associationType = typeof value.associationType === 'string' ? value.associationType : key.associationType;
  if (associationType !== 'key' && associationType !== 'value') {return;}
  const previous = existingIndex >= 0 ? state.associations[existingIndex] : undefined;
  const created = validTimestamp(value.createTs) ?? previous?.createTs ?? validTimestamp(timestamp) ?? Date.now();
  const association = associationRecordValue(key, value, associationType, created);
  if (existingIndex >= 0) {state.associations.splice(existingIndex, 1, association);}
  else {state.associations.push(association);}
}

function associationRecordValue(
  key: KafkaAssociationKey, value: Record<string, unknown> & { guid: string; resourceId: string },
  associationType: 'key' | 'value', created: number,
): RegistryAssociation {
  return {
    subject: typeof value.subject === 'string' ? value.subject : key.subject,
    guid: value.guid,
    resourceName: typeof value.resourceName === 'string' ? value.resourceName : key.resourceName,
    resourceNamespace: typeof value.resourceNamespace === 'string' ? value.resourceNamespace : key.resourceNamespace,
    resourceId: value.resourceId,
    resourceType: typeof value.resourceType === 'string' ? value.resourceType : key.resourceType,
    associationType,
    lifecycle: value.lifecycle === 'WEAK' ? 'WEAK' : 'STRONG',
    frozen: value.frozen === true,
    createTs: created,
    updateTs: created,
  };
}

function applyContextRecord(state: RegistryState, key: KafkaKey, value: unknown): void {
  if (typeof key.context !== 'string') {return;}
  const context = normalizeRawContext(key.context);
  if (value === undefined || value === null) {
    delete state.contexts[context];
    return;
  }
  state.contexts[context] = true;
}

function applyDeleteSubjectRecord(state: RegistryState, key: KafkaKey, value: unknown): void {
  let subject: string | undefined;
  if (typeof key.subject === 'string') {
    subject = key.subject;
  } else if (isObject(value) && typeof value.subject === 'string') {
    subject = value.subject;
  }
  if (!subject || !isObject(value) || !Number.isSafeInteger(value.version)) {return;}
  const watermark = Number(value.version);
  const versions = state.subjects[subject];
  if (!versions) {return;}
  for (const version of versions) {
    if (version.version <= watermark) {
      version.deleted = true;
    }
  }
  state.deletedSubjects[subject] = versions.length > 0 && versions.every((version) => version.deleted);
}

function removeOrphanSchemas(state: RegistryState): void {
  const referenced = new Set<string>();
  for (const versions of Object.values(state.subjects)) {
    for (const version of versions) {
      referenced.add(schemaStoreKey(version.context, version.id));
    }
  }
  for (const key of Object.keys(state.schemas)) {
    if (!referenced.has(key)) {
      delete state.schemas[key];
    }
  }
  rebuildFingerprintIndex(state);
}

function rebuildFingerprintIndex(state: RegistryState): void {
  state.fingerprints = {};
  for (const schema of Object.values(state.schemas)) {
    state.fingerprints[fingerprintStoreKey(schema.context, schema.fingerprint)] = schema.id;
  }
}

function parseConfig(value: Record<string, unknown>): Partial<RegistryConfig> {
  const config: Partial<RegistryConfig> = {};
  if (typeof value.compatibilityLevel === 'string' && compatibilityLevels.includes(value.compatibilityLevel as RegistryConfig['compatibilityLevel'])) {
    config.compatibilityLevel = value.compatibilityLevel as RegistryConfig['compatibilityLevel'];
  }
  if (typeof value.compatibilityGroup === 'string') {config.compatibilityGroup = value.compatibilityGroup;}
  if (typeof value.normalize === 'boolean') {config.normalize = value.normalize;}
  if (typeof value.alias === 'string') {config.alias = value.alias;}
  if (typeof value.aliasForDeks === 'string') {config.aliasForDeks = value.aliasForDeks;}
  if (typeof value.validateFields === 'boolean') {config.validateFields = value.validateFields;}
  if (typeof value.validateNewSchemas === 'boolean') {config.validateNewSchemas = value.validateNewSchemas;}
  if (typeof value.validateRules === 'boolean') {config.validateRules = value.validateRules;}
  if (value.compatibilityPolicy === 'LOGICAL' || value.compatibilityPolicy === 'STRICT' || value.compatibilityPolicy === 'LENIENT') {
    config.compatibilityPolicy = value.compatibilityPolicy;
  }
  const defaultMetadata = asMetadata(value.defaultMetadata);
  const overrideMetadata = asMetadata(value.overrideMetadata);
  const defaultRuleSet = asRuleSet(value.defaultRuleSet);
  const overrideRuleSet = asRuleSet(value.overrideRuleSet);
  if (defaultMetadata) {config.defaultMetadata = defaultMetadata;}
  if (overrideMetadata) {config.overrideMetadata = overrideMetadata;}
  if (defaultRuleSet) {config.defaultRuleSet = defaultRuleSet;}
  if (overrideRuleSet) {config.overrideRuleSet = overrideRuleSet;}
  return config;
}

function parseMode(value: unknown): RegistryMode {
  if (!isObject(value) || typeof value.mode !== 'string' || !registryModes.includes(value.mode as RegistryMode)) {return 'READWRITE';}
  return value.mode as RegistryMode;
}

function asMetadata(value: unknown): SchemaMetadata | undefined {
  if (!isObject(value)) {return undefined;}
  const properties = isObject(value.properties)
    ? Object.fromEntries(Object.entries(value.properties).filter((entry): entry is [string, string] => typeof entry[1] === 'string'))
    : undefined;
  const tags = isObject(value.tags)
    ? Object.fromEntries(Object.entries(value.tags).filter((entry): entry is [string, readonly string[]] =>
      Array.isArray(entry[1]) && entry[1].every((tag) => typeof tag === 'string')))
    : undefined;
  const sensitive = Array.isArray(value.sensitive) && value.sensitive.every((entry) => typeof entry === 'string')
    ? value.sensitive as string[]
    : undefined;
  if (!properties && !tags && !sensitive) {return undefined;}
  return normalizeMetadata({
    ...(properties ? { properties } : {}),
    ...(tags ? { tags } : {}),
    ...(sensitive ? { sensitive } : {}),
  });
}

function asRuleSet(value: unknown): SchemaRuleSet | undefined {
  if (!isObject(value)) {return undefined;}
  const rules = (candidate: unknown): SchemaRuleSet['migrationRules'] =>
    Array.isArray(candidate) ? candidate as NonNullable<SchemaRuleSet['migrationRules']> : undefined;
  const migrationRules = rules(value.migrationRules);
  const domainRules = rules(value.domainRules);
  const encodingRules = rules(value.encodingRules);
  const enableAt = value.enableAt === 'ALL' || value.enableAt === 'CLIENT' || value.enableAt === 'GATEWAY' ||
    value.enableAt === 'SERVER' || value.enableAt === 'NONE' ? value.enableAt : undefined;
  if (!migrationRules && !domainRules && !encodingRules && !enableAt) {return undefined;}
  return normalizeRuleSet({
    ...(migrationRules ? { migrationRules } : {}),
    ...(domainRules ? { domainRules } : {}),
    ...(encodingRules ? { encodingRules } : {}),
    ...(enableAt ? { enableAt } : {}),
  });
}

function splitVersionMetadata(metadata: SchemaMetadata | undefined): {
  schemaMetadata?: SchemaMetadata;
  versionMetadata?: SchemaMetadata;
} {
  const version = metadata?.properties?.['confluent:version'];
  if (version === undefined) {return metadata ? { schemaMetadata: metadata } : {};}
  const properties = { ...metadata?.properties };
  delete properties['confluent:version'];
  const remaining: SchemaMetadata = {
    ...(Object.keys(properties).length > 0 ? { properties } : {}),
    ...(metadata?.tags ? { tags: metadata.tags } : {}),
    ...(metadata?.sensitive ? { sensitive: metadata.sensitive } : {}),
  };
  return {
    ...(hasMetadata(remaining) ? { schemaMetadata: remaining } : {}),
    versionMetadata: { properties: { 'confluent:version': version } },
  };
}

function hasMetadata(metadata: SchemaMetadata): boolean {
  return Object.keys(metadata).length > 0;
}

function guidToMd5(guid: string): string {
  const hex = guid.replaceAll('-', '');
  if (!/^[0-9a-f]{32}$/iu.test(hex)) {return '';}
  return Buffer.from(hex, 'hex').toString('base64');
}

function guidFromMd5(md5: string): string | undefined {
  const bytes = Buffer.from(md5, 'base64');
  if (bytes.length !== 16) {return undefined;}
  const hex = bytes.toString('hex');
  return `${hex.slice(0, 8)}-${hex.slice(8, 12)}-${hex.slice(12, 16)}-${hex.slice(16, 20)}-${hex.slice(20)}`;
}

function timestampValue(value: string): number | undefined {
  const timestamp = Date.parse(value);
  return Number.isFinite(timestamp) ? timestamp : undefined;
}

function validTimestamp(value: unknown): number | undefined {
  if (typeof value === 'number' && Number.isFinite(value)) {return value;}
  if (typeof value === 'string') {
    const numeric = Number(value);
    if (Number.isFinite(numeric)) {return numeric;}
    const parsed = Date.parse(value);
    if (Number.isFinite(parsed)) {return parsed;}
  }
  return undefined;
}

function contextForSubject(subject: string): string {
  if (subject === '.' || subject === ':.:') {return DEFAULT_CONTEXT;}
  const match = /^:([^:]*):/u.exec(subject);
  if (!match) {return DEFAULT_CONTEXT;}
  const context = match[1] ?? '';
  return context === '' || context === '.' ? DEFAULT_CONTEXT : `:${context}:`;
}

function rawContextName(context: string): string {
  if (context === DEFAULT_CONTEXT) {return DEFAULT_CONTEXT;}
  return context.startsWith(':') && context.endsWith(':')
    ? context.slice(1, -1)
    : context;
}

function normalizeRawContext(context: string): string {
  if (context === '' || context === '.' || context === 'default') {return DEFAULT_CONTEXT;}
  const name = context.startsWith(':') ? context.slice(1) : context;
  const normalized = name.endsWith(':') ? name.slice(0, -1) : name;
  return normalized === '' || normalized === '.' ? DEFAULT_CONTEXT : `:${normalized}:`;
}

function normalizeContextName(context: string): string {
  if (context === '.' || context === ':.:') {return DEFAULT_CONTEXT;}
  const name = context.replace(/^:/u, '').replace(/:$/u, '');
  return name === '' || name === '.' ? DEFAULT_CONTEXT : `:${name}:`;
}

function isContextName(subject: string): boolean {
  return subject === '.' || subject === ':.:' || (subject.startsWith(':') && subject.endsWith(':') && subject.length > 2);
}

function schemaStoreKey(context: string, id: number): string {
  return JSON.stringify([context, id]);
}

function fingerprintStoreKey(context: string, fingerprint: string): string {
  return JSON.stringify([context, fingerprint]);
}

function isSchemaType(value: unknown): value is SchemaType {
  return value === 'AVRO' || value === 'JSON' || value === 'PROTOBUF';
}

function parseValue(value: string): unknown {
  try {
    return JSON.parse(value) as unknown;
  } catch (cause) {
    throw new Error('Kafka Schema Registry value is invalid JSON', { cause });
  }
}

function isObject(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}
