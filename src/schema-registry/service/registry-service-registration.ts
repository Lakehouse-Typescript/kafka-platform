import { invalidVersion, SchemaRegistryError } from '../domain/errors.js';
import type {
  RegisterSchemaRequest,
  RegisterSchemaResult,
  RegistryMode,
  RegistryState,
  SchemaMetadata,
  SchemaRuleSet,
  SchemaReference,
  SchemaType,
  SubjectVersion,
} from '../domain/types.js';
import { mergeMetadata } from '../schema/metadata.js';
import type { ParsedSchema } from '../schema/provider.js';
import { fingerprintStoreKey, schemaStoreKey } from './registry-service-utils.js';

interface RegistrationRecord {
  context: string;
  subject: string;
  request: RegisterSchemaRequest;
  fingerprint: string;
  parsed: ParsedSchema;
  schemaType: SchemaType;
  references: SchemaReference[];
  schemaMetadata: SchemaMetadata | undefined;
  schemaRuleSet: SchemaRuleSet | undefined;
  requestRuleSet: SchemaRuleSet | undefined;
  history: SubjectVersion[];
  importOrForward: boolean;
}

export function storeRegistration(state: RegistryState, registration: RegistrationRecord): RegisterSchemaResult {
  const { context, request, fingerprint, parsed, schemaType, references, schemaMetadata,
    schemaRuleSet } = registration;
  const fingerprintKey = fingerprintStoreKey(context, fingerprint);
  let id = state.fingerprints[fingerprintKey];
  let schemaRecord = id === undefined ? undefined : state.schemas[schemaStoreKey(context, id)];
  if (request.id !== undefined) {
    if (schemaRecord && schemaRecord.id !== request.id) {
      throw new SchemaRegistryError(409, 409, `Schema id ${request.id} does not match the existing schema id ${schemaRecord.id}`);
    }
    const requestedIdSchema = state.schemas[schemaStoreKey(context, request.id)];
    if (requestedIdSchema && requestedIdSchema.fingerprint !== fingerprint) {
      throw new SchemaRegistryError(409, 409, `Schema id ${request.id} is already assigned to a different schema`);
    }
    id = request.id;
    schemaRecord = requestedIdSchema;
  }
  if (!schemaRecord) {
    const nextId = id ?? state.nextSchemaIds[context] ?? 1;
    id = nextId;
    state.nextSchemaIds[context] = Math.max(state.nextSchemaIds[context] ?? 1, nextId + 1);
    state.nextSchemaId = Math.max(state.nextSchemaId, nextId + 1);
    const now = new Date().toISOString();
    schemaRecord = {
      id,
      context,
      guid: fingerprint,
      schema: parsed.canonical,
      schemaType,
      references,
      ...(parsed.schemaTags?.length ? { schemaTags: parsed.schemaTags } : {}),
      fingerprint,
      canonicalSchema: parsed.canonical,
      createdAt: now,
      ...(schemaMetadata ? { metadata: schemaMetadata } : {}),
      ...(schemaRuleSet ? { ruleSet: schemaRuleSet } : {}),
    };
    state.schemas[schemaStoreKey(context, id)] = schemaRecord;
    state.fingerprints[fingerprintKey] = id;
  }
  if (id === undefined || !schemaRecord) {throw new Error('Schema registry failed to allocate a schema record');}
  return storeSubjectVersion(state, registration, id, schemaRecord.guid);
}

function storeSubjectVersion(state: RegistryState, registration: RegistrationRecord, id: number, guid: string): RegisterSchemaResult {
  const { context, subject, request, history, importOrForward, requestRuleSet } = registration;
  const nextVersion = Math.max(0, ...history.map((entry) => entry.version)) + 1;
  const version = request.version ?? nextVersion;
  if (!importOrForward && version !== nextVersion) {
    throw invalidVersion(`Version is not one more than previous version (${nextVersion})`);
  }
  if (history.some((entry) => entry.version === version)) {
    const existingAtVersion = history.find((entry) => entry.version === version);
    if (existingAtVersion && existingAtVersion.id === id && existingAtVersion.deleted) {
      existingAtVersion.deleted = false;
      state.deletedSubjects[subject] = false;
      return { id, version, guid };
    }
    throw new SchemaRegistryError(409, 409, `Version ${version} already exists for subject '${subject}'`);
  }
  const now = new Date().toISOString();
  const versionMetadata = mergeMetadata(request.metadata, { properties: { 'confluent:version': String(version) } });
  const subjectVersion: SubjectVersion = {
    subject,
    context,
    version,
    id,
    deleted: false,
    createdAt: now,
    ...(versionMetadata ? { metadata: versionMetadata } : {}),
    ...(requestRuleSet ? { ruleSet: requestRuleSet } : {}),
  };
  history.push(subjectVersion);
  state.subjects[subject] = history;
  state.deletedSubjects[subject] = false;
  return { id, version, guid };
}

export function validateRegistrationMode(mode: RegistryMode, subject: string, request: RegisterSchemaRequest): void {
  if (mode === 'READONLY' || mode === 'READONLY_OVERRIDE') {
    throw new SchemaRegistryError(422, 42205, `Subject '${subject}' is in ${mode} mode`);
  }
  if ((mode === 'IMPORT' || mode === 'FORWARD') && request.id === undefined) {
    throw new SchemaRegistryError(422, 42205, `Subject '${subject}' requires an explicit schema id in ${mode} mode`);
  }
  if (request.id !== undefined && (!Number.isSafeInteger(request.id) || request.id < 1 || request.id > 0x7fff_ffff)) {
    throw new SchemaRegistryError(422, 42202, `Invalid schema id '${request.id}'`);
  }
  if (request.version !== undefined && (!Number.isSafeInteger(request.version) || request.version < 1 || request.version > 0x7fff_ffff)) {
    throw invalidVersion(`Invalid version '${request.version}'`);
  }
}

export function existingRegistration(state: RegistryState, history: readonly SubjectVersion[], fingerprint: string,
  request: RegisterSchemaRequest): RegisterSchemaResult | undefined {
  const existingVersion = history.find((version) =>
    !version.deleted && state.schemas[schemaStoreKey(version.context, version.id)]?.fingerprint === fingerprint);
  if (!existingVersion) {return undefined;}
  if ((request.id !== undefined && request.id !== existingVersion.id) ||
    (request.version !== undefined && request.version !== existingVersion.version)) {
    throw new SchemaRegistryError(409, 409, 'Imported schema id or version does not match the existing version');
  }
  return { id: existingVersion.id, version: existingVersion.version,
    guid: state.schemas[schemaStoreKey(existingVersion.context, existingVersion.id)]?.guid ?? '' };
}
