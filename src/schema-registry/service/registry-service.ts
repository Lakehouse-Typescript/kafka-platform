import { randomUUID } from 'node:crypto';
import {
  configNotFound,
  contextNotEmpty,
  incompatibleSchema,
  invalidSchema,
  invalidVersion,
  modeNotFound,
  schemaNotFound,
  SchemaRegistryError,
  subjectNotFound,
  versionNotFound,
} from '../domain/errors.js';
import {
  compatibilityPolicies,
  type Association,
  type AssociationBatchGetRequest,
  type AssociationGetRequest,
  type AssociationBatchResponse,
  type AssociationCreateOrUpdateRequest,
  type AssociationKind,
  type AssociationLifecycle,
  type AssociationResponse,
  type CompatibilityLevel,
  type CompatibilityPolicy,
  type CompatibilityResult,
  type RegisterSchemaRequest,
  type RegisterSchemaResult,
  type RegistryAssociation,
  type RegistryConfig,
  type RegistryMode,
  type RegistrySchema,
  type RegistryState,
  type SchemaMetadata,
  type SchemaProvenance,
  type SchemaProvenanceRequest,
  type SchemaReference,
  type SchemaTags,
  type SchemaType,
  type SchemaVersionResponse,
  type SubjectVersion,
  type TagSchemaRequest,
} from '../domain/types.js';
import { AvroSchemaProvider } from '../schema/avro.js';
import { schemaGuid } from '../schema/identity.js';
import { JsonSchemaProvider } from '../schema/json-schema.js';
import { parseLogicalChecks } from '../schema/logical.js';
import { mergeMetadata, normalizeMetadata } from '../schema/metadata.js';
import { ProtobufSchemaProvider } from '../schema/protobuf.js';
import type { ParsedSchema, ResolvedSchemaReference, SchemaProvider } from '../schema/provider.js';
import { mergeRuleSets, normalizeRuleSet, validateRuleSet } from '../schema/rules.js';
import type { RegistryStore } from '../storage/store.js';
import {
  assertStrongAssociationReferences,
  assertUniqueAssociationSubjects,
  normalizeAssociations,
  validateAssociationQuery,
} from './registry-service-associations.js';
import { checkRegistryCompatibility } from './registry-service-compatibility.js';
import { matchingSchemaAssociations } from './registry-service-listing.js';
import { findRegisteredVersion, inheritLookupSettings, type ResolvedSchemaMatcher } from './registry-service-lookup.js';
import { getRegistryProvenance } from './registry-service-provenance.js';
import {
  existingRegistration,
  storeRegistration,
  validateRegistrationMode,
} from './registry-service-registration.js';

export interface RegistryServiceOptions {
  store: RegistryStore;
  providers?: readonly SchemaProvider[];
  modeMutability?: boolean;
  provenanceInteriorMaxVersions?: number;
  serverMetadata?: SchemaRegistryServerMetadataOptions;
  logicalChecks?: readonly string[];
}

export interface SchemaRegistryServerMetadataOptions {
  kafkaClusterId?: string;
  schemaRegistryClusterId?: string;
  version?: string;
  commitId?: string;
  deploymentAttributes?: readonly string[];
}

export interface CompatibilityCheckOptions {
  version?: number | string;
  normalize?: boolean;
  verbose?: boolean;
}

export interface RegistryVersionOptions {
  includeDeleted?: boolean;
  deletedOnly?: boolean;
  deletedAsNegative?: boolean;
  format?: string;
  referenceFormat?: string;
  findTags?: readonly string[];
}

export interface RegistrySchemaLookupOptions {
  format?: string;
  referenceFormat?: string;
  findTags?: readonly string[];
  fetchMaxId?: boolean;
}

export interface DeleteSubjectOptions {
  permanent?: boolean;
  cascadeLifecycle?: boolean;
}

export interface DeleteVersionOptions {
  permanent?: boolean;
}

export interface GetConfigOptions {
  defaultToGlobal?: boolean;
}

import {
  asCompatibility,
  asMode,
  asSchemaType,
  associationError,
  associationResponse,
  compareAssociations,
  contextForSubject,
  currentVersions,
  defaultCompatibilityLevel,
  displayContextName,
  effectiveConfigInScope,
  exactConfigInScope,
  fingerprintStoreKey,
  hasRuleType,
  hasSubjectControlCharacter,
  isContextName,
  liveVersions,
  normalizeConfigScopeSubject,
  normalizeContextName,
  parseSchemaSource,
  parseSchemaWithTags,
  qualifyAliasWithParent,
  qualifySubjectWithContext,
  removeRules,
  schemaStoreKey,
  toAssociation,
  toResponse,
  versionNumber,
  versionsToCheck,
} from './registry-service-utils.js';

export class SchemaRegistryService {
  readonly store: RegistryStore;
  private readonly providers = new Map<SchemaType, SchemaProvider>();
  private readonly schemaTagsCache = new Map<string, readonly SchemaTags[]>();
  private readonly modeMutability: boolean;
  private readonly serverMetadata: SchemaRegistryServerMetadataOptions;
  private readonly provenanceInteriorMaxVersions: number;
  private readonly logicalChecks: ReadonlySet<string>;
  private cascadeDeleteQueue: Promise<void> = Promise.resolve();

  constructor(options: RegistryServiceOptions) {
    this.store = options.store;
    this.modeMutability = options.modeMutability ?? false;
    this.serverMetadata = options.serverMetadata ?? {};
    this.logicalChecks = parseLogicalChecks(options.logicalChecks ??
      (process.env.SCHEMA_LOGICAL_CHECKS ?? '').split(',').filter((entry) => entry.trim().length > 0));
    const configuredInteriorLimit = options.provenanceInteriorMaxVersions ??
      Number(process.env.SCHEMA_REGISTRY_PROVENANCE_INTERIOR_MAX_VERSIONS ?? 100);
    this.provenanceInteriorMaxVersions = Number.isSafeInteger(configuredInteriorLimit) && configuredInteriorLimit > 0
      ? configuredInteriorLimit
      : 100;
    const providers = options.providers ?? [
      new AvroSchemaProvider(),
      new JsonSchemaProvider(),
      new ProtobufSchemaProvider(),
    ];
    for (const provider of providers) {this.providers.set(provider.schemaType, provider);}
  }

  async register(subject: string, request: RegisterSchemaRequest,
    options: { normalize?: boolean; force?: boolean } = {}): Promise<RegisterSchemaResult> {
    this.validateSubject(subject);
    if (!request || typeof request.schema !== 'string' || request.schema.length === 0) {
      throw invalidSchema('schema may not be empty');
    }
    validateRuleSet(request.ruleSet);
    const requestRuleSet = normalizeRuleSet(request.ruleSet);
    const schemaType = asSchemaType(request.schemaType);
    const provider = this.provider(schemaType);
    const requestedReferences = this.validateReferences(request.references ?? []);

    return this.store.transact((state) => {
      const context = contextForSubject(subject);
      state.contexts[context] = true;
      const mode = this.modeForSubject(state, subject);
      validateRegistrationMode(mode, subject, request);
      const subjectConfig = effectiveConfigInScope(state, subject);
      const normalize = options.normalize ?? subjectConfig.normalize ?? false;
      let schemaMetadata = mergeMetadata(
        mergeMetadata(subjectConfig.defaultMetadata, request.metadata),
        subjectConfig.overrideMetadata,
      );
      const combinedRuleSet = mergeRuleSets(
        mergeRuleSets(subjectConfig.defaultRuleSet, requestRuleSet),
        subjectConfig.overrideRuleSet,
      );
      validateRuleSet(combinedRuleSet);
      let schemaRuleSet = normalizeRuleSet(combinedRuleSet);
      const resolvedReferences = this.resolveReferences(state, requestedReferences, context, new Set(), false);
      const references = resolvedReferences.map(({ name, subject: refSubject, version }) => ({ name, subject: refSubject, version }));
      this.assertReferenceAssociations(state, references, context);
      const history = currentVersions(state, subject);
      const schemaSource = request.schema;
      const propagatedTags = this.propagatedTags(state, subject, schemaType, provider, normalize, request);
      const parsed = parseSchemaWithTags(provider, schemaSource, normalize, resolvedReferences,
        subjectConfig.validateNewSchemas ?? true, subject, [
          { additions: propagatedTags, removals: [], ignoreMissing: true },
          { additions: request.schemaTagsToAdd ?? [], removals: request.schemaTagsToRemove ?? [] },
        ]);
      if (mode !== 'IMPORT' && mode !== 'FORWARD') {
        provider.validate?.(parsed, subjectConfig.validateFields ?? false);
      }
      const importOrForward = mode === 'IMPORT' || mode === 'FORWARD';
      const candidate = { canonical: parsed.canonical, schemaType, references, metadata: schemaMetadata, ruleSet: schemaRuleSet };
      const resolvedMatches = this.resolvedAvroMatcher(state, parsed, provider, references);
      let existing = existingRegistration(state, history, candidate, request, resolvedMatches);
      if (existing) {return existing;}
      if (!importOrForward) {
        const latest = history.filter((version) => !version.deleted).at(-1);
        const latestSchema = latest && state.schemas[schemaStoreKey(latest.context, latest.id)];
        if (latest && latestSchema) {
          const inherited = inheritLookupSettings(candidate, request, subjectConfig, latestSchema, latest);
          existing = existingRegistration(state, history, inherited, request, resolvedMatches);
          if (existing) {return existing;}
          schemaMetadata = inherited.metadata;
          schemaRuleSet = inherited.ruleSet;
        }
        if (request.version !== undefined || schemaMetadata?.properties?.['confluent:version'] !== undefined) {
          const nextVersion = Math.max(0, ...history.map((version) => version.version)) + 1;
          schemaMetadata = mergeMetadata(schemaMetadata, { properties: { 'confluent:version': String(nextVersion) } });
        }
      }
      validateRuleSet(schemaRuleSet);
      const fingerprint = schemaGuid(parsed.canonical, references, schemaMetadata, schemaRuleSet);
      if (!importOrForward && !options.force) {
        const compatibility = this.checkAgainstVersions(state, subject, parsed, schemaType, subjectConfig.compatibilityLevel,
          versionsToCheck(subjectConfig.compatibilityLevel, history), provider, subjectConfig.compatibilityGroup, schemaMetadata,
          subjectConfig.compatibilityPolicy, subjectConfig.validateFields ?? false);
        if (!compatibility.isCompatible) {throw incompatibleSchema(compatibility.messages);}
      }

      return storeRegistration(state, {
        context, subject, request, fingerprint, parsed, schemaType, references, schemaMetadata,
        schemaRuleSet, history, importOrForward,
      });
    });
  }

  async lookup(subject: string, request: RegisterSchemaRequest, options: {
    normalize?: boolean;
    includeDeleted?: boolean;
    format?: string;
  } = {}): Promise<SchemaVersionResponse> {
    this.validateSubject(subject);
    validateRuleSet(request.ruleSet);
    const requestRuleSet = normalizeRuleSet(request.ruleSet);
    const schemaType = asSchemaType(request.schemaType);
    const provider = this.provider(schemaType);
    const requestedReferences = this.validateReferences(request.references ?? []);
    return this.store.read((state) => {
      const config = effectiveConfigInScope(state, subject);
      const resolvedReferences = this.resolveReferences(state as RegistryState, requestedReferences, contextForSubject(subject));
      const references = resolvedReferences.map(({ name, subject: refSubject, version }) => ({ name, subject: refSubject, version }));
      const normalize = options.normalize ?? config.normalize ?? false;
      const schemaSource = request.schema;
      let propagatedTags: readonly SchemaTags[] = [];
      if (request.propagateSchemaTags) {
        const previousVersion = liveVersions(state as RegistryState, subject).at(-1);
        const previousSchema = previousVersion && state.schemas[schemaStoreKey(previousVersion.context, previousVersion.id)];
        if (previousSchema?.schemaType === schemaType) {
          const previousTags = previousSchema.schemaTags ?? provider.parse(
            previousSchema.schema,
            normalize,
            this.resolveReferences(state as RegistryState, previousSchema.references, previousSchema.context),
            false,
          ).schemaTags ?? [];
          propagatedTags = previousTags;
        }
      }
      const parsed = parseSchemaWithTags(provider, schemaSource, normalize,
        resolvedReferences, false, subject, [
          { additions: propagatedTags, removals: [], ignoreMissing: true },
          { additions: request.schemaTagsToAdd ?? [], removals: request.schemaTagsToRemove ?? [] },
        ]);
      provider.validate?.(parsed, config.validateFields ?? false);
      const metadata = mergeMetadata(
        mergeMetadata(config.defaultMetadata, request.metadata),
        config.overrideMetadata,
      );
      const combinedRuleSet = mergeRuleSets(
        mergeRuleSets(config.defaultRuleSet, requestRuleSet),
        config.overrideRuleSet,
      );
      validateRuleSet(combinedRuleSet);
      const ruleSet = normalizeRuleSet(combinedRuleSet);
      const history = state.subjects[subject] ?? [];
      const versions = options.includeDeleted ? history : liveVersions(state, subject);
      if (versions.length === 0) {throw subjectNotFound(subject);}
      const candidate = { canonical: parsed.canonical, schemaType, references, metadata, ruleSet };
      const resolvedMatches = this.resolvedAvroMatcher(state, parsed, provider, references);
      let match = findRegisteredVersion(state, versions, candidate, resolvedMatches);
      if (!match) {
        // A lookup without metadata or rules inherits the latest subject settings.
        const latest = liveVersions(state, subject).at(-1);
        const latestSchema = latest && state.schemas[schemaStoreKey(latest.context, latest.id)];
        if (latest && latestSchema) {
          match = findRegisteredVersion(state, versions, inheritLookupSettings(candidate, request, config, latestSchema, latest),
            resolvedMatches);
        }
      }
      if (!match) {throw schemaNotFound();}
      return this.versionResponse(state as RegistryState, match, options.includeDeleted, options);
    });
  }

  async tagSchema(subject: string, version: number | string, request: TagSchemaRequest): Promise<RegisterSchemaResult> {
    if (request.ruleSet !== undefined &&
      (request.rulesToMerge !== undefined || request.rulesToRemove !== undefined)) {
      throw new SchemaRegistryError(422, 42210,
        'ruleSet should be omitted if specifying rulesToMerge or rulesToRemove');
    }
    validateRuleSet(request.ruleSet);
    validateRuleSet(request.rulesToMerge);
    const current = await this.getVersion(subject, version);
    const ruleBase = request.rulesToMerge !== undefined || request.rulesToRemove !== undefined
      ? await this.getVersion(subject, request.newVersion === undefined ? 'latest' : request.newVersion - 1)
      : current;
    let ruleSet = request.ruleSet ?? ruleBase.ruleSet;
    if (request.rulesToMerge) {ruleSet = mergeRuleSets(ruleSet, request.rulesToMerge);}
    if (request.rulesToRemove?.length) {ruleSet = removeRules(ruleSet, request.rulesToRemove);}
    validateRuleSet(ruleSet);
    ruleSet = normalizeRuleSet(ruleSet);
    const metadata = request.metadata ?? current.metadata;
    return this.register(subject, {
      schema: current.schema,
      schemaType: current.schemaType,
      references: current.references,
      ...(request.newVersion === undefined ? {} : { version: request.newVersion }),
      ...(metadata ? { metadata } : {}),
      ...(ruleSet ? { ruleSet } : {}),
      ...(request.tagsToAdd ? { schemaTagsToAdd: request.tagsToAdd } : {}),
      ...(request.tagsToRemove ? { schemaTagsToRemove: request.tagsToRemove } : {}),
    });
  }

  async createAssociation(request: AssociationCreateOrUpdateRequest,
    options: { dryRun?: boolean; context?: string } = {}): Promise<AssociationResponse> {
    return this.mutateAssociationRequest(request, false, options.dryRun ?? false, options.context);
  }

  async createOrUpdateAssociation(request: AssociationCreateOrUpdateRequest,
    options: { dryRun?: boolean; context?: string } = {}): Promise<AssociationResponse> {
    return this.mutateAssociationRequest(request, true, options.dryRun ?? false, options.context);
  }

  async getAssociationsBySubject(subject: string, options: {
    resourceType?: string;
    associationTypes?: readonly string[];
    lifecycle?: AssociationLifecycle;
  } = {}): Promise<Association[]> {
    return this.store.read((state) => state.associations.filter((association) =>
      association.subject === subject &&
      association.resourceType === (options.resourceType || 'topic') &&
      (!options.associationTypes?.length || options.associationTypes.includes(association.associationType)) &&
      (!options.lifecycle || association.lifecycle === options.lifecycle))
      .sort(compareAssociations).map(toAssociation));
  }

  async getAssociationsByResourceId(resourceId: string, options: {
    resourceType?: string;
    associationTypes?: readonly string[];
    lifecycle?: AssociationLifecycle;
  } = {}): Promise<Association[]> {
    return this.store.read((state) => state.associations.filter((association) =>
      association.resourceId === resourceId &&
      association.resourceType === (options.resourceType || 'topic') &&
      (!options.associationTypes?.length || options.associationTypes.includes(association.associationType)) &&
      (!options.lifecycle || association.lifecycle === options.lifecycle))
      .sort(compareAssociations).map(toAssociation));
  }

  async getAssociationsByResourceName(resourceName: string, resourceNamespace: string, options: {
    resourceType?: string;
    associationTypes?: readonly string[];
    lifecycle?: AssociationLifecycle;
  } = {}): Promise<Association[]> {
    return this.store.read((state) => state.associations.filter((association) =>
      (resourceName === '*' || association.resourceName === resourceName) &&
      association.resourceNamespace === resourceNamespace &&
      association.resourceType === (options.resourceType || 'topic') &&
      (!options.associationTypes?.length || options.associationTypes.includes(association.associationType)) &&
      (!options.lifecycle || association.lifecycle === options.lifecycle))
      .sort(compareAssociations).map(toAssociation));
  }

  async batchGetAssociations(request: AssociationBatchGetRequest, includeSchemas = false): Promise<AssociationBatchResponse> {
    if (!request || !Array.isArray(request.requests) || request.requests.length === 0) {
      throw associationError('requests', 'cannot be null or empty');
    }
    const latestBySubject = new Map<string, SchemaVersionResponse | undefined>();
    const results: Array<{ result?: AssociationResponse; error?: { error_code: number; message: string } }> = [];
    for (const query of request.requests) {
      try {
        results.push({ result: await this.batchAssociationResult(query, includeSchemas, latestBySubject) });
      } catch (error) {
        const message = error instanceof Error ? error.message : String(error);
        results.push({ error: { error_code: 500, message: `Error while getting associations: ${message}` } });
      }
    }
    return { results };
  }

  private async batchAssociationResult(query: AssociationGetRequest, includeSchemas: boolean,
    latestBySubject: Map<string, SchemaVersionResponse | undefined>): Promise<AssociationResponse> {
    const { resourceId, resourceName, resourceNamespace, resourceType, filters } = validateAssociationQuery(query);
    const associations = resourceId
      ? await this.getAssociationsByResourceId(resourceId, filters)
      : await this.getAssociationsByResourceName(resourceName!, resourceNamespace!, filters);
    const first = associations[0];
    const schemas = includeSchemas ? await this.associationSchemas(associations, latestBySubject) : new Map<string, SchemaVersionResponse>();
    const name = resourceName ?? first?.resourceName;
    const namespace = resourceNamespace ?? first?.resourceNamespace;
    const id = resourceId ?? first?.resourceId;
    return {
      ...(name ? { resourceName: name } : {}),
      ...(namespace ? { resourceNamespace: namespace } : {}),
      ...(id ? { resourceId: id } : {}),
      resourceType,
      associations: associations.map((association) => ({
        subject: association.subject,
        associationType: association.associationType,
        lifecycle: association.lifecycle,
        ...(association.frozen === undefined ? {} : { frozen: association.frozen }),
        ...(schemas.has(association.associationType) ? { schema: schemas.get(association.associationType)! } : {}),
      })),
    };
  }

  private async associationSchemas(associations: readonly Association[],
    latestBySubject: Map<string, SchemaVersionResponse | undefined>): Promise<Map<string, SchemaVersionResponse>> {
    const schemas = new Map<string, SchemaVersionResponse>();
    for (const association of associations) {
      if (!latestBySubject.has(association.subject)) {
        try {
          latestBySubject.set(association.subject, await this.getVersion(association.subject, 'latest'));
        } catch (error) {
          if (!(error instanceof SchemaRegistryError) || error.status !== 404) {throw error;}
          latestBySubject.set(association.subject, undefined);
        }
      }
      const schema = latestBySubject.get(association.subject);
      if (schema) {schemas.set(association.associationType, schema);}
    }
    return schemas;
  }

  async deleteAssociations(resourceId: string, options: {
    resourceType?: string;
    associationTypes?: readonly string[];
    cascadeLifecycle?: boolean;
    dryRun?: boolean;
    async?: boolean;
  } = {}): Promise<number> {
    const resourceType = options.resourceType || 'topic';
    if (resourceType !== 'topic') {throw associationError('resourceType', "must be 'topic'");}
    const { matches, modes } = await this.store.read((state) => {
      const matches = state.associations.filter((association) =>
        association.resourceId === resourceId &&
        association.resourceType === resourceType &&
        (!options.associationTypes?.length || options.associationTypes.includes(association.associationType)));
      return {
        matches,
        modes: new Map(matches.map((association) => [association.subject, this.modeForSubject(state as RegistryState, association.subject)])),
      };
    });
    if (matches.length === 0) {throw new SchemaRegistryError(404, 40410, `Association for '${resourceId}' not found`);}
    const readOnly = matches.find((association) => {
      const mode = modes.get(association.subject);
      return mode === 'READONLY' || mode === 'READONLY_OVERRIDE';
    });
    if (readOnly) {
      const mode = modes.get(readOnly.subject);
      throw new SchemaRegistryError(422, 42205, `Subject '${readOnly.subject}' is in ${mode} mode`);
    }
    if (matches.some((association) => association.frozen) && !options.cascadeLifecycle) {
      const frozen = matches.find((association) => association.frozen)!;
      throw new SchemaRegistryError(409, 40908, `The association of type '${frozen.associationType}' is frozen for subject '${frozen.subject}'`);
    }
    if (options.dryRun) {return matches.length;}
    await this.store.transact((state) => {
      state.associations = state.associations.filter((association) => !matches.some((match) =>
        association.resourceId === match.resourceId && association.resourceType === match.resourceType &&
        association.associationType === match.associationType));
    });
    const cascadeSubjects = [...new Set(matches
      .filter((association) => options.cascadeLifecycle && association.lifecycle === 'STRONG' &&
        modes.get(association.subject) !== 'IMPORT')
      .map((association) => association.subject))];
    if (options.async) {
      for (const subject of cascadeSubjects) {this.queueCascadeDelete(subject);}
    } else {
      for (const subject of cascadeSubjects) {await this.cascadeDeleteSubject(subject);}
    }
    return matches.length;
  }

  private async mutateAssociationRequest(request: AssociationCreateOrUpdateRequest, update: boolean,
    dryRun: boolean, context?: string): Promise<AssociationResponse> {
    const resourceName = request.resourceName;
    const resourceNamespace = request.resourceNamespace;
    const resourceId = request.resourceId ?? '';
    const resourceType = request.resourceType || 'topic';
    if (typeof resourceName !== 'string' || resourceName.trim() === '') {
      throw associationError('resourceName', 'cannot be null or empty');
    }
    if (typeof resourceNamespace !== 'string' || resourceNamespace.trim() === '') {
      throw associationError('resourceNamespace', 'cannot be null or empty');
    }
    if (!dryRun && resourceId === '') {throw associationError('resourceId', 'cannot be null or empty');}
    if (resourceType !== 'topic') {throw associationError('resourceType', "must be 'topic'");}
    if (!Array.isArray(request.associations) || request.associations.length === 0) {
      throw associationError('associations', 'cannot be null or empty');
    }
    const allAssociations = await this.store.read((state) => state.associations);
    const existing = allAssociations.filter((association) =>
      association.resourceId === resourceId && association.resourceType === resourceType);
    const normalized = normalizeAssociations(request.associations, {
      existing, update, resourceId, resourceName, resourceNamespace, context,
      validateSubject: (subject) => this.validateSubject(subject),
    });

    assertUniqueAssociationSubjects(normalized, allAssociations, resourceId);
    await this.store.read((state) => assertStrongAssociationReferences(state, normalized));

    const registeredSchemas = new Map<string, SchemaVersionResponse>();
    for (const entry of normalized) {
      if (!entry.info.schema) {
        try {
          await this.getVersion(entry.subject, 'latest');
        } catch {
          throw new SchemaRegistryError(409, 40907, `No active (non-deleted) version exists for subject '${entry.subject}'`);
        }
        continue;
      }
      if (dryRun) {
        const compatibility = await this.checkCompatibility(entry.subject, entry.info.schema, {
          normalize: entry.info.normalize ?? false,
        });
        if (!compatibility.isCompatible) {throw incompatibleSchema(compatibility.messages);}
        continue;
      }
      if (await this.getMode(entry.subject, true) === 'IMPORT') {continue;}
      const result = await this.register(entry.subject, entry.info.schema, { normalize: entry.info.normalize ?? false });
      registeredSchemas.set(entry.associationType, await this.getVersion(entry.subject, result.version));
    }

    const now = Date.now();
    const records = normalized.map((entry): RegistryAssociation => ({
      subject: entry.subject,
      guid: entry.current?.guid ?? randomUUID(),
      resourceName,
      resourceNamespace,
      resourceId,
      resourceType,
      associationType: entry.associationType as AssociationKind,
      lifecycle: entry.lifecycle as AssociationLifecycle,
      frozen: entry.frozen,
      createTs: entry.current?.createTs ?? now,
      updateTs: now,
    }));
    const resource = {
      resourceName,
      resourceNamespace,
      ...(request.resourceId === undefined ? {} : { resourceId: request.resourceId }),
      resourceType,
    };
    if (dryRun) {return associationResponse([], resource);}
    return this.store.transact((state) => {
      for (const record of records) {
        const current = state.associations.find((association) => association.resourceId === resourceId &&
          association.resourceType === resourceType && association.associationType === record.associationType);
        if (current && !update) {
          throw new SchemaRegistryError(409, 40903, `An association of type '${record.associationType}' already exists for resource '${resourceId}'`);
        }
        const strongDuplicate = state.associations.find((association) => association.lifecycle === 'STRONG' &&
          association.subject === record.subject && association.resourceId !== resourceId);
        if (strongDuplicate && record.lifecycle === 'STRONG') {
          throw new SchemaRegistryError(409, 40905, `A strong association already exists for subject '${record.subject}'`);
        }
        const subjectDuplicate = state.associations.find((association) => association.subject === record.subject &&
          (association.resourceId !== resourceId || association.associationType !== record.associationType));
        if (subjectDuplicate) {
          const strongConflict = subjectDuplicate.lifecycle === 'STRONG' && record.lifecycle === 'STRONG';
          throw new SchemaRegistryError(409, strongConflict ? 40905 : 40904,
            `${strongConflict ? 'A strong association already exists' : 'An association already exists'} for subject '${record.subject}'`);
        }
        if (current) {state.associations.splice(state.associations.indexOf(current), 1, record);}
        else {state.associations.push(record);}
      }
      return associationResponse(state.associations.filter((association) =>
        association.resourceId === resourceId && association.resourceType === resourceType), resource, registeredSchemas);
    });
  }

  private queueCascadeDelete(subject: string): void {
    this.cascadeDeleteQueue = this.cascadeDeleteQueue
      .then(() => this.cascadeDeleteSubject(subject))
      .catch(() => undefined);
  }

  private async cascadeDeleteSubject(subject: string): Promise<void> {
    await this.deleteSubject(subject, { cascadeLifecycle: true });
    await this.deleteSubject(subject, { cascadeLifecycle: true, permanent: true });
  }

  async listSubjects(includeDeleted = false, context?: string, options: { deletedOnly?: boolean; subjectPrefix?: string } = {}): Promise<string[]> {
    return this.store.read((state) => Object.keys(state.subjects).filter((subject) => {
      if (context !== undefined && contextForSubject(subject) !== normalizeContextName(context)) {return false;}
      if (options.subjectPrefix !== undefined && !subject.startsWith(options.subjectPrefix)) {return false;}
      const versions = state.subjects[subject] ?? [];
      if (options.deletedOnly) {return versions.length > 0 && versions.every((version) => version.deleted);}
      return includeDeleted ? versions.length > 0 : versions.some((version) => !version.deleted);
    }).sort());
  }

  async listContexts(contextPrefix?: string): Promise<string[]> {
    return this.store.read((state) => [...new Set(Object.keys(state.contexts)
      .filter((context) => state.contexts[context])
      .map(displayContextName))]
      .filter((context) => contextPrefix === undefined || context.startsWith(contextPrefix))
      .sort());
  }

  async deleteContext(contextName: string): Promise<void> {
    const context = normalizeContextName(contextName);
    if (context === '.') {return;}
    await this.store.transact((state) => {
      if (Object.keys(state.subjects).some((subject) => contextForSubject(subject) === context)) {
        throw contextNotEmpty(context);
      }
      delete state.contexts[context];
      delete state.nextSchemaIds[context];
      delete state.contextModes[context];
      for (const subject of Object.keys(state.subjectConfigs)) {
        if (contextForSubject(subject) === context) {delete state.subjectConfigs[subject];}
      }
      for (const subject of Object.keys(state.subjectModes)) {
        if (contextForSubject(subject) === context) {delete state.subjectModes[subject];}
      }
      this.removeOrphanSchemas(state);
    });
  }

  async listVersions(subject: string, options: RegistryVersionOptions = {}): Promise<number[]> {
    return this.store.read((state) => {
      const versions = state.subjects[subject];
      if (!versions || versions.length === 0) {throw subjectNotFound(subject);}
      return versions
        .filter((version) => options.deletedAsNegative || options.deletedOnly
          ? options.deletedAsNegative || version.deleted
          : options.includeDeleted || !version.deleted)
        .map((version) => options.deletedAsNegative && version.deleted ? -version.version : version.version);
    });
  }

  async getVersion(subject: string, version: number | string, options: RegistryVersionOptions = {}): Promise<SchemaVersionResponse> {
    return this.store.read((state) => {
      const history = state.subjects[subject];
      if (!history || history.length === 0) {throw subjectNotFound(subject);}
      const number = versionNumber(version);
      const candidates = options.includeDeleted ? history : history.filter((entry) => !entry.deleted);
      const selected = number === undefined ? candidates.at(-1) : candidates.find((entry) => entry.version === number);
      if (!selected) {throw versionNotFound(subject, version);}
      return this.versionResponse(state as RegistryState, selected, options.includeDeleted, options);
    });
  }

  async getProvenance(subject: string, request: SchemaProvenanceRequest): Promise<SchemaProvenance> {
    return getRegistryProvenance({
      store: this.store,
      provider: (type) => this.provider(type),
      resolveReferences: (state, references, context) => this.resolveReferences(state, references, context),
      provenanceInteriorMaxVersions: this.provenanceInteriorMaxVersions,
      logicalChecks: this.logicalChecks,
    }, subject, request);
  }

  async getLatestWithMetadata(subject: string, metadata: Readonly<Record<string, string>> = {},
    includeDeleted = false, format?: string): Promise<SchemaVersionResponse> {
    return this.store.read((state) => {
      const history = state.subjects[subject];
      if (!history || history.length === 0) {throw subjectNotFound(subject);}
      const matching = [...history].reverse().find((version) => {
        if (version.deleted && !includeDeleted) {return false;}
        const schema = state.schemas[schemaStoreKey(version.context, version.id)];
        if (!schema) {return false;}
        const effective = mergeMetadata(schema.metadata, version.metadata)?.properties ?? {};
        return Object.entries(metadata).every(([key, value]) => effective[key] === value);
      });
      if (!matching) {throw schemaNotFound();}
      return this.versionResponse(state as RegistryState, matching, includeDeleted,
        format === undefined ? {} : { format });
    });
  }

  async getSchema(id: number, subject?: string, options: RegistrySchemaLookupOptions = {}): Promise<RegistrySchema> {
    return this.store.read((state) => {
      const context = subject === undefined ? '.' : contextForSubject(subject);
      const schema = state.schemas[schemaStoreKey(context, id)];
      if (!schema) {throw schemaNotFound();}
      const subjectVersion = subject === undefined
        ? undefined
        : liveVersions(state as RegistryState, subject).filter((version) => version.id === id).at(-1);
      if (subject !== undefined && !subjectVersion) {
        throw schemaNotFound();
      }
      const withTags = this.schemaWithTags(state as RegistryState, schema);
      const schemaTags = this.filterSchemaTags(withTags.schemaTags, options.findTags);
      const result = {
        ...withTags,
        ...(subjectVersion ? { subject: subjectVersion.subject, version: subjectVersion.version } : {}),
        ...(options.fetchMaxId ? { maxId: Math.max(0, (state.nextSchemaIds[context] ?? 1) - 1) } : {}),
        schema: this.formatSchema(state as RegistryState, schema, options.format),
        references: this.referencesForFormat(withTags.references, subjectVersion?.subject ?? subject, options.referenceFormat),
      };
      delete result.schemaTags;
      return { ...result, ...(schemaTags?.length ? { schemaTags } : {}) };
    });
  }

  async getSchemaByGuid(guid: string, options: Pick<RegistrySchemaLookupOptions, 'format'> = {}): Promise<RegistrySchema> {
    return this.store.read((state) => {
      const schema = Object.values(state.schemas).find((entry) => entry.guid === guid);
      if (!schema) {throw schemaNotFound();}
      const withTags = this.schemaWithTags(state as RegistryState, schema);
      return { ...withTags, schema: this.formatSchema(state as RegistryState, schema, options.format) };
    });
  }

  async getIdsByGuid(guid: string): Promise<Array<{ context: string; id: number }>> {
    return this.store.read((state) => {
      const matches = Object.values(state.schemas).filter((entry) => entry.guid === guid);
      if (matches.length === 0) {throw schemaNotFound();}
      return matches.map(({ context, id }) => ({ context: displayContextName(context), id }))
        .sort((a, b) => a.context.localeCompare(b.context) || a.id - b.id);
    });
  }

  async getSubjectsById(id: number, includeDeleted = false, subject?: string): Promise<string[]> {
    const versions = await this.getVersionsById(id, includeDeleted, subject);
    return [...new Set(versions.map((version) => version.subject))].sort((left, right) => left.localeCompare(right));
  }

  async getVersionsById(id: number, includeDeleted = false, subject?: string): Promise<Array<{ subject: string; version: number }>> {
    return this.store.read((state) => {
      const context = subject === undefined ? '.' : contextForSubject(subject);
      if (!state.schemas[schemaStoreKey(context, id)]) {throw schemaNotFound();}
      const result: Array<{ subject: string; version: number }> = [];
      for (const [subjectName, versions] of Object.entries(state.subjects)) {
        if (contextForSubject(subjectName) !== context) {continue;}
        for (const version of versions) {
          if (version.id === id && (includeDeleted || !version.deleted)) {
            result.push({ subject: version.subject, version: version.version });
          }
        }
      }
      return result.sort((a, b) => a.subject.localeCompare(b.subject) || a.version - b.version);
    });
  }

  async getReferencedBy(subject: string, version: number | string, includeDeleted = false): Promise<number[]> {
    const latest = version === 'latest' || version === '-1' || version === -1;
    const target = await this.getVersion(subject, version, {
      includeDeleted: latest ? includeDeleted : true,
    });
    return this.store.read((state) => {
      const ids = new Set<number>();
      for (const schema of Object.values(state.schemas)) {
        if (schema.references.some((reference) =>
          qualifySubjectWithContext(schema.context, reference.subject) === subject && reference.version === target.version)) {
          const hasActiveVersion = Object.values(state.subjects).some((versions) =>
            versions.some((entry) => entry.context === schema.context && entry.id === schema.id && !entry.deleted));
          if (!includeDeleted && !hasActiveVersion) {continue;}
          ids.add(schema.id);
        }
      }
      return [...ids].sort((a, b) => a - b);
    });
  }

  async deleteSubject(subject: string, options: DeleteSubjectOptions = {}): Promise<number[]> {
    return this.store.transact((state) => {
      const history = state.subjects[subject];
      if (!history || history.length === 0) {throw subjectNotFound(subject);}
      const associations = state.associations.filter((association) => association.subject === subject);
      const frozenAssociation = associations.find((association) => association.frozen);
      if (frozenAssociation && !options.cascadeLifecycle) {
        throw new SchemaRegistryError(409, 40908, `The association of type '${frozenAssociation.associationType}' is frozen for subject '${subject}'`);
      }
      this.assertNoReferences(state, subject, options.permanent ? history : history.filter((version) => !version.deleted));
      if (!options.permanent) {
        const removed = history.filter((version) => !version.deleted).map((version) => version.version);
        for (const version of history) {version.deleted = true;}
        state.deletedSubjects[subject] = true;
        if (options.cascadeLifecycle || associations.length > 0) {
          state.associations = state.associations.filter((association) => association.subject !== subject);
        }
        return removed;
      }
      if (history.some((version) => !version.deleted)) {
        throw new SchemaRegistryError(422, 42207, `Subject '${subject}' must be soft-deleted before permanent deletion`);
      }
      const removed = history.map((version) => version.version);
      delete state.subjects[subject];
      delete state.deletedSubjects[subject];
      delete state.subjectConfigs[subject];
      delete state.subjectModes[subject];
      state.associations = state.associations.filter((association) => association.subject !== subject);
      this.removeOrphanSchemas(state);
      return removed;
    });
  }

  async deleteVersion(subject: string, version: number | string, options: DeleteVersionOptions = {}): Promise<number> {
    return this.store.transact((state) => {
      const history = state.subjects[subject];
      if (!history || history.length === 0) {throw subjectNotFound(subject);}
      const number = versionNumber(version);
      if (number === undefined && options.permanent) {
        throw invalidVersion('A specific version is required for permanent deletion');
      }
      const selected = number === undefined
        ? history.filter((entry) => !entry.deleted).at(-1)
        : history.find((entry) => entry.version === number && (options.permanent ? entry.deleted : !entry.deleted));
      if (!selected) {throw versionNotFound(subject, version);}
      this.assertNoReferences(state, subject, [selected]);
      if (options.permanent) {
        if (!selected.deleted) {
          throw new SchemaRegistryError(422, 42207, `Version ${selected.version} must be soft-deleted before permanent deletion`);
        }
      } else {
        selected.deleted = true;
        if (!history.some((entry) => !entry.deleted)) {state.deletedSubjects[subject] = true;}
        return selected.version;
      }
      const deleted = history.find((entry) => entry.version === selected.version);
      if (deleted) {history.splice(history.indexOf(deleted), 1);}
      if (history.length === 0) {delete state.subjects[subject];}
      this.removeOrphanSchemas(state);
      return selected.version;
    });
  }

  async checkCompatibility(subject: string, request: RegisterSchemaRequest, options: CompatibilityCheckOptions = {}): Promise<CompatibilityResult> {
    const schemaType = asSchemaType(request.schemaType);
    const provider = this.provider(schemaType);
    const references = this.validateReferences(request.references ?? []);
    return this.store.read((state) => {
      const config = effectiveConfigInScope(state, subject);
      const parsed = parseSchemaSource(provider, request.schema,
        options.normalize ?? config.normalize ?? false,
        this.resolveReferences(state as RegistryState, references, contextForSubject(subject)), config.validateNewSchemas ?? true, subject);
      provider.validate?.(parsed, config.validateFields ?? false);
      const candidateMetadata = mergeMetadata(
        mergeMetadata(config.defaultMetadata, request.metadata),
        config.overrideMetadata,
      );
      const history = state.subjects[subject] ?? [];
      let versions = versionsToCheck(config.compatibilityLevel, history);
      if (options.version !== undefined) {
        const selectedNumber = versionNumber(options.version);
        const selected = selectedNumber === undefined
          ? history.filter((entry) => !entry.deleted).at(-1)
          : history.find((entry) => entry.version === selectedNumber && !entry.deleted);
        if (!selected) {throw versionNotFound(subject, options.version);}
        versions = [selected];
      }
      return this.checkAgainstVersions(state as RegistryState, subject, parsed, schemaType,
        config.compatibilityLevel, versions, provider, config.compatibilityGroup, candidateMetadata,
        config.compatibilityPolicy, config.validateFields ?? false);
    });
  }

  async getConfig(subject?: string, options: GetConfigOptions = {}): Promise<RegistryConfig> {
    return this.store.read((state) => {
      return options.defaultToGlobal
        ? effectiveConfigInScope(state, subject)
        : exactConfigInScope(state, subject);
    });
  }

  async putConfig(config: Partial<RegistryConfig>, subject?: string): Promise<RegistryConfig> {
    for (const ruleSet of [config.defaultRuleSet, config.overrideRuleSet]) {
      validateRuleSet(ruleSet);
    }
    return this.store.transact((state) => {
      const update = { ...config };
      if (update.defaultMetadata !== undefined) {
        const normalizedMetadata = normalizeMetadata(update.defaultMetadata);
        if (normalizedMetadata) {update.defaultMetadata = normalizedMetadata;}
      }
      if (update.overrideMetadata !== undefined) {
        const normalizedMetadata = normalizeMetadata(update.overrideMetadata);
        if (normalizedMetadata) {update.overrideMetadata = normalizedMetadata;}
      }
      if (update.defaultRuleSet !== undefined) {
        const normalizedRuleSet = normalizeRuleSet(update.defaultRuleSet);
        if (normalizedRuleSet) {update.defaultRuleSet = normalizedRuleSet;}
      }
      if (update.overrideRuleSet !== undefined) {
        const normalizedRuleSet = normalizeRuleSet(update.overrideRuleSet);
        if (normalizedRuleSet) {update.overrideRuleSet = normalizedRuleSet;}
      }
      if (update.compatibilityLevel !== undefined) {update.compatibilityLevel = asCompatibility(update.compatibilityLevel);}
      if (update.compatibilityPolicy !== undefined && !compatibilityPolicies.includes(update.compatibilityPolicy)) {
        throw new SchemaRegistryError(422, 42206, `Invalid compatibility policy '${update.compatibilityPolicy}'`);
      }
      const scopeSubject = normalizeConfigScopeSubject(subject);
      const effectiveConfig = { ...effectiveConfigInScope(state, scopeSubject), ...update };
      if (effectiveConfig.compatibilityPolicy === 'LOGICAL' &&
        !(effectiveConfig.compatibilityLevel.startsWith('BACKWARD') ||
          effectiveConfig.compatibilityLevel.startsWith('FULL'))) {
        throw new SchemaRegistryError(422, 42206,
          `compatibilityLevel='${effectiveConfig.compatibilityLevel}' doesn't work with compatibilityPolicy='LOGICAL'. Use BACKWARD or FULL.`);
      }
      if (scopeSubject === undefined) {
        state.globalConfig = { ...state.globalConfig, ...update };
        state.globalConfigExplicit = true;
        return state.globalConfig;
      }
      state.subjectConfigs[scopeSubject] = { ...state.subjectConfigs[scopeSubject], ...update };
      return { compatibilityLevel: defaultCompatibilityLevel, ...state.subjectConfigs[scopeSubject] };
    });
  }

  async deleteConfig(subject?: string): Promise<string> {
    return this.store.transact((state) => {
      const scopeSubject = normalizeConfigScopeSubject(subject);
      if (scopeSubject === undefined) {
        const previous = state.globalConfig.compatibilityLevel;
        state.globalConfig = { compatibilityLevel: 'BACKWARD' };
        state.globalConfigExplicit = false;
        return previous;
      }
      if (!state.subjectConfigs[scopeSubject]) {throw configNotFound(subject);}
      const previous = state.subjectConfigs[scopeSubject].compatibilityLevel ?? defaultCompatibilityLevel;
      delete state.subjectConfigs[scopeSubject];
      return previous;
    });
  }

  async getMode(subject?: string, defaultToGlobal = false): Promise<RegistryMode> {
    return this.store.read((state) => {
      if (subject === undefined) {return state.globalMode;}
      const mode = state.subjectModes[subject];
      if (mode) {return mode;}
      const context = contextForSubject(subject);
      const contextMode = state.contextModes[context];
      if (contextMode && isContextName(subject)) {return contextMode;}
      if (defaultToGlobal) {return contextMode ?? state.globalMode;}
      throw modeNotFound(subject);
    });
  }

  async putMode(mode: RegistryMode, subject?: string, options: { force?: boolean } = {}): Promise<RegistryMode> {
    const validMode = asMode(mode);
    if (!this.modeMutability) {throw new SchemaRegistryError(422, 42205, 'Mode changes are not allowed');}
    const globalContext = subject !== undefined && isContextName(subject) &&
      normalizeContextName(subject) === ':.__GLOBAL:';
    if (validMode === 'FORWARD' && subject !== undefined && !globalContext) {
      throw new SchemaRegistryError(422, 42204, 'Forward mode is only supported at the global level');
    }
    return this.store.transact((state) => {
      let currentMode: RegistryMode | undefined;
      if (subject === undefined) {
        currentMode = state.globalMode;
      } else if (isContextName(subject)) {
        currentMode = state.contextModes[contextForSubject(subject)];
      } else {
        currentMode = this.modeForSubject(state, subject);
      }
      if (validMode === 'IMPORT' && currentMode !== 'IMPORT' && !options.force) {
        let matchingSubjects: string[];
        if (subject === undefined) {
          matchingSubjects = Object.keys(state.subjects);
        } else if (isContextName(subject)) {
          matchingSubjects = Object.keys(state.subjects)
            .filter((name) => contextForSubject(name) === subject);
        } else {
          matchingSubjects = [subject];
        }
        if (matchingSubjects.some((name) => liveVersions(state, name).length > 0)) {
          throw new SchemaRegistryError(422, 42205, 'Cannot import since found existing subjects');
        }
        for (const name of matchingSubjects) {
          const history = state.subjects[name] ?? [];
          this.assertNoReferences(state, name, history);
          if (history.length > 0) {delete state.subjects[name];}
          delete state.deletedSubjects[name];
        }
        this.removeOrphanSchemas(state);
      }
      if (subject === undefined) {state.globalMode = validMode;}
      else if (isContextName(subject)) {
        const context = contextForSubject(subject);
        state.contextModes[context] = validMode;
        state.contexts[context] = true;
      }
      else {state.subjectModes[subject] = validMode;}
      return validMode;
    });
  }

  async deleteMode(subject?: string, recursive = false): Promise<RegistryMode | undefined> {
    if (!this.modeMutability) {throw new SchemaRegistryError(422, 42205, 'Mode changes are not allowed');}
    return this.store.transact((state) => {
      if (subject === undefined) {
        const previous = state.globalMode;
        state.globalMode = 'READWRITE';
        if (recursive) {
          delete state.contextModes['.'];
          for (const name of Object.keys(state.subjectModes)) {
            if (contextForSubject(name) === '.') {delete state.subjectModes[name];}
          }
        }
        return previous;
      }
      if (isContextName(subject)) {
        const context = contextForSubject(subject);
        const previous = state.contextModes[context];
        if (recursive) {
          for (const name of Object.keys(state.subjectModes)) {
            if (contextForSubject(name) === context) {delete state.subjectModes[name];}
          }
        }
        delete state.contextModes[context];
        if (previous === undefined && !recursive) {throw modeNotFound(subject);}
        return previous;
      }
      const previous = state.subjectModes[subject];
      if (previous === undefined) {throw modeNotFound(subject);}
      delete state.subjectModes[subject];
      return previous;
    });
  }

  async listSchemas(options: {
    subject?: string;
    subjectPrefix?: string;
    includeDeleted?: boolean;
    deletedOnly?: boolean;
    latestOnly?: boolean;
    aliases?: boolean;
    ruleType?: string;
    resourceType?: string;
    associationTypes?: readonly string[];
    lifecycles?: readonly ('NONE' | AssociationLifecycle)[];
  } = {}): Promise<SchemaVersionResponse[]> {
    return this.store.read((state) => {
      const aliasesBySubject = new Map<string, string[]>();
      if (options.aliases && options.subject === undefined) {
        for (const [aliasSubject, config] of Object.entries(state.subjectConfigs)) {
          if (options.subjectPrefix !== undefined && !aliasSubject.startsWith(options.subjectPrefix)) {continue;}
          if (!config.alias) {continue;}
          const target = qualifyAliasWithParent(aliasSubject, config.alias);
          const aliases = aliasesBySubject.get(target) ?? [];
          aliases.push(aliasSubject);
          aliasesBySubject.set(target, aliases);
        }
      }
      const subjects = options.subject !== undefined ? [options.subject] : [...new Set([
        ...Object.keys(state.subjects).filter((subject) =>
          options.subjectPrefix === undefined || subject.startsWith(options.subjectPrefix)),
        ...aliasesBySubject.keys(),
      ])];
      const result: SchemaVersionResponse[] = [];
      for (const subject of subjects.sort()) {
        const versions = state.subjects[subject] ?? [];
        const current = options.latestOnly
          ? [versions.filter((version) => options.deletedOnly ? version.deleted : options.includeDeleted || !version.deleted)
            .at(-1)].filter((x): x is SubjectVersion => x !== undefined)
          : versions.filter((version) => options.deletedOnly ? version.deleted : options.includeDeleted || !version.deleted);
        for (const version of current) {
          const schema = state.schemas[schemaStoreKey(version.context, version.id)];
          if (options.ruleType && !hasRuleType(
            mergeRuleSets(schema?.ruleSet, version.ruleSet), options.ruleType)) {continue;}
          const associations = matchingSchemaAssociations(state, subject, options);
          if (associations === null) {continue;}
          const response = this.versionResponse(state as RegistryState, version, options.includeDeleted);
          const aliases = aliasesBySubject.get(subject);
          result.push({
            ...response,
            ...(aliases?.length ? { aliases: [...new Set(aliases)].sort() } : {}),
            ...(associations ? { associations: associations.map(toAssociation) } : {}),
          });
        }
      }
      return result;
    });
  }

  async listSchemaTypes(): Promise<SchemaType[]> {
    return [...this.providers.keys()].sort();
  }

  async getClusterMetadata(): Promise<{
    id: string;
    scope: { path: readonly string[]; clusters: Record<string, string> };
  }> {
    const kafkaClusterId = this.serverMetadata.kafkaClusterId ??
      process.env.SCHEMA_REGISTRY_KAFKA_CLUSTER_ID ?? await this.store.getKafkaClusterId?.() ?? '';
    const schemaRegistryClusterId = this.serverMetadata.schemaRegistryClusterId ??
      process.env.SCHEMA_REGISTRY_CLUSTER_ID ?? 'schema-registry';
    return {
      id: '',
      scope: {
        path: [],
        clusters: {
          'kafka-cluster': kafkaClusterId,
          'schema-registry-cluster': schemaRegistryClusterId,
        },
      },
    };
  }

  getServerVersion(): { version: string; commitId: string } {
    return {
      version: this.serverMetadata.version ?? process.env.SCHEMA_REGISTRY_VERSION ?? '0.1.0',
      commitId: this.serverMetadata.commitId ?? process.env.SCHEMA_REGISTRY_COMMIT_ID ?? 'unknown',
    };
  }

  getDeployment(): { attributes: readonly string[] } {
    const attributes = this.serverMetadata.deploymentAttributes ??
      (process.env.SCHEMA_REGISTRY_DEPLOYMENT_ATTRIBUTES ?? '').split(',').map((value) => value.trim()).filter(Boolean);
    return { attributes: [...attributes] };
  }

  async close(): Promise<void> {
    await this.store.close();
  }

  private assertReferenceAssociations(state: RegistryState, references: readonly SchemaReference[], context: string): void {
  for (const reference of references) {
    const referencedSubject = qualifySubjectWithContext(context, reference.subject);
    if (state.associations.some((association) => association.subject === referencedSubject &&
      association.lifecycle === 'STRONG')) {
      throw new SchemaRegistryError(422, 42205,
        `Subject '${reference.subject}' has a strong association and cannot be referenced`);
    }
  }
  }

  private propagatedTags(state: RegistryState, subject: string, schemaType: SchemaType, provider: SchemaProvider,
    normalize: boolean, request: RegisterSchemaRequest): readonly SchemaTags[] {
  let propagatedTags: readonly SchemaTags[] = [];
  if (request.propagateSchemaTags) {
    const previousVersion = liveVersions(state, subject).at(-1);
    if (previousVersion) {
      const previousSchema = state.schemas[schemaStoreKey(previousVersion.context, previousVersion.id)];
      if (previousSchema?.schemaType === schemaType) {
        const previousTags = previousSchema.schemaTags ?? provider.parse(
          previousSchema.schema,
          normalize,
          this.resolveReferences(state, previousSchema.references, previousSchema.context),
          false,
        ).schemaTags ?? [];
        propagatedTags = previousTags;
      }
    }
  }
    return propagatedTags;
  }

  private provider(schemaType: SchemaType): SchemaProvider {
    const provider = this.providers.get(schemaType);
    if (!provider) {throw new SchemaRegistryError(422, 42201, `Schema type '${schemaType}' is not available`);}
    return provider;
  }

  private versionResponse(state: RegistryState, version: SubjectVersion,
    includeDeleted = false, options: Pick<RegistryVersionOptions, 'format' | 'referenceFormat' | 'findTags'> = {}): SchemaVersionResponse {
    const response = toResponse(state, version, includeDeleted);
    const schema = state.schemas[schemaStoreKey(version.context, version.id)];
    if (!schema) {return response;}
    const allTags = response.schemaTags?.length ? response.schemaTags : this.schemaTagsFor(state, schema);
    const schemaTags = this.filterSchemaTags(allTags, options.findTags);
    const result = {
      ...response,
      schema: this.formatSchema(state, schema, options.format),
      references: this.referencesForFormat(response.references, version.subject, options.referenceFormat),
    };
    delete result.schemaTags;
    return { ...result, ...(schemaTags?.length ? { schemaTags } : {}) };
  }

  private filterSchemaTags(schemaTags: readonly SchemaTags[] | undefined,
    requestedTags: readonly string[] | undefined): readonly SchemaTags[] | undefined {
    if (!schemaTags || requestedTags === undefined || requestedTags.length === 0) {return schemaTags;}
    const requested = new Set(requestedTags);
    return schemaTags.filter((entry) => requested.has('*') || entry.tags.some((tag) => requested.has(tag)));
  }

  private formatSchema(state: RegistryState, schema: RegistrySchema, format: string | undefined): string {
    if (!format?.trim()) {return schema.schema;}
    const provider = this.provider(schema.schemaType);
    const parsed = provider.parse(schema.schema, false,
      this.resolveReferences(state, schema.references, schema.context), false);
    return provider.formatSchema?.(parsed, format) ?? parsed.canonical;
  }

  private referencesForFormat(references: readonly SchemaReference[], subject: string | undefined,
    referenceFormat: string | undefined): readonly SchemaReference[] {
    if (referenceFormat !== 'qualified' || subject === undefined) {return references;}
    const context = contextForSubject(subject);
    if (context === '.') {return references;}
    return references.map((reference) => ({
      ...reference,
      subject: qualifySubjectWithContext(context, reference.subject),
    }));
  }

  private schemaWithTags(state: RegistryState, schema: RegistrySchema): RegistrySchema {
    if (schema.schemaTags?.length) {return schema;}
    const schemaTags = this.schemaTagsFor(state, schema);
    return schemaTags?.length ? { ...schema, schemaTags } : schema;
  }

  private schemaTagsFor(state: RegistryState, schema: RegistrySchema): readonly SchemaTags[] | undefined {
    const cacheKey = JSON.stringify([schema.context, schema.id, schema.guid]);
    let schemaTags = this.schemaTagsCache.get(cacheKey);
    if (!schemaTags) {
      try {
        schemaTags = this.provider(schema.schemaType).parse(
          schema.schema,
          false,
          this.resolveReferences(state, schema.references, schema.context),
        ).schemaTags ?? [];
      } catch {
        schemaTags = [];
      }
      this.schemaTagsCache.set(cacheKey, schemaTags);
    }
    return schemaTags.length > 0 ? schemaTags : undefined;
  }

  private modeForSubject(state: RegistryState, subject: string): RegistryMode {
    return state.subjectModes[subject] ?? state.contextModes[contextForSubject(subject)] ?? state.globalMode;
  }

  private validateSubject(subject: string): void {
    if (!subject || subject.length > 512 || hasSubjectControlCharacter(subject)) {
      throw new SchemaRegistryError(422, 42203, 'Invalid subject name');
    }
  }

  private validateReferences(references: readonly SchemaReference[]): SchemaReference[] {
    if (!Array.isArray(references)) {throw new SchemaRegistryError(422, 42206, 'references must be an array');}
    const seen = new Set<string>();
    return references.map((reference) => {
      if (!reference || typeof reference.name !== 'string' || !reference.name ||
        typeof reference.subject !== 'string' || !reference.subject ||
        !Number.isSafeInteger(reference.version) || reference.version < -1 || reference.version === 0 || reference.version > 0x7fff_ffff) {
        throw new SchemaRegistryError(422, 42206, 'Invalid schema reference');
      }
      if (seen.has(reference.name)) {throw new SchemaRegistryError(422, 42206, `Duplicate reference '${reference.name}'`);}
      seen.add(reference.name);
      return { name: reference.name, subject: reference.subject, version: reference.version };
    });
  }

  private resolvedAvroMatcher(state: Readonly<RegistryState>, parsed: ParsedSchema, provider: SchemaProvider,
    references: readonly SchemaReference[]): ResolvedSchemaMatcher | undefined {
    const format = provider.formatSchema?.bind(provider);
    if (parsed.schemaType !== 'AVRO' || references.length || !format) {return undefined;}
    let candidateCanonical: string | undefined;
    return (schema) => {
      candidateCanonical ??= provider.parse(format(parsed, 'RESOLVED'), true, [], false).canonical;
      const previous = provider.parse(schema.canonicalSchema, false,
        this.resolveReferences(state as RegistryState, schema.references, schema.context), false);
      const previousCanonical = provider.parse(format(previous, 'RESOLVED'), true, [], false).canonical;
      return candidateCanonical === previousCanonical;
    };
  }

  private resolveReferences(state: RegistryState, references: readonly SchemaReference[], parentContext = '.',
    ancestors = new Set<string>(), includeDeleted = true): ResolvedSchemaReference[] {
    return references.map((reference) => {
      const referencedSubject = qualifySubjectWithContext(parentContext, reference.subject);
      const versions = state.subjects[referencedSubject] ?? [];
      const target = reference.version === -1
        ? versions.filter((version) => !version.deleted).at(-1)
        : versions.find((version) => version.version === reference.version && (includeDeleted || !version.deleted));
      if (!target) {throw new SchemaRegistryError(422, 42206,
        `Reference '${reference.name}' points to missing subject '${reference.subject}' version ${reference.version}`);}
      const schema = state.schemas[schemaStoreKey(target.context, target.id)];
      if (!schema) {throw new SchemaRegistryError(422, 42206,
        `Reference '${reference.name}' points to missing schema id ${target.id}`);}
      const key = `${target.context}\0${target.id}`;
      if (ancestors.has(key)) {throw invalidSchema(`Cyclic schema reference '${reference.name}'`);}
      const nextAncestors = new Set(ancestors).add(key);
      return {
        ...reference,
        version: target.version,
        schemaType: schema.schemaType,
        schema: schema.schema,
        references: this.resolveReferences(state, schema.references, schema.context, nextAncestors, includeDeleted),
      };
    });
  }

  private assertNoReferences(state: RegistryState, subject: string, versions: readonly SubjectVersion[]): void {
    const versionNumbers = new Set(versions.map((version) => version.version));
    if (versionNumbers.size === 0) {return;}
    const activeSchemas = new Set(Object.values(state.subjects).flatMap((history) =>
      history.filter((version) => !version.deleted).map((version) => schemaStoreKey(version.context, version.id))));
    for (const [key, schema] of Object.entries(state.schemas)) {
      if (!activeSchemas.has(key)) {continue;}
      const reference = schema.references.find((entry) =>
        qualifySubjectWithContext(schema.context, entry.subject) === subject && versionNumbers.has(entry.version));
      if (reference) {
        throw new SchemaRegistryError(422, 42206,
          `Subject '${subject}' version ${reference.version} is referenced by schema id ${schema.id}`);
      }
    }
  }

  private checkAgainstVersions(
    state: RegistryState,
    subject: string,
    candidate: ParsedSchema,
    schemaType: SchemaType,
    level: CompatibilityLevel,
    versions: readonly SubjectVersion[],
    provider: SchemaProvider,
    compatibilityGroup?: string,
    candidateMetadata?: SchemaMetadata,
    compatibilityPolicy: CompatibilityPolicy = 'STRICT',
    validateFields = false,
  ): CompatibilityResult {
    return checkRegistryCompatibility({
      resolveReferences: (current, references, context) => this.resolveReferences(current, references, context),
      logicalChecks: this.logicalChecks,
    }, state, candidate, schemaType, level, versions, provider, compatibilityGroup,
    candidateMetadata, compatibilityPolicy, validateFields);
  }

  private removeOrphanSchemas(state: RegistryState): void {
    const used = new Set<string>();
    for (const versions of Object.values(state.subjects)) {
      for (const version of versions) {used.add(schemaStoreKey(version.context, version.id));}
    }
    const pending = [...used];
    while (pending.length > 0) {
      const key = pending.pop();
      if (key === undefined) {continue;}
      const schema = state.schemas[key];
      if (!schema) {continue;}
      for (const reference of schema.references) {
        const version = state.subjects[reference.subject]?.find((entry) => entry.version === reference.version);
        if (!version) {continue;}
        const referencedKey = schemaStoreKey(version.context, version.id);
        if (!used.has(referencedKey)) {
          used.add(referencedKey);
          pending.push(referencedKey);
        }
      }
    }
    for (const [key, schema] of Object.entries(state.schemas)) {
      if (used.has(key)) {continue;}
      delete state.schemas[key];
      delete state.fingerprints[fingerprintStoreKey(schema.context, schema.fingerprint)];
    }
  }
}
