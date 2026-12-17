import { Buffer } from 'node:buffer';
import { SchemaRegistryError } from './domain/errors.js';
import type {
  Association,
  AssociationBatchGetRequest,
  AssociationBatchRequest,
  AssociationBatchResponse,
  AssociationCreateOrUpdateRequest,
  AssociationResponse,
  CompatibilityLevel,
  CompatibilityResult,
  RegisterSchemaRequest,
  RegisterSchemaResponse,
  RegistryConfig,
  RegistryMode,
  SchemaMetadata,
  SchemaProvenance,
  SchemaProvenanceRequest,
  SchemaReference,
  SchemaTags,
  SchemaRuleSet,
  SchemaType,
  SchemaVersionResponse,
  TagSchemaRequest,
} from './domain/types.js';

export interface SchemaRegistryClientOptions {
  baseUrl: string;
  headers?: Readonly<Record<string, string>>;
  basicAuth?: { username: string; password: string };
  bearerToken?: string;
  fetch?: typeof fetch;
}

export interface SchemaLookupResponse {
  schema: string;
  subject?: string;
  version?: number;
  schemaType?: SchemaType;
  references?: readonly SchemaReference[];
  metadata?: SchemaMetadata;
  ruleSet?: SchemaRuleSet;
  schemaTags?: readonly SchemaTags[];
  maxId?: number;
  guid?: string;
}

export interface SchemaRegistryClusterMetadata {
  id: string;
  scope: { path: readonly string[]; clusters: Readonly<Record<string, string>> };
}

export interface SchemaRegistryServerVersion {
  version: string;
  commitId: string;
}

export interface SchemaRegistryDeployment {
  attributes: readonly string[];
}

export interface AssociationListOptions extends SchemaRegistryClientListOptions {
  resourceType?: string;
  associationType?: string | readonly string[];
  lifecycle?: 'STRONG' | 'WEAK';
}

export interface SchemaRegistryClientListOptions {
  offset?: number;
  limit?: number;
  deleted?: boolean;
  deletedOnly?: boolean;
  subjectPrefix?: string;
}

export class SchemaRegistryClient {
  private readonly baseUrl: URL;
  private readonly headers: Readonly<Record<string, string>>;
  private readonly fetchImpl: typeof fetch;

  constructor(options: SchemaRegistryClientOptions) {
    this.baseUrl = new URL(options.baseUrl.endsWith('/') ? options.baseUrl : `${options.baseUrl}/`);
    let authorization: string | undefined;
    if (options.bearerToken) {
      authorization = `Bearer ${options.bearerToken}`;
    } else if (options.basicAuth) {
      authorization = `Basic ${Buffer.from(`${options.basicAuth.username}:${options.basicAuth.password}`).toString('base64')}`;
    }
    this.headers = {
      Accept: 'application/vnd.schemaregistry.v1+json, application/json',
      ...(authorization ? { Authorization: authorization } : {}),
      ...options.headers,
    };
    this.fetchImpl = options.fetch ?? fetch;
  }

  async listSubjects(options: SchemaRegistryClientListOptions = {}): Promise<string[]> {
    return this.request('GET', '/subjects', undefined, options);
  }

  async getClusterMetadata(): Promise<SchemaRegistryClusterMetadata> {
    return this.request('GET', '/v1/metadata/id');
  }

  async getServerVersion(): Promise<SchemaRegistryServerVersion> {
    return this.request('GET', '/v1/metadata/version');
  }

  async getDeployment(): Promise<SchemaRegistryDeployment> {
    return this.request('GET', '/v1/metadata/deployment');
  }

  async getAssociationsBySubject(subject: string, options: AssociationListOptions = {}): Promise<Association[]> {
    return this.request('GET', `/associations/subjects/${segment(subject)}`, undefined, options);
  }

  async getAssociationsByResourceId(resourceId: string, options: AssociationListOptions = {}): Promise<Association[]> {
    return this.request('GET', `/associations/resources/${segment(resourceId)}`, undefined, options);
  }

  async getAssociationsByResourceName(resourceNamespace: string, resourceName: string,
    options: AssociationListOptions = {}): Promise<Association[]> {
    return this.request('GET', `/associations/resources/${segment(resourceNamespace)}/${segment(resourceName)}`, undefined, options);
  }

  async createAssociation(request: AssociationCreateOrUpdateRequest, dryRun = false,
    context?: string): Promise<AssociationResponse> {
    return this.request('POST', '/associations', request, { dryRun, context });
  }

  async createOrUpdateAssociation(resourceId: string, request: AssociationCreateOrUpdateRequest,
    dryRun = false, context?: string): Promise<AssociationResponse> {
    return this.request('PUT', `/associations/resources/${segment(resourceId)}`, request, { dryRun, context });
  }

  async deleteAssociations(resourceId: string, options: {
    resourceType?: string;
    associationType?: string | readonly string[];
    cascadeLifecycle?: boolean;
    dryRun?: boolean;
    async?: boolean;
  } = {}): Promise<void> {
    await this.request('DELETE', `/associations/resources/${segment(resourceId)}`, undefined, options);
  }

  async mutateAssociations(request: AssociationBatchRequest, dryRun = false,
    context?: string): Promise<AssociationBatchResponse> {
    return this.request('POST', '/associations:batchMutate', request, { dryRun, context });
  }

  async batchGetAssociations(request: AssociationBatchGetRequest, includeSchemas = false): Promise<AssociationBatchResponse> {
    return this.request('POST', '/associations:batchGet', request, { includeSchemas });
  }

  async registerSchema(subject: string, schema: RegisterSchemaRequest,
    options: { normalize?: boolean; force?: boolean; format?: string } = {}): Promise<RegisterSchemaResponse> {
    return this.request('POST', `/subjects/${segment(subject)}/versions`, schema, options);
  }

  async lookupSchema(subject: string, schema: RegisterSchemaRequest,
    options: { normalize?: boolean; deleted?: boolean; format?: string } = {}): Promise<SchemaVersionResponse> {
    return this.request('POST', `/subjects/${segment(subject)}`, schema, options);
  }

  async listVersions(subject: string, options: SchemaRegistryClientListOptions & { deletedAsNegative?: boolean } = {}): Promise<number[]> {
    return this.request('GET', `/subjects/${segment(subject)}/versions`, undefined, options);
  }

  async getVersion(subject: string, version: number | 'latest',
    options: { deleted?: boolean; format?: string; referenceFormat?: string; findTags?: readonly string[] } = {}): Promise<SchemaVersionResponse> {
    return this.request('GET', `/subjects/${segment(subject)}/versions/${segment(String(version))}`, undefined, options);
  }

  async getProvenance(subject: string, request: SchemaProvenanceRequest): Promise<SchemaProvenance> {
    return this.request('GET', `/subjects/${segment(subject)}/provenance`, undefined, request);
  }

  async getLatestWithMetadata(subject: string, metadata: Readonly<Record<string, string>>,
    deleted = false, format?: string): Promise<SchemaVersionResponse> {
    const keys = Object.keys(metadata);
    const values = Object.values(metadata);
    return this.request('GET', `/subjects/${segment(subject)}/metadata`, undefined, {
      key: keys,
      value: values,
      deleted,
      format,
    });
  }

  async getSchemaByVersion(subject: string, version: number | 'latest',
    options: { deleted?: boolean; format?: string } = {}): Promise<string> {
    return this.request('GET', `/subjects/${segment(subject)}/versions/${segment(String(version))}/schema`, undefined, options);
  }

  async getReferencedBy(subject: string, version: number | 'latest', deleted = false,
    pagination: { offset?: number; limit?: number } = {}): Promise<number[]> {
    return this.request('GET', `/subjects/${segment(subject)}/versions/${segment(String(version))}/referencedby`,
      undefined, { deleted, ...pagination });
  }

  async tagSchema(subject: string, version: number | 'latest', request: TagSchemaRequest): Promise<RegisterSchemaResponse> {
    return this.request('POST', `/subjects/${segment(subject)}/versions/${segment(String(version))}/tags`, request);
  }

  async deleteSubject(subject: string, permanent = false): Promise<number[]> {
    return this.request('DELETE', `/subjects/${segment(subject)}`, undefined, { permanent });
  }

  async deleteVersion(subject: string, version: number, permanent = false): Promise<number> {
    return this.request('DELETE', `/subjects/${segment(subject)}/versions/${version}`, undefined, { permanent });
  }

  async listSchemaTypes(): Promise<SchemaType[]> {
    return this.request('GET', '/schemas/types');
  }

  async getSchemaById(id: number, options: {
    subject?: string;
    format?: string;
    referenceFormat?: string;
    findTags?: readonly string[];
    fetchMaxId?: boolean;
  } = {}): Promise<SchemaLookupResponse> {
    return this.request('GET', `/schemas/ids/${id}`, undefined, options);
  }

  async getSchemaStringById(id: number, subject?: string, format?: string): Promise<string> {
    return this.request('GET', `/schemas/ids/${id}/schema`, undefined, { subject, format });
  }

  async getSubjectsById(id: number, options: SchemaRegistryClientListOptions = {}): Promise<string[]> {
    return this.request('GET', `/schemas/ids/${id}/subjects`, undefined, options);
  }

  async getVersionsById(id: number, options: SchemaRegistryClientListOptions = {}): Promise<Array<{ subject: string; version: number }>> {
    return this.request('GET', `/schemas/ids/${id}/versions`, undefined, options);
  }

  async getSchemaByGuid(guid: string, format?: string): Promise<SchemaLookupResponse> {
    return this.request('GET', `/schemas/guids/${segment(guid)}`, undefined, { format });
  }

  async getIdsByGuid(guid: string): Promise<Array<{ context: string; id: number }>> {
    return this.request('GET', `/schemas/guids/${segment(guid)}/ids`);
  }

  async listSchemas(options: SchemaRegistryClientListOptions & {
    latestOnly?: boolean;
    subject?: string;
    aliases?: boolean;
    ruleType?: string;
    resourceType?: string;
    associationType?: string | readonly string[];
    lifecycle?: 'NONE' | 'STRONG' | 'WEAK' | readonly ('NONE' | 'STRONG' | 'WEAK')[];
  } = {}): Promise<SchemaVersionResponse[]> {
    return this.request('GET', '/schemas', undefined, options);
  }

  async getConfig(subject?: string, defaultToGlobal = false): Promise<RegistryConfig> {
    const globalScope = subject === undefined || subject === '.';
    const path = globalScope ? '/config' : `/config/${segment(subject)}`;
    const requestOptions = globalScope && !defaultToGlobal ? undefined : { defaultToGlobal };
    return this.request('GET', path, undefined, requestOptions);
  }

  async putConfig(config: Partial<RegistryConfig> & { compatibilityLevel?: CompatibilityLevel }, subject?: string): Promise<RegistryConfig> {
    return this.request('PUT', subject === undefined || subject === '.' ? '/config' : `/config/${segment(subject)}`, config);
  }

  async deleteConfig(subject?: string): Promise<CompatibilityLevel> {
    return this.request('DELETE', subject === undefined || subject === '.' ? '/config' : `/config/${segment(subject)}`);
  }

  async checkCompatibility(subject: string, schema: RegisterSchemaRequest,
    options: { version?: number | 'latest'; normalize?: boolean; verbose?: boolean } = {}): Promise<CompatibilityResult> {
    const path = options.version === undefined
      ? `/compatibility/subjects/${segment(subject)}/versions`
      : `/compatibility/subjects/${segment(subject)}/versions/${segment(String(options.version))}`;
    const response = await this.request<{ is_compatible: boolean; messages?: string[] }>(
      'POST', path, schema, { normalize: options.normalize, verbose: options.verbose },
    );
    return { isCompatible: response.is_compatible, messages: response.messages ?? [] };
  }

  async getMode(subject?: string, defaultToGlobal = false): Promise<RegistryMode> {
    const response = await this.request<{ mode: RegistryMode }>(
      'GET', subject === undefined ? '/mode' : `/mode/${segment(subject === '.' ? ':.:' : subject)}`,
      undefined, subject === undefined ? undefined : { defaultToGlobal },
    );
    return response.mode;
  }

  async putMode(mode: RegistryMode, subject?: string, force = false): Promise<RegistryMode> {
    const response = await this.request<{ mode: RegistryMode }>(
      'PUT', subject === undefined ? '/mode' : `/mode/${segment(subject === '.' ? ':.:' : subject)}`,
      { mode }, { force },
    );
    return response.mode;
  }

  async deleteMode(subject?: string, recursive = false): Promise<RegistryMode | null> {
    const response = await this.request<{ mode: RegistryMode | null }>(
      'DELETE', subject === undefined ? '/mode' : `/mode/${segment(subject === '.' ? ':.:' : subject)}`,
      undefined, { recursive },
    );
    return response.mode;
  }

  async listContexts(options: { contextPrefix?: string; offset?: number; limit?: number } = {}): Promise<string[]> {
    return this.request('GET', '/contexts', undefined, options);
  }

  async deleteContext(context: string): Promise<void> {
    await this.request('DELETE', `/contexts/${segment(context === '.' ? ':.:' : context)}`);
  }

  private async request<T>(method: string, path: string, body?: unknown,
    query?: object): Promise<T> {
    const url = new URL(`./${path.replace(/^\/+/, '')}`, this.baseUrl);
    for (const [key, value] of Object.entries(query ?? {})) {
      if (value === undefined || value === null) {continue;}
      if (Array.isArray(value)) {
        for (const item of value) {url.searchParams.append(key, String(item));}
      } else {
        url.searchParams.set(key, String(value));
      }
    }
    const response = await this.fetchImpl(url, {
      method,
      headers: {
        ...this.headers,
        ...(body === undefined ? {} : { 'Content-Type': 'application/vnd.schemaregistry.v1+json' }),
      },
      ...(body === undefined ? {} : { body: JSON.stringify(body) }),
    });
    if (response.status === 204) {return undefined as T;}
    const text = await response.text();
    let payload: unknown = text;
    if (text) {
      try {
        payload = JSON.parse(text) as unknown;
      } catch {
        payload = text;
      }
    }
    if (!response.ok) {
      const error = payload && typeof payload === 'object'
        ? payload as { error_code?: unknown; message?: unknown }
        : {};
      throw new SchemaRegistryError(
        response.status,
        typeof error.error_code === 'number' ? error.error_code : response.status,
        typeof error.message === 'string' ? error.message : `Schema Registry request failed with HTTP ${response.status}`,
      );
    }
    return payload as T;
  }
}

function segment(value: string): string {
  if (typeof value !== 'string' || value.length === 0) {
    throw new TypeError('Schema Registry REST path segments must be non-empty strings');
  }
  if (value === '.' || value === '..') {
    throw new TypeError('Schema Registry REST path segments cannot be dot segments');
  }
  return encodeURIComponent(value);
}
