import {
  createServer as createHttpServer,
  type IncomingMessage,
  type Server as HttpServer,
  type ServerResponse,
} from 'node:http';
import {
  createServer as createHttpsServer,
  type Server as HttpsServer,
  type ServerOptions as HttpsServerOptions,
} from 'node:https';
import { SchemaRegistryError } from './domain/errors.js';
import { compatibilityPolicies } from './domain/types.js';
import type {
  AssociationBatchGetRequest,
  AssociationCreateOrUpdateInfo,
  AssociationCreateOrUpdateRequest,
  AssociationResponse,
  RegisterSchemaRequest,
  RegisterSchemaResponse,
  RegistryConfig,
  RegistryMode,
  SchemaMetadata,
  SchemaProvenanceRequest,
  SchemaTags,
  SchemaType,
  SchemaVersionResponse,
  TagSchemaRequest,
} from './domain/types.js';
import { type SchemaRegistryService } from './service/registry-service.js';

const jsonContentType = 'application/vnd.schemaregistry.v1+json';

export interface SchemaRegistryAuthenticator {
  challenge?: string;
  authenticate(request: IncomingMessage): boolean | Promise<boolean>;
}

export interface SchemaRegistryServerOptions {
  service: SchemaRegistryService;
  authenticator?: SchemaRegistryAuthenticator;
  https?: HttpsServerOptions;
  maxRequestBytes?: number;
}

export class SchemaRegistryHttpServer {
  readonly server: HttpServer | HttpsServer;
  private readonly service: SchemaRegistryService;
  private readonly authenticator: SchemaRegistryAuthenticator | undefined;
  private readonly maxRequestBytes: number;
  private readonly protocol: 'http' | 'https';

  constructor(options: SchemaRegistryServerOptions) {
    this.service = options.service;
    this.authenticator = options.authenticator;
    this.maxRequestBytes = options.maxRequestBytes ?? 1024 * 1024;
    this.protocol = options.https === undefined ? 'http' : 'https';
    const handleRequest = (request: IncomingMessage, response: ServerResponse): void => {
      void this.handle(request, response);
    };
    this.server = options.https === undefined
      ? createHttpServer(handleRequest)
      : createHttpsServer(options.https, handleRequest);
  }

  listen(port = 8081, host = '0.0.0.0'): Promise<void> {
    return new Promise((resolve, reject) => {
      const onError = (error: Error): void => {
        this.server.off('listening', onListening);
        reject(error);
      };
      const onListening = (): void => {
        this.server.off('error', onError);
        resolve();
      };
      this.server.once('error', onError);
      this.server.once('listening', onListening);
      this.server.listen(port, host);
    });
  }

  close(): Promise<void> {
    return new Promise((resolve, reject) => {
      this.server.close((error) => error ? reject(error) : resolve());
    });
  }

  private async handle(request: IncomingMessage, response: ServerResponse): Promise<void> {
    response.setHeader('Content-Type', jsonContentType);
    response.setHeader('Cache-Control', 'no-store');
    if (request.method === 'OPTIONS') {
      response.statusCode = 204;
      response.end();
      return;
    }
    try {
      if (this.authenticator && !await this.authenticator.authenticate(request)) {
        if (typeof this.authenticator.challenge === 'string') {
          response.setHeader('WWW-Authenticate', this.authenticator.challenge);
        }
        this.sendError(response, new SchemaRegistryError(401, 401, 'Authentication required'));
        return;
      }
      const url = new URL(request.url ?? '/', 'http://schema-registry.local');
      let path: string[];
      try {
        path = url.pathname.split('/').filter(Boolean).map((part) => decodeURIComponent(part));
      } catch {
        throw new SchemaRegistryError(400, 400, 'Invalid percent encoding in request path');
      }
      const method = request.method ?? 'GET';
      const body = method === 'GET' || method === 'HEAD' || method === 'DELETE'
        ? undefined
        : await this.readJsonBody(request);
      const result = await this.route(method, path, url.searchParams, body);
      response.statusCode = result.status;
      if (result.status === 204) {response.end();}
      else {response.end(JSON.stringify(result.body ?? null));}
    } catch (error) {
      this.sendError(response, error);
    }
  }

  private async route(
    method: string,
    path: string[],
    query: URLSearchParams,
    body: unknown,
  ): Promise<{ status: number; body?: unknown }> {
    if (path.length === 0 && (method === 'GET' || method === 'POST')) {
      return { status: 200, body: {} };
    }

    if (path[0] === 'v1' && path[1] === 'metadata' && path.length === 3 && method === 'GET') {
      if (path[2] === 'id') {return { status: 200, body: await this.service.getClusterMetadata() };}
      if (path[2] === 'version') {return { status: 200, body: this.service.getServerVersion() };}
      if (path[2] === 'deployment') {return { status: 200, body: this.service.getDeployment() };}
    }

    let result: { status: number; body?: unknown } | undefined;
    switch (path[0]) {
      case 'associations':
        result = await this.routeAssociations(method, path, query, body);
        break;
      case 'associations:batch':
      case 'associations:batchMutate':
      case 'associations:batchGet':
        result = await this.routeAssociationBatch(method, path, query, body);
        break;
      case 'subjects':
        result = path[2] === 'versions'
          ? await this.routeSubjectVersions(method, path, query, body)
          : await this.routeSubjects(method, path, query, body);
        break;
      case 'schemas':
        result = path[1] === 'ids'
          ? await this.routeSchemaIds(method, path, query, body)
          : await this.routeSchemas(method, path, query, body);
        break;
      case 'config':
        result = await this.routeConfig(method, path, query, body);
        break;
      case 'compatibility':
        result = await this.routeCompatibility(method, path, query, body);
        break;
      case 'mode':
        result = await this.routeMode(method, path, query, body);
        break;
      case 'contexts':
        result = await this.routeContexts(method, path, query, body);
        break;
    }
    if (result) {
      return result;
    }
    throw new SchemaRegistryError(404, 404, `Unknown endpoint ${method} /${path.join('/')}`);
  }

  private async routeAssociations(
    method: string,
    path: string[],
    query: URLSearchParams,
    body: unknown,
  ): Promise<{ status: number; body?: unknown } | undefined> {
    if (path.length === 3 && path[1] === 'subjects' && method === 'GET') {
      const associations = await this.service.getAssociationsBySubject(path[2]!, associationFilters(query));
      return { status: 200, body: paginate(associations, query) };
    }
    if (path.length === 3 && path[1] === 'resources' && method === 'GET') {
      const associations = await this.service.getAssociationsByResourceId(path[2]!, associationFilters(query));
      return { status: 200, body: paginate(associations, query) };
    }
    if (path.length === 4 && path[1] === 'resources' && method === 'GET') {
      const associations = await this.service.getAssociationsByResourceName(path[3]!, path[2]!, associationFilters(query));
      return { status: 200, body: paginate(associations, query) };
    }
    if (path.length === 1 && method === 'POST') {
      return { status: 200, body: await this.service.createAssociation(asAssociationRequest(body), {
        dryRun: queryBoolean(query, 'dryRun'),
        ...(query.has('context') ? { context: query.get('context')! } : {}),
      }) };
    }
    if (path.length === 3 && path[1] === 'resources' && method === 'PUT') {
      const associationRequest = asAssociationRequest(body);
      if (associationRequest.resourceId !== undefined && associationRequest.resourceId !== path[2]) {
        throw new SchemaRegistryError(422, 42212, 'Invalid association resourceId: path and request body do not match');
      }
      return { status: 200, body: await this.service.createOrUpdateAssociation({
        ...associationRequest,
        resourceId: path[2]!,
      }, {
        dryRun: queryBoolean(query, 'dryRun'),
        ...(query.has('context') ? { context: query.get('context')! } : {}),
      }) };
    }
    if (path.length === 3 && path[1] === 'resources' && method === 'DELETE') {
      await this.service.deleteAssociations(path[2]!, {
        ...(query.has('resourceType') ? { resourceType: query.get('resourceType')! } : {}),
        associationTypes: query.getAll('associationType'),
        cascadeLifecycle: queryBoolean(query, 'cascadeLifecycle'),
        dryRun: queryBoolean(query, 'dryRun'),
        async: queryBoolean(query, 'async'),
      });
      return { status: queryBoolean(query, 'async') && !queryBoolean(query, 'dryRun') ? 202 : 204 };
    }
    return undefined;
  }

  private async routeAssociationBatch(
    method: string,
    path: string[],
    query: URLSearchParams,
    body: unknown,
  ): Promise<{ status: number; body?: unknown } | undefined> {
    if ((path[0] === 'associations:batch' || path[0] === 'associations:batchMutate') && path.length === 1 && method === 'POST') {
      return { status: 207, body: await this.mutateAssociationBatch(
        body, queryBoolean(query, 'dryRun'), query.get('context') ?? undefined) };
    }
    if (path[0] === 'associations:batchGet' && path.length === 1 && method === 'POST') {
      const request = asAssociationBatchGetRequest(body);
      return { status: 207, body: await this.service.batchGetAssociations(request, queryBoolean(query, 'includeSchemas')) };
    }
    return undefined;
  }

  private async routeSubjects(
    method: string,
    path: string[],
    query: URLSearchParams,
    body: unknown,
  ): Promise<{ status: number; body?: unknown } | undefined> {
    if (path.length === 1 && method === 'GET') {
      const subjectPrefix = query.get('subjectPrefix');
      const subjects = await this.service.listSubjects(queryBoolean(query, 'deleted'),
        subjectPrefix === '' ? '.' : undefined, {
        deletedOnly: queryBoolean(query, 'deletedOnly'),
        ...(subjectPrefix !== null && subjectPrefix !== '' ? { subjectPrefix } : {}),
      });
      return { status: 200, body: paginate(subjects, query) };
    }
    if (path.length === 2 && method === 'DELETE') {
      return { status: 200, body: await this.service.deleteSubject(path[1]!, { permanent: queryBoolean(query, 'permanent') }) };
    }
    if (path.length === 2 && method === 'POST') {
      const schemaRequest = asRegisterRequest(body);
      return { status: 200, body: await this.service.lookup(path[1]!, schemaRequest, {
        normalize: queryBoolean(query, 'normalize'),
        includeDeleted: queryBoolean(query, 'deleted'),
        ...(query.has('format') ? { format: query.get('format')! } : {}),
      }) };
    }
    if (path.length === 3 && path[2] === 'metadata' && method === 'GET') {
      const keys = query.getAll('key');
      const values = query.getAll('value');
      const metadata: Record<string, string> = {};
      for (let index = 0; index < Math.min(keys.length, values.length); index += 1) {
        metadata[keys[index]!] = values[index]!;
      }
      return { status: 200, body: await this.service.getLatestWithMetadata(
        path[1]!, metadata, queryBoolean(query, 'deleted'), query.get('format') ?? undefined) };
    }
    if (path.length === 3 && path[2] === 'provenance' && method === 'GET') {
      const provenanceRequest: SchemaProvenanceRequest = {
        ...(query.has('fromVersion') ? { fromVersion: query.get('fromVersion')! } : {}),
        ...(query.has('toVersion') ? { toVersion: query.get('toVersion')! } : {}),
        ...(query.has('fromId') ? { fromId: positiveInteger(query.get('fromId')!, 'schema id') } : {}),
        ...(query.has('toId') ? { toId: positiveInteger(query.get('toId')!, 'schema id') } : {}),
        includeInterior: queryBoolean(query, 'includeInterior'),
        ...(query.has('compatibilityPolicy') ? { compatibilityPolicy: query.get('compatibilityPolicy')! } : {}),
      };
      return { status: 200, body: await this.service.getProvenance(path[1]!, provenanceRequest) };
    }
    return undefined;
  }

  private async routeSubjectVersions(
    method: string,
    path: string[],
    query: URLSearchParams,
    body: unknown,
  ): Promise<{ status: number; body?: unknown } | undefined> {
    if (path.length === 3 && method === 'GET') {
      const versions = await this.service.listVersions(path[1]!, {
        includeDeleted: queryBoolean(query, 'deleted'),
        deletedOnly: queryBoolean(query, 'deletedOnly'),
        deletedAsNegative: queryBoolean(query, 'deletedAsNegative'),
      });
      return { status: 200, body: paginate(versions, query) };
    }
    if (path.length === 3 && method === 'POST') {
      const registered = await this.service.register(path[1]!, asRegisterRequest(body), {
        normalize: queryBoolean(query, 'normalize'),
        force: queryBoolean(query, 'force'),
      });
      const response = await this.service.getVersion(path[1]!, registered.version, (query.has('format') ? { format: query.get('format')! } : {}));
      return { status: 200, body: registerSchemaResponse(response) };
    }
    if (path.length === 4 && method === 'GET') {
      const response = await this.service.getVersion(path[1]!, path[3]!, {
        includeDeleted: queryBoolean(query, 'deleted'),
        ...(query.has('format') ? { format: query.get('format')! } : {}),
        ...(query.has('referenceFormat') ? { referenceFormat: query.get('referenceFormat')! } : {}),
        findTags: query.getAll('findTags'),
      });
      return { status: 200, body: response };
    }
    if (path.length === 5 && path[4] === 'tags' && method === 'POST') {
      const registered = await this.service.tagSchema(path[1]!, path[3]!, asTagSchemaRequest(body));
      const response = await this.service.getVersion(path[1]!, registered.version);
      return { status: 200, body: registerSchemaResponse(response) };
    }
    if (path.length === 5 && path[4] === 'schema' && method === 'GET') {
      const response = await this.service.getVersion(path[1]!, path[3]!, {
        includeDeleted: queryBoolean(query, 'deleted'),
        ...(query.has('format') ? { format: query.get('format')! } : {}),
      });
      return { status: 200, body: response.schema };
    }
    if (path.length === 5 && path[4] === 'referencedby' && method === 'GET') {
      return { status: 200, body: paginate(
        await this.service.getReferencedBy(path[1]!, path[3]!, queryBoolean(query, 'deleted')), query) };
    }
    if (path.length === 4 && method === 'DELETE') {
      return { status: 200, body: await this.service.deleteVersion(path[1]!, path[3]!, {
        permanent: queryBoolean(query, 'permanent'),
      }) };
    }
    return undefined;
  }

  private async routeSchemas(
    method: string,
    path: string[],
    query: URLSearchParams,
    _body: unknown,
  ): Promise<{ status: number; body?: unknown } | undefined> {
    if (path[1] === 'types' && method === 'GET') {
      return { status: 200, body: await this.service.listSchemaTypes() };
    }
    if (path[1] === 'guids' && path.length === 4 && path[3] === 'ids' && method === 'GET') {
      return { status: 200, body: await this.service.getIdsByGuid(path[2]!) };
    }
    if (path[1] === 'guids' && path.length === 3 && method === 'GET') {
      const schema = await this.service.getSchemaByGuid(path[2]!,
        query.has('format') ? { format: query.get('format')! } : {});
      return { status: 200, body: {
        schema: schema.schema,
        schemaType: schema.schemaType,
        references: schema.references,
        ...(schema.metadata ? { metadata: schema.metadata } : {}),
        ...(schema.ruleSet ? { ruleSet: schema.ruleSet } : {}),
        ...(schema.schemaTags?.length ? { schemaTags: schema.schemaTags } : {}),
        guid: schema.guid,
      } };
    }
    if (path.length === 1 && method === 'GET') {
      const lifecycles = query.getAll('lifecycle');
      if (lifecycles.some((lifecycle) => lifecycle !== 'NONE' && lifecycle !== 'STRONG' && lifecycle !== 'WEAK')) {
        throw new SchemaRegistryError(422, 42212, "Invalid lifecycle: must be 'NONE', 'STRONG', or 'WEAK'");
      }
      const schemas = await this.service.listSchemas({
        ...(query.has('subject') ? { subject: query.get('subject')! } : {}),
        ...(query.has('subjectPrefix') ? { subjectPrefix: query.get('subjectPrefix')! } : {}),
        includeDeleted: queryBoolean(query, 'deleted'),
        deletedOnly: queryBoolean(query, 'deletedOnly'),
        latestOnly: queryBoolean(query, 'latestOnly'),
        aliases: queryBoolean(query, 'aliases'),
        ...(query.get('ruleType') ? { ruleType: query.get('ruleType')! } : {}),
        ...(query.has('resourceType') ? { resourceType: query.get('resourceType')! } : {}),
        ...(query.getAll('associationType').length > 0 ? { associationTypes: query.getAll('associationType') } : {}),
        ...(lifecycles.length > 0 ? { lifecycles: lifecycles as Array<'NONE' | 'STRONG' | 'WEAK'> } : {}),
      });
      return { status: 200, body: paginate(schemas, query) };
    }
    return undefined;
  }

  private async routeConfig(
    method: string,
    path: string[],
    query: URLSearchParams,
    body: unknown,
  ): Promise<{ status: number; body?: unknown } | undefined> {
    if (path[0] === 'config' && path.length === 1 && method === 'GET') {
      return { status: 200, body: await this.service.getConfig(undefined, {
        defaultToGlobal: queryBoolean(query, 'defaultToGlobal'),
      }) };
    }
    if (path[0] === 'config' && path.length === 1 && method === 'PUT') {
      return { status: 200, body: await this.service.putConfig(asConfig(body)) };
    }
    if (path[0] === 'config' && path.length === 1 && method === 'DELETE') {
      return { status: 200, body: await this.service.deleteConfig() };
    }
    if (path[0] === 'config' && path.length === 2 && method === 'GET') {
      return { status: 200, body: await this.service.getConfig(path[1]!, {
        defaultToGlobal: queryBoolean(query, 'defaultToGlobal'),
      }) };
    }
    if (path[0] === 'config' && path.length === 2 && method === 'PUT') {
      return { status: 200, body: await this.service.putConfig(asConfig(body), path[1]!) };
    }
    if (path[0] === 'config' && path.length === 2 && method === 'DELETE') {
      return { status: 200, body: await this.service.deleteConfig(path[1]!) };
    }
    return undefined;
  }

  private async routeCompatibility(
    method: string,
    path: string[],
    query: URLSearchParams,
    body: unknown,
  ): Promise<{ status: number; body?: unknown } | undefined> {
    if (path[0] === 'compatibility' && path[1] === 'subjects' && path.length === 5 &&
      path[3] === 'versions' && method === 'POST') {
      const result = await this.service.checkCompatibility(path[2]!, asRegisterRequest(body), {
        version: path[4]!,
        normalize: queryBoolean(query, 'normalize'),
        verbose: queryBoolean(query, 'verbose'),
      });
      return { status: 200, body: {
        is_compatible: result.isCompatible,
        ...(queryBoolean(query, 'verbose') ? { messages: result.messages } : {}),
      } };
    }
    if (path[0] === 'compatibility' && path[1] === 'subjects' && path.length === 4 &&
      path[3] === 'versions' && method === 'POST') {
      const result = await this.service.checkCompatibility(path[2]!, asRegisterRequest(body), {
        normalize: queryBoolean(query, 'normalize'),
        verbose: queryBoolean(query, 'verbose'),
      });
      return { status: 200, body: {
        is_compatible: result.isCompatible,
        ...(queryBoolean(query, 'verbose') ? { messages: result.messages } : {}),
      } };
    }
    return undefined;
  }

  private async routeMode(
    method: string,
    path: string[],
    query: URLSearchParams,
    body: unknown,
  ): Promise<{ status: number; body?: unknown } | undefined> {
    if (path[0] === 'mode' && path.length === 1 && method === 'GET') {
      return { status: 200, body: { mode: await this.service.getMode() } };
    }
    if (path[0] === 'mode' && path.length === 1 && method === 'PUT') {
      return { status: 200, body: { mode: await this.service.putMode(asModeBody(body), undefined, {
        force: queryBoolean(query, 'force'),
      }) } };
    }
    if (path[0] === 'mode' && path.length === 1 && method === 'DELETE') {
      return { status: 200, body: { mode: await this.service.deleteMode(undefined, queryBoolean(query, 'recursive')) } };
    }
    if (path[0] === 'mode' && path.length === 2 && method === 'GET') {
      return { status: 200, body: { mode: await this.service.getMode(path[1]!, queryBoolean(query, 'defaultToGlobal')) } };
    }
    if (path[0] === 'mode' && path.length === 2 && method === 'PUT') {
      return { status: 200, body: { mode: await this.service.putMode(asModeBody(body), path[1]!, {
        force: queryBoolean(query, 'force'),
      }) } };
    }
    if (path[0] === 'mode' && path.length === 2 && method === 'DELETE') {
      return { status: 200, body: { mode: await this.service.deleteMode(path[1]!, queryBoolean(query, 'recursive')) } };
    }
    return undefined;
  }

  private async routeContexts(
    method: string,
    path: string[],
    query: URLSearchParams,
    _body: unknown,
  ): Promise<{ status: number; body?: unknown } | undefined> {
    if (path[0] === 'contexts' && path.length === 1 && method === 'GET') {
      const contexts = await this.service.listContexts(query.get('contextPrefix') ?? undefined);
      const offset = nonNegativeInteger(query.get('offset'), 0, 'offset');
      const limit = integer(query.get('limit'), -1, 'limit');
      return { status: 200, body: contexts.slice(offset, limit < 0 ? undefined : offset + limit) };
    }
    if (path[0] === 'contexts' && path.length === 2 && method === 'DELETE') {
      await this.service.deleteContext(path[1]!);
      return { status: 204 };
    }
    return undefined;
  }

  private async routeSchemaIds(
    method: string,
    path: string[],
    query: URLSearchParams,
    _body: unknown,
  ): Promise<{ status: number; body?: unknown } | undefined> {
    if (method !== 'GET') {return undefined;}
    if (path.length === 3) {
      const id = positiveInteger(path[2]!, 'schema id');
      const subject = query.get('subject') ?? undefined;
      const schema = await this.service.getSchema(id, subject, {
        ...(query.has('format') ? { format: query.get('format')! } : {}),
        ...(query.has('referenceFormat') ? { referenceFormat: query.get('referenceFormat')! } : {}),
        findTags: query.getAll('findTags'),
        fetchMaxId: queryBoolean(query, 'fetchMaxId'),
      });
      return { status: 200, body: {
        ...(schema.subject === undefined ? {} : { subject: schema.subject }),
        ...(schema.version === undefined ? {} : { version: schema.version }),
        schema: schema.schema,
        schemaType: schema.schemaType,
        references: schema.references,
        ...(schema.metadata ? { metadata: schema.metadata } : {}),
        ...(schema.ruleSet ? { ruleSet: schema.ruleSet } : {}),
        ...(schema.schemaTags?.length ? { schemaTags: schema.schemaTags } : {}),
        ...(schema.maxId === undefined ? {} : { maxId: schema.maxId }),
        guid: schema.guid,
      } };
    }
    if (path.length === 4 && path[3] === 'schema') {
      const schema = await this.service.getSchema(positiveInteger(path[2]!, 'schema id'), query.get('subject') ?? undefined, (query.has('format') ? { format: query.get('format')! } : {}));
      return { status: 200, body: schema.schema };
    }
    if (path.length === 4 && path[3] === 'subjects') {
      const subjects = await this.service.getSubjectsById(
        positiveInteger(path[2]!, 'schema id'), queryBoolean(query, 'deleted'), query.get('subject') ?? undefined);
      return { status: 200, body: paginate(subjects, query) };
    }
    if (path.length === 4 && path[3] === 'versions') {
      const versions = await this.service.getVersionsById(
        positiveInteger(path[2]!, 'schema id'), queryBoolean(query, 'deleted'), query.get('subject') ?? undefined);
      return { status: 200, body: paginate(versions, query) };
    }
    return undefined;
  }

  private async mutateAssociationBatch(value: unknown, dryRun: boolean, context?: string): Promise<{
    results: Array<{ result?: AssociationResponse; error?: { error_code: number; message: string } }>;
  }> {
    const body = asObject(value, 'Association batch request');
    if (!Array.isArray(body.requests) || body.requests.length === 0) {
      throw new SchemaRegistryError(422, 42212, 'Invalid association requests: cannot be null or empty');
    }
    const results: Array<{ result?: AssociationResponse; error?: { error_code: number; message: string } }> = [];
    for (const entry of body.requests) {
      try {
        results.push({ result: await this.mutateAssociationEntry(entry, dryRun, context) });
      } catch (error) {
        const registryError = error instanceof SchemaRegistryError
          ? error
          : new SchemaRegistryError(500, 50001, 'Error in the backend datastore');
        results.push({ error: { error_code: registryError.errorCode, message: registryError.message } });
      }
    }
    return { results };
  }

  private async mutateAssociationEntry(entry: unknown, dryRun: boolean, context?: string): Promise<AssociationResponse> {
    const { base, operations } = parseAssociationBatchEntry(entry);
    const resourceType = base.resourceType || 'topic';
    const schemasByType = await this.applyAssociationOperations(base, operations, dryRun, context);
    const existing = await this.service.getAssociationsByResourceId(base.resourceId ?? '', { resourceType });
    const responseAssociations = dryRun
      ? []
      : existing.map((association) => ({
        subject: association.subject,
        associationType: association.associationType,
        lifecycle: association.lifecycle,
        ...(association.frozen === undefined ? {} : { frozen: association.frozen }),
        ...(schemasByType.has(association.associationType)
          ? { schema: schemasByType.get(association.associationType)! }
          : {}),
      }));
    const first = existing[0];
    return {
      resourceName: first?.resourceName ?? base.resourceName ?? '',
      resourceNamespace: first?.resourceNamespace ?? base.resourceNamespace ?? '',
      ...((first?.resourceId || base.resourceId) ? { resourceId: first?.resourceId ?? base.resourceId } : {}),
      resourceType: first?.resourceType ?? resourceType,
      associations: responseAssociations,
    };
  }

  private async applyAssociationOperations(
    base: ReturnType<typeof parseAssociationBatchEntry>['base'],
    operations: ReturnType<typeof parseAssociationBatchEntry>['operations'],
    dryRun: boolean,
    context?: string,
  ): Promise<Map<string, AssociationResponse['associations'][number]['schema']>> {
    const schemasByType = new Map<string, AssociationResponse['associations'][number]['schema']>();
    let index = 0;
    while (index < operations.length) {
      const item = operations[index]!;
      if (item.opType === 'DELETE') {
        if (!base.resourceId) {throw new SchemaRegistryError(422, 42212, 'Invalid association resourceId: cannot be null or empty');}
        await this.service.deleteAssociations(base.resourceId, {
          ...(base.resourceType ? { resourceType: base.resourceType } : {}),
          associationTypes: [item.associationType],
          cascadeLifecycle: item.operation.cascadeLifecycle === true,
          dryRun,
          async: item.operation.async === true,
        });
        index += 1;
        continue;
      }
      let end = index + 1;
      while (end < operations.length && operations[end]!.opType === item.opType) {end += 1;}
      const grouped = operations.slice(index, end);
      const request = asAssociationRequest({
        ...base,
        associations: grouped.map((operation) => operation.info),
      });
      const operationResponse = item.opType === 'CREATE'
        ? await this.service.createAssociation(request, { dryRun, ...(context === undefined ? {} : { context }) })
        : await this.service.createOrUpdateAssociation(request, { dryRun, ...(context === undefined ? {} : { context }) });
      for (const association of operationResponse.associations) {
        if (association.schema) {schemasByType.set(association.associationType, association.schema);}
      }
      index = end;
    }
    return schemasByType;
  }

  private async readJsonBody(request: IncomingMessage): Promise<unknown> {
    const chunks: Buffer[] = [];
    let total = 0;
    for await (const chunk of request) {
      const bytes = Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk as Uint8Array);
      total += bytes.byteLength;
      if (total > this.maxRequestBytes) {throw new SchemaRegistryError(413, 413, 'Request body is too large');}
      chunks.push(bytes);
    }
    if (total === 0) {return undefined;}
    try {
      return JSON.parse(Buffer.concat(chunks).toString('utf8')) as unknown;
    } catch (cause) {
      throw new SchemaRegistryError(400, 400, `Invalid JSON request body: ${cause instanceof Error ? cause.message : String(cause)}`);
    }
  }

  private sendError(response: ServerResponse, error: unknown): void {
    const registryError = error instanceof SchemaRegistryError
      ? error
      : new SchemaRegistryError(500, 50001, 'Error in the backend datastore');
    response.statusCode = registryError.status;
    response.setHeader('Content-Type', jsonContentType);
    response.end(JSON.stringify({ error_code: registryError.errorCode, message: registryError.message }));
  }

  get scheme(): 'http' | 'https' {
    return this.protocol;
  }
}

function asObject(value: unknown, label: string): Record<string, unknown> {
  if (!value || typeof value !== 'object' || Array.isArray(value)) {
    throw new SchemaRegistryError(422, 422, `${label} must be a JSON object`);
  }
  return value as Record<string, unknown>;
}

function asMetadata(value: unknown, label: string): SchemaMetadata {
  const body = asObject(value, label);
  const properties = body.properties;
  if (properties !== undefined && properties !== null &&
    (!properties || typeof properties !== 'object' || Array.isArray(properties) ||
      Object.values(properties).some((entry) => typeof entry !== 'string'))) {
    throw new SchemaRegistryError(422, 42206, `${label}.properties must be a string map`);
  }
  const tags = body.tags;
  if (tags !== undefined && tags !== null &&
    (!tags || typeof tags !== 'object' || Array.isArray(tags) ||
      Object.values(tags).some((entry) => !Array.isArray(entry) || entry.some((tag) => typeof tag !== 'string')))) {
    throw new SchemaRegistryError(422, 42206, `${label}.tags must be a map of string arrays`);
  }
  const sensitive = body.sensitive;
  if (sensitive !== undefined && sensitive !== null &&
    (!Array.isArray(sensitive) || sensitive.some((entry) => typeof entry !== 'string'))) {
    throw new SchemaRegistryError(422, 42206, `${label}.sensitive must be an array of strings`);
  }
  return {
    ...(properties && typeof properties === 'object' && !Array.isArray(properties)
      ? { properties: properties as Record<string, string> } : {}),
    ...(tags && typeof tags === 'object' && !Array.isArray(tags)
      ? { tags: tags as Record<string, readonly string[]> } : {}),
    ...(Array.isArray(sensitive) ? { sensitive: sensitive as string[] } : {}),
  };
}

function asAssociationRequest(value: unknown): AssociationCreateOrUpdateRequest {
  const body = asObject(value, 'Association request');
  if (body.associations !== undefined && !Array.isArray(body.associations)) {
    throw new SchemaRegistryError(422, 42212, 'Invalid association associations: must be an array');
  }
  const associations = Array.isArray(body.associations) ? body.associations.map((rawInfo): AssociationCreateOrUpdateInfo => {
    const info = asObject(rawInfo, 'Association info');
    if (info.lifecycle !== undefined && info.lifecycle !== 'STRONG' && info.lifecycle !== 'WEAK') {
      throw new SchemaRegistryError(422, 42212, "Invalid association lifecycle: must be 'STRONG' or 'WEAK'");
    }
    if (info.frozen !== undefined && typeof info.frozen !== 'boolean') {
      throw new SchemaRegistryError(422, 42212, 'Invalid association frozen: must be a boolean');
    }
    if (info.normalize !== undefined && typeof info.normalize !== 'boolean') {
      throw new SchemaRegistryError(422, 42212, 'Invalid association normalize: must be a boolean');
    }
    if (info.schema !== undefined && (!info.schema || typeof info.schema !== 'object' || Array.isArray(info.schema))) {
      throw new SchemaRegistryError(422, 42212, 'Invalid association schema: must be an object');
    }
    return {
      ...(typeof info.subject === 'string' ? { subject: info.subject } : {}),
      ...(typeof info.associationType === 'string' ? { associationType: info.associationType } : {}),
      ...(info.lifecycle === 'STRONG' || info.lifecycle === 'WEAK' ? { lifecycle: info.lifecycle } : {}),
      ...(typeof info.frozen === 'boolean' ? { frozen: info.frozen } : {}),
      ...(info.schema ? { schema: asRegisterRequest(info.schema) } : {}),
      ...(typeof info.normalize === 'boolean' ? { normalize: info.normalize } : {}),
    };
  }) : undefined;
  return {
    ...(typeof body.resourceName === 'string' ? { resourceName: body.resourceName } : {}),
    ...(typeof body.resourceNamespace === 'string' ? { resourceNamespace: body.resourceNamespace } : {}),
    ...(typeof body.resourceId === 'string' ? { resourceId: body.resourceId } : {}),
    ...(typeof body.resourceType === 'string' ? { resourceType: body.resourceType } : {}),
    ...(associations ? { associations } : {}),
  };
}

function asAssociationBatchGetRequest(value: unknown): AssociationBatchGetRequest {
  const body = asObject(value, 'Association batch get request');
  if (!Array.isArray(body.requests) || body.requests.length === 0) {
    throw new SchemaRegistryError(422, 42212, 'Invalid association requests: cannot be null or empty');
  }
  return {
    requests: body.requests.map((rawRequest) => {
      const request = asObject(rawRequest, 'Association get request');
      const lifecycle = request.lifecycle;
      if (lifecycle !== undefined && lifecycle !== 'STRONG' && lifecycle !== 'WEAK') {
        throw new SchemaRegistryError(422, 42212, "Invalid association lifecycle: must be 'STRONG' or 'WEAK'");
      }
      if (request.associationTypes !== undefined && (!Array.isArray(request.associationTypes) ||
        request.associationTypes.some((type) => typeof type !== 'string'))) {
        throw new SchemaRegistryError(422, 42212, 'Invalid association associationTypes: must be an array of strings');
      }
      return {
        ...(typeof request.resourceName === 'string' ? { resourceName: request.resourceName } : {}),
        ...(typeof request.resourceNamespace === 'string' ? { resourceNamespace: request.resourceNamespace } : {}),
        ...(typeof request.resourceId === 'string' ? { resourceId: request.resourceId } : {}),
        ...(typeof request.resourceType === 'string' ? { resourceType: request.resourceType } : {}),
        ...(Array.isArray(request.associationTypes) ? { associationTypes: request.associationTypes as string[] } : {}),
        ...(lifecycle === 'STRONG' || lifecycle === 'WEAK' ? { lifecycle } : {}),
      };
    }),
  };
}

function associationFilters(query: URLSearchParams): {
  resourceType?: string;
  associationTypes?: string[];
  lifecycle?: 'STRONG' | 'WEAK';
} {
  const lifecycle = query.get('lifecycle');
  if (lifecycle !== null && lifecycle !== 'STRONG' && lifecycle !== 'WEAK') {
    throw new SchemaRegistryError(422, 42212, "Invalid association lifecycle: must be 'STRONG' or 'WEAK'");
  }
  return {
    ...(query.has('resourceType') ? { resourceType: query.get('resourceType')! } : {}),
    ...(query.getAll('associationType').length > 0 ? { associationTypes: query.getAll('associationType') } : {}),
    ...(lifecycle ? { lifecycle } : {}),
  };
}

function registerSchemaResponse(schema: SchemaVersionResponse): RegisterSchemaResponse {
  return {
    id: schema.id,
    version: schema.version,
    guid: schema.guid,
    schemaType: schema.schemaType,
    references: schema.references,
    ...(schema.metadata ? { metadata: schema.metadata } : {}),
    ...(schema.ruleSet ? { ruleSet: schema.ruleSet } : {}),
    schema: schema.schema,
    ...(schema.ts === undefined ? {} : { ts: schema.ts }),
    ...(schema.createTs === undefined ? {} : { createTs: schema.createTs }),
    ...(schema.deleted === undefined ? {} : { deleted: schema.deleted }),
  };
}

function asSchemaTags(value: unknown, label: string): readonly SchemaTags[] | undefined {
  if (value === undefined) {return undefined;}
  if (!Array.isArray(value)) {throw new SchemaRegistryError(422, 422, `${label} must be an array`);}
  return value.map((entry) => {
    const item = asObject(entry, `${label} entry`);
    const schemaEntity = asObject(item.schemaEntity, `${label} schemaEntity`);
    if (typeof schemaEntity.entityPath !== 'string') {
      throw new SchemaRegistryError(422, 422, `${label} schemaEntity.entityPath must be a string`);
    }
    if (schemaEntity.entityType !== 'sr_record' && schemaEntity.entityType !== 'sr_field') {
      throw new SchemaRegistryError(422, 422, `${label} schemaEntity.entityType must be 'sr_record' or 'sr_field'`);
    }
    if (!Array.isArray(item.tags) || item.tags.some((tag) => typeof tag !== 'string')) {
      throw new SchemaRegistryError(422, 422, `${label} tags must be an array of strings`);
    }
    return {
      schemaEntity: {
        entityPath: schemaEntity.entityPath,
        entityType: schemaEntity.entityType,
      },
      tags: item.tags as string[],
    };
  });
}

function parseAssociationBatchEntry(entry: unknown) {
  const requestBody = asObject(entry, 'Association operation request');
  if (!Array.isArray(requestBody.associations) || requestBody.associations.length === 0) {
    throw new SchemaRegistryError(422, 42212, 'Invalid association associations: cannot be null or empty');
  }
  const base = {
    ...(typeof requestBody.resourceName === 'string' ? { resourceName: requestBody.resourceName } : {}),
    ...(typeof requestBody.resourceNamespace === 'string' ? { resourceNamespace: requestBody.resourceNamespace } : {}),
    ...(typeof requestBody.resourceId === 'string' ? { resourceId: requestBody.resourceId } : {}),
    ...(typeof requestBody.resourceType === 'string' ? { resourceType: requestBody.resourceType } : {}),
  };
  if (typeof base.resourceName !== 'string' || base.resourceName.trim() === '') {
    throw new SchemaRegistryError(422, 42212, 'Invalid association resourceName: cannot be null or empty');
  }
  if (typeof base.resourceNamespace !== 'string' || base.resourceNamespace.trim() === '') {
    throw new SchemaRegistryError(422, 42212, 'Invalid association resourceNamespace: cannot be null or empty');
  }
  if (base.resourceType !== undefined && base.resourceType !== '' && base.resourceType !== 'topic') {
    throw new SchemaRegistryError(422, 42212, "Invalid association resourceType: must be 'topic'");
  }
  const operations = requestBody.associations.map((rawOperation) => {
    const operation = asObject(rawOperation, 'Association operation');
    const opType = operation.opType;
    if (opType !== 'CREATE' && opType !== 'UPSERT' && opType !== 'DELETE') {
      throw new SchemaRegistryError(422, 42212, `Invalid association opType '${String(opType)}'`);
    }
    if (opType === 'DELETE') {
      if (operation.cascadeLifecycle !== undefined && typeof operation.cascadeLifecycle !== 'boolean') {
        throw new SchemaRegistryError(422, 42212, 'Invalid association cascadeLifecycle: must be a boolean');
      }
      if (operation.async !== undefined && typeof operation.async !== 'boolean') {
        throw new SchemaRegistryError(422, 42212, 'Invalid association async: must be a boolean');
      }
    }
    const rawType = operation.associationType;
    const associationType = rawType === undefined || rawType === null || rawType === '' ? 'value' : rawType;
    if (associationType !== 'key' && associationType !== 'value') {
      throw new SchemaRegistryError(422, 42212, "Invalid association associationType: must be either 'key' or 'value'");
    }
    const normalizedOperation: Record<string, unknown> = { ...operation, associationType };
    const parsed = opType === 'DELETE'
      ? undefined
      : asAssociationRequest({ ...base, associations: [normalizedOperation] });
    return { operation: normalizedOperation, opType, associationType, info: parsed?.associations?.[0] };
  });
  const seenTypes = new Set<string>();
  for (const item of operations) {
    const associationType = item.associationType;
    if (seenTypes.has(associationType)) {
      throw new SchemaRegistryError(422, 42212,
        `Invalid association associationType: may only appear once per request, but '${associationType}' appears more than once`);
    }
    seenTypes.add(associationType);
  }

  return { base, operations };
}

function asRegisterRequest(value: unknown): RegisterSchemaRequest {
  const body = asObject(value, 'Request body');
  validateRegisterRequest(body);
  const schemaType = body.schemaType;
  return {
    schema: body.schema,
    ...(typeof body.id === 'number' ? { id: body.id } : {}),
    ...(typeof body.version === 'number' ? { version: body.version } : {}),
    ...(schemaType ? { schemaType: schemaType as SchemaType } : {}),
    ...(Array.isArray(body.references) ? { references: body.references as NonNullable<RegisterSchemaRequest['references']> } : {}),
    ...(body.metadata === undefined || body.metadata === null ? {} : { metadata: asMetadata(body.metadata, 'metadata') }),
    ...(body.ruleSet === undefined || body.ruleSet === null ? {} : { ruleSet: body.ruleSet as NonNullable<RegisterSchemaRequest['ruleSet']> }),
    ...(body.schemaTagsToAdd === undefined ? {} : { schemaTagsToAdd: asSchemaTags(body.schemaTagsToAdd, 'schemaTagsToAdd')! }),
    ...(body.schemaTagsToRemove === undefined ? {} : { schemaTagsToRemove: asSchemaTags(body.schemaTagsToRemove, 'schemaTagsToRemove')! }),
    ...(body.propagateSchemaTags === undefined ? {} : { propagateSchemaTags: body.propagateSchemaTags === true }),
  };
}

function validateRegisterRequest(
  body: Record<string, unknown>,
): asserts body is Record<string, unknown> & { schema: string } {
  if (typeof body.schema !== 'string') {throw new SchemaRegistryError(422, 42201, 'schema may not be empty');}
  if (body.id !== undefined && body.id !== null && typeof body.id !== 'number') {
    throw new SchemaRegistryError(422, 42202, `Invalid schema id '${String(body.id)}'`);
  }
  if (body.version !== undefined && body.version !== null && typeof body.version !== 'number') {
    throw new SchemaRegistryError(422, 42202, `Invalid version '${String(body.version)}'`);
  }
  const schemaType = body.schemaType;
  if (schemaType !== undefined && schemaType !== 'AVRO' && schemaType !== 'JSON' && schemaType !== 'PROTOBUF') {
    throw new SchemaRegistryError(422, 42201, `Unsupported schema type '${String(schemaType)}'`);
  }
  if (body.propagateSchemaTags !== undefined && typeof body.propagateSchemaTags !== 'boolean') {
    throw new SchemaRegistryError(422, 42201, 'propagateSchemaTags must be a boolean');
  }
  if (body.references !== undefined && body.references !== null && !Array.isArray(body.references)) {
    throw new SchemaRegistryError(422, 42206, 'references must be an array');
  }
  if (body.ruleSet !== undefined && body.ruleSet !== null &&
    (!body.ruleSet || typeof body.ruleSet !== 'object')) {
    throw new SchemaRegistryError(422, 42210, 'Rule set must be an object');
  }
}

function asTagSchemaRequest(value: unknown): TagSchemaRequest {
  const body = asObject(value, 'Tag request');
  validateTagSchemaRequest(body);
  return {
    ...(typeof body.newVersion === 'number' ? { newVersion: body.newVersion } : {}),
    ...(body.tagsToAdd === undefined ? {} : { tagsToAdd: asSchemaTags(body.tagsToAdd, 'tagsToAdd')! }),
    ...(body.tagsToRemove === undefined ? {} : { tagsToRemove: asSchemaTags(body.tagsToRemove, 'tagsToRemove')! }),
    ...(body.metadata === undefined || body.metadata === null ? {} : { metadata: asMetadata(body.metadata, 'metadata') }),
    ...(body.ruleSet && typeof body.ruleSet === 'object' ? { ruleSet: body.ruleSet as NonNullable<TagSchemaRequest['ruleSet']> } : {}),
    ...(body.rulesToMerge && typeof body.rulesToMerge === 'object' ? { rulesToMerge: body.rulesToMerge as NonNullable<TagSchemaRequest['rulesToMerge']> } : {}),
    ...(Array.isArray(body.rulesToRemove) ? { rulesToRemove: body.rulesToRemove as string[] } : {}),
  };
}

function validateTagSchemaRequest(body: Record<string, unknown>): void {
  if (body.newVersion !== undefined && typeof body.newVersion !== 'number') {
    throw new SchemaRegistryError(422, 422, 'newVersion must be a number');
  }
  if (body.metadata !== undefined && (!body.metadata || typeof body.metadata !== 'object' || Array.isArray(body.metadata))) {
    throw new SchemaRegistryError(422, 422, 'metadata must be an object');
  }
  if (body.ruleSet !== undefined && (!body.ruleSet || typeof body.ruleSet !== 'object' || Array.isArray(body.ruleSet))) {
    throw new SchemaRegistryError(422, 422, 'ruleSet must be an object');
  }
  if (body.rulesToMerge !== undefined && (!body.rulesToMerge || typeof body.rulesToMerge !== 'object' || Array.isArray(body.rulesToMerge))) {
    throw new SchemaRegistryError(422, 422, 'rulesToMerge must be an object');
  }
  if (body.rulesToRemove !== undefined && (!Array.isArray(body.rulesToRemove) || body.rulesToRemove.some((name) => typeof name !== 'string'))) {
    throw new SchemaRegistryError(422, 422, 'rulesToRemove must be an array of strings');
  }
}

function asConfig(value: unknown): Partial<RegistryConfig> {
  const body = asObject(value, 'Configuration');
  const compatibilityLevel = body.compatibilityLevel ?? body.compatibility;
  const compatibilityPolicy = typeof body.compatibilityPolicy === 'string'
    ? body.compatibilityPolicy.toUpperCase()
    : body.compatibilityPolicy;
  validateConfig(body, compatibilityPolicy);
  return {
    ...(compatibilityLevel === undefined ? {} : { compatibilityLevel: compatibilityLevel as RegistryConfig['compatibilityLevel'] }),
    ...(compatibilityPolicy === undefined ? {} : { compatibilityPolicy: compatibilityPolicy as NonNullable<RegistryConfig['compatibilityPolicy']> }),
    ...(typeof body.compatibilityGroup === 'string' ? { compatibilityGroup: body.compatibilityGroup } : {}),
    ...(typeof body.normalize === 'boolean' ? { normalize: body.normalize } : {}),
    ...(typeof body.alias === 'string' ? { alias: body.alias } : {}),
    ...(typeof body.aliasForDeks === 'string' ? { aliasForDeks: body.aliasForDeks } : {}),
    ...(typeof body.validateFields === 'boolean' ? { validateFields: body.validateFields } : {}),
    ...(typeof body.validateNewSchemas === 'boolean' ? { validateNewSchemas: body.validateNewSchemas } : {}),
    ...(typeof body.validateRules === 'boolean' ? { validateRules: body.validateRules } : {}),
    ...(body.defaultMetadata === undefined || body.defaultMetadata === null ? {} : { defaultMetadata: asMetadata(body.defaultMetadata, 'defaultMetadata') }),
    ...(body.overrideMetadata === undefined || body.overrideMetadata === null ? {} : { overrideMetadata: asMetadata(body.overrideMetadata, 'overrideMetadata') }),
    ...(body.defaultRuleSet === undefined || body.defaultRuleSet === null ? {} : { defaultRuleSet: body.defaultRuleSet as NonNullable<RegistryConfig['defaultRuleSet']> }),
    ...(body.overrideRuleSet === undefined || body.overrideRuleSet === null ? {} : { overrideRuleSet: body.overrideRuleSet as NonNullable<RegistryConfig['overrideRuleSet']> }),
  };
}

function validateConfig(body: Record<string, unknown>, compatibilityPolicy: unknown): void {
  for (const name of ['normalize', 'validateFields', 'validateNewSchemas', 'validateRules'] as const) {
    if (body[name] !== undefined && typeof body[name] !== 'boolean') {
      throw new SchemaRegistryError(422, 42206, `${name} must be a boolean`);
    }
  }
  if (body.aliasForDeks !== undefined && typeof body.aliasForDeks !== 'string') {
    throw new SchemaRegistryError(422, 42206, 'aliasForDeks must be a string');
  }
  if (body.alias !== undefined && body.alias !== null && typeof body.alias !== 'string') {
    throw new SchemaRegistryError(422, 42206, 'alias must be a string');
  }
  if (body.compatibilityGroup !== undefined && body.compatibilityGroup !== null && typeof body.compatibilityGroup !== 'string') {
    throw new SchemaRegistryError(422, 42206, 'compatibilityGroup must be a string');
  }
  if (compatibilityPolicy !== undefined &&
    (typeof compatibilityPolicy !== 'string' || !compatibilityPolicies.includes(compatibilityPolicy as NonNullable<RegistryConfig['compatibilityPolicy']>))) {
    throw new SchemaRegistryError(422, 42206, `Invalid compatibility policy '${String(body.compatibilityPolicy)}'`);
  }
}

function asModeBody(value: unknown): RegistryMode {
  const body = asObject(value, 'Mode');
  if (typeof body.mode !== 'string') {throw new SchemaRegistryError(422, 42204, 'Mode must be a string');}
  return body.mode as RegistryMode;
}

function queryBoolean(query: URLSearchParams, name: string): boolean {
  const value = query.get(name);
  if (value === null || value === 'false' || value === '0') {return false;}
  if (value === 'true' || value === '1') {return true;}
  throw new SchemaRegistryError(400, 400, `Query parameter '${name}' must be true or false`);
}

function positiveInteger(value: string, label: string): number {
  const number = Number(value);
  if (!Number.isSafeInteger(number) || number < 1) {throw new SchemaRegistryError(422, 42202, `Invalid ${label}`);}
  return number;
}

function integer(value: string | null, fallback: number, label: string): number {
  if (value === null) {return fallback;}
  const number = Number(value);
  if (!Number.isSafeInteger(number)) {throw new SchemaRegistryError(400, 400, `Query parameter '${label}' must be an integer`);}
  return number;
}

function nonNegativeInteger(value: string | null, fallback: number, label: string): number {
  const number = integer(value, fallback, label);
  if (number < 0) {throw new SchemaRegistryError(400, 400, `Query parameter '${label}' must be non-negative`);}
  return number;
}

function paginate<T>(values: readonly T[], query: URLSearchParams): T[] {
  const offset = nonNegativeInteger(query.get('offset'), 0, 'offset');
  const limit = integer(query.get('limit'), -1, 'limit');
  return values.slice(offset, limit < 0 ? undefined : offset + limit);
}
