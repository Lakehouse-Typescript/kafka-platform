import {
  clusterAuthorizationFailed,
  invalidRequest,
  kafkaStorageError,
  notController,
  requestTimedOut,
  unknownServerError,
  unsupportedVersion,
} from '../protocol/error-codes.js';
import { isIP } from 'node:net';
import { lookup } from 'node:dns/promises';
import { KafkaProtocolError } from '../errors.js';
import { KafkaDelegationTokenApiHandler } from './delegation-token-api-handler.js';
import { KafkaScramCredentialsApiHandler } from './scram-credentials-api-handler.js';
import { clusterResourceName } from './security-constants.js';
import { decodeEnvelopeClientHostAddress, decodeEnvelopePrincipal, decodeEnvelopeRequest, encodeEnvelopeEmbeddedResponse, encodeEnvelopeResponse, envelopeApiKey } from '../protocol/envelope.js';
import { aclsMaxVersion, aclsMinVersion, createAclsApiKey, decodeCreateAclsRequest, decodeDeleteAclsRequest, decodeDescribeAclsRequest, deleteAclsApiKey, describeAclsApiKey, encodeCreateAclsResponse, encodeDeleteAclsResponse, encodeDescribeAclsResponse, type KafkaAclBinding, type KafkaDeleteAclsFilterResult } from '../protocol/acl.js';
import { alterClientQuotasApiKey, clientQuotasMaxVersion, clientQuotasMinVersion, decodeAlterClientQuotasRequest, decodeDescribeClientQuotasRequest, describeClientQuotasApiKey, encodeAlterClientQuotasResponse, encodeDescribeClientQuotasResponse, type KafkaAlterClientQuotasRequest, type KafkaAlterClientQuotasResult, type KafkaClientQuotaEntityComponent, type KafkaDescribeClientQuotasFilterComponent } from '../protocol/client-quotas.js';
import type { KafkaClientQuotaRecord,KafkaAccessControlEntryRecord,KafkaDelegationTokenRecord,KafkaRemoveAccessControlEntryRecord } from '../protocol/metadata-record.js';
import { kafkaAclBindingKey, kafkaAclFilterMatches, kafkaAclOperations, kafkaAclResourceTypes, validateKafkaAclBindingWithMetadataVersion, validateKafkaAclFilter } from './acl-authorizer.js';
import { alterUserScramCredentialsApiKey, describeUserScramCredentialsApiKey } from '../protocol/scram-admin.js';
import { createDelegationTokenApiKey, createDelegationTokenMaxVersion, createDelegationTokenMinVersion, describeDelegationTokenApiKey, describeDelegationTokenMaxVersion, describeDelegationTokenMinVersion, expireDelegationTokenApiKey, expireDelegationTokenMaxVersion, expireDelegationTokenMinVersion, renewDelegationTokenApiKey, renewDelegationTokenMaxVersion, renewDelegationTokenMinVersion } from '../protocol/delegation-token.js';
import { type KafkaRequestQuotaContext } from './connection-manager.js';
import { generateKafkaUuid } from '../storage/storage-format.js';
import { createKafkaSaslSession, handleSaslAuthenticate, handleSaslHandshake, type KafkaOAuthBearerAuthenticator, type KafkaPlainSaslAuthenticator, type KafkaSaslSession } from './scram-authenticator.js';
import { saslAuthenticateApiKey, saslHandshakeApiKey } from '../protocol/sasl.js';
import { decodeBrokerRequest, controllerApiVersions } from './protocol.js';
import type { KafkaLogManager } from '../storage/log-manager.js';
import type { KafkaRaftController } from '../raft/controller.js';
import type { KafkaBrokerServerAddress } from './server.js';
import type { KafkaGssapiAuthenticator, KafkaGssapiServerProvider } from '../security/gssapi.js';

const maxAclMutationRecords = 10_000;
const oversizedAclDeleteMessage = `Cannot remove more than ${maxAclMutationRecords} acls in a single delete operation.`;

interface ClientQuotaMutationPlan {
  readonly records: KafkaClientQuotaRecord[];
  readonly entryIndexes: number[];
}

interface ClientQuotaEntryPlan {
  readonly records: KafkaClientQuotaRecord[];
  readonly error?: string;
}

interface KafkaControllerForwardContext {
  readonly clientId: string | null;
  readonly clientHost: string;
  readonly principal: string;
  readonly tokenAuthenticated: boolean;
}

interface KafkaSecurityApiRequestContext {
  readonly request: ReturnType<typeof decodeBrokerRequest>;
  readonly signal: AbortSignal;
  readonly listener: 'broker' | 'controller';
  readonly listenerName: string;
  readonly clientHost: string;
  readonly connectionId: string;
  readonly saslSession: KafkaSaslSession;
  readonly quotaContext: KafkaRequestQuotaContext;
}

type KafkaSecurityApiRequestHandler = (
  context: KafkaSecurityApiRequestContext,
) => Uint8Array | null | Promise<Uint8Array | null>;

function compareKafkaAcls(left: KafkaAccessControlEntryRecord, right: KafkaAccessControlEntryRecord): number {
  return left.resourceType - right.resourceType || left.resourceName.localeCompare(right.resourceName) ||
    left.patternType - right.patternType || left.principal.localeCompare(right.principal) ||
    left.host.localeCompare(right.host) || left.operation - right.operation ||
    left.permissionType - right.permissionType;
}

function canonicalClientQuotaEntity(
  entity: readonly KafkaClientQuotaEntityComponent[],
): readonly KafkaClientQuotaEntityComponent[] {
  return [...entity].sort((left, right) => left.entityType.localeCompare(right.entityType));
}

function clientQuotaEntityKey(entity: readonly KafkaClientQuotaEntityComponent[]): string {
  return JSON.stringify(canonicalClientQuotaEntity(entity)
    .map(({ entityType, entityName }) => [entityType, entityName]));
}

function validateKafkaClientQuotaFilter(
  components: readonly KafkaDescribeClientQuotasFilterComponent[],
): string | undefined {
  const seen = new Set<string>();
  for (const component of components) {
    if (!['user', 'client-id', 'ip'].includes(component.entityType)) {
      return `Unhandled client quota entity type: ${component.entityType}`;
    }
    if (seen.has(component.entityType)) {
      return `Duplicate client quota filter entity type: ${component.entityType}`;
    }
    seen.add(component.entityType);
    if (component.matchType === 0) {
      if (component.match === null) {
        return `Exact client quota filter for ${component.entityType} requires a match value.`;
      }
    } else if (component.matchType === 1 || component.matchType === 2) {
      if (component.match !== null) {
        return `Client quota filter match value must be null for match type ${component.matchType}.`;
      }
    } else {
      return `Unsupported client quota filter match type: ${component.matchType}`;
    }
  }
  return undefined;
}

function clientQuotaFilterMatches(
  components: readonly KafkaDescribeClientQuotasFilterComponent[],
  strict: boolean,
  entity: readonly KafkaClientQuotaEntityComponent[],
): boolean {
  const filters = new Map(components.map((component) => [component.entityType, component]));
  const values = new Map(entity.map(({ entityType, entityName }) => [entityType, entityName]));
  if (strict && entity.some(({ entityType }) => !filters.has(entityType))) {
    return false;
  }
  return components.every((component) => {
    if (!values.has(component.entityType)) {
      return false;
    }
    const name = values.get(component.entityType);
    switch (component.matchType) {
      case 0:
        return name === component.match;
      case 1:
        return name === null;
      case 2:
        return name !== null && name !== undefined;
      default:
        return false;
    }
  });
}

async function validateKafkaClientQuotaEntity(
  entity: readonly KafkaClientQuotaEntityComponent[],
): Promise<string | undefined> {
  if (entity.length === 0 || entity.length > 2) {
    return 'Invalid empty or oversized client quota entity.';
  }
  const types = new Set<string>();
  for (const component of entity) {
    if (!['user', 'client-id', 'ip'].includes(component.entityType)) {
      return `Unhandled client quota entity type: ${component.entityType}`;
    }
    if (types.has(component.entityType)) {
      return `Duplicate client quota entity entry: ${component.entityType}`;
    }
    types.add(component.entityType);
    if (component.entityName === '') {
      return `Empty ${component.entityType} is not supported.`;
    }
  }
  const hasIp = types.has('ip');
  if (hasIp && (types.has('user') || types.has('client-id'))) {
    return 'IP quota entities cannot be combined with user or client-id entities.';
  }
  if (!hasIp && !types.has('user') && !types.has('client-id')) {
    return 'Invalid empty client quota entity.';
  }
  const ipEntity = entity.find(({ entityType }) => entityType === 'ip');
  if (ipEntity?.entityName !== null && ipEntity?.entityName !== undefined && isIP(ipEntity.entityName) === 0) {
    try {
      await lookup(ipEntity.entityName);
    } catch {
      return `${ipEntity.entityName} is not a valid IP or resolvable host.`;
    }
  }
  return undefined;
}

function validateKafkaClientQuotaValue(
  key: string,
  value: number,
  remove: boolean,
  ipEntity: boolean,
): string | undefined {
  if (remove) {
    return undefined;
  }
  let type: 'int' | 'long' | 'double' | undefined;
  if (ipEntity && key === 'connection_creation_rate') {
    type = 'int';
  } else if (!ipEntity && (key === 'producer_byte_rate' || key === 'consumer_byte_rate')) {
    type = 'long';
  } else if (!ipEntity && (key === 'request_percentage' || key === 'controller_mutation_rate')) {
    type = 'double';
  }
  if (type === undefined) {
    return `Invalid client quota configuration key: ${key}`;
  }
  if (!Number.isFinite(value)) {
    return `Quota ${key} must be a finite number.`;
  }
  if (value <= 0) {
    return `Quota ${key} must be greater than 0.`;
  }
  if (type === 'int' && value > 0x7fff_ffff) {
    return `Proposed value for ${key} is too large for an INT.`;
  }
  if (type === 'long' && value > Number(0x7fff_ffff_ffff_ffffn)) {
    return `Proposed value for ${key} is too large for a LONG.`;
  }
  if ((type === 'int' || type === 'long') && Math.abs(value % 1) > 1e-6) {
    return `${key} cannot be a fractional value.`;
  }
  return undefined;
}

export interface KafkaSecurityApiHandlerContext {
  readonly plainSaslAuthenticator: KafkaPlainSaslAuthenticator | undefined;
  readonly oauthBearerAuthenticator: KafkaOAuthBearerAuthenticator | undefined;
  readonly gssapiAuthenticator: KafkaGssapiAuthenticator | undefined;
  readonly gssapiServerProvider: () => KafkaGssapiServerProvider | undefined;
  readonly connectionsMaxReauthMs: number;
  readonly delegationTokenSecretKey: () => string | undefined;
  readonly delegationTokenMaxLifetimeMs: number;
  readonly delegationTokenExpiryTimeMs: number;
  readonly requireLogManager: () => KafkaLogManager;
  readonly requireController: () => KafkaRaftController;
  readonly isAuthorized: (principal: string, clientHost: string, resourceType: number, resourceName: string, operation: number) => boolean;
  readonly forwardControllerRequest: (
    apiKey: number,
    apiVersion: number,
    body: Uint8Array,
    endpoint: { readonly host: string; readonly port: number },
    forwardContext: KafkaControllerForwardContext,
  ) => Promise<Uint8Array>;
  readonly forwardScramAlterRequest: (
    body: Uint8Array,
    broker: KafkaBrokerServerAddress & { readonly nodeId: number },
  ) => Promise<Uint8Array>;
  readonly brokerAddresses: (listenerName?: string) => readonly (KafkaBrokerServerAddress & { readonly nodeId: number })[];
  readonly dispatch: (
    request: ReturnType<typeof decodeBrokerRequest>,
    signal: AbortSignal,
    listener: 'broker' | 'controller',
    listenerName: string,
    clientHost: string,
    connectionId: string,
    saslSession: KafkaSaslSession,
    quotaContext: KafkaRequestQuotaContext,
  ) => Promise<Uint8Array | null>;
}

export class KafkaSecurityApiHandler {
  private readonly delegationTokenApiHandler: KafkaDelegationTokenApiHandler;
  private readonly scramCredentialsApiHandler: KafkaScramCredentialsApiHandler;
  private readonly apiHandlers: ReadonlyMap<number, KafkaSecurityApiRequestHandler>;
  private aclAlterationTail: Promise<void> = Promise.resolve();
  private clientQuotaAlterationTail: Promise<void> = Promise.resolve();

  constructor(private readonly context: KafkaSecurityApiHandlerContext) {
    this.delegationTokenApiHandler = new KafkaDelegationTokenApiHandler(context);
    this.scramCredentialsApiHandler = new KafkaScramCredentialsApiHandler(context);
    this.apiHandlers = new Map<number, KafkaSecurityApiRequestHandler>([
      [saslHandshakeApiKey, (requestContext) => this.handleSaslHandshakeRequest(requestContext)],
      [saslAuthenticateApiKey, (requestContext) => this.handleSaslAuthenticateRequest(requestContext)],
      [createDelegationTokenApiKey, (requestContext) => this.handleCreateDelegationTokenRequest(requestContext)],
      [renewDelegationTokenApiKey, (requestContext) => this.handleRenewDelegationTokenRequest(requestContext)],
      [expireDelegationTokenApiKey, (requestContext) => this.handleExpireDelegationTokenRequest(requestContext)],
      [describeDelegationTokenApiKey, (requestContext) => this.handleDescribeDelegationTokenRequest(requestContext)],
      [describeUserScramCredentialsApiKey, (requestContext) => this.handleDescribeUserScramCredentialsRequest(requestContext)],
      [alterUserScramCredentialsApiKey, (requestContext) => this.handleAlterUserScramCredentialsRequest(requestContext)],
      [describeAclsApiKey, (requestContext) => this.handleDescribeAclsRequest(requestContext)],
      [createAclsApiKey, (requestContext) => this.handleCreateAclsRequest(requestContext)],
      [deleteAclsApiKey, (requestContext) => this.handleDeleteAclsRequest(requestContext)],
      [describeClientQuotasApiKey, (requestContext) => this.handleDescribeClientQuotasRequest(requestContext)],
      [alterClientQuotasApiKey, (requestContext) => this.handleAlterClientQuotasRequest(requestContext)],
      [envelopeApiKey, (requestContext) => this.handleEnvelopeRequest(requestContext)],
    ]);
  }

  private get connectionsMaxReauthMs(): number { return this.context.connectionsMaxReauthMs; }
  private get delegationTokenSecretKey(): string | undefined { return this.context.delegationTokenSecretKey(); }
  private requireLogManager(): KafkaLogManager { return this.context.requireLogManager(); }
  private requireController(): KafkaRaftController { return this.context.requireController(); }
  private isAuthorized(principal: string, clientHost: string, resourceType: number, resourceName: string, operation: number): boolean {
    return this.context.isAuthorized(principal, clientHost, resourceType, resourceName, operation);
  }
  private forwardControllerRequest(
    apiKey: number,
    apiVersion: number,
    body: Uint8Array,
    endpoint: { readonly host: string; readonly port: number },
    forwardContext: KafkaControllerForwardContext,
  ): Promise<Uint8Array> {
    return this.context.forwardControllerRequest(apiKey, apiVersion, body, endpoint, forwardContext);
  }
  private brokerAddresses(listenerName?: string): readonly (KafkaBrokerServerAddress & { readonly nodeId: number })[] {
    return this.context.brokerAddresses(listenerName);
  }
  private dispatch(
    request: ReturnType<typeof decodeBrokerRequest>,
    signal: AbortSignal,
    listener: 'broker' | 'controller',
    listenerName: string,
    clientHost: string,
    connectionId: string,
    saslSession: KafkaSaslSession,
    quotaContext: KafkaRequestQuotaContext,
  ): Promise<Uint8Array | null> {
    return this.context.dispatch(
      request, signal, listener, listenerName, clientHost, connectionId, saslSession, quotaContext,
    );
  }

  async dispatchSecurityApiRequest(
    request: ReturnType<typeof decodeBrokerRequest>,
    signal: AbortSignal,
    listener: 'broker' | 'controller',
    listenerName: string,
    clientHost: string,
    connectionId: string,
    saslSession: KafkaSaslSession,
    quotaContext: KafkaRequestQuotaContext,
  ): Promise<Uint8Array | null> {
    const handler = this.apiHandlers.get(request.apiKey);
    if (!handler) {
      throw new KafkaProtocolError('Kafka security API handler did not match the request');
    }
    return handler({ request, signal, listener, listenerName, clientHost, connectionId, saslSession, quotaContext });
  }

  private handleSaslHandshakeRequest({ request, saslSession }: KafkaSecurityApiRequestContext) {
    this.assertApiVersion('SaslHandshake', request.apiVersion, 0, 1);
    return handleSaslHandshake(saslSession, request.apiVersion, request.body);
  }

  private handleSaslAuthenticateRequest({ request, saslSession, clientHost }: KafkaSecurityApiRequestContext) {
    return handleSaslAuthenticate(
      saslSession,
      request.apiVersion,
      request.body,
      this.requireLogManager(),
      this.delegationTokenSecretKey,
      this.context.plainSaslAuthenticator,
      clientHost,
      this.context.oauthBearerAuthenticator,
      this.connectionsMaxReauthMs,
      this.context.gssapiServerProvider(),
      this.context.gssapiAuthenticator,
    );
  }

  private handleCreateDelegationTokenRequest({ request, saslSession, clientHost }: KafkaSecurityApiRequestContext) {
    this.assertApiVersion('CreateDelegationToken', request.apiVersion, createDelegationTokenMinVersion, createDelegationTokenMaxVersion);
    return this.createDelegationTokenResponse(request.apiVersion, request.body, saslSession, clientHost);
  }

  private handleRenewDelegationTokenRequest({ request, saslSession }: KafkaSecurityApiRequestContext) {
    this.assertApiVersion('RenewDelegationToken', request.apiVersion, renewDelegationTokenMinVersion, renewDelegationTokenMaxVersion);
    return this.renewDelegationTokenResponse(request.apiVersion, request.body, saslSession);
  }

  private handleExpireDelegationTokenRequest({ request, saslSession }: KafkaSecurityApiRequestContext) {
    this.assertApiVersion('ExpireDelegationToken', request.apiVersion, expireDelegationTokenMinVersion, expireDelegationTokenMaxVersion);
    return this.expireDelegationTokenResponse(request.apiVersion, request.body, saslSession);
  }

  private handleDescribeDelegationTokenRequest({ request, saslSession, clientHost }: KafkaSecurityApiRequestContext) {
    this.assertApiVersion('DescribeDelegationToken', request.apiVersion, describeDelegationTokenMinVersion, describeDelegationTokenMaxVersion);
    return this.describeDelegationTokenResponse(request.apiVersion, request.body, saslSession, clientHost);
  }

  private handleDescribeUserScramCredentialsRequest({ request, saslSession, clientHost }: KafkaSecurityApiRequestContext) {
    this.assertApiVersion('DescribeUserScramCredentials', request.apiVersion, 0, 0);
    return this.describeUserScramCredentialsResponse(request.body, this.clusterAuthorized(
      saslSession,
      clientHost,
      kafkaAclOperations.describe,
    ));
  }

  private async handleAlterUserScramCredentialsRequest({
    request,
    saslSession,
    clientHost,
    listenerName,
  }: KafkaSecurityApiRequestContext): Promise<Uint8Array> {
    this.assertApiVersion('AlterUserScramCredentials', request.apiVersion, 0, 0);
    try {
      return await this.alterUserScramCredentialsResponse(request.body, this.clusterAuthorized(
        saslSession,
        clientHost,
        kafkaAclOperations.alter,
      ), listenerName);
    } finally {
      request.body.fill(0);
    }
  }

  private handleDescribeAclsRequest({ request, saslSession, clientHost }: KafkaSecurityApiRequestContext) {
    this.assertApiVersion('DescribeAcls', request.apiVersion, aclsMinVersion, aclsMaxVersion);
    return this.describeAclsResponse(
      request.apiVersion,
      request.body,
      this.clusterAuthorized(saslSession, clientHost, kafkaAclOperations.describe),
    );
  }

  private handleCreateAclsRequest(context: KafkaSecurityApiRequestContext) {
    const { request, listener, clientHost, saslSession } = context;
    this.assertApiVersion('CreateAcls', request.apiVersion, aclsMinVersion, aclsMaxVersion);
    return this.createAclsResponse(
      request.apiVersion,
      request.body,
      listener,
      this.clusterAuthorized(saslSession, clientHost, kafkaAclOperations.alter),
      this.controllerForwardContext(request, clientHost, saslSession),
    );
  }

  private handleDeleteAclsRequest(context: KafkaSecurityApiRequestContext) {
    const { request, listener, clientHost, saslSession } = context;
    this.assertApiVersion('DeleteAcls', request.apiVersion, aclsMinVersion, aclsMaxVersion);
    return this.deleteAclsResponse(
      request.apiVersion,
      request.body,
      listener,
      this.clusterAuthorized(saslSession, clientHost, kafkaAclOperations.alter),
      this.controllerForwardContext(request, clientHost, saslSession),
    );
  }

  private handleDescribeClientQuotasRequest({ request, saslSession, clientHost }: KafkaSecurityApiRequestContext) {
    this.assertApiVersion('DescribeClientQuotas', request.apiVersion, clientQuotasMinVersion, clientQuotasMaxVersion);
    return this.describeClientQuotasResponse(
      request.apiVersion,
      request.body,
      this.clusterAuthorized(saslSession, clientHost, kafkaAclOperations.describe),
    );
  }

  private handleAlterClientQuotasRequest(context: KafkaSecurityApiRequestContext) {
    const { request, listener, clientHost, saslSession } = context;
    this.assertApiVersion('AlterClientQuotas', request.apiVersion, clientQuotasMinVersion, clientQuotasMaxVersion);
    return this.alterClientQuotasResponse(
      request.apiVersion,
      request.body,
      listener,
      this.clusterAuthorized(saslSession, clientHost, kafkaAclOperations.alter),
      this.controllerForwardContext(request, clientHost, saslSession),
    );
  }

  private async handleEnvelopeRequest(context: KafkaSecurityApiRequestContext): Promise<Uint8Array> {
    const { request, signal, listenerName, clientHost, connectionId, quotaContext, saslSession } = context;
    if (context.listener !== 'controller') {
      throw new KafkaProtocolError('Envelope is only supported on the controller listener');
    }
    if (request.apiVersion !== 0) {
      return encodeEnvelopeResponse({ responseData: null, errorCode: unsupportedVersion });
    }
    let envelope;
    try {
      envelope = decodeEnvelopeRequest(request.body);
    } catch {
      return encodeEnvelopeResponse({ responseData: null, errorCode: invalidRequest });
    }
    if (!this.clusterAuthorized(saslSession, clientHost, kafkaAclOperations.clusterAction)) {
      return encodeEnvelopeResponse({ responseData: null, errorCode: clusterAuthorizationFailed });
    }
    let forwardedRequest;
    let forwardedClientHost: string;
    let forwardedPrincipal = {
      principal: saslSession.principal,
      tokenAuthenticated: saslSession.tokenAuthenticated,
    };
    try {
      forwardedRequest = decodeBrokerRequest(envelope.requestData);
      forwardedClientHost = decodeEnvelopeClientHostAddress(envelope.clientHostAddress);
      if (envelope.requestPrincipal !== null) {
        forwardedPrincipal = decodeEnvelopePrincipal(envelope.requestPrincipal);
      }
    } catch {
      return encodeEnvelopeResponse({ responseData: null, errorCode: invalidRequest });
    }
    if (forwardedRequest.apiKey === envelopeApiKey ||
      (forwardedRequest.apiKey !== createAclsApiKey && forwardedRequest.apiKey !== deleteAclsApiKey &&
        forwardedRequest.apiKey !== alterClientQuotasApiKey)) {
      return encodeEnvelopeResponse({ responseData: null, errorCode: invalidRequest });
    }
    const supportedVersion = controllerApiVersions.find(({ apiKey }) => apiKey === forwardedRequest.apiKey);
    if (!supportedVersion || forwardedRequest.apiVersion < supportedVersion.minVersion ||
      forwardedRequest.apiVersion > supportedVersion.maxVersion) {
      return encodeEnvelopeResponse({ responseData: null, errorCode: unsupportedVersion });
    }
    const forwardedSession = createKafkaSaslSession();
    forwardedSession.principal = forwardedPrincipal.principal;
    forwardedSession.tokenAuthenticated = forwardedPrincipal.tokenAuthenticated;
    const forwardedBody = await this.dispatch(
      forwardedRequest,
      signal,
      'controller',
      listenerName,
      forwardedClientHost,
      connectionId,
      forwardedSession,
      quotaContext,
    );
    const responseData = forwardedBody === null
      ? null
      : encodeEnvelopeEmbeddedResponse(
        forwardedRequest.apiKey,
        forwardedRequest.apiVersion,
        forwardedRequest.correlationId,
        forwardedBody,
      );
    return encodeEnvelopeResponse({ responseData, errorCode: 0 });
  }

  private assertApiVersion(apiName: string, apiVersion: number, minimum: number, maximum: number): void {
    if (apiVersion < minimum || apiVersion > maximum) {
      throw new KafkaProtocolError(`${apiName} API version ${apiVersion} is not supported`);
    }
  }

  private clusterAuthorized(
    saslSession: KafkaSaslSession,
    clientHost: string,
    operation: number,
  ): boolean {
    return this.isAuthorized(
      saslSession.principal,
      clientHost,
      kafkaAclResourceTypes.cluster,
      clusterResourceName,
      operation,
    );
  }

  private controllerForwardContext(
    request: ReturnType<typeof decodeBrokerRequest>,
    clientHost: string,
    saslSession: KafkaSaslSession,
  ): KafkaControllerForwardContext {
    return {
      clientId: request.clientId,
      clientHost,
      principal: saslSession.principal,
      tokenAuthenticated: saslSession.tokenAuthenticated,
    };
  }

  describeAclsResponse(apiVersion: number, body: Uint8Array, authorized: boolean): Uint8Array {
    let request;
    try {
      request = decodeDescribeAclsRequest(apiVersion, body);
    } catch {
      return encodeDescribeAclsResponse(apiVersion, {
        throttleTimeMs: 0,
        errorCode: invalidRequest,
        errorMessage: 'DescribeAcls request is malformed.',
        resources: [],
      });
    }
    const filterError = validateKafkaAclFilter(request.filter, apiVersion);
    if (filterError !== undefined) {
      return encodeDescribeAclsResponse(apiVersion, {
        throttleTimeMs: 0,
        errorCode: invalidRequest,
        errorMessage: filterError,
        resources: [],
      });
    }
    if (!authorized) {
      return encodeDescribeAclsResponse(apiVersion, {
        throttleTimeMs: 0,
        errorCode: clusterAuthorizationFailed,
        errorMessage: 'The authenticated principal is not authorized to describe ACLs.',
        resources: [],
      });
    }
    const grouped = new Map<string, {
      resourceType: number;
      resourceName: string;
      patternType: number;
      acls: Array<Pick<KafkaAclBinding, 'principal' | 'host' | 'operation' | 'permissionType'>>;
    }>();
    const acls = this.requireLogManager().getAcls()
      .filter((acl) => kafkaAclFilterMatches(request.filter, acl))
      .sort(compareKafkaAcls);
    for (const acl of acls) {
      const key = JSON.stringify([acl.resourceType, acl.resourceName, acl.patternType]);
      let resource = grouped.get(key);
      if (!resource) {
        resource = {
          resourceType: acl.resourceType,
          resourceName: acl.resourceName,
          patternType: acl.patternType,
          acls: [],
        };
        grouped.set(key, resource);
      }
      resource.acls.push({
        principal: acl.principal,
        host: acl.host,
        operation: acl.operation,
        permissionType: acl.permissionType,
      });
    }
    return encodeDescribeAclsResponse(apiVersion, {
      throttleTimeMs: 0,
      errorCode: 0,
      errorMessage: null,
      resources: [...grouped.values()],
    });
  }

  describeClientQuotasResponse(apiVersion: number, body: Uint8Array, authorized: boolean): Uint8Array {
    let request;
    try {
      request = decodeDescribeClientQuotasRequest(apiVersion, body);
    } catch {
      return encodeDescribeClientQuotasResponse(apiVersion, {
        throttleTimeMs: 0,
        errorCode: invalidRequest,
        errorMessage: 'DescribeClientQuotas request is malformed.',
        entries: null,
      });
    }
    const filterError = validateKafkaClientQuotaFilter(request.components);
    if (filterError !== undefined) {
      return encodeDescribeClientQuotasResponse(apiVersion, {
        throttleTimeMs: 0,
        errorCode: invalidRequest,
        errorMessage: filterError,
        entries: null,
      });
    }
    if (!authorized) {
      return encodeDescribeClientQuotasResponse(apiVersion, {
        throttleTimeMs: 0,
        errorCode: clusterAuthorizationFailed,
        errorMessage: 'The authenticated principal is not authorized to describe client quotas.',
        entries: null,
      });
    }

    const grouped = new Map<string, {
      entity: readonly KafkaClientQuotaEntityComponent[];
      values: Array<{ key: string; value: number }>;
    }>();
    for (const record of this.requireLogManager().getClientQuotaRecords()) {
      const entityKey = clientQuotaEntityKey(record.entity);
      const entity = canonicalClientQuotaEntity(record.entity);
      if (!clientQuotaFilterMatches(request.components, request.strict, entity)) {
        continue;
      }
      let entry = grouped.get(entityKey);
      if (!entry) {
        entry = { entity, values: [] };
        grouped.set(entityKey, entry);
      }
      entry.values.push({ key: record.key, value: record.value });
    }
    const entries = [...grouped.values()]
      .map((entry) => ({ ...entry, values: entry.values.sort((left, right) => left.key.localeCompare(right.key)) }))
      .sort((left, right) => clientQuotaEntityKey(left.entity).localeCompare(clientQuotaEntityKey(right.entity)));
    return encodeDescribeClientQuotasResponse(apiVersion, {
      throttleTimeMs: 0,
      errorCode: 0,
      errorMessage: null,
      entries,
    });
  }

  alterClientQuotasResponse(
    apiVersion: number,
    body: Uint8Array,
    listener: 'broker' | 'controller',
    authorized: boolean,
    forwardContext: KafkaControllerForwardContext,
  ): Promise<Uint8Array> {
    const operation = this.clientQuotaAlterationTail.then(() =>
      this.performAlterClientQuotasResponse(apiVersion, body, listener, authorized, forwardContext));
    this.clientQuotaAlterationTail = operation.then(() => undefined, () => undefined);
    return operation;
  }

  async performAlterClientQuotasResponse(
    apiVersion: number,
    body: Uint8Array,
    listener: 'broker' | 'controller',
    authorized: boolean,
    forwardContext: KafkaControllerForwardContext,
  ): Promise<Uint8Array> {
    let request;
    try {
      request = decodeAlterClientQuotasRequest(apiVersion, body);
    } catch {
      return encodeAlterClientQuotasResponse(apiVersion, { throttleTimeMs: 0, entries: [] });
    }
    const results: KafkaAlterClientQuotasResult[] = request.entries.map((entry) => ({
      errorCode: 0,
      errorMessage: null,
      entity: entry.entity,
    }));
    if (!authorized) {
      return encodeAlterClientQuotasResponse(apiVersion, {
        throttleTimeMs: 0,
        entries: results.map((entry) => ({
          ...entry,
          errorCode: clusterAuthorizationFailed,
          errorMessage: 'The authenticated principal is not authorized to alter client quotas.',
        })),
      });
    }

    const controller = this.requireController();
    if (listener === 'broker' && !controller.isLeader && controller.leaderId >= 0) {
      const endpoint = controller.leaderEndpoint;
      if (endpoint) {
        return this.forwardControllerRequest(alterClientQuotasApiKey, apiVersion, body, endpoint, forwardContext);
      }
    }
    if (!controller.isLeader || !controller.hasCurrentMetadataLeader) {
      return encodeAlterClientQuotasResponse(apiVersion, {
        throttleTimeMs: 0,
        entries: results.map((entry) => ({
          ...entry,
          errorCode: notController,
          errorMessage: 'This node is not the active Kafka controller.',
        })),
      });
    }

    const plan = await this.planClientQuotaMutations(request, results);

    if (request.validateOnly || plan.records.length === 0) {
      return encodeAlterClientQuotasResponse(apiVersion, { throttleTimeMs: 0, entries: results });
    }
    await this.persistClientQuotaMutations(plan, results);
    return encodeAlterClientQuotasResponse(apiVersion, { throttleTimeMs: 0, entries: results });
  }

  private async planClientQuotaMutations(
    request: KafkaAlterClientQuotasRequest,
    results: KafkaAlterClientQuotasResult[],
  ): Promise<ClientQuotaMutationPlan> {
    const entityCounts = new Map<string, number>();
    for (const entry of request.entries) {
      const key = clientQuotaEntityKey(entry.entity);
      entityCounts.set(key, (entityCounts.get(key) ?? 0) + 1);
    }
    const currentByEntity = new Map<string, Map<string, number>>();
    for (const record of this.requireLogManager().getClientQuotaRecords()) {
      const entityKey = clientQuotaEntityKey(record.entity);
      let values = currentByEntity.get(entityKey);
      if (!values) {
        values = new Map();
        currentByEntity.set(entityKey, values);
      }
      values.set(record.key, record.value);
    }

    const plan: ClientQuotaMutationPlan = { records: [], entryIndexes: [] };
    for (let index = 0; index < request.entries.length; index += 1) {
      const entry = request.entries[index];
      const result = results[index];
      if (!entry || !result) {
        continue;
      }
      const entity = canonicalClientQuotaEntity(entry.entity);
      const entityKey = clientQuotaEntityKey(entity);
      const entityError = entityCounts.get(entityKey) !== 1
        ? 'Duplicate client quota entity in request.'
        : await validateKafkaClientQuotaEntity(entity);
      if (entityError !== undefined) {
        results[index] = { ...result, errorCode: invalidRequest, errorMessage: entityError };
        continue;
      }
      const entryPlan = this.planClientQuotaEntry(entry, entity, currentByEntity.get(entityKey));
      if (entryPlan.error !== undefined) {
        results[index] = { ...result, errorCode: invalidRequest, errorMessage: entryPlan.error };
        continue;
      }
      for (const record of entryPlan.records) {
        plan.records.push(record);
        plan.entryIndexes.push(index);
      }
    }
    return plan;
  }

  private planClientQuotaEntry(
    entry: KafkaAlterClientQuotasRequest['entries'][number],
    entity: readonly KafkaClientQuotaEntityComponent[],
    currentValues: ReadonlyMap<string, number> | undefined,
  ): ClientQuotaEntryPlan {
    const seenKeys = new Set<string>();
    const records: KafkaClientQuotaRecord[] = [];
    const ipEntity = entity.some(({ entityType }) => entityType === 'ip');
    for (const operation of entry.ops) {
      if (seenKeys.has(operation.key)) {
        return { records: [], error: `Duplicate quota key ${operation.key}.` };
      }
      seenKeys.add(operation.key);
      const valueError = validateKafkaClientQuotaValue(operation.key, operation.value, operation.remove, ipEntity);
      if (valueError !== undefined) {
        return { records: [], error: valueError };
      }
      const currentValue = currentValues?.get(operation.key);
      if (operation.remove && currentValue !== undefined) {
        records.push({ type: 'client-quota', entity, key: operation.key, value: 0, remove: true });
      } else if (!operation.remove && currentValue !== operation.value) {
        records.push({ type: 'client-quota', entity, key: operation.key, value: operation.value, remove: false });
      }
    }
    return { records };
  }

  private async persistClientQuotaMutations(
    plan: ClientQuotaMutationPlan,
    results: KafkaAlterClientQuotasResult[],
  ): Promise<void> {
    try {
      const status = await this.requireLogManager().alterClientQuotaRecords(plan.records, 30_000);
      if (status === 'timeout') {
        this.setClientQuotaMutationErrors(
          plan.entryIndexes,
          results,
          requestTimedOut,
          'Timed out waiting for client quota metadata to commit.',
        );
      }
    } catch (cause) {
      const message = cause instanceof Error ? cause.message : 'Client quota metadata update failed.';
      this.setClientQuotaMutationErrors(plan.entryIndexes, results, kafkaStorageError, message);
    }
  }

  private setClientQuotaMutationErrors(
    entryIndexes: readonly number[],
    results: KafkaAlterClientQuotasResult[],
    errorCode: number,
    errorMessage: string,
  ): void {
    for (const index of new Set(entryIndexes)) {
      const result = results[index];
      if (!result) {
        continue;
      }
      results[index] = { ...result, errorCode, errorMessage };
    }
  }

  async createAclsResponse(
    apiVersion: number,
    body: Uint8Array,
    listener: 'broker' | 'controller',
    authorized: boolean,
    forwardContext: KafkaControllerForwardContext,
  ): Promise<Uint8Array> {
    const operation = this.aclAlterationTail.then(() =>
      this.performCreateAclsResponse(apiVersion, body, listener, authorized, forwardContext));
    this.aclAlterationTail = operation.then(() => undefined, () => undefined);
    return operation;
  }

  async performCreateAclsResponse(
    apiVersion: number,
    body: Uint8Array,
    listener: 'broker' | 'controller',
    authorized: boolean,
    forwardContext: KafkaControllerForwardContext,
  ): Promise<Uint8Array> {
    let request;
    try {
      request = decodeCreateAclsRequest(apiVersion, body);
    } catch {
      return encodeCreateAclsResponse(apiVersion, { throttleTimeMs: 0, results: [] });
    }
    if (!authorized) {
      return encodeCreateAclsResponse(apiVersion, {
        throttleTimeMs: 0,
        results: request.creations.map(() => ({
          errorCode: clusterAuthorizationFailed,
          errorMessage: 'The authenticated principal is not authorized to create ACLs.',
        })),
      });
    }
    const controller = this.requireController();
    if (listener === 'broker' && !controller.isLeader && controller.leaderId >= 0) {
      const endpoint = controller.leaderEndpoint;
      if (endpoint) {
        return this.forwardControllerRequest(createAclsApiKey, apiVersion, body, endpoint, forwardContext);
      }
    }
    if (!controller.isLeader || !controller.hasCurrentMetadataLeader) {
      return encodeCreateAclsResponse(apiVersion, {
        throttleTimeMs: 0,
        results: request.creations.map(() => ({
          errorCode: notController,
          errorMessage: 'This node is not the active Kafka controller.',
        })),
      });
    }

    const logManager = this.requireLogManager();
    const knownAcls = new Set(logManager.getAcls().map(kafkaAclBindingKey));
    const records: KafkaAccessControlEntryRecord[] = [];
    const resultCodes = request.creations.map(() => ({ errorCode: 0, errorMessage: null as string | null }));
    const rejectedByRequestValidation = request.creations.map(() => false);
    for (let index = 0; index < request.creations.length; index += 1) {
      const binding = request.creations[index];
      if (!binding) {
        continue;
      }
      const validationError = validateKafkaAclBindingWithMetadataVersion(
        binding,
        apiVersion,
        logManager.getFeatureLevel('metadata.version'),
      );
      if (validationError !== undefined) {
        resultCodes[index] = {
          errorCode: validationError.kind === 'unsupported-version' ? unsupportedVersion : invalidRequest,
          errorMessage: validationError.message,
        };
        rejectedByRequestValidation[index] = true;
        continue;
      }
      const key = kafkaAclBindingKey(binding);
      if (knownAcls.has(key)) {
        continue;
      }
      knownAcls.add(key);
      if (records.length >= maxAclMutationRecords) {
        return encodeCreateAclsResponse(apiVersion, {
          throttleTimeMs: 0,
          results: resultCodes.map((result, resultIndex) => rejectedByRequestValidation[resultIndex]
            ? result
            : { errorCode: unknownServerError, errorMessage: null }),
        });
      }
      records.push({ type: 'access-control-entry', id: generateKafkaUuid(), ...binding });
    }
    if (records.length > 0) {
      await this.persistAclMutations(logManager, records, resultCodes, rejectedByRequestValidation);
    }
    return encodeCreateAclsResponse(apiVersion, { throttleTimeMs: 0, results: resultCodes });
  }

  private async persistAclMutations(
    logManager: KafkaLogManager,
    records: readonly KafkaAccessControlEntryRecord[],
    resultCodes: Array<{ errorCode: number; errorMessage: string | null }>,
    rejectedByRequestValidation: readonly boolean[],
  ): Promise<void> {
    try {
      const result = await logManager.alterAclRecords(records);
      if (result === 'timeout') {
        this.setAclMutationErrors(
          resultCodes,
          rejectedByRequestValidation,
          requestTimedOut,
          'Timed out waiting for ACL metadata to commit.',
        );
      }
    } catch (cause) {
      const message = cause instanceof Error ? cause.message : 'ACL metadata update failed.';
      this.setAclMutationErrors(resultCodes, rejectedByRequestValidation, kafkaStorageError, message);
    }
  }

  private setAclMutationErrors(
    results: Array<{ errorCode: number; errorMessage: string | null }>,
    rejectedByRequestValidation: readonly boolean[],
    errorCode: number,
    errorMessage: string,
  ): void {
    for (let index = 0; index < results.length; index += 1) {
      if (rejectedByRequestValidation[index]) {
        continue;
      }
      results[index] = { errorCode, errorMessage };
    }
  }

  async deleteAclsResponse(
    apiVersion: number,
    body: Uint8Array,
    listener: 'broker' | 'controller',
    authorized: boolean,
    forwardContext: KafkaControllerForwardContext,
  ): Promise<Uint8Array> {
    const operation = this.aclAlterationTail.then(() =>
      this.performDeleteAclsResponse(apiVersion, body, listener, authorized, forwardContext));
    this.aclAlterationTail = operation.then(() => undefined, () => undefined);
    return operation;
  }

  async performDeleteAclsResponse(
    apiVersion: number,
    body: Uint8Array,
    listener: 'broker' | 'controller',
    authorized: boolean,
    forwardContext: KafkaControllerForwardContext,
  ): Promise<Uint8Array> {
    let request;
    try {
      request = decodeDeleteAclsRequest(apiVersion, body);
    } catch {
      return encodeDeleteAclsResponse(apiVersion, { throttleTimeMs: 0, filterResults: [] });
    }
    if (!authorized) {
      return encodeDeleteAclsResponse(apiVersion, {
        throttleTimeMs: 0,
        filterResults: request.filters.map(() => ({
          errorCode: clusterAuthorizationFailed,
          errorMessage: 'The authenticated principal is not authorized to delete ACLs.',
          matchingAcls: [],
        })),
      });
    }
    const controller = this.requireController();
    if (listener === 'broker' && !controller.isLeader && controller.leaderId >= 0) {
      const endpoint = controller.leaderEndpoint;
      if (endpoint) {
        return this.forwardControllerRequest(deleteAclsApiKey, apiVersion, body, endpoint, forwardContext);
      }
    }
    if (!controller.isLeader || !controller.hasCurrentMetadataLeader) {
      return encodeDeleteAclsResponse(apiVersion, {
        throttleTimeMs: 0,
        filterResults: request.filters.map(() => ({
          errorCode: notController,
          errorMessage: 'This node is not the active Kafka controller.',
          matchingAcls: [],
        })),
      });
    }

    const logManager = this.requireLogManager();
    const acls = logManager.getAcls().slice().sort(compareKafkaAcls);
    const recordsById = new Map<string, KafkaRemoveAccessControlEntryRecord>();
    let oversizedAclDelete = false;
    const filterResults: KafkaDeleteAclsFilterResult[] = request.filters.map((filter) => {
      const validationError = validateKafkaAclFilter(filter, apiVersion);
      if (validationError !== undefined) {
        return { errorCode: invalidRequest, errorMessage: validationError, matchingAcls: [] };
      }
      if (oversizedAclDelete) {
        return { errorCode: invalidRequest, errorMessage: oversizedAclDeleteMessage, matchingAcls: [] };
      }
      const matchingAcls: typeof acls = [];
      for (const acl of acls) {
        if (!kafkaAclFilterMatches(filter, acl)) {
          continue;
        }
        if (recordsById.size >= maxAclMutationRecords) {
          oversizedAclDelete = true;
          break;
        }
        recordsById.set(acl.id, { type: 'remove-access-control-entry', id: acl.id });
        matchingAcls.push(acl);
      }
      if (oversizedAclDelete) {
        return { errorCode: invalidRequest, errorMessage: oversizedAclDeleteMessage, matchingAcls: [] };
      }
      return {
        errorCode: 0,
        errorMessage: null,
        matchingAcls: matchingAcls.map((acl) => ({
          errorCode: 0,
          errorMessage: null,
          acl,
        })),
      };
    });
    if (oversizedAclDelete) {
      return encodeDeleteAclsResponse(apiVersion, {
        throttleTimeMs: 0,
        filterResults: filterResults.map(() => ({
          errorCode: invalidRequest,
          errorMessage: oversizedAclDeleteMessage,
          matchingAcls: [],
        })),
      });
    }
    if (recordsById.size > 0) {
      try {
        const result = await logManager.alterAclRecords([...recordsById.values()]);
        if (result === 'timeout') {
          const errorMessage = 'Timed out waiting for ACL metadata to commit.';
          for (let index = 0; index < filterResults.length; index += 1) {
            const previous = filterResults[index];
            filterResults[index] = previous
              ? {
                errorCode: requestTimedOut,
                errorMessage,
                matchingAcls: previous.matchingAcls.map((matching) => ({
                  ...matching,
                  errorCode: requestTimedOut,
                  errorMessage,
                })),
              }
              : { errorCode: requestTimedOut, errorMessage, matchingAcls: [] };
          }
        }
      } catch (cause) {
        const message = cause instanceof Error ? cause.message : 'ACL metadata update failed.';
        for (let index = 0; index < filterResults.length; index += 1) {
          const previous = filterResults[index];
          filterResults[index] = previous
            ? {
              errorCode: kafkaStorageError,
              errorMessage: message,
              matchingAcls: previous.matchingAcls.map((matching) => ({
                ...matching,
                errorCode: kafkaStorageError,
                errorMessage: message,
              })),
            }
            : { errorCode: kafkaStorageError, errorMessage: message, matchingAcls: [] };
        }
      }
    }
    return encodeDeleteAclsResponse(apiVersion, { throttleTimeMs: 0, filterResults });
  }

  serializeDelegationTokenMutation<Response>(operation: () => Promise<Response>): Promise<Response> {
    return this.delegationTokenApiHandler.serializeDelegationTokenMutation(operation);
  }

  async createDelegationTokenResponse(
    apiVersion: number,
    body: Uint8Array,
    session: KafkaSaslSession,
    clientHost: string,
  ): Promise<Uint8Array> {
    return this.delegationTokenApiHandler.createDelegationTokenResponse(apiVersion, body, session, clientHost);
  }

  async renewDelegationTokenResponse(
    apiVersion: number,
    body: Uint8Array,
    session: KafkaSaslSession,
  ): Promise<Uint8Array> {
    return this.delegationTokenApiHandler.renewDelegationTokenResponse(apiVersion, body, session);
  }

  async expireDelegationTokenResponse(
    apiVersion: number,
    body: Uint8Array,
    session: KafkaSaslSession,
  ): Promise<Uint8Array> {
    return this.delegationTokenApiHandler.expireDelegationTokenResponse(apiVersion, body, session);
  }

  describeDelegationTokenResponse(
    apiVersion: number,
    body: Uint8Array,
    session: KafkaSaslSession,
    clientHost: string,
  ): Uint8Array {
    return this.delegationTokenApiHandler.describeDelegationTokenResponse(apiVersion, body, session, clientHost);
  }

  delegationTokenHmac(tokenId: string): Buffer | undefined {
    return this.delegationTokenApiHandler.delegationTokenHmac(tokenId);
  }

  delegationTokenForHmac(hmac: Uint8Array): KafkaDelegationTokenRecord | undefined {
    return this.delegationTokenApiHandler.delegationTokenForHmac(hmac);
  }

  delegationTokenChannelAllowed(session: KafkaSaslSession): boolean {
    return this.delegationTokenApiHandler.delegationTokenChannelAllowed(session);
  }

  describeUserScramCredentialsResponse(body: Uint8Array, authorized: boolean): Uint8Array {
    return this.scramCredentialsApiHandler.describeUserScramCredentialsResponse(body, authorized);
  }

  async alterUserScramCredentialsResponse(
    body: Uint8Array,
    authorized: boolean,
    listenerName?: string,
  ): Promise<Uint8Array> {
    return this.scramCredentialsApiHandler.alterUserScramCredentialsResponse(body, authorized, listenerName);
  }

  async performAlterUserScramCredentialsResponse(body: Uint8Array, authorized: boolean): Promise<Uint8Array> {
    return this.scramCredentialsApiHandler.performAlterUserScramCredentialsResponse(body, authorized);
  }

}
