import { createHmac, randomUUID, timingSafeEqual } from 'node:crypto';
import {
  delegationTokenAuthDisabled,
  delegationTokenAuthorizationFailed,
  delegationTokenExpired,
  delegationTokenNotFound,
  delegationTokenOwnerMismatch,
  delegationTokenRequestNotAllowed,
  invalidPrincipalType,
  invalidRequest,
  kafkaStorageError,
  notController,
  requestTimedOut,
} from '../protocol/error-codes.js';
import {
  decodeCreateDelegationTokenRequest,
  decodeDescribeDelegationTokenRequest,
  decodeExpireDelegationTokenRequest,
  decodeRenewDelegationTokenRequest,
  encodeCreateDelegationTokenResponse,
  encodeDescribeDelegationTokenResponse,
  encodeExpireDelegationTokenResponse,
  encodeRenewDelegationTokenResponse,
} from '../protocol/delegation-token.js';
import type { KafkaDelegationTokenRecord, KafkaRemoveDelegationTokenRecord } from '../protocol/metadata-record.js';
import { kafkaAclOperations, kafkaAclResourceTypes } from './acl-authorizer.js';
import type { KafkaSaslSession } from './scram-authenticator.js';
import type { KafkaSecurityApiHandlerContext } from './security-api-handler.js';
import { clusterResourceName } from './security-constants.js';

type KafkaDelegationTokenApiHandlerContext = Pick<KafkaSecurityApiHandlerContext,
  | 'delegationTokenSecretKey'
  | 'delegationTokenMaxLifetimeMs'
  | 'delegationTokenExpiryTimeMs'
  | 'requireLogManager'
  | 'requireController'
  | 'isAuthorized'
>;

function kafkaPrincipalParts(principal: string): { readonly principalType: string; readonly principalName: string } {
  const separator = principal.indexOf(':');
  return separator > 0
    ? { principalType: principal.slice(0, separator), principalName: principal.slice(separator + 1) }
    : { principalType: 'User', principalName: principal };
}

export class KafkaDelegationTokenApiHandler {
  private delegationTokenAlterationTail: Promise<void> = Promise.resolve();

  constructor(private readonly context: KafkaDelegationTokenApiHandlerContext) {}

  private get delegationTokenSecretKey(): string | undefined { return this.context.delegationTokenSecretKey(); }
  private get delegationTokenMaxLifetimeMs(): number { return this.context.delegationTokenMaxLifetimeMs; }
  private get delegationTokenExpiryTimeMs(): number { return this.context.delegationTokenExpiryTimeMs; }
  private requireLogManager() { return this.context.requireLogManager(); }
  private requireController() { return this.context.requireController(); }
  private isAuthorized(
    principal: string,
    clientHost: string,
    resourceType: number,
    resourceName: string,
    operation: number,
  ): boolean {
    return this.context.isAuthorized(principal, clientHost, resourceType, resourceName, operation);
  }

  serializeDelegationTokenMutation<Response>(operation: () => Promise<Response>): Promise<Response> {
    const task = this.delegationTokenAlterationTail.then(operation);
    this.delegationTokenAlterationTail = task.then(() => undefined, () => undefined);
    return task;
  }

  async createDelegationTokenResponse(
    apiVersion: number,
    body: Uint8Array,
    session: KafkaSaslSession,
    clientHost: string,
  ): Promise<Uint8Array> {
    let request;
    try {
      request = decodeCreateDelegationTokenRequest(apiVersion, body);
    } catch {
      return encodeCreateDelegationTokenResponse(apiVersion, {
        throttleTimeMs: 0,
        errorCode: invalidRequest,
        principalType: '',
        principalName: '',
        requesterPrincipalType: '',
        requesterPrincipalName: '',
        issueTimestampMs: 0n,
        expiryTimestampMs: 0n,
        maxTimestampMs: 0n,
        tokenId: '',
        hmac: new Uint8Array(0),
      });
    }
    const requester = kafkaPrincipalParts(session.principal);
    const owner = request.ownerPrincipalName
      ? { principalType: request.ownerPrincipalType || requester.principalType, principalName: request.ownerPrincipalName }
      : requester;
    const failure = (errorCode: number): Uint8Array => encodeCreateDelegationTokenResponse(apiVersion, {
      throttleTimeMs: 0,
      errorCode,
      principalType: owner.principalType,
      principalName: owner.principalName,
      requesterPrincipalType: requester.principalType,
      requesterPrincipalName: requester.principalName,
      issueTimestampMs: 0n,
      expiryTimestampMs: 0n,
      maxTimestampMs: 0n,
      tokenId: '',
      hmac: new Uint8Array(0),
    });
    if (!this.delegationTokenChannelAllowed(session)) {
      return failure(delegationTokenRequestNotAllowed);
    }
    if (this.delegationTokenSecretKey === undefined) {
      return failure(delegationTokenAuthDisabled);
    }
    const ownerIsRequester = owner.principalType === requester.principalType &&
      owner.principalName === requester.principalName;
    const createTokenAuthorized = ownerIsRequester
      ? this.isAuthorized(
        session.principal,
        clientHost,
        kafkaAclResourceTypes.cluster,
        clusterResourceName,
        kafkaAclOperations.createTokens,
      )
      : owner.principalType === 'User' && this.isAuthorized(
        session.principal,
        clientHost,
        kafkaAclResourceTypes.user,
        owner.principalName,
        kafkaAclOperations.createTokens,
      );
    if (!createTokenAuthorized) {
      return failure(delegationTokenAuthorizationFailed);
    }
    const renewers = request.renewers.map(({ principalType, principalName }) => ({ principalType, principalName }));
    if (renewers.some(({ principalType, principalName }) => principalType !== 'User' || principalName.length === 0)) {
      return failure(invalidPrincipalType);
    }
    const controller = this.requireController();
    if (!controller.isLeader || !controller.hasCurrentMetadataLeader) {
      return failure(notController);
    }
    return this.serializeDelegationTokenMutation(async () => {
      const now = Date.now();
      const maxLifetimeMs = request.maxLifetimeMs > 0n
        ? Math.min(this.delegationTokenMaxLifetimeMs, Number(request.maxLifetimeMs))
        : this.delegationTokenMaxLifetimeMs;
      if (!Number.isSafeInteger(maxLifetimeMs) || maxLifetimeMs < 1) {
        return failure(invalidRequest);
      }
      const issueTimestamp = BigInt(now);
      const maxTimestamp = BigInt(now + maxLifetimeMs);
      const expirationTimestamp = BigInt(Math.min(
        Number(maxTimestamp),
        now + this.delegationTokenExpiryTimeMs,
      ));
      const tokenId = randomUUID();
      const token: KafkaDelegationTokenRecord = {
        type: 'delegation-token',
        owner: `${owner.principalType}:${owner.principalName}`,
        requester: session.principal,
        renewers: renewers.map(({ principalType, principalName }) => `${principalType}:${principalName}`),
        issueTimestamp,
        maxTimestamp,
        expirationTimestamp,
        tokenId,
      };
      const hmac = this.delegationTokenHmac(tokenId);
      if (!hmac) {
        return failure(delegationTokenAuthDisabled);
      }
      try {
        const status = await this.requireLogManager().alterDelegationTokenRecords([token]);
        if (status === 'timeout') {
          return failure(requestTimedOut);
        }
      } catch {
        return failure(kafkaStorageError);
      }
      return encodeCreateDelegationTokenResponse(apiVersion, {
        throttleTimeMs: 0,
        errorCode: 0,
        principalType: owner.principalType,
        principalName: owner.principalName,
        requesterPrincipalType: requester.principalType,
        requesterPrincipalName: requester.principalName,
        issueTimestampMs: issueTimestamp,
        expiryTimestampMs: expirationTimestamp,
        maxTimestampMs: maxTimestamp,
        tokenId,
        hmac,
      });
    });
  }

  async renewDelegationTokenResponse(
    apiVersion: number,
    body: Uint8Array,
    session: KafkaSaslSession,
  ): Promise<Uint8Array> {
    let request;
    try {
      request = decodeRenewDelegationTokenRequest(apiVersion, body);
    } catch {
      return encodeRenewDelegationTokenResponse(apiVersion, {
        throttleTimeMs: 0,
        errorCode: invalidRequest,
        expiryTimestampMs: 0n,
      });
    }
    const failure = (errorCode: number): Uint8Array => encodeRenewDelegationTokenResponse(apiVersion, {
      throttleTimeMs: 0,
      errorCode,
      expiryTimestampMs: 0n,
    });
    if (!this.delegationTokenChannelAllowed(session)) {
      return failure(delegationTokenRequestNotAllowed);
    }
    if (this.delegationTokenSecretKey === undefined) {
      return failure(delegationTokenAuthDisabled);
    }
    const token = this.delegationTokenForHmac(request.hmac);
    if (!token) {
      return failure(delegationTokenNotFound);
    }
    if (token.owner !== session.principal && !token.renewers.includes(session.principal)) {
      return failure(delegationTokenOwnerMismatch);
    }
    const now = Date.now();
    if (Number(token.maxTimestamp) < now || Number(token.expirationTimestamp) < now) {
      return failure(delegationTokenExpired);
    }
    const controller = this.requireController();
    if (!controller.isLeader || !controller.hasCurrentMetadataLeader) {
      return failure(notController);
    }
    return this.serializeDelegationTokenMutation(async () => {
      const renewPeriodMs = request.renewPeriodMs > 0n
        ? Math.min(this.delegationTokenExpiryTimeMs, Number(request.renewPeriodMs))
        : this.delegationTokenExpiryTimeMs;
      const expiryTimestampMs = BigInt(Math.min(Number(token.maxTimestamp), now + renewPeriodMs));
      try {
        const status = await this.requireLogManager().alterDelegationTokenRecords([{
          ...token,
          expirationTimestamp: expiryTimestampMs,
        }]);
        return encodeRenewDelegationTokenResponse(apiVersion, {
          throttleTimeMs: 0,
          errorCode: status === 'updated' ? 0 : requestTimedOut,
          expiryTimestampMs: status === 'updated' ? expiryTimestampMs : 0n,
        });
      } catch {
        return failure(kafkaStorageError);
      }
    });
  }

  async expireDelegationTokenResponse(
    apiVersion: number,
    body: Uint8Array,
    session: KafkaSaslSession,
  ): Promise<Uint8Array> {
    let request;
    try {
      request = decodeExpireDelegationTokenRequest(apiVersion, body);
    } catch {
      return encodeExpireDelegationTokenResponse(apiVersion, {
        throttleTimeMs: 0,
        errorCode: invalidRequest,
        expiryTimestampMs: 0n,
      });
    }
    const failure = (errorCode: number): Uint8Array => encodeExpireDelegationTokenResponse(apiVersion, {
      throttleTimeMs: 0,
      errorCode,
      expiryTimestampMs: 0n,
    });
    if (!this.delegationTokenChannelAllowed(session)) {
      return failure(delegationTokenRequestNotAllowed);
    }
    if (this.delegationTokenSecretKey === undefined) {
      return failure(delegationTokenAuthDisabled);
    }
    const token = this.delegationTokenForHmac(request.hmac);
    if (!token) {
      return failure(delegationTokenNotFound);
    }
    if (token.owner !== session.principal && !token.renewers.includes(session.principal)) {
      return failure(delegationTokenOwnerMismatch);
    }
    const now = Date.now();
    if (request.expiryTimePeriodMs >= 0n &&
      (Number(token.maxTimestamp) < now || Number(token.expirationTimestamp) < now)) {
      return failure(delegationTokenExpired);
    }
    const controller = this.requireController();
    if (!controller.isLeader || !controller.hasCurrentMetadataLeader) {
      return failure(notController);
    }
    return this.serializeDelegationTokenMutation(async () => {
      const expiryTimestampMs = request.expiryTimePeriodMs < 0n
        ? BigInt(now)
        : BigInt(Math.min(
          Number(token.maxTimestamp),
          now + Number(request.expiryTimePeriodMs),
        ));
      const record: KafkaDelegationTokenRecord | KafkaRemoveDelegationTokenRecord =
        request.expiryTimePeriodMs < 0n
          ? { type: 'remove-delegation-token', tokenId: token.tokenId }
          : { ...token, expirationTimestamp: expiryTimestampMs };
      try {
        const status = await this.requireLogManager().alterDelegationTokenRecords([record]);
        return encodeExpireDelegationTokenResponse(apiVersion, {
          throttleTimeMs: 0,
          errorCode: status === 'updated' ? 0 : requestTimedOut,
          expiryTimestampMs: status === 'updated' ? expiryTimestampMs : 0n,
        });
      } catch {
        return failure(kafkaStorageError);
      }
    });
  }

  describeDelegationTokenResponse(
    apiVersion: number,
    body: Uint8Array,
    session: KafkaSaslSession,
    clientHost: string,
  ): Uint8Array {
    let request;
    try {
      request = decodeDescribeDelegationTokenRequest(apiVersion, body);
    } catch {
      return encodeDescribeDelegationTokenResponse(apiVersion, {
        throttleTimeMs: 0,
        errorCode: invalidRequest,
        tokens: [],
      });
    }
    const failure = (errorCode: number): Uint8Array => encodeDescribeDelegationTokenResponse(apiVersion, {
      throttleTimeMs: 0,
      errorCode,
      tokens: [],
    });
    if (!this.delegationTokenChannelAllowed(session)) {
      return failure(delegationTokenRequestNotAllowed);
    }
    if (this.delegationTokenSecretKey === undefined) {
      return failure(delegationTokenAuthDisabled);
    }
    if (!this.isAuthorized(
      session.principal,
      clientHost,
      kafkaAclResourceTypes.cluster,
      clusterResourceName,
      kafkaAclOperations.describeTokens,
    )) {
      return failure(delegationTokenAuthorizationFailed);
    }
    const controller = this.requireController();
    if (!controller.isLeader || !controller.hasCurrentMetadataLeader) {
      return failure(notController);
    }
    if (request.owners?.some(({ principalType, principalName }) =>
      principalType.length === 0 || principalName.length === 0)) {
      return failure(invalidPrincipalType);
    }
    const ownerFilter = request.owners === null ? undefined : new Set(request.owners.map(({ principalType, principalName }) =>
      `${principalType}:${principalName}`));
    const now = Date.now();
    const tokens = this.requireLogManager().getDelegationTokens()
      .filter((token) => Number(token.expirationTimestamp) >= now && Number(token.maxTimestamp) >= now &&
        (ownerFilter === undefined || ownerFilter.has(token.owner)))
      .map((token) => {
        const owner = kafkaPrincipalParts(token.owner);
        const requester = kafkaPrincipalParts(token.requester);
        return {
          ...owner,
          ...(apiVersion >= 3 ? {
            requesterPrincipalType: requester.principalType,
            requesterPrincipalName: requester.principalName,
          } : {}),
          issueTimestamp: token.issueTimestamp,
          expiryTimestamp: token.expirationTimestamp,
          maxTimestamp: token.maxTimestamp,
          tokenId: token.tokenId,
          hmac: this.delegationTokenHmac(token.tokenId) ?? new Uint8Array(0),
          renewers: token.renewers.map((renewer) => kafkaPrincipalParts(renewer)),
        };
      });
    return encodeDescribeDelegationTokenResponse(apiVersion, { throttleTimeMs: 0, errorCode: 0, tokens });
  }

  delegationTokenHmac(tokenId: string): Buffer | undefined {
    if (this.delegationTokenSecretKey === undefined) {
      return undefined;
    }
    return createHmac('sha512', this.delegationTokenSecretKey).update(tokenId, 'utf8').digest();
  }

  delegationTokenForHmac(hmac: Uint8Array): KafkaDelegationTokenRecord | undefined {
    const logManager = this.requireLogManager();
    for (const token of logManager.getDelegationTokens()) {
      const expected = this.delegationTokenHmac(token.tokenId);
      if (expected && expected.byteLength === hmac.byteLength && timingSafeEqual(expected, hmac)) {
        return token;
      }
    }
    return undefined;
  }

  delegationTokenChannelAllowed(session: KafkaSaslSession): boolean {
    return !session.tokenAuthenticated && (session.tlsAuthenticated ||
      (session.authenticated && session.selectedMechanism !== undefined && session.tlsEncrypted));
  }

}
