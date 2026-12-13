import { KafkaProtocolError } from '../errors.js';
import { invalidRequest, kafkaErrorMessage } from '../protocol/error-codes.js';
import { kafkaAclOperations, kafkaAclResourceTypes } from './acl-authorizer.js';
import type { KafkaLogManager } from '../storage/log-manager.js';
import type { KafkaShareStateManager } from './share-state-manager.js';
import type { KafkaShareFetchManager } from './share-fetch-manager.js';
import { shareHeartbeatError } from './share-group-state.js';
import type { KafkaRequestQuotaContext } from './connection-manager.js';
import {
  alterShareGroupOffsetsApiKey,
  alterShareGroupOffsetsMaxVersion,
  alterShareGroupOffsetsMinVersion,
  decodeDescribeShareGroupOffsetsRequest,
  deleteShareGroupOffsetsApiKey,
  deleteShareGroupOffsetsMaxVersion,
  deleteShareGroupOffsetsMinVersion,
  describeShareGroupOffsetsApiKey,
  describeShareGroupOffsetsMaxVersion,
  describeShareGroupOffsetsMinVersion,
  type KafkaDescribeShareGroupOffsetsRequestGroup,
} from '../protocol/share-offsets.js';
import type { KafkaGroupCoordinator } from './group-coordinator.js';
import type { KafkaSaslSession } from './scram-authenticator.js';
import {
  decodeShareAcknowledgeRequest,
  decodeShareFetchRequest,
  decodeShareGroupDescribeRequest,
  decodeShareGroupHeartbeatRequest,
  encodeShareAcknowledgeResponse,
  encodeShareFetchResponse,
  encodeShareGroupDescribeResponse,
  encodeShareGroupHeartbeatResponse,
  shareAcknowledgeApiKey,
  shareFetchApiKey,
  shareGroupDescribeApiKey,
  shareGroupHeartbeatApiKey,
} from '../protocol/share.js';
import {
  decodeShareStateDeleteRequest,
  decodeShareStateInitializeRequest,
  decodeShareStateReadRequest,
  decodeShareStateSummaryRequest,
  decodeShareStateWriteRequest,
  deleteShareGroupStateApiKey,
  encodeShareStateDeleteResponse,
  encodeShareStateInitializeResponse,
  encodeShareStateReadResponse,
  encodeShareStateSummaryResponse,
  encodeShareStateWriteResponse,
  initializeShareGroupStateApiKey,
  readShareGroupStateApiKey,
  readShareGroupStateSummaryApiKey,
  readShareGroupStateSummaryMaxVersion,
  readShareGroupStateSummaryMinVersion,
  writeShareGroupStateApiKey,
} from '../protocol/share-state.js';
import type { decodeBrokerRequest } from './protocol.js';

export interface KafkaShareGroupApiContext {
  readonly errors: {
    readonly clusterAuthorizationFailed: number;
    readonly clusterResourceName: string;
    readonly groupAuthorizationFailed: number;
    readonly topicAuthorizationFailed: number;
  };
  readonly isAuthorized: (
    principal: string,
    clientHost: string,
    resourceType: number,
    resourceName: string,
    operation: number,
  ) => boolean;
  readonly groupAuthorizedOperations: (principal: string, clientHost: string, groupId: string) => number;
  readonly requireGroupCoordinator: () => KafkaGroupCoordinator;
  readonly requireLogManager: () => KafkaLogManager;
  readonly requireShareFetchManager: () => KafkaShareFetchManager;
  readonly requireShareStateManager: () => KafkaShareStateManager;
  readonly fetchResponseDataBytesLimit: () => number;
  readonly fetchResponseReservationBytes: () => number;
  readonly alterShareGroupOffsetsResponse: (
    apiVersion: number,
    body: Uint8Array,
    principal: string,
    clientHost: string,
    listenerName?: string,
  ) => Promise<Uint8Array>;
  readonly deleteShareGroupOffsetsResponse: (
    apiVersion: number,
    body: Uint8Array,
    principal: string,
    clientHost: string,
    listenerName?: string,
  ) => Promise<Uint8Array>;
  readonly describeShareGroupOffsetsResponse: (
    apiVersion: number,
    groups: readonly KafkaDescribeShareGroupOffsetsRequestGroup[],
    principal: string,
    clientHost: string,
    listenerName?: string,
  ) => Promise<Uint8Array>;
}

type dispatchShareGroupApiRequestHandler = (...args: Parameters<typeof dispatchShareGroupApiRequest>) => ReturnType<typeof dispatchShareGroupApiRequest>;

const dispatchShareGroupApiRequestHandlers: ReadonlyMap<number, dispatchShareGroupApiRequestHandler> = new Map([
  [initializeShareGroupStateApiKey, async (...args) => {
    const [context, request, , clientHost, , saslSession, ] = args;
    if (request.apiVersion !== 0) {
            throw new KafkaProtocolError(
              'InitializeShareGroupState API version ' + request.apiVersion + ' is not supported',
            );
          }
          const stateRequest = decodeShareStateInitializeRequest(request.body);
          if (!context.isAuthorized(
            saslSession.principal,
            clientHost,
            kafkaAclResourceTypes.cluster,
            context.errors.clusterResourceName,
            kafkaAclOperations.clusterAction,
          )) {
            return encodeShareStateInitializeResponse({
              results: stateRequest.topics.map((topic) => ({
                topicId: topic.topicId,
                partitions: topic.partitions.map((partition) => ({
                  partition: partition.partition,
                  errorCode: context.errors.clusterAuthorizationFailed,
                  errorMessage: kafkaErrorMessage(context.errors.clusterAuthorizationFailed),
                })),
              })),
            });
          }
          const results = await Promise.all(stateRequest.topics.map(async (topic) => ({
            topicId: topic.topicId,
            partitions: await Promise.all(topic.partitions.map(async (partition) => ({
              partition: partition.partition,
              errorCode: await context.requireShareStateManager().initializeCoordinatorState({
                groupId: stateRequest.groupId,
                topicId: topic.topicId,
                partition: partition.partition,
              }, partition.stateEpoch, partition.startOffset),
              errorMessage: null,
            }))),
          })));
          return encodeShareStateInitializeResponse({ results });
  }],
  [readShareGroupStateApiKey, async (...args) => {
    const [context, request, , clientHost, , saslSession, ] = args;
    if (request.apiVersion !== 0) {
            throw new KafkaProtocolError(
              'ReadShareGroupState API version ' + request.apiVersion + ' is not supported',
            );
          }
          const stateRequest = decodeShareStateReadRequest(request.body);
          if (!context.isAuthorized(
            saslSession.principal,
            clientHost,
            kafkaAclResourceTypes.cluster,
            context.errors.clusterResourceName,
            kafkaAclOperations.clusterAction,
          )) {
            return encodeShareStateReadResponse({
              results: stateRequest.topics.map((topic) => ({
                topicId: topic.topicId,
                partitions: topic.partitions.map((partition) => ({
                  partition: partition.partition,
                  errorCode: context.errors.clusterAuthorizationFailed,
                  errorMessage: kafkaErrorMessage(context.errors.clusterAuthorizationFailed),
                  stateEpoch: 0,
                  startOffset: 0n,
                  stateBatches: [],
                })),
              })),
            });
          }
          const results = await Promise.all(stateRequest.topics.map(async (topic) => ({
            topicId: topic.topicId,
            partitions: await Promise.all(topic.partitions.map(async (partition) => {
              const result = await context.requireShareStateManager().readCoordinatorState({
                groupId: stateRequest.groupId,
                topicId: topic.topicId,
                partition: partition.partition,
              }, partition.leaderEpoch);
              return {
                partition: partition.partition,
                errorCode: result.errorCode,
                errorMessage: null,
                stateEpoch: result.state?.stateEpoch ?? -1,
                startOffset: result.state?.startOffset ?? -1n,
                stateBatches: result.state?.stateBatches ?? [],
              };
            })),
          })));
          return encodeShareStateReadResponse({ results });
  }],
  [writeShareGroupStateApiKey, async (...args) => {
    const [context, request, , clientHost, , saslSession, ] = args;
    if (request.apiVersion < 0 || request.apiVersion > 1) {
            throw new KafkaProtocolError(
              'WriteShareGroupState API version ' + request.apiVersion + ' is not supported',
            );
          }
          const stateRequest = decodeShareStateWriteRequest(request.apiVersion, request.body);
          if (!context.isAuthorized(
            saslSession.principal,
            clientHost,
            kafkaAclResourceTypes.cluster,
            context.errors.clusterResourceName,
            kafkaAclOperations.clusterAction,
          )) {
            return encodeShareStateWriteResponse({
              results: stateRequest.topics.map((topic) => ({
                topicId: topic.topicId,
                partitions: topic.partitions.map((partition) => ({
                  partition: partition.partition,
                  errorCode: context.errors.clusterAuthorizationFailed,
                  errorMessage: kafkaErrorMessage(context.errors.clusterAuthorizationFailed),
                })),
              })),
            });
          }
          const results = await Promise.all(stateRequest.topics.map(async (topic) => ({
            topicId: topic.topicId,
            partitions: await Promise.all(topic.partitions.map(async (partition) => ({
              partition: partition.partition,
              errorCode: await context.requireShareStateManager().writeCoordinatorState({
                groupId: stateRequest.groupId,
                topicId: topic.topicId,
                partition: partition.partition,
              }, partition),
              errorMessage: null,
            }))),
          })));
          return encodeShareStateWriteResponse({ results });
  }],
  [deleteShareGroupStateApiKey, async (...args) => {
    const [context, request, , clientHost, , saslSession, ] = args;
    if (request.apiVersion !== 0) {
            throw new KafkaProtocolError(
              'DeleteShareGroupState API version ' + request.apiVersion + ' is not supported',
            );
          }
          const stateRequest = decodeShareStateDeleteRequest(request.body);
          if (!context.isAuthorized(
            saslSession.principal,
            clientHost,
            kafkaAclResourceTypes.cluster,
            context.errors.clusterResourceName,
            kafkaAclOperations.clusterAction,
          )) {
            return encodeShareStateDeleteResponse({
              results: stateRequest.topics.map((topic) => ({
                topicId: topic.topicId,
                partitions: topic.partitions.map((partition) => ({
                  partition: partition.partition,
                  errorCode: context.errors.clusterAuthorizationFailed,
                  errorMessage: kafkaErrorMessage(context.errors.clusterAuthorizationFailed),
                })),
              })),
            });
          }
          const results = await Promise.all(stateRequest.topics.map(async (topic) => ({
            topicId: topic.topicId,
            partitions: await Promise.all(topic.partitions.map(async (partition) => ({
              partition: partition.partition,
              errorCode: await context.requireShareStateManager().deleteCoordinatorState({
                groupId: stateRequest.groupId,
                topicId: topic.topicId,
                partition: partition.partition,
              }),
              errorMessage: null,
            }))),
          })));
          return encodeShareStateDeleteResponse({ results });
  }],
  [readShareGroupStateSummaryApiKey, async (...args) => {
    const [context, request, , clientHost, , saslSession, ] = args;
    if (request.apiVersion < readShareGroupStateSummaryMinVersion ||
            request.apiVersion > readShareGroupStateSummaryMaxVersion) {
            throw new KafkaProtocolError(
              'ReadShareGroupStateSummary API version ' + request.apiVersion + ' is not supported',
            );
          }
          const stateRequest = decodeShareStateSummaryRequest(request.apiVersion, request.body);
          if (!context.isAuthorized(
            saslSession.principal,
            clientHost,
            kafkaAclResourceTypes.cluster,
            context.errors.clusterResourceName,
            kafkaAclOperations.clusterAction,
          )) {
            return encodeShareStateSummaryResponse(request.apiVersion, {
              results: stateRequest.topics.map((topic) => ({
                topicId: topic.topicId,
                partitions: topic.partitions.map((partition) => ({
                  partition: partition.partition,
                  errorCode: context.errors.clusterAuthorizationFailed,
                  errorMessage: kafkaErrorMessage(context.errors.clusterAuthorizationFailed),
                  stateEpoch: 0,
                  leaderEpoch: 0,
                  startOffset: 0n,
                  deliveryCompleteCount: -1,
                })),
              })),
            });
          }
          const results = await Promise.all(stateRequest.topics.map(async (topic) => ({
            topicId: topic.topicId,
            partitions: await Promise.all(topic.partitions.map(async (partition) => {
              const result = await context.requireShareStateManager().readCoordinatorState({
                groupId: stateRequest.groupId,
                topicId: topic.topicId,
                partition: partition.partition,
              }, partition.leaderEpoch);
              return {
                partition: partition.partition,
                errorCode: result.errorCode,
                errorMessage: null,
                stateEpoch: result.state?.stateEpoch ?? -1,
                leaderEpoch: result.state?.leaderEpoch ?? -1,
                startOffset: result.state?.startOffset ?? -1n,
                deliveryCompleteCount: result.state?.deliveryCompleteCount ?? -1,
              };
            })),
          })));
          return encodeShareStateSummaryResponse(request.apiVersion, { results });
  }],
  [shareGroupHeartbeatApiKey, async (...args) => {
    const [context, request, , clientHost, , saslSession, ] = args;
    if (request.apiVersion !== 1) {
            throw new KafkaProtocolError(`ShareGroupHeartbeat API version ${request.apiVersion} is not supported`);
          }
          const groupRequest = decodeShareGroupHeartbeatRequest(request.apiVersion, request.body);
          if (!context.isAuthorized(
            saslSession.principal,
            clientHost,
            kafkaAclResourceTypes.group,
            groupRequest.groupId,
            kafkaAclOperations.read,
          )) {
            return encodeShareGroupHeartbeatResponse(
              request.apiVersion,
              shareHeartbeatError(context.errors.groupAuthorizationFailed),
            );
          }
          if (groupRequest.memberId.length === 0 || groupRequest.memberId.length > 36) {
            return encodeShareGroupHeartbeatResponse(request.apiVersion, shareHeartbeatError(invalidRequest));
          }
          if ((groupRequest.subscribedTopicNames ?? []).some((topicName) => !context.isAuthorized(
            saslSession.principal,
            clientHost,
            kafkaAclResourceTypes.topic,
            topicName,
            kafkaAclOperations.describe,
          ))) {
            return encodeShareGroupHeartbeatResponse(
              request.apiVersion,
              shareHeartbeatError(context.errors.topicAuthorizationFailed),
            );
          }
          const response = await context.requireGroupCoordinator().shareGroupHeartbeat(
            request.apiVersion,
            groupRequest,
            request.clientId ?? '',
            clientHost,
          );
          return encodeShareGroupHeartbeatResponse(request.apiVersion, response);
  }],
  [describeShareGroupOffsetsApiKey, async (...args) => {
    const [context, request, , clientHost, , saslSession, ] = args;
    if (request.apiVersion < describeShareGroupOffsetsMinVersion ||
            request.apiVersion > describeShareGroupOffsetsMaxVersion) {
            throw new KafkaProtocolError(
              'DescribeShareGroupOffsets API version ' + request.apiVersion + ' is not supported',
            );
          }
          const offsetsRequest = decodeDescribeShareGroupOffsetsRequest(request.apiVersion, request.body);
          return context.describeShareGroupOffsetsResponse(
            request.apiVersion,
            offsetsRequest.groups,
            saslSession.principal,
            clientHost,
          );
  }],
  [alterShareGroupOffsetsApiKey, async (...args) => {
    const [context, request, , clientHost, , saslSession, ] = args;
    if (request.apiVersion < alterShareGroupOffsetsMinVersion ||
            request.apiVersion > alterShareGroupOffsetsMaxVersion) {
            throw new KafkaProtocolError(
              'AlterShareGroupOffsets API version ' + request.apiVersion + ' is not supported',
            );
          }
          return context.alterShareGroupOffsetsResponse(request.apiVersion, request.body, saslSession.principal, clientHost);
  }],
  [deleteShareGroupOffsetsApiKey, async (...args) => {
    const [context, request, , clientHost, , saslSession, ] = args;
    if (request.apiVersion < deleteShareGroupOffsetsMinVersion ||
            request.apiVersion > deleteShareGroupOffsetsMaxVersion) {
            throw new KafkaProtocolError(
              'DeleteShareGroupOffsets API version ' + request.apiVersion + ' is not supported',
            );
          }
          return context.deleteShareGroupOffsetsResponse(request.apiVersion, request.body, saslSession.principal, clientHost);
  }],
  [shareGroupDescribeApiKey, async (...args) => {
    const [context, request, , clientHost, , saslSession, ] = args;
    if (request.apiVersion !== 1) {
            throw new KafkaProtocolError(`ShareGroupDescribe API version ${request.apiVersion} is not supported`);
          }
          const groupRequest = decodeShareGroupDescribeRequest(request.apiVersion, request.body);
          const response = context.requireGroupCoordinator().describeShareGroups(
            groupRequest.groupIds,
            groupRequest.includeAuthorizedOperations,
          );
          const groups = response.groups.map((group) => {
            const groupAuthorized = context.isAuthorized(
              saslSession.principal,
              clientHost,
              kafkaAclResourceTypes.group,
              group.groupId,
              kafkaAclOperations.describe,
            );
            const topicAuthorized = group.errorCode !== 0 || group.members.every((member) =>
              member.assignment.topicPartitions.every((topic) => context.isAuthorized(
                saslSession.principal,
                clientHost,
                kafkaAclResourceTypes.topic,
                topic.topicName,
                kafkaAclOperations.describe,
              )));
            if (groupAuthorized && topicAuthorized) {
              return {
                ...group,
                authorizedOperations: groupRequest.includeAuthorizedOperations && group.errorCode === 0
                  ? context.groupAuthorizedOperations(saslSession.principal, clientHost, group.groupId)
                  : -0x8000_0000,
              };
            }
            return {
              ...group,
              errorCode: groupAuthorized ? context.errors.topicAuthorizationFailed : context.errors.groupAuthorizationFailed,
              errorMessage: groupAuthorized
                ? 'The group has described topic(s) that the client is not authorized to describe.'
                : null,
              groupState: '',
              groupEpoch: 0,
              assignmentEpoch: 0,
              assignorName: '',
              members: [],
              authorizedOperations: -0x8000_0000,
            };
          });
          return encodeShareGroupDescribeResponse(request.apiVersion, { ...response, groups });
  }],
  [shareFetchApiKey, async (...args) => {
    const [context, request, signal, clientHost, connectionId, saslSession, quotaContext, listenerName] = args;
    if (request.apiVersion < 1 || request.apiVersion > 2) {
            throw new KafkaProtocolError('ShareFetch API version ' + request.apiVersion + ' is not supported');
          }
          const shareRequest = decodeShareFetchRequest(request.apiVersion, request.body);
          if (shareRequest.groupId === null) {
            return encodeShareFetchResponse(request.apiVersion, {
              throttleTimeMs: 0,
              errorCode: invalidRequest,
              errorMessage: null,
              acquisitionLockTimeoutMs: 0,
              responses: [],
              nodeEndpoints: [],
            });
          }
          if (shareRequest.groupId !== null && !context.isAuthorized(
            saslSession.principal,
            clientHost,
            kafkaAclResourceTypes.group,
            shareRequest.groupId,
            kafkaAclOperations.read,
          )) {
            return encodeShareFetchResponse(request.apiVersion, {
              throttleTimeMs: 0,
              errorCode: context.errors.groupAuthorizationFailed,
              errorMessage: null,
              acquisitionLockTimeoutMs: 0,
              responses: [],
              nodeEndpoints: [],
            });
          }
          if (shareRequest.memberId === null || shareRequest.memberId.length === 0 || shareRequest.memberId.length > 36) {
            return encodeShareFetchResponse(request.apiVersion, {
              throttleTimeMs: 0,
              errorCode: invalidRequest,
              errorMessage: null,
              acquisitionLockTimeoutMs: 0,
              responses: [],
              nodeEndpoints: [],
            });
          }
          const logManager = context.requireLogManager();
          const responseDataBytesLimit = context.fetchResponseDataBytesLimit();
          const responseReservationBytes = context.fetchResponseReservationBytes();
          const response = await context.requireShareFetchManager().fetch(
            request.apiVersion,
            { ...shareRequest, maxBytes: Math.min(shareRequest.maxBytes, responseDataBytesLimit) },
            connectionId,
            signal,
            (topicId) => {
              const name = logManager.getTopicName(topicId);
              return name === undefined || context.isAuthorized(
                saslSession.principal,
                clientHost,
                kafkaAclResourceTypes.topic,
                name,
                kafkaAclOperations.read,
              );
            },
            {
              maxFirstBatchBytes: responseDataBytesLimit,
              reserve: async () => quotaContext.reserveResponseBytes?.(responseReservationBytes),
              release: () => quotaContext.releaseResponseBytes?.(responseReservationBytes),
            },
            listenerName,
          );
          return response === null ? null : encodeShareFetchResponse(request.apiVersion, response);
  }],
  [shareAcknowledgeApiKey, async (...args) => {
    const [context, request, , clientHost, , saslSession, , listenerName] = args;
    if (request.apiVersion < 1 || request.apiVersion > 2) {
            throw new KafkaProtocolError(
              'ShareAcknowledge API version ' + request.apiVersion + ' is not supported',
            );
          }
          const shareRequest = decodeShareAcknowledgeRequest(request.apiVersion, request.body);
          if (shareRequest.groupId === null) {
            return encodeShareAcknowledgeResponse(request.apiVersion, {
              throttleTimeMs: 0,
              errorCode: invalidRequest,
              errorMessage: null,
              acquisitionLockTimeoutMs: 0,
              responses: [],
              nodeEndpoints: [],
            });
          }
          if (shareRequest.groupId !== null && !context.isAuthorized(
            saslSession.principal,
            clientHost,
            kafkaAclResourceTypes.group,
            shareRequest.groupId,
            kafkaAclOperations.read,
          )) {
            return encodeShareAcknowledgeResponse(request.apiVersion, {
              throttleTimeMs: 0,
              errorCode: context.errors.groupAuthorizationFailed,
              errorMessage: null,
              acquisitionLockTimeoutMs: 0,
              responses: [],
              nodeEndpoints: [],
            });
          }
          if (shareRequest.memberId === null || shareRequest.memberId.length === 0 || shareRequest.memberId.length > 36) {
            return encodeShareAcknowledgeResponse(request.apiVersion, {
              throttleTimeMs: 0,
              errorCode: invalidRequest,
              errorMessage: null,
              acquisitionLockTimeoutMs: 0,
              responses: [],
              nodeEndpoints: [],
            });
          }
          const logManager = context.requireLogManager();
          const response = await context.requireShareFetchManager().acknowledge(
            request.apiVersion,
            shareRequest,
            (topicId) => {
              const name = logManager.getTopicName(topicId);
              return name === undefined || context.isAuthorized(
                saslSession.principal,
                clientHost,
                kafkaAclResourceTypes.topic,
                name,
                kafkaAclOperations.read,
              );
            },
            listenerName,
          );
          return encodeShareAcknowledgeResponse(request.apiVersion, response);
  }],
]);

export async function dispatchShareGroupApiRequest(
  context: KafkaShareGroupApiContext,
  request: ReturnType<typeof decodeBrokerRequest>,
  signal: AbortSignal,
  clientHost: string,
  connectionId: string,
  saslSession: KafkaSaslSession,
  quotaContext: KafkaRequestQuotaContext,
  listenerName?: string,
): Promise<Uint8Array | null>{
  const handler = dispatchShareGroupApiRequestHandlers.get(request.apiKey);
  if (handler === undefined) {
    throw new KafkaProtocolError('Kafka share group API handler did not match the request');
  }
  return handler(context, request, signal, clientHost, connectionId, saslSession, quotaContext, listenerName);
}
