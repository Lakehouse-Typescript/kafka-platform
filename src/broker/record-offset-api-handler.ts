import { KafkaProtocolError } from '../errors.js';
import {
  fencedLeaderEpoch,
  kafkaStorageError,
  notLeaderOrFollower,
  topicAuthorizationFailed,
  unknownLeaderEpoch,
  unknownTopicOrPartition,
} from '../protocol/error-codes.js';
import { kafkaAclOperations, kafkaAclResourceTypes } from './acl-authorizer.js';
import { type KafkaRequestQuotaContext } from './connection-manager.js';
import { produceApiKey } from '../protocol/produce.js';
import { listOffsetsApiKey } from '../protocol/list-offsets.js';
import {
  decodeOffsetForLeaderEpochRequest,
  encodeOffsetForLeaderEpochResponse,
  offsetForLeaderEpochApiKey,
  offsetForLeaderEpochApiMaxVersion,
  offsetForLeaderEpochApiMinVersion,
  type KafkaOffsetForLeaderEpochResponseTopic,
} from '../protocol/leader-epoch.js';
import { type KafkaSaslSession } from './scram-authenticator.js';
import { offsetCommitApiKey, offsetFetchApiKey } from '../protocol/consumer.js';
import { encodeFetchSnapshotResponse, fetchSnapshotApiKey } from '../raft/fetch-snapshot-protocol.js';
import { decodeFetchRequest, encodeFetchResponse, fetchApiKey } from '../protocol/fetch.js';
import { type decodeBrokerRequest, decodeOffsetFetchRequest, decodeOffsetCommitRequest, encodeOffsetCommitResponse, encodeOffsetFetchResponse } from './protocol.js';
import type { KafkaGroupCoordinator, KafkaOffsetCommitTopicRequest } from './group-coordinator.js';
import type {
  KafkaOffsetFetchRequest,
  KafkaOffsetFetchRequestGroup,
  KafkaOffsetFetchRequestTopic,
  KafkaOffsetFetchResponseGroup,
  KafkaOffsetFetchResponseTopic,
} from '../protocol/offset.js';
import type { KafkaLogManager } from '../storage/log-manager.js';
import type { KafkaRaftController } from '../raft/controller.js';

export interface KafkaRecordOffsetApiHandlerContext {
  readonly clusterResourceName: string;
  readonly defaultEncodedResponseBytes: number;
  readonly maxResponseBytes: number;
  readonly errors: {
    readonly clusterAuthorizationFailed: number;
    readonly coordinatorNotAvailable: number;
    readonly groupAuthorizationFailed: number;
    readonly topicAuthorizationFailed: number;
    readonly unknownTopicId: number;
  };
  readonly fetchResponse: (body: Uint8Array, signal: AbortSignal, apiVersion: number, principal: string, clientHost: string, clientId: string | null, quotaContext: KafkaRequestQuotaContext) => Promise<Uint8Array | null>;
  readonly fetchResponseReservationBytes: () => number;
  readonly isAuthorized: (principal: string, clientHost: string, resourceType: number, resourceName: string, operation: number) => boolean;
  readonly listOffsetsResponse: (apiVersion: number, body: Uint8Array, principal: string, clientHost: string) => Promise<Uint8Array>;
  readonly offsetForLeaderEpochResponse: (apiVersion: number, body: Uint8Array, principal: string, clientHost: string) => Uint8Array;
  readonly produceResponse: (apiVersion: number, body: Uint8Array, signal: AbortSignal, principal: string, clientHost: string, clientId: string | null, quotaContext: KafkaRequestQuotaContext) => Promise<Uint8Array | null>;
  readonly requireController: () => KafkaRaftController;
  readonly requireGroupCoordinator: () => KafkaGroupCoordinator;
  readonly requireLogManager: () => KafkaLogManager;
}

interface KafkaOffsetForLeaderEpochApiContext {
  readonly nodeId: number;
  readonly clusterResourceName: string;
  readonly isAuthorized: KafkaRecordOffsetApiHandlerContext['isAuthorized'];
  readonly requireLogManager: KafkaRecordOffsetApiHandlerContext['requireLogManager'];
}

interface KafkaOffsetFetchTopicRoute {
  readonly topic: KafkaOffsetFetchRequestTopic;
  readonly topicId: string | undefined;
  readonly name: string | undefined;
  readonly authorized: boolean;
}

type KafkaOffsetFetchCoordinatorResult = Awaited<ReturnType<KafkaGroupCoordinator['fetchOffsetsResult']>>;

function offsetFetchGroupsForRequest(
  apiVersion: number,
  request: KafkaOffsetFetchRequest,
): readonly KafkaOffsetFetchRequestGroup[] {
  if (apiVersion >= 8) {
    return request.groups ?? [];
  }
  if (request.groupId === undefined) {
    return [];
  }
  return [{ groupId: request.groupId, topics: request.topics ?? null }];
}

function offsetTopicNameForVersion(
  apiVersion: number,
  topicId: string | undefined,
  topicName: string | null | undefined,
  logManager: KafkaLogManager,
): string | undefined {
  if (apiVersion >= 10) {
    if (topicId === undefined) {
      return undefined;
    }
    return logManager.getTopicName(topicId);
  }
  return topicName ?? undefined;
}

function offsetFetchTopicRoutes(
  context: KafkaRecordOffsetApiHandlerContext,
  request: KafkaOffsetFetchRequestGroup,
  apiVersion: number,
  logManager: KafkaLogManager,
  principal: string,
  clientHost: string,
): KafkaOffsetFetchTopicRoute[] | null {
  if (request.topics === null) {
    return null;
  }
  return request.topics.map((topic) => {
    const topicId = topic.topicId;
    const name = offsetTopicNameForVersion(apiVersion, topicId, topic.name, logManager);
    const authorized = name !== undefined && context.isAuthorized(
      principal,
      clientHost,
      kafkaAclResourceTypes.topic,
      name,
      kafkaAclOperations.describe,
    );
    return { topic, topicId, name, authorized };
  });
}

function offsetFetchCoordinatorTopics(
  routes: KafkaOffsetFetchTopicRoute[] | null,
  apiVersion: number,
  coordinatorRouteIndexes: number[],
): Array<{ readonly name: string; readonly topicId?: string; readonly partitions: readonly number[] }> | null {
  if (routes === null) {
    return null;
  }
  return routes.flatMap(({ topic, topicId, name, authorized }, routeIndex) => {
    if (name === undefined || !authorized) {
      return [];
    }
    coordinatorRouteIndexes.push(routeIndex);
    return [{ name, ...(apiVersion >= 10 && topicId !== undefined ? { topicId } : {}), partitions: topic.partitions }];
  });
}

function buildOffsetFetchTopicResponses(
  context: KafkaRecordOffsetApiHandlerContext,
  apiVersion: number,
  routes: KafkaOffsetFetchTopicRoute[] | null,
  result: KafkaOffsetFetchCoordinatorResult,
  coordinatorRouteIndexes: readonly number[],
  logManager: KafkaLogManager,
  principal: string,
  clientHost: string,
): KafkaOffsetFetchResponseTopic[] {
  const fetchedByRoute = new Map(coordinatorRouteIndexes.map((routeIndex, index) => [
    routeIndex,
    result.topics[index],
  ]));
  if (routes === null) {
    return result.topics.flatMap((topic) => {
      if (!context.isAuthorized(
        principal,
        clientHost,
        kafkaAclResourceTypes.topic,
        topic.name,
        kafkaAclOperations.describe,
      )) {
        return [];
      }
      const topicId = apiVersion >= 10 ? logManager.getTopicId(topic.name) : undefined;
      if (apiVersion >= 10 && topicId === undefined) {
        return [];
      }
      return [{ ...topic, ...(topicId === undefined ? {} : { topicId }) }];
    });
  }
  const fetchedTopics: KafkaOffsetFetchResponseTopic[] = [];
  const errorTopics: KafkaOffsetFetchResponseTopic[] = [];
  routes.forEach(({ topic, topicId, name, authorized }, routeIndex) => {
    if (name === undefined) {
      errorTopics.push({
        ...(topicId === undefined ? {} : { topicId }),
        name: null,
        partitions: topic.partitions.map((partitionIndex) => ({
          partitionIndex,
          committedOffset: -1n,
          committedLeaderEpoch: -1,
          metadata: null,
          errorCode: context.errors.unknownTopicId,
        })),
      });
      return;
    }
    if (!authorized) {
      errorTopics.push({
        name,
        ...(apiVersion >= 10 && topicId !== undefined ? { topicId } : {}),
        partitions: topic.partitions.map((partitionIndex) => ({
          partitionIndex,
          committedOffset: -1n,
          committedLeaderEpoch: -1,
          metadata: null,
          errorCode: context.errors.topicAuthorizationFailed,
        })),
      });
      return;
    }
    const fetched = fetchedByRoute.get(routeIndex);
    fetchedTopics.push({
      name,
      ...(apiVersion >= 10 && topicId !== undefined ? { topicId } : {}),
      partitions: topic.partitions.map((partitionIndex) => fetched?.partitions.find((partition) =>
        partition.partitionIndex === partitionIndex) ?? {
        partitionIndex,
        committedOffset: -1n,
        committedLeaderEpoch: -1,
        metadata: null,
        errorCode: result.errorCode || context.errors.coordinatorNotAvailable,
      }),
    });
  });
  return [...fetchedTopics, ...errorTopics];
}

async function offsetFetchGroupResponse(
  context: KafkaRecordOffsetApiHandlerContext,
  apiVersion: number,
  request: KafkaOffsetFetchRequest,
  group: KafkaOffsetFetchRequestGroup,
  logManager: KafkaLogManager,
  principal: string,
  clientHost: string,
): Promise<KafkaOffsetFetchResponseGroup> {
  if (!context.isAuthorized(
    principal,
    clientHost,
    kafkaAclResourceTypes.group,
    group.groupId,
    kafkaAclOperations.describe,
  )) {
    let topics: KafkaOffsetFetchResponseTopic[] = [];
    if (apiVersion < 2) {
      topics = (group.topics ?? []).map((topic) => ({
        name: topic.name ?? null,
        partitions: topic.partitions.map((partitionIndex) => ({
          partitionIndex,
          committedOffset: -1n,
          committedLeaderEpoch: -1,
          metadata: '',
          errorCode: context.errors.groupAuthorizationFailed,
        })),
      }));
    }
    return { groupId: group.groupId, errorCode: context.errors.groupAuthorizationFailed, topics };
  }
  const routes = offsetFetchTopicRoutes(context, group, apiVersion, logManager, principal, clientHost);
  const coordinatorRouteIndexes: number[] = [];
  const coordinatorTopics = offsetFetchCoordinatorTopics(routes, apiVersion, coordinatorRouteIndexes);
  const result = await context.requireGroupCoordinator().fetchOffsetsResult(group.groupId, coordinatorTopics, {
    apiVersion,
    requireStable: request.requireStable ?? false,
    ...(group.memberId === undefined ? {} : { memberId: group.memberId }),
    ...(group.memberEpoch === undefined ? {} : { memberEpoch: group.memberEpoch }),
  });
  const topics = buildOffsetFetchTopicResponses(
    context,
    apiVersion,
    routes,
    result,
    coordinatorRouteIndexes,
    logManager,
    principal,
    clientHost,
  );
  return {
    groupId: group.groupId,
    errorCode: result.errorCode,
    topics: apiVersion >= 2 && result.errorCode !== 0 ? [] : topics,
  };
}

type dispatchRecordAndOffsetApiRequestHandler = (...args: Parameters<typeof dispatchRecordAndOffsetApiRequest>) => ReturnType<typeof dispatchRecordAndOffsetApiRequest>;

const dispatchRecordAndOffsetApiRequestHandlers: ReadonlyMap<number, dispatchRecordAndOffsetApiRequestHandler> = new Map([
  [produceApiKey, async (...args) => {
    const [context, request, signal, , clientHost, saslSession, quotaContext] = args;
    if (request.apiVersion < 3 || request.apiVersion > 13) {
            throw new KafkaProtocolError(`Produce API version ${request.apiVersion} is not supported`);
          }
          return context.produceResponse(
            request.apiVersion,
            request.body,
            signal,
            saslSession.principal,
            clientHost,
            request.clientId,
            quotaContext,
          );
  }],
  [fetchApiKey, async (...args) => {
    const [context, request, signal, listener, clientHost, saslSession, quotaContext] = args;
    if (listener === 'controller') {
      if (request.apiVersion < 4 || request.apiVersion > 18) {
        throw new KafkaProtocolError(`Controller Fetch API version ${request.apiVersion} is not supported`);
      }
      if (!context.isAuthorized(
        saslSession.principal,
        clientHost,
        kafkaAclResourceTypes.cluster,
        context.clusterResourceName,
        kafkaAclOperations.clusterAction,
      )) {
        if (request.apiVersion >= 7) {
          return encodeFetchResponse(request.apiVersion, [], {
            throttleTimeMs: 0,
            errorCode: context.errors.clusterAuthorizationFailed,
          });
        }
        const fetchRequest = decodeFetchRequest(request.apiVersion, request.body);
        const topics = fetchRequest.topics.map((topic) => ({
          name: topic.name,
          ...(topic.topicId === undefined ? {} : { topicId: topic.topicId }),
          partitions: topic.partitions.map(({ partitionIndex }) => ({
            partitionIndex,
            errorCode: context.errors.clusterAuthorizationFailed,
            highWatermark: -1n,
            lastStableOffset: -1n,
            logStartOffset: -1n,
            abortedTransactions: null,
            preferredReadReplica: -1,
            records: null,
          })),
        }));
        return encodeFetchResponse(request.apiVersion, topics, {
          throttleTimeMs: 0,
          errorCode: context.errors.clusterAuthorizationFailed,
          sessionId: fetchRequest.sessionId,
        });
      }
      const fetchRequest = decodeFetchRequest(request.apiVersion, request.body);
      const logManager = context.requireLogManager();
      return context.requireController().handleFetchApiRequest(
        request.apiVersion,
        fetchRequest,
        logManager,
        signal,
        {
          maxResponseBytes: context.maxResponseBytes,
          reserveBytes: async (bytes) => quotaContext.reserveResponseBytes?.(bytes),
          releaseBytes: (bytes) => quotaContext.releaseResponseBytes?.(bytes),
        },
      );
    }
    if (request.apiVersion < 4 || request.apiVersion > 18) {
      throw new KafkaProtocolError(`Fetch API version ${request.apiVersion} is not supported`);
    }
    return context.fetchResponse(
      request.body,
      signal,
      request.apiVersion,
      saslSession.principal,
      clientHost,
      request.clientId,
      quotaContext,
    );
  }],
  [fetchSnapshotApiKey, async (...args) => {
    const [context, request, , listener, clientHost, saslSession, quotaContext] = args;
    if (listener !== 'controller') {
            throw new KafkaProtocolError('FetchSnapshot is only supported on the controller listener');
          }
          if (!context.isAuthorized(
            saslSession.principal,
            clientHost,
            kafkaAclResourceTypes.cluster,
            context.clusterResourceName,
            kafkaAclOperations.clusterAction,
          )) {
            return encodeFetchSnapshotResponse(request.apiVersion, {
              throttleTimeMs: 0,
              errorCode: context.errors.clusterAuthorizationFailed,
              topics: [],
            });
          }
          await quotaContext.reserveResponseBytes?.(context.fetchResponseReservationBytes());
          return context.requireController().handleFetchSnapshotRequest(
            request.apiVersion,
            request.body,
            context.requireLogManager(),
            Math.min(context.maxResponseBytes, context.defaultEncodedResponseBytes),
          );
  }],
  [listOffsetsApiKey, async (...args) => {
    const [context, request, , , clientHost, saslSession, ] = args;
    if (request.apiVersion < 1 || request.apiVersion > 11) {
            throw new KafkaProtocolError(`ListOffsets API version ${request.apiVersion} is not supported`);
          }
          return context.listOffsetsResponse(request.apiVersion, request.body, saslSession.principal, clientHost);
  }],
  [offsetForLeaderEpochApiKey, async (...args) => {
    const [context, request, , , clientHost, saslSession, ] = args;
    if (request.apiVersion < offsetForLeaderEpochApiMinVersion ||
            request.apiVersion > offsetForLeaderEpochApiMaxVersion) {
            throw new KafkaProtocolError(`OffsetForLeaderEpoch API version ${request.apiVersion} is not supported`);
          }
          return context.offsetForLeaderEpochResponse(request.apiVersion, request.body, saslSession.principal, clientHost);
  }],
  [offsetCommitApiKey, async (...args) => {
    const [context, request, , , clientHost, saslSession, ] = args;
    if (request.apiVersion < 2 || request.apiVersion > 10) {
            throw new KafkaProtocolError(`OffsetCommit API version ${request.apiVersion} is not supported`);
          }
          const groupRequest = decodeOffsetCommitRequest(request.apiVersion, request.body);
          const logManager = context.requireLogManager();
          const routes = groupRequest.topics.map((topic) => {
            const topicId = topic.topicId;
            const name = offsetTopicNameForVersion(request.apiVersion, topicId, topic.name, logManager);
            return { topic, topicId, name };
          });
          const groupAuthorized = context.isAuthorized(
            saslSession.principal,
            clientHost,
            kafkaAclResourceTypes.group,
            groupRequest.groupId,
            kafkaAclOperations.read,
          );
          if (!groupAuthorized) {
            return encodeOffsetCommitResponse(request.apiVersion, routes.map(({ topic, topicId, name }) => ({
              name: name ?? null,
              ...(request.apiVersion >= 10 && topicId !== undefined ? { topicId } : {}),
              partitions: topic.partitions.map(({ partitionIndex }) => ({
                partitionIndex,
                errorCode: context.errors.groupAuthorizationFailed,
              })),
            })));
          }
          const routeErrors = routes.map(({ topic }) => new Array<number | undefined>(topic.partitions.length));
          const coordinatorTopics: KafkaOffsetCommitTopicRequest[] = [];
          const coordinatorRouteIndexes: number[] = [];
          routes.forEach(({ topic, topicId, name }, routeIndex) => {
            if (name === undefined) {
              return;
            }
            const authorized = context.isAuthorized(
              saslSession.principal,
              clientHost,
              kafkaAclResourceTypes.topic,
              name,
              kafkaAclOperations.read,
            );
            if (!authorized) {
              routeErrors[routeIndex] = topic.partitions.map(() => context.errors.topicAuthorizationFailed);
              return;
            }
            const knownPartitions = logManager.getTopicPartitionMetadata(name);
            const validPartitions: KafkaOffsetCommitTopicRequest['partitions'][number][] = [];
            topic.partitions.forEach((partition, partitionPosition) => {
              if (!knownPartitions.some(({ partition: knownPartition }) => knownPartition === partition.partitionIndex)) {
                const errors = routeErrors[routeIndex];
                if (errors) {
                  errors[partitionPosition] = unknownTopicOrPartition;
                }
                return;
              }
              validPartitions.push({
                ...partition,
                committedMetadata: partition.committedMetadata ?? null,
              });
            });
            if (validPartitions.length === 0) {
              return;
            }
            coordinatorRouteIndexes.push(routeIndex);
            coordinatorTopics.push({
              name,
              ...(request.apiVersion >= 10 && topicId !== undefined ? { topicId } : {}),
              partitions: validPartitions,
            });
          });
          const committedTopics = coordinatorTopics.length === 0
            ? []
            : await context.requireGroupCoordinator().commitOffsets({
              groupId: groupRequest.groupId,
              generationId: groupRequest.generationId,
              memberId: groupRequest.memberId,
              apiVersion: request.apiVersion,
              ...(groupRequest.groupInstanceId === undefined ? {} : { groupInstanceId: groupRequest.groupInstanceId }),
              ...(groupRequest.retentionTimeMs === undefined ? {} : { retentionTimeMs: groupRequest.retentionTimeMs }),
              topics: coordinatorTopics,
            });
          const committedByRoute = new Map(coordinatorRouteIndexes.map((routeIndex, index) => [
            routeIndex,
            committedTopics[index],
          ]));
          const responseTopics = routes.map(({ topic, topicId, name }, routeIndex) => {
            if (name === undefined) {
              return {
                ...(topicId === undefined ? {} : { topicId }),
                name: null,
                partitions: topic.partitions.map(({ partitionIndex }) => ({ partitionIndex, errorCode: context.errors.unknownTopicId })),
              };
            }
            const committed = committedByRoute.get(routeIndex);
            return {
              name,
              ...(request.apiVersion >= 10 && topicId !== undefined ? { topicId } : {}),
              partitions: topic.partitions.map(({ partitionIndex }, partitionPosition) => {
                const preflightError = routeErrors[routeIndex]?.[partitionPosition];
                if (preflightError !== undefined) {
                  return { partitionIndex, errorCode: preflightError };
                }
                return committed?.partitions.find((partition) => partition.partitionIndex === partitionIndex) ??
                  { partitionIndex, errorCode: context.errors.coordinatorNotAvailable };
              }),
            };
          });
          return encodeOffsetCommitResponse(request.apiVersion, responseTopics);
  }],
  [offsetFetchApiKey, async (...args) => {
    const [context, request, , , clientHost, saslSession, ] = args;
    if (request.apiVersion < 1 || request.apiVersion > 10) {
      throw new KafkaProtocolError(`OffsetFetch API version ${request.apiVersion} is not supported`);
    }
    const groupRequest = decodeOffsetFetchRequest(request.apiVersion, request.body);
    const logManager = context.requireLogManager();
    const responseGroups: KafkaOffsetFetchResponseGroup[] = [];
    for (const group of offsetFetchGroupsForRequest(request.apiVersion, groupRequest)) {
      responseGroups.push(await offsetFetchGroupResponse(
        context,
        request.apiVersion,
        groupRequest,
        group,
        logManager,
        saslSession.principal,
        clientHost,
      ));
    }
    if (request.apiVersion < 8) {
      const group = responseGroups[0];
      return encodeOffsetFetchResponse(request.apiVersion, group?.topics ?? [], group?.errorCode ?? 0);
    }
    return encodeOffsetFetchResponse(request.apiVersion, [], 0, 0, responseGroups);
  }],
]);

export async function dispatchRecordAndOffsetApiRequest(
  context: KafkaRecordOffsetApiHandlerContext,
  request: ReturnType<typeof decodeBrokerRequest>,
  signal: AbortSignal,
  listener: 'broker' | 'controller',
  clientHost: string,
  saslSession: KafkaSaslSession,
  quotaContext: KafkaRequestQuotaContext,
): Promise<Uint8Array | null>{
  const handler = dispatchRecordAndOffsetApiRequestHandlers.get(request.apiKey);
  if (handler === undefined) {
    throw new KafkaProtocolError('Kafka record and offset API handler did not match the request');
  }
  return handler(context, request, signal, listener, clientHost, saslSession, quotaContext);
}

export function offsetForLeaderEpochApiResponse(
  context: KafkaOffsetForLeaderEpochApiContext,
  apiVersion: number,
  body: Uint8Array,
  principal: string,
  clientHost: string,
): Uint8Array {
  const logManager = context.requireLogManager();
  const request = decodeOffsetForLeaderEpochRequest(apiVersion, body);
  const clusterAuthorized = context.isAuthorized(
    principal,
    clientHost,
    kafkaAclResourceTypes.cluster,
    context.clusterResourceName,
    kafkaAclOperations.clusterAction,
  );
  const topicAuthorization = new Map<string, boolean>();
  if (!clusterAuthorized) {
    for (const topic of request.topics) {
      if (!topicAuthorization.has(topic.name)) {
        topicAuthorization.set(topic.name, context.isAuthorized(
          principal,
          clientHost,
          kafkaAclResourceTypes.topic,
          topic.name,
          kafkaAclOperations.describe,
        ));
      }
    }
  }
  const responseTopic = (topicName: string, partitions: KafkaOffsetForLeaderEpochResponseTopic['partitions']):
    KafkaOffsetForLeaderEpochResponseTopic => ({ name: topicName, partitions });
  const topics: KafkaOffsetForLeaderEpochResponseTopic[] = request.topics.map((topic) => {
    const topicLogs = logManager.getTopic(topic.name);
    const topicMetadata = logManager.getTopicPartitionMetadata(topic.name);
    const partitions = topic.partitions.map((partition) => {
      const emptyResponse = (errorCode: number) => ({
        partitionIndex: partition.partitionIndex,
        errorCode,
        leaderEpoch: -1,
        endOffset: -1n,
      });
      if (!clusterAuthorized && !topicAuthorization.get(topic.name)) {
        return emptyResponse(topicAuthorizationFailed);
      }
      const metadata = topicMetadata[partition.partitionIndex];
      if (!metadata) {
        return emptyResponse(unknownTopicOrPartition);
      }
      if (!metadata.replicas.includes(context.nodeId)) {
        return emptyResponse(notLeaderOrFollower);
      }
      const log = topicLogs?.[partition.partitionIndex];
      if (!log) {
        return emptyResponse(kafkaStorageError);
      }
      const requestedCurrentLeaderEpoch = partition.currentLeaderEpoch ?? -1;
      if (requestedCurrentLeaderEpoch >= 0 && requestedCurrentLeaderEpoch < metadata.leaderEpoch) {
        return emptyResponse(fencedLeaderEpoch);
      }
      if (requestedCurrentLeaderEpoch > metadata.leaderEpoch) {
        return emptyResponse(unknownLeaderEpoch);
      }
      if (metadata.leaderId !== context.nodeId) {
        return emptyResponse(notLeaderOrFollower);
      }
      const epochEndOffset = log.endOffsetForLeaderEpoch(partition.leaderEpoch, metadata.leaderEpoch);
      return {
        partitionIndex: partition.partitionIndex,
        errorCode: 0,
        leaderEpoch: epochEndOffset?.epoch ?? -1,
        endOffset: epochEndOffset?.endOffset ?? -1n,
      };
    });
    return responseTopic(topic.name, partitions);
  });
  return encodeOffsetForLeaderEpochResponse(apiVersion, { throttleTimeMs: 0, topics });
}
