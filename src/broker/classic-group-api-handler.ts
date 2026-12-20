import { KafkaProtocolError } from '../errors.js';
import { decodeKafkaUuid } from '../protocol/uuid.js';
import {
  decodeFindCoordinatorRequest,
  decodeHeartbeatRequest,
  decodeJoinGroupRequest,
  decodeLeaveGroupRequest,
  decodeSyncGroupRequest,
  encodeFindCoordinatorResponse,
  encodeHeartbeatResponse,
  encodeJoinGroupResponse,
  encodeLeaveGroupResponse,
  encodeSyncGroupResponse,
  findCoordinatorApiKey,
  heartbeatApiKey,
  joinGroupApiKey,
  leaveGroupApiKey,
  syncGroupApiKey,
} from '../protocol/consumer.js';
import {
  decodeDeleteGroupsRequest,
  decodeDescribeGroupsRequest,
  decodeListGroupsRequest,
  deleteGroupsApiKey,
  describeGroupsApiKey,
  encodeDeleteGroupsResponse,
  encodeDescribeGroupsResponse,
  encodeListGroupsResponse,
  listGroupsApiKey,
} from '../protocol/group-admin.js';
import {
  decodeOffsetDeleteRequestV0,
  encodeOffsetDeleteResponseV0,
  offsetDeleteApiKey,
} from '../protocol/offset-admin.js';
import { kafkaAclOperations, kafkaAclResourceTypes } from './acl-authorizer.js';
import type { KafkaGroupCoordinator } from './group-coordinator.js';
import type { KafkaCoordinatorTopicKind } from './coordinator-topic-initializer.js';
import type { decodeBrokerRequest } from './protocol.js';
import type { KafkaSaslSession } from './scram-authenticator.js';
import type { KafkaShareCoordinatorAddress, KafkaSharePartitionIdentity, KafkaShareStateManager } from './share-state-manager.js';

export interface KafkaClassicGroupApiContext {
  readonly errors: {
    readonly clusterAuthorizationFailed: number;
    readonly clusterResourceName: string;
    readonly coordinatorNotAvailable: number;
    readonly groupAuthorizationFailed: number;
    readonly inconsistentGroupProtocol: number;
    readonly invalidRequest: number;
    readonly topicAuthorizationFailed: number;
    readonly transactionalIdAuthorizationFailed: number;
    readonly unknownTopicOrPartition: number;
  };
  readonly isAuthorized: (
    principal: string,
    clientHost: string,
    resourceType: number,
    resourceName: string,
    operation: number,
  ) => boolean;
  readonly requireGroupCoordinator: () => KafkaGroupCoordinator;
  readonly requestCoordinatorTopic: (kind: KafkaCoordinatorTopicKind) => void;
  readonly isTopicPartitionKnown: (topicName: string, partitionIndex: number) => boolean;
  readonly findGroupCoordinator: (groupId: string) => {
    readonly errorCode: number;
    readonly broker: KafkaShareCoordinatorAddress & { readonly rack?: string | null };
  };
  readonly findTransactionCoordinator: (transactionalId: string) => {
    readonly errorCode: number;
    readonly broker: KafkaShareCoordinatorAddress & { readonly rack?: string | null };
  };
  readonly requireShareStateManager: () => KafkaShareStateManager;
  readonly brokerAddresses: () => readonly (KafkaShareCoordinatorAddress & { readonly rack?: string | null })[];
}

function parseShareCoordinatorKey(key: string): KafkaSharePartitionIdentity | null {
  const partitionSeparator = key.lastIndexOf(':');
  const topicSeparator = key.lastIndexOf(':', partitionSeparator - 1);
  if (topicSeparator <= 0 || partitionSeparator <= topicSeparator + 1) {
    return null;
  }
  const topicId = key.slice(topicSeparator + 1, partitionSeparator);
  const groupId = key.slice(0, topicSeparator);
  const partitionText = key.slice(partitionSeparator + 1);
  if (groupId.trim().length === 0 || !/^\d+$/.test(partitionText)) {
    return null;
  }
  let canonicalTopicId: string;
  try {
    canonicalTopicId = decodeKafkaUuid(Buffer.from(topicId, 'base64url'), 'Kafka share coordinator topic ID');
  } catch {
    return null;
  }
  const partition = Number(partitionText);
  return canonicalTopicId === topicId && Number.isSafeInteger(partition) && partition <= 0x7fff_ffff
    ? { groupId, topicId, partition }
    : null;
}

type dispatchClassicGroupApiRequestHandler = (...args: Parameters<typeof dispatchClassicGroupApiRequest>) => ReturnType<typeof dispatchClassicGroupApiRequest>;

const dispatchClassicGroupApiRequestHandlers: ReadonlyMap<number, dispatchClassicGroupApiRequestHandler> = new Map([
  [findCoordinatorApiKey, async (...args) => {
    const [context, request, , clientHost, saslSession] = args;
    if (request.apiVersion < 0 || request.apiVersion > 6) {
            throw new KafkaProtocolError(`FindCoordinator API version ${request.apiVersion} is not supported`);
          }
          const coordinatorRequest = decodeFindCoordinatorRequest(request.apiVersion, request.body);
          const groupCoordinator = context.requireGroupCoordinator();
          const lookups = coordinatorRequest.keys.map((key) => {
            let errorCode: number;
            let broker: ReturnType<typeof groupCoordinator.findCoordinator>['broker'];
            if (coordinatorRequest.keyType === 0 && !context.isAuthorized(
              saslSession.principal,
              clientHost,
              kafkaAclResourceTypes.group,
              key,
              kafkaAclOperations.describe,
            )) {
              errorCode = context.errors.groupAuthorizationFailed;
              broker = groupCoordinator.findCoordinator('').broker;
            } else if (coordinatorRequest.keyType === 1 && !context.isAuthorized(
              saslSession.principal,
              clientHost,
              kafkaAclResourceTypes.transactionalId,
              key,
              kafkaAclOperations.describe,
            )) {
              errorCode = context.errors.transactionalIdAuthorizationFailed;
              broker = groupCoordinator.findCoordinator('').broker;
            } else if (coordinatorRequest.keyType === 2 && request.apiVersion >= 6 && !context.isAuthorized(
              saslSession.principal,
              clientHost,
              kafkaAclResourceTypes.cluster,
              context.errors.clusterResourceName,
              kafkaAclOperations.clusterAction,
            )) {
              errorCode = context.errors.clusterAuthorizationFailed;
              broker = groupCoordinator.findCoordinator('').broker;
            } else if (coordinatorRequest.keyType === 0) {
              const result = context.findGroupCoordinator(key);
              errorCode = result.errorCode;
              broker = result.broker;
            } else if (coordinatorRequest.keyType === 1) {
              const result = context.findTransactionCoordinator(key);
              errorCode = result.errorCode;
              broker = result.broker;
            } else if (coordinatorRequest.keyType === 2 && request.apiVersion >= 6) {
              const shareIdentity = parseShareCoordinatorKey(key);
              const result = shareIdentity === null
                ? { errorCode: context.errors.invalidRequest, broker: groupCoordinator.findCoordinator('').broker }
                : context.requireShareStateManager().findCoordinator(
                  shareIdentity,
                  context.brokerAddresses(),
                  groupCoordinator.findCoordinator('').broker,
                );
              errorCode = result.errorCode;
              broker = result.broker;
            } else {
              errorCode = context.errors.invalidRequest;
              broker = groupCoordinator.findCoordinator('').broker;
            }
            if (errorCode === context.errors.coordinatorNotAvailable && key.length > 0) {
              if (coordinatorRequest.keyType === 0) {
                context.requestCoordinatorTopic('group');
              } else if (coordinatorRequest.keyType === 1) {
                context.requestCoordinatorTopic('transaction');
              } else if (coordinatorRequest.keyType === 2 && request.apiVersion >= 6) {
                context.requestCoordinatorTopic('share');
              }
            }
            return {
              key,
              errorCode,
              errorMessage: null,
              nodeId: errorCode === 0 ? broker.nodeId : -1,
              host: errorCode === 0 ? broker.host : '',
              port: errorCode === 0 ? broker.port : -1,
            };
          });
          if (request.apiVersion <= 3) {
            const result = lookups[0] ?? {
              key: '',
              errorCode: context.errors.invalidRequest,
              errorMessage: null,
              nodeId: -1,
              host: '',
              port: -1,
            };
            if (request.apiVersion === 0) {
              return encodeFindCoordinatorResponse(0, {
                apiVersion: 0,
                errorCode: result.errorCode,
                coordinator: { nodeId: result.nodeId, host: result.host, port: result.port },
              });
            }
            return encodeFindCoordinatorResponse(request.apiVersion, {
              apiVersion: request.apiVersion as 1 | 2 | 3,
              throttleTimeMs: 0,
              errorCode: result.errorCode,
              errorMessage: result.errorMessage,
              coordinator: { nodeId: result.nodeId, host: result.host, port: result.port },
            });
          }
          return encodeFindCoordinatorResponse(request.apiVersion, {
            apiVersion: request.apiVersion as 4 | 5 | 6,
            throttleTimeMs: 0,
            coordinators: lookups,
          });
  }],
  [joinGroupApiKey, async (...args) => {
    const [context, request, signal, clientHost, saslSession] = args;
    if (request.apiVersion < 0 || request.apiVersion > 9) {
            throw new KafkaProtocolError(`JoinGroup API version ${request.apiVersion} is not supported`);
          }
          const groupRequest = {
            ...decodeJoinGroupRequest(request.apiVersion, request.body),
            apiVersion: request.apiVersion,
            clientId: request.clientId ?? '',
            clientHost,
          };
          if (!context.isAuthorized(
            saslSession.principal,
            clientHost,
            kafkaAclResourceTypes.group,
            groupRequest.groupId,
            kafkaAclOperations.read,
          )) {
            return encodeJoinGroupResponse(request.apiVersion, {
              throttleTimeMs: 0,
              errorCode: context.errors.groupAuthorizationFailed,
              generationId: -1,
              protocolType: null,
              protocolName: null,
              leader: '',
              memberId: groupRequest.memberId,
              skipAssignment: false,
              members: [],
            });
          }
          const response = await context.requireGroupCoordinator().joinGroup(
            groupRequest,
            signal,
            (topicName) => context.isAuthorized(
              saslSession.principal,
              clientHost,
              kafkaAclResourceTypes.topic,
              topicName,
              kafkaAclOperations.describe,
            ),
          );
          return encodeJoinGroupResponse(request.apiVersion, response);
  }],
  [heartbeatApiKey, async (...args) => {
    const [context, request, , clientHost, saslSession] = args;
    if (request.apiVersion < 0 || request.apiVersion > 4) {
            throw new KafkaProtocolError(`Heartbeat API version ${request.apiVersion} is not supported`);
          }
          const groupRequest = decodeHeartbeatRequest(request.apiVersion, request.body);
          if (!context.isAuthorized(
            saslSession.principal,
            clientHost,
            kafkaAclResourceTypes.group,
            groupRequest.groupId,
            kafkaAclOperations.read,
          )) {
            return encodeHeartbeatResponse(request.apiVersion, {
              throttleTimeMs: 0,
              errorCode: context.errors.groupAuthorizationFailed,
            });
          }
          return encodeHeartbeatResponse(request.apiVersion, {
            throttleTimeMs: 0,
            errorCode: context.requireGroupCoordinator().heartbeat(groupRequest),
          });
  }],
  [leaveGroupApiKey, async (...args) => {
    const [context, request, , clientHost, saslSession] = args;
    if (request.apiVersion < 0 || request.apiVersion > 5) {
            throw new KafkaProtocolError(`LeaveGroup API version ${request.apiVersion} is not supported`);
          }
          const groupRequest = decodeLeaveGroupRequest(request.apiVersion, request.body);
          if (!context.isAuthorized(
            saslSession.principal,
            clientHost,
            kafkaAclResourceTypes.group,
            groupRequest.groupId,
            kafkaAclOperations.read,
          )) {
            return encodeLeaveGroupResponse(request.apiVersion, {
              errorCode: context.errors.groupAuthorizationFailed,
              throttleTimeMs: 0,
              members: groupRequest.members.map((member) => ({
                memberId: member.memberId,
                groupInstanceId: member.groupInstanceId ?? null,
                errorCode: context.errors.groupAuthorizationFailed,
              })),
            });
          }
          const response = await context.requireGroupCoordinator().leaveGroup(groupRequest);
          return encodeLeaveGroupResponse(request.apiVersion, response);
  }],
  [syncGroupApiKey, async (...args) => {
    const [context, request, signal, clientHost, saslSession] = args;
    if (request.apiVersion < 0 || request.apiVersion > 5) {
            throw new KafkaProtocolError(`SyncGroup API version ${request.apiVersion} is not supported`);
          }
          const groupRequest = decodeSyncGroupRequest(request.apiVersion, request.body);
          if (request.apiVersion >= 5 && (groupRequest.protocolType == null || groupRequest.protocolName == null)) {
            return encodeSyncGroupResponse(request.apiVersion, {
              throttleTimeMs: 0,
              errorCode: context.errors.inconsistentGroupProtocol,
              protocolType: null,
              protocolName: null,
              assignment: new Uint8Array(),
            });
          }
          if (!context.isAuthorized(
            saslSession.principal,
            clientHost,
            kafkaAclResourceTypes.group,
            groupRequest.groupId,
            kafkaAclOperations.read,
          )) {
            return encodeSyncGroupResponse(request.apiVersion, {
              throttleTimeMs: 0,
              errorCode: context.errors.groupAuthorizationFailed,
              protocolType: null,
              protocolName: null,
              assignment: new Uint8Array(),
            });
          }
          const response = await context.requireGroupCoordinator().syncGroup(groupRequest, signal);
          return encodeSyncGroupResponse(request.apiVersion, response);
  }],
  [describeGroupsApiKey, async (...args) => {
    const [context, request, , clientHost, saslSession] = args;
    if (request.apiVersion < 0 || request.apiVersion > 6) {
            throw new KafkaProtocolError(`DescribeGroups API version ${request.apiVersion} is not supported`);
          }
          const groupRequest = decodeDescribeGroupsRequest(request.apiVersion, request.body);
          const groups = context.requireGroupCoordinator().describeGroups(groupRequest.groupIds, request.apiVersion)
            .map((group) => {
              if (context.isAuthorized(
                saslSession.principal,
                clientHost,
                kafkaAclResourceTypes.group,
                group.groupId,
                kafkaAclOperations.describe,
              )) {
                return group;
              }
              return {
                ...group,
                errorCode: context.errors.groupAuthorizationFailed,
                ...(request.apiVersion >= 6
                  ? { errorMessage: 'The authenticated principal is not authorized to describe this group.' }
                  : {}),
                groupState: '',
                protocolType: '',
                protocolData: '',
                members: [],
              };
            });
          return encodeDescribeGroupsResponse(request.apiVersion, groups);
  }],
  [listGroupsApiKey, async (...args) => {
    const [context, request, , clientHost, saslSession] = args;
    if (request.apiVersion < 0 || request.apiVersion > 5) {
            throw new KafkaProtocolError(`ListGroups API version ${request.apiVersion} is not supported`);
          }
          const groupRequest = decodeListGroupsRequest(request.apiVersion, request.body);
          const groups = context.requireGroupCoordinator().listGroups(
            groupRequest.statesFilter,
            groupRequest.typesFilter,
          ).filter((group) =>
            context.isAuthorized(
              saslSession.principal,
              clientHost,
              kafkaAclResourceTypes.cluster,
              context.errors.clusterResourceName,
              kafkaAclOperations.describe,
            ) || context.isAuthorized(
              saslSession.principal,
              clientHost,
              kafkaAclResourceTypes.group,
              group.groupId,
              kafkaAclOperations.describe,
            ));
          return encodeListGroupsResponse(request.apiVersion, 0, groups);
  }],
  [deleteGroupsApiKey, async (...args) => {
    const [context, request, , clientHost, saslSession] = args;
    if (request.apiVersion < 0 || request.apiVersion > 3) {
            throw new KafkaProtocolError(`DeleteGroups API version ${request.apiVersion} is not supported`);
          }
          const groupRequest = decodeDeleteGroupsRequest(request.apiVersion, request.body);
          const authorizedGroupIds = groupRequest.groupIds.filter((groupId) => context.isAuthorized(
            saslSession.principal,
            clientHost,
            kafkaAclResourceTypes.group,
            groupId,
            kafkaAclOperations.delete,
          ));
          const authorizedGroupIdSet = new Set(authorizedGroupIds);
          const deleted = await context.requireGroupCoordinator().deleteGroups(authorizedGroupIds);
          const deletedById = new Map(deleted.map((result) => [result.groupId, result]));
          const results = groupRequest.groupIds.map((groupId) => {
            const deletionResult = deletedById.get(groupId);
            if (deletionResult !== undefined) {
              return deletionResult;
            }
            return authorizedGroupIdSet.has(groupId)
              ? { groupId, errorCode: context.errors.coordinatorNotAvailable, errorMessage: null }
              : {
                groupId,
                errorCode: context.errors.groupAuthorizationFailed,
                errorMessage: 'The authenticated principal is not authorized to delete this group.',
              };
          });
          return encodeDeleteGroupsResponse(request.apiVersion, results);
  }],
  [offsetDeleteApiKey, async (...args) => {
    const [context, request, , clientHost, saslSession] = args;
    if (request.apiVersion !== 0) {
            throw new KafkaProtocolError('OffsetDelete API version ' + request.apiVersion + ' is not supported');
          }
          const offsetDeleteRequest = decodeOffsetDeleteRequestV0(request.body);
          if (!context.isAuthorized(
            saslSession.principal,
            clientHost,
            kafkaAclResourceTypes.group,
            offsetDeleteRequest.groupId,
            kafkaAclOperations.delete,
          )) {
            return encodeOffsetDeleteResponseV0({
              errorCode: context.errors.groupAuthorizationFailed,
              throttleTimeMs: 0,
              topics: [],
            });
          }
          const topicAuthorized = offsetDeleteRequest.topics.map((topic) => context.isAuthorized(
            saslSession.principal,
            clientHost,
            kafkaAclResourceTypes.topic,
            topic.name,
            kafkaAclOperations.read,
          ));
          const knownPartitionsByTopic = new Map<string, Set<number>>();
          const validTopics: typeof offsetDeleteRequest.topics[number][] = [];
          const validTopicIndexes: number[] = [];
          offsetDeleteRequest.topics.forEach((topic, topicIndex) => {
            if (!topicAuthorized[topicIndex]) {
              return;
            }
            const validPartitions: number[] = [];
            for (const partitionIndex of topic.partitions) {
              if (context.isTopicPartitionKnown(topic.name, partitionIndex)) {
                validPartitions.push(partitionIndex);
                const knownPartitions = knownPartitionsByTopic.get(topic.name) ?? new Set<number>();
                knownPartitions.add(partitionIndex);
                knownPartitionsByTopic.set(topic.name, knownPartitions);
              }
            }
            if (validPartitions.length > 0) {
              validTopicIndexes.push(topicIndex);
              validTopics.push({ ...topic, partitions: validPartitions });
            }
          });
          const coordinatorResponse = await context.requireGroupCoordinator().deleteOffsets({
            ...offsetDeleteRequest,
            topics: validTopics,
          });
          if (coordinatorResponse.errorCode !== 0) {
            return encodeOffsetDeleteResponseV0(coordinatorResponse);
          }
          const coordinatorTopicsByRequest = new Map(validTopicIndexes.map((topicIndex, responseIndex) => [
            topicIndex,
            coordinatorResponse.topics[responseIndex],
          ]));
          const responseTopicsByName = new Map<string, {
            readonly name: string;
            readonly partitions: { partitionIndex: number; errorCode: number }[];
          }>();
          offsetDeleteRequest.topics.forEach((topic, topicIndex) => {
            const responseTopic = responseTopicsByName.get(topic.name) ?? { name: topic.name, partitions: [] };
            if (!responseTopicsByName.has(topic.name)) {
              responseTopicsByName.set(topic.name, responseTopic);
            }
            const authorized = topicAuthorized[topicIndex] ?? false;
            const coordinatorTopic = coordinatorTopicsByRequest.get(topicIndex);
            responseTopic.partitions.push(...topic.partitions.map((partitionIndex) => {
              if (!authorized) {
                return { partitionIndex, errorCode: context.errors.topicAuthorizationFailed };
              }
              if (!knownPartitionsByTopic.get(topic.name)?.has(partitionIndex)) {
                return { partitionIndex, errorCode: context.errors.unknownTopicOrPartition };
              }
              return coordinatorTopic?.partitions.find((partition) => partition.partitionIndex === partitionIndex) ?? {
                partitionIndex,
                errorCode: context.errors.coordinatorNotAvailable,
              };
            }));
          });
          return encodeOffsetDeleteResponseV0({
            ...coordinatorResponse,
            topics: [...responseTopicsByName.values()],
          });
  }],
]);

export async function dispatchClassicGroupApiRequest(
  context: KafkaClassicGroupApiContext,
  request: ReturnType<typeof decodeBrokerRequest>,
  signal: AbortSignal,
  clientHost: string,
  saslSession: KafkaSaslSession,
): Promise<Uint8Array | null>{
  const handler = dispatchClassicGroupApiRequestHandlers.get(request.apiKey);
  if (handler === undefined) {
    throw new KafkaProtocolError('Kafka classic group API handler did not match the request');
  }
  return handler(context, request, signal, clientHost, saslSession);
}
