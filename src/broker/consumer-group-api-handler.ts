import { KafkaProtocolError } from '../errors.js';
import { consumerGroupDescribeApiKey, decodeConsumerGroupDescribeRequest, encodeConsumerGroupDescribeResponse } from '../protocol/consumer-group-admin.js';
import { consumerGroupHeartbeatApiKey, decodeConsumerGroupHeartbeatRequest, encodeConsumerGroupHeartbeatResponse } from '../protocol/consumer-group.js';
import {
  decodeStreamsGroupDescribeRequest,
  decodeStreamsGroupHeartbeatRequest,
  decodeStreamsGroupTopologyDescriptionUpdateRequest,
  encodeStreamsGroupDescribeResponse,
  encodeStreamsGroupHeartbeatResponse,
  encodeStreamsGroupTopologyDescriptionUpdateResponse,
  streamsGroupDescribeApiKey,
  streamsGroupDescribeMaxVersion,
  streamsGroupDescribeMinVersion,
  streamsGroupHeartbeatApiKey,
  streamsGroupHeartbeatMaxVersion,
  streamsGroupHeartbeatMinVersion,
  streamsGroupTopologyDescriptionUpdateApiKey,
  streamsGroupTopologyDescriptionUpdateMaxVersion,
  streamsGroupTopologyDescriptionUpdateMinVersion,
} from '../protocol/streams-group.js';
import { kafkaAclOperations, kafkaAclResourceTypes } from './acl-authorizer.js';
import { clusterResourceName } from './security-constants.js';
import type { KafkaGroupCoordinator } from './group-coordinator.js';
import type { decodeBrokerRequest } from './protocol.js';
import type { KafkaSaslSession } from './scram-authenticator.js';
import { RE2JS } from 're2js';

export interface KafkaConsumerGroupApiContext {
  readonly errors: {
    readonly groupAuthorizationFailed: number;
    readonly invalidRequest: number;
    readonly topicAuthorizationFailed: number;
  };
  readonly isAuthorized: (
    principal: string,
    clientHost: string,
    resourceType: number,
    resourceName: string,
    operation: number,
  ) => boolean;
  readonly requireGroupCoordinator: () => KafkaGroupCoordinator;
  readonly listTopics: () => readonly { readonly name: string }[];
  readonly groupAuthorizedOperations: (principal: string, clientHost: string, groupId: string) => number;
}

function addMatchingTopicNames<Topic extends { readonly name: string }>(
  topics: readonly Topic[],
  pattern: string,
  topicNames: Set<string>,
): void {
  const regex = RE2JS.compile(pattern);
  for (const { name } of topics) {
    if (regex.matches(name)) {
      topicNames.add(name);
    }
  }
}

type dispatchConsumerGroupApiRequestHandler = (...args: Parameters<typeof dispatchConsumerGroupApiRequest>) => ReturnType<typeof dispatchConsumerGroupApiRequest>;

const dispatchConsumerGroupApiRequestHandlers: ReadonlyMap<number, dispatchConsumerGroupApiRequestHandler> = new Map([
  [consumerGroupHeartbeatApiKey, async (...args) => {
    const [context, request, clientHost, saslSession] = args;
    if (request.apiVersion < 0 || request.apiVersion > 1) {
            throw new KafkaProtocolError(`ConsumerGroupHeartbeat API version ${request.apiVersion} is not supported`);
          }
          const groupRequest = decodeConsumerGroupHeartbeatRequest(request.apiVersion, request.body);
          if (!context.isAuthorized(
            saslSession.principal,
            clientHost,
            kafkaAclResourceTypes.group,
            groupRequest.groupId,
            kafkaAclOperations.read,
          )) {
            return encodeConsumerGroupHeartbeatResponse(request.apiVersion, {
              throttleTimeMs: 0,
              errorCode: context.errors.groupAuthorizationFailed,
              errorMessage: 'The authenticated principal is not authorized to access this consumer group.',
              memberId: null,
              memberEpoch: -1,
              heartbeatIntervalMs: 0,
              assignment: null,
            });
          }
          if ((groupRequest.subscribedTopicNames ?? []).some((topicName) => !context.isAuthorized(
            saslSession.principal,
            clientHost,
            kafkaAclResourceTypes.topic,
            topicName,
            kafkaAclOperations.describe,
          ))) {
            return encodeConsumerGroupHeartbeatResponse(request.apiVersion, {
              throttleTimeMs: 0,
              errorCode: context.errors.topicAuthorizationFailed,
              errorMessage: 'The authenticated principal is not authorized to describe one or more subscribed topics.',
              memberId: null,
              memberEpoch: -1,
              heartbeatIntervalMs: 0,
              assignment: null,
            });
          }
          const response = await context.requireGroupCoordinator().consumerGroupHeartbeat(
            request.apiVersion,
            groupRequest,
            request.clientId ?? '',
            clientHost,
            (topicName) => context.isAuthorized(
              saslSession.principal,
              clientHost,
              kafkaAclResourceTypes.topic,
              topicName,
              kafkaAclOperations.describe,
            ),
          );
          return encodeConsumerGroupHeartbeatResponse(request.apiVersion, response);
  }],
  [streamsGroupHeartbeatApiKey, async (...args) => {
    const [context, request, clientHost, saslSession] = args;
    if (request.apiVersion < streamsGroupHeartbeatMinVersion ||
            request.apiVersion > streamsGroupHeartbeatMaxVersion) {
            throw new KafkaProtocolError(
              `StreamsGroupHeartbeat API version ${request.apiVersion} is not supported`,
            );
          }
          const groupRequest = decodeStreamsGroupHeartbeatRequest(request.apiVersion, request.body);
          const authorizationFailure = (errorCode: number, errorMessage: string) =>
            encodeStreamsGroupHeartbeatResponse(request.apiVersion, {
              throttleTimeMs: 0,
              errorCode,
              errorMessage,
              memberId: groupRequest.memberId,
              memberEpoch: groupRequest.memberEpoch,
              heartbeatIntervalMs: 0,
              acceptableRecoveryLagLegacy: 10,
              taskOffsetIntervalMs: 0,
              acceptableRecoveryLag: 10n,
              status: [],
              activeTasks: null,
              standbyTasks: null,
              warmupTasks: null,
              topologyDescriptionRequired: false,
              endpointInformationEpoch: 0,
              partitionsByUserEndpoint: null,
            });
          if (!context.isAuthorized(
            saslSession.principal,
            clientHost,
            kafkaAclResourceTypes.group,
            groupRequest.groupId,
            kafkaAclOperations.read,
          )) {
            return authorizationFailure(
              context.errors.groupAuthorizationFailed,
              'The authenticated principal is not authorized to access this streams group.',
            );
          }
          const groupCoordinator = context.requireGroupCoordinator();
          const topicNames = new Set<string>();
          const topology = groupRequest.topology;
          if (topology) {
            for (const subtopology of topology.subtopologies) {
              for (const name of [
                ...subtopology.sourceTopics,
                ...subtopology.repartitionSinkTopics,
                ...subtopology.stateChangelogTopics.map(({ name }) => name),
                ...subtopology.repartitionSourceTopics.map(({ name }) => name),
              ]) {
                topicNames.add(name);
              }
              for (const pattern of subtopology.sourceTopicRegex) {
                try {
                  addMatchingTopicNames(context.listTopics(), pattern, topicNames);
                } catch {
                  return authorizationFailure(context.errors.invalidRequest, 'The streams topology contains an invalid topic pattern.');
                }
              }
            }
          }
          const storedTopology = (await groupCoordinator.describeStreamsGroups([groupRequest.groupId])).groups[0]?.topology;
          for (const subtopology of storedTopology?.subtopologies ?? []) {
            for (const name of [
              ...subtopology.sourceTopics,
              ...subtopology.repartitionSinkTopics,
              ...subtopology.stateChangelogTopics.map(({ name }) => name),
              ...subtopology.repartitionSourceTopics.map(({ name }) => name),
            ]) {
              topicNames.add(name);
            }
          }
          if ([...topicNames].some((topicName) => !context.isAuthorized(
            saslSession.principal,
            clientHost,
            kafkaAclResourceTypes.topic,
            topicName,
            kafkaAclOperations.describe,
          ))) {
            return authorizationFailure(
              context.errors.topicAuthorizationFailed,
              'The authenticated principal is not authorized to describe one or more topics in this streams group.',
            );
          }
          const response = await groupCoordinator.streamsGroupHeartbeat(
            request.apiVersion,
            groupRequest,
            request.clientId ?? '',
            clientHost,
            (topic, operation) => (operation === 'create' && context.isAuthorized(
              saslSession.principal, clientHost, kafkaAclResourceTypes.cluster, clusterResourceName, kafkaAclOperations.create,
            )) || context.isAuthorized(
              saslSession.principal, clientHost, kafkaAclResourceTypes.topic, topic, kafkaAclOperations[operation],
            ),
          );
          return encodeStreamsGroupHeartbeatResponse(request.apiVersion, response);
  }],
  [consumerGroupDescribeApiKey, async (...args) => {
    const [context, request, clientHost, saslSession] = args;
    if (request.apiVersion < 0 || request.apiVersion > 1) {
            throw new KafkaProtocolError(`ConsumerGroupDescribe API version ${request.apiVersion} is not supported`);
          }
          const groupRequest = decodeConsumerGroupDescribeRequest(request.apiVersion, request.body);
          const groups = context.requireGroupCoordinator().describeConsumerGroups(groupRequest.groupIds).map((group) => {
            const groupAuthorized = context.isAuthorized(
              saslSession.principal,
              clientHost,
              kafkaAclResourceTypes.group,
              group.groupId,
              kafkaAclOperations.describe,
            );
            const topicAuthorized = group.errorCode !== 0 || group.members.every((member) =>
              [...member.assignment.topicPartitions, ...member.targetAssignment.topicPartitions].every((topic) =>
                context.isAuthorized(
                  saslSession.principal,
                  clientHost,
                  kafkaAclResourceTypes.topic,
                  topic.topicName,
                  kafkaAclOperations.describe,
                )));
            if (groupAuthorized && topicAuthorized) {
              return group;
            }
            return {
              ...group,
              errorCode: groupAuthorized ? context.errors.topicAuthorizationFailed : context.errors.groupAuthorizationFailed,
              errorMessage: groupAuthorized
                ? 'The authenticated principal is not authorized to describe one or more topics in this consumer group.'
                : 'The authenticated principal is not authorized to describe this consumer group.',
              groupState: '',
              groupEpoch: 0,
              assignmentEpoch: 0,
              assignorName: '',
              members: [],
              authorizedOperations: -0x8000_0000,
            };
          });
          return encodeConsumerGroupDescribeResponse(request.apiVersion, { throttleTimeMs: 0, groups });
  }],
  [streamsGroupDescribeApiKey, async (...args) => {
    const [context, request, clientHost, saslSession] = args;
    if (request.apiVersion < streamsGroupDescribeMinVersion ||
            request.apiVersion > streamsGroupDescribeMaxVersion) {
            throw new KafkaProtocolError(
              'StreamsGroupDescribe API version ' + request.apiVersion + ' is not supported',
            );
          }
          const groupRequest = decodeStreamsGroupDescribeRequest(request.apiVersion, request.body);
          const response = await context.requireGroupCoordinator().describeStreamsGroups(
            groupRequest.groupIds,
            groupRequest.includeTopologyDescription ?? false,
          );
          const groups = response.groups.map((group) => {
            const groupAuthorized = context.isAuthorized(
              saslSession.principal,
              clientHost,
              kafkaAclResourceTypes.group,
              group.groupId,
              kafkaAclOperations.describe,
            );
            const topicNames = group.topology?.subtopologies?.flatMap((subtopology) => [
              ...subtopology.sourceTopics,
              ...subtopology.repartitionSinkTopics,
              ...subtopology.stateChangelogTopics.map(({ name }) => name),
              ...subtopology.repartitionSourceTopics.map(({ name }) => name),
            ]) ?? [];
            const topicAuthorized = group.errorCode !== 0 || topicNames.every((topicName) => context.isAuthorized(
              saslSession.principal,
              clientHost,
              kafkaAclResourceTypes.topic,
              topicName,
              kafkaAclOperations.describe,
            ));
            if (!groupAuthorized || !topicAuthorized) {
              return {
                ...group,
                errorCode: groupAuthorized ? context.errors.topicAuthorizationFailed : context.errors.groupAuthorizationFailed,
                errorMessage: groupAuthorized
                  ? 'The described group uses topics that the client is not authorized to describe.'
                  : 'The authenticated principal is not authorized to describe this streams group.',
                groupState: '',
                groupEpoch: 0,
                assignmentEpoch: 0,
                topology: null,
                members: [],
                authorizedOperations: -0x8000_0000,
                topologyDescription: null,
                topologyDescriptionStatus: 0,
                assignorName: null,
              };
            }
            return {
              ...group,
              authorizedOperations: groupRequest.includeAuthorizedOperations
                ? context.groupAuthorizedOperations(saslSession.principal, clientHost, group.groupId)
                : -0x8000_0000,
            };
          });
          return encodeStreamsGroupDescribeResponse(request.apiVersion, { ...response, groups });
  }],
  [streamsGroupTopologyDescriptionUpdateApiKey, async (...args) => {
    const [context, request, clientHost, saslSession] = args;
    if (request.apiVersion < streamsGroupTopologyDescriptionUpdateMinVersion ||
            request.apiVersion > streamsGroupTopologyDescriptionUpdateMaxVersion) {
            throw new KafkaProtocolError(
              'StreamsGroupTopologyDescriptionUpdate API version ' + request.apiVersion + ' is not supported',
            );
          }
          const updateRequest = decodeStreamsGroupTopologyDescriptionUpdateRequest(request.apiVersion, request.body);
          if (!context.isAuthorized(
            saslSession.principal,
            clientHost,
            kafkaAclResourceTypes.group,
            updateRequest.groupId,
            kafkaAclOperations.read,
          )) {
            return encodeStreamsGroupTopologyDescriptionUpdateResponse(request.apiVersion, {
              throttleTimeMs: 0,
              errorCode: context.errors.groupAuthorizationFailed,
              errorMessage: 'The authenticated principal is not authorized to access this streams group.',
            });
          }
          const response = await context.requireGroupCoordinator().streamsGroupTopologyDescriptionUpdate(updateRequest);
          return encodeStreamsGroupTopologyDescriptionUpdateResponse(request.apiVersion, response);
  }],
]);

export async function dispatchConsumerGroupApiRequest(
  context: KafkaConsumerGroupApiContext,
  request: ReturnType<typeof decodeBrokerRequest>,
  clientHost: string,
  saslSession: KafkaSaslSession,
): Promise<Uint8Array | null>{
  const handler = dispatchConsumerGroupApiRequestHandlers.get(request.apiKey);
  if (handler === undefined) {
    throw new KafkaProtocolError('Kafka consumer group API handler did not match the request');
  }
  return handler(context, request, clientHost, saslSession);
}
