import { KafkaProtocolError } from '../errors.js';
import { remoteLogMetadataApiKey, remoteLogMetadataApiVersion } from '../protocol/remote-log-metadata.js';
import { updateFeaturesApiKey, updateFeaturesMaxVersion } from '../protocol/update-features.js';
import { kafkaAclOperations, kafkaAclResourceTypes } from './acl-authorizer.js';
import { brokerHeartbeatApiKey, brokerHeartbeatMaxVersion, brokerRegistrationApiKey, brokerRegistrationMaxVersion, unregisterBrokerApiKey, unregisterBrokerMaxVersion } from '../protocol/broker-lifecycle.js';
import { controllerRegistrationApiKey, controllerRegistrationMaxVersion, unregisterControllerApiKey, unregisterControllerMaxVersion } from '../protocol/controller-lifecycle.js';
import { describeClusterApiKey, describeClusterMaxVersion, describeClusterMinVersion } from '../protocol/describe-cluster.js';
import { describeProducersApiKey, describeProducersApiMaxVersion, describeProducersApiMinVersion } from '../protocol/describe-producers.js';
import { describeLogDirsApiKey, describeLogDirsMaxVersion, describeLogDirsMinVersion } from '../protocol/log-dirs.js';
import { alterReplicaLogDirsApiKey, alterReplicaLogDirsMaxVersion, alterReplicaLogDirsMinVersion } from '../protocol/alter-replica-log-dirs.js';
import { assignReplicasToDirsApiKey } from '../protocol/assign-replicas-to-dirs.js';
import { electLeadersApiKey, electLeadersMaxVersion, electLeadersMinVersion } from '../protocol/elect-leaders.js';
import { alterPartitionReassignmentsApiKey, alterPartitionReassignmentsMaxVersion, alterPartitionReassignmentsMinVersion, listPartitionReassignmentsApiKey, listPartitionReassignmentsMaxVersion, listPartitionReassignmentsMinVersion } from '../protocol/partition-reassignments.js';
import { describeQuorumApiKey, describeQuorumMaxVersion, describeQuorumMinVersion, encodeDescribeQuorumResponse } from '../protocol/describe-quorum.js';
import { addRaftVoterApiKey, addRaftVoterMaxVersion, encodeAddRaftVoterResponse, encodeRemoveRaftVoterResponse, removeRaftVoterApiKey, removeRaftVoterMaxVersion, encodeUpdateRaftVoterResponse, updateRaftVoterApiKey, updateRaftVoterMaxVersion } from '../protocol/raft-voters.js';
import { type KafkaSaslSession } from './scram-authenticator.js';
import { allocateProducerIdsApiKey, allocateProducerIdsApiVersion } from '../protocol/producer-id.js';
import {
  alterPartitionApiKey,
  decodeAlterPartitionRequestV2,
  decodeAlterPartitionRequestV3,
  encodeAlterPartitionResponseV2,
} from '../raft/alter-partition-protocol.js';
import { beginQuorumEpochApiKey, decodeBeginQuorumEpochRequest, decodeEndQuorumEpochRequest, endQuorumEpochApiKey, encodeBeginQuorumEpochResponse, encodeEndQuorumEpochResponse } from '../raft/epoch-protocol.js';
import { decodeVoteRequest, encodeVoteResponse, voteApiKey } from '../raft/protocol.js';
import { type decodeBrokerRequest } from './protocol.js';
import type { KafkaRaftController } from '../raft/controller.js';

export interface KafkaClusterManagementApiHandlerContext {
  readonly controller: KafkaRaftController | undefined;
  readonly requireController: () => KafkaRaftController;
  readonly clusterResourceName: string;
  readonly errors: { readonly brokerNotAvailable: number; readonly clusterAuthorizationFailed: number };
  readonly isAuthorized: (principal: string, clientHost: string, resourceType: number, resourceName: string, operation: number) => boolean;
  readonly updateFeaturesResponse: (apiVersion: number, body: Uint8Array, listener: 'broker' | 'controller', principal: string, clientHost: string) => Promise<Uint8Array>;
  readonly describeClusterResponse: (apiVersion: number, body: Uint8Array, listener: 'broker' | 'controller', principal: string, clientHost: string) => Uint8Array;
  readonly describeProducersResponse: (apiVersion: number, body: Uint8Array, principal: string, clientHost: string) => Uint8Array;
  readonly describeLogDirsResponse: (apiVersion: number, body: Uint8Array, principal: string, clientHost: string) => Promise<Uint8Array>;
  readonly alterReplicaLogDirsResponse: (apiVersion: number, body: Uint8Array, principal: string, clientHost: string) => Promise<Uint8Array>;
  readonly unregisterBrokerResponse: (apiVersion: number, body: Uint8Array, listener: 'broker' | 'controller', principal: string, clientHost: string) => Promise<Uint8Array>;
}

type dispatchClusterManagementApiRequestHandler = (...args: Parameters<typeof dispatchClusterManagementApiRequest>) => ReturnType<typeof dispatchClusterManagementApiRequest>;

const dispatchClusterManagementApiRequestHandlers: ReadonlyMap<number, dispatchClusterManagementApiRequestHandler> = new Map([
  [remoteLogMetadataApiKey, async (...args) => {
    const [context, request, listener, clientHost, saslSession] = args;
    if (listener !== 'controller' || request.apiVersion !== remoteLogMetadataApiVersion) {
      throw new KafkaProtocolError(`RemoteLogMetadata API version ${request.apiVersion} is not supported`);
    }
    return context.requireController().handleRemoteLogMetadataRequest(
      request.body,
      context.isAuthorized(
        saslSession.principal,
        clientHost,
        kafkaAclResourceTypes.cluster,
        context.clusterResourceName,
        kafkaAclOperations.clusterAction,
      ),
    );
  }],
  [updateFeaturesApiKey, async (...args) => {
    const [context, request, listener, clientHost, saslSession] = args;
    if (request.apiVersion < 0 || request.apiVersion > updateFeaturesMaxVersion) {
            throw new KafkaProtocolError(`UpdateFeatures API version ${request.apiVersion} is not supported`);
          }
          return context.updateFeaturesResponse(
            request.apiVersion,
            request.body,
            listener,
            saslSession.principal,
            clientHost,
          );
  }],
  [describeClusterApiKey, async (...args) => {
    const [context, request, listener, clientHost, saslSession] = args;
    if (request.apiVersion < describeClusterMinVersion || request.apiVersion > describeClusterMaxVersion) {
            throw new KafkaProtocolError(`DescribeCluster API version ${request.apiVersion} is not supported`);
          }
          return context.describeClusterResponse(
            request.apiVersion,
            request.body,
            listener,
            saslSession.principal,
            clientHost,
          );
  }],
  [describeQuorumApiKey, async (...args) => {
    const [context, request, , clientHost, saslSession] = args;
    if (request.apiVersion < describeQuorumMinVersion || request.apiVersion > describeQuorumMaxVersion) {
            throw new KafkaProtocolError(`DescribeQuorum API version ${request.apiVersion} is not supported`);
          }
          return context.controller?.handleDescribeQuorumRequest(
            request.apiVersion,
            request.body,
            context.isAuthorized(
              saslSession.principal,
              clientHost,
              kafkaAclResourceTypes.cluster,
              context.clusterResourceName,
              kafkaAclOperations.describe,
            ),
          ) ?? encodeDescribeQuorumResponse(request.apiVersion, { errorCode: context.errors.brokerNotAvailable, topics: [] });
  }],
  [addRaftVoterApiKey, async (...args) => {
    const [context, request, , clientHost, saslSession] = args;
    if (request.apiVersion < 0 || request.apiVersion > addRaftVoterMaxVersion) {
            throw new KafkaProtocolError(`AddRaftVoter API version ${request.apiVersion} is not supported`);
          }
          return context.controller?.handleAddRaftVoterRequest(
            request.apiVersion,
            request.body,
            context.isAuthorized(
              saslSession.principal,
              clientHost,
              kafkaAclResourceTypes.cluster,
              context.clusterResourceName,
              kafkaAclOperations.clusterAction,
            ),
          ) ?? encodeAddRaftVoterResponse(request.apiVersion, { errorCode: context.errors.brokerNotAvailable });
  }],
  [removeRaftVoterApiKey, async (...args) => {
    const [context, request, , clientHost, saslSession] = args;
    if (request.apiVersion < 0 || request.apiVersion > removeRaftVoterMaxVersion) {
            throw new KafkaProtocolError(`RemoveRaftVoter API version ${request.apiVersion} is not supported`);
          }
          return context.controller?.handleRemoveRaftVoterRequest(
            request.body,
            context.isAuthorized(
              saslSession.principal,
              clientHost,
              kafkaAclResourceTypes.cluster,
              context.clusterResourceName,
              kafkaAclOperations.clusterAction,
            ),
          ) ?? encodeRemoveRaftVoterResponse({ errorCode: context.errors.brokerNotAvailable });
  }],
  [updateRaftVoterApiKey, async (...args) => {
    const [context, request, listener, , ] = args;
    if (listener !== 'controller') {
            throw new KafkaProtocolError('UpdateRaftVoter is supported only on the controller listener');
          }
          if (request.apiVersion < 0 || request.apiVersion > updateRaftVoterMaxVersion) {
            throw new KafkaProtocolError(`UpdateRaftVoter API version ${request.apiVersion} is not supported`);
          }
          return context.controller?.handleUpdateRaftVoterRequest(
            request.apiVersion,
            request.body,
          ) ?? encodeUpdateRaftVoterResponse(request.apiVersion, {
            errorCode: context.errors.brokerNotAvailable,
            currentLeader: { leaderId: -1, leaderEpoch: -1, host: '', port: 0 },
          });
  }],
  [describeProducersApiKey, async (...args) => {
    const [context, request, , clientHost, saslSession] = args;
    if (request.apiVersion < describeProducersApiMinVersion ||
            request.apiVersion > describeProducersApiMaxVersion) {
            throw new KafkaProtocolError(`DescribeProducers API version ${request.apiVersion} is not supported`);
          }
          return context.describeProducersResponse(request.apiVersion, request.body, saslSession.principal, clientHost);
  }],
  [describeLogDirsApiKey, async (...args) => {
    const [context, request, , clientHost, saslSession] = args;
    if (request.apiVersion < describeLogDirsMinVersion || request.apiVersion > describeLogDirsMaxVersion) {
            throw new KafkaProtocolError(`DescribeLogDirs API version ${request.apiVersion} is not supported`);
          }
          return context.describeLogDirsResponse(request.apiVersion, request.body, saslSession.principal, clientHost);
  }],
  [alterReplicaLogDirsApiKey, async (...args) => {
    const [context, request, , clientHost, saslSession] = args;
    if (request.apiVersion < alterReplicaLogDirsMinVersion ||
            request.apiVersion > alterReplicaLogDirsMaxVersion) {
            throw new KafkaProtocolError(`AlterReplicaLogDirs API version ${request.apiVersion} is not supported`);
          }
          return context.alterReplicaLogDirsResponse(
            request.apiVersion,
            request.body,
            saslSession.principal,
            clientHost,
          );
  }],
  [electLeadersApiKey, async (...args) => {
    const [context, request, , clientHost, saslSession] = args;
    if (request.apiVersion < electLeadersMinVersion || request.apiVersion > electLeadersMaxVersion) {
            throw new KafkaProtocolError(`ElectLeaders API version ${request.apiVersion} is not supported`);
          }
          return context.requireController().handleElectLeadersRequest(
            request.apiVersion,
            request.body,
            context.isAuthorized(
              saslSession.principal,
              clientHost,
              kafkaAclResourceTypes.cluster,
              context.clusterResourceName,
              kafkaAclOperations.alter,
            ),
          );
  }],
  [alterPartitionReassignmentsApiKey, async (...args) => {
    const [context, request, , clientHost, saslSession] = args;
    if (request.apiVersion < alterPartitionReassignmentsMinVersion ||
            request.apiVersion > alterPartitionReassignmentsMaxVersion) {
            throw new KafkaProtocolError(
              `AlterPartitionReassignments API version ${request.apiVersion} is not supported`,
            );
          }
          return context.requireController().handleAlterPartitionReassignmentsRequest(
            request.apiVersion,
            request.body,
            context.isAuthorized(
              saslSession.principal,
              clientHost,
              kafkaAclResourceTypes.cluster,
              context.clusterResourceName,
              kafkaAclOperations.alter,
            ),
          );
  }],
  [listPartitionReassignmentsApiKey, async (...args) => {
    const [context, request, , clientHost, saslSession] = args;
    if (request.apiVersion < listPartitionReassignmentsMinVersion ||
            request.apiVersion > listPartitionReassignmentsMaxVersion) {
            throw new KafkaProtocolError(
              `ListPartitionReassignments API version ${request.apiVersion} is not supported`,
            );
          }
          return context.requireController().handleListPartitionReassignmentsRequest(
            request.body,
            context.isAuthorized(
              saslSession.principal,
              clientHost,
              kafkaAclResourceTypes.cluster,
              context.clusterResourceName,
              kafkaAclOperations.describe,
            ),
          );
  }],
  [voteApiKey, async (...args) => {
    const [context, request, , clientHost, saslSession] = args;
    if (request.apiVersion < 0 || request.apiVersion > 2) {
            throw new KafkaProtocolError(`Vote API version ${request.apiVersion} is not supported`);
          }
          if (!context.isAuthorized(
            saslSession.principal,
            clientHost,
            kafkaAclResourceTypes.cluster,
            context.clusterResourceName,
            kafkaAclOperations.clusterAction,
          )) {
            return encodeVoteResponse({ apiVersion: request.apiVersion, errorCode: context.errors.clusterAuthorizationFailed, topics: [] });
          }
          return context.requireController().handleVoteRequest(decodeVoteRequest(request.apiVersion, request.body));
  }],
  [beginQuorumEpochApiKey, async (...args) => {
    const [context, request, , clientHost, saslSession] = args;
    if (request.apiVersion < 0 || request.apiVersion > 1) {
      throw new KafkaProtocolError(`BeginQuorumEpoch API version ${request.apiVersion} is not supported`);
    }
          if (!context.isAuthorized(
            saslSession.principal,
            clientHost,
            kafkaAclResourceTypes.cluster,
            context.clusterResourceName,
            kafkaAclOperations.clusterAction,
          )) {
            return encodeBeginQuorumEpochResponse({
              apiVersion: request.apiVersion,
              errorCode: context.errors.clusterAuthorizationFailed,
              topics: [],
            });
          }
          return context.requireController().handleBeginQuorumEpochRequest(
            decodeBeginQuorumEpochRequest(request.body, request.apiVersion),
          );
  }],
  [endQuorumEpochApiKey, async (...args) => {
    const [context, request, , clientHost, saslSession] = args;
    if (request.apiVersion < 0 || request.apiVersion > 1) {
      throw new KafkaProtocolError(`EndQuorumEpoch API version ${request.apiVersion} is not supported`);
    }
          if (!context.isAuthorized(
            saslSession.principal,
            clientHost,
            kafkaAclResourceTypes.cluster,
            context.clusterResourceName,
            kafkaAclOperations.clusterAction,
          )) {
            return encodeEndQuorumEpochResponse({
              apiVersion: request.apiVersion,
              errorCode: context.errors.clusterAuthorizationFailed,
              topics: [],
            });
          }
          return context.requireController().handleEndQuorumEpochRequest(
            decodeEndQuorumEpochRequest(request.body, request.apiVersion),
          );
  }],
  [alterPartitionApiKey, async (...args) => {
    const [context, request, , clientHost, saslSession] = args;
    if (request.apiVersion !== 2 && request.apiVersion !== 3) {
            throw new KafkaProtocolError(`AlterPartition API version ${request.apiVersion} is not supported`);
          }
          if (!context.isAuthorized(
            saslSession.principal,
            clientHost,
            kafkaAclResourceTypes.cluster,
            context.clusterResourceName,
            kafkaAclOperations.clusterAction,
          )) {
            return encodeAlterPartitionResponseV2({ errorCode: context.errors.clusterAuthorizationFailed, topics: [] });
          }
          return context.requireController().handleAlterPartitionRequest(
            request.apiVersion,
            request.apiVersion === 3
              ? decodeAlterPartitionRequestV3(request.body)
              : decodeAlterPartitionRequestV2(request.body),
          );
  }],
  [allocateProducerIdsApiKey, async (...args) => {
    const [context, request, , clientHost, saslSession] = args;
    if (request.apiVersion !== allocateProducerIdsApiVersion) {
            throw new KafkaProtocolError(`AllocateProducerIds API version ${request.apiVersion} is not supported`);
          }
          return context.requireController().handleAllocateProducerIdsRequest(
            request.apiVersion,
            request.body,
            context.isAuthorized(
              saslSession.principal,
              clientHost,
              kafkaAclResourceTypes.cluster,
              context.clusterResourceName,
              kafkaAclOperations.alter,
            ),
          );
  }],
  [brokerRegistrationApiKey, async (...args) => {
    const [context, request, listener, clientHost, saslSession] = args;
    if (listener !== 'controller' || request.apiVersion < 0 ||
            request.apiVersion > brokerRegistrationMaxVersion) {
            throw new KafkaProtocolError(`BrokerRegistration API version ${request.apiVersion} is not supported`);
          }
          return context.requireController().handleBrokerRegistrationRequest(
            request.apiVersion,
            request.body,
            context.isAuthorized(
              saslSession.principal,
              clientHost,
              kafkaAclResourceTypes.cluster,
              context.clusterResourceName,
              kafkaAclOperations.clusterAction,
            ),
          );
  }],
  [assignReplicasToDirsApiKey, async (...args) => {
    const [context, request, listener, clientHost, saslSession] = args;
    if (listener !== 'controller' || request.apiVersion !== 0) {
            throw new KafkaProtocolError(`AssignReplicasToDirs API version ${request.apiVersion} is not supported`);
          }
          return context.requireController().handleAssignReplicasToDirsRequest(
            request.apiVersion,
            request.body,
            context.isAuthorized(
              saslSession.principal,
              clientHost,
              kafkaAclResourceTypes.cluster,
              context.clusterResourceName,
              kafkaAclOperations.clusterAction,
            ),
          );
  }],
  [controllerRegistrationApiKey, async (...args) => {
    const [context, request, listener, clientHost, saslSession] = args;
    if (listener !== 'controller' || request.apiVersion < 0 ||
            request.apiVersion > controllerRegistrationMaxVersion) {
            throw new KafkaProtocolError(`ControllerRegistration API version ${request.apiVersion} is not supported`);
          }
          return context.requireController().handleControllerRegistrationRequest(
            request.apiVersion,
            request.body,
            context.isAuthorized(
              saslSession.principal,
              clientHost,
              kafkaAclResourceTypes.cluster,
              context.clusterResourceName,
              kafkaAclOperations.clusterAction,
            ),
          );
  }],
  [brokerHeartbeatApiKey, async (...args) => {
    const [context, request, listener, clientHost, saslSession] = args;
    if (listener !== 'controller' || request.apiVersion < 0 || request.apiVersion > brokerHeartbeatMaxVersion) {
            throw new KafkaProtocolError(`BrokerHeartbeat API version ${request.apiVersion} is not supported`);
          }
          return context.requireController().handleBrokerHeartbeatRequest(
            request.apiVersion,
            request.body,
            context.isAuthorized(
              saslSession.principal,
              clientHost,
              kafkaAclResourceTypes.cluster,
              context.clusterResourceName,
              kafkaAclOperations.clusterAction,
            ),
          );
  }],
  [unregisterBrokerApiKey, async (...args) => {
    const [context, request, listener, clientHost, saslSession] = args;
    if (request.apiVersion < 0 || request.apiVersion > unregisterBrokerMaxVersion) {
            throw new KafkaProtocolError(`UnregisterBroker API version ${request.apiVersion} is not supported`);
          }
          return context.unregisterBrokerResponse(
            request.apiVersion,
            request.body,
            listener,
            saslSession.principal,
            clientHost,
          );
  }],
  [unregisterControllerApiKey, async (...args) => {
    const [context, request, , clientHost, saslSession] = args;
    if (request.apiVersion < 0 || request.apiVersion > unregisterControllerMaxVersion) {
            throw new KafkaProtocolError(`UnregisterController API version ${request.apiVersion} is not supported`);
          }
          return context.requireController().handleUnregisterControllerRequest(
            request.apiVersion,
            request.body,
            context.isAuthorized(
              saslSession.principal,
              clientHost,
              kafkaAclResourceTypes.cluster,
              context.clusterResourceName,
              kafkaAclOperations.alter,
            ),
          );
  }],
]);

export async function dispatchClusterManagementApiRequest(
  context: KafkaClusterManagementApiHandlerContext,
  request: ReturnType<typeof decodeBrokerRequest>,
  listener: 'broker' | 'controller',
  clientHost: string,
  saslSession: KafkaSaslSession,
): Promise<Uint8Array | null>{
  const handler = dispatchClusterManagementApiRequestHandlers.get(request.apiKey);
  if (handler === undefined) {
    throw new KafkaProtocolError('Kafka cluster-management API handler did not match the request');
  }
  return handler(context, request, listener, clientHost, saslSession);
}
