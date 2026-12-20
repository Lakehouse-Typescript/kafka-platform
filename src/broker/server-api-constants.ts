import type { KafkaBrokerTlsOptions } from './server.js';

import { isIP } from 'node:net';




import { debuglog } from 'node:util';

import { compareOrderedScalars } from '../utils/comparison.js';
import { KafkaProtocolError } from '../errors.js';




import { apiVersionsKey } from '../protocol/api-versions.js';
import { createPartitionsApiKey, createTopicsApiKey, deleteRecordsApiKey, deleteTopicsApiKey } from '../protocol/admin.js';
import { metadataApiKey } from '../protocol/metadata.js';
import { envelopeApiKey } from '../protocol/envelope.js';
import { updateFeaturesApiKey } from '../protocol/update-features.js';
import { remoteLogMetadataApiKey } from '../protocol/remote-log-metadata.js';
import { createAclsApiKey, deleteAclsApiKey, describeAclsApiKey } from '../protocol/acl.js';
import { alterClientQuotasApiKey, describeClientQuotasApiKey } from '../protocol/client-quotas.js';








import { internalOffsetsTopic } from './produce-api-handler.js';




import { alterUserScramCredentialsApiKey, describeUserScramCredentialsApiKey } from '../protocol/scram-admin.js';
import { createDelegationTokenApiKey, describeDelegationTokenApiKey, expireDelegationTokenApiKey, renewDelegationTokenApiKey } from '../protocol/delegation-token.js';
import { alterConfigsApiKey, describeConfigsApiKey, incrementalAlterConfigsApiKey } from '../protocol/configs.js';



import type { KafkaTLSOptions } from '../network/kafka-connection.js';















import { brokerHeartbeatApiKey, brokerRegistrationApiKey, unregisterBrokerApiKey } from '../protocol/broker-lifecycle.js';
import { controllerRegistrationApiKey, unregisterControllerApiKey } from '../protocol/controller-lifecycle.js';
import { listConfigResourcesApiKey } from '../protocol/config-resources.js';
import { getTelemetrySubscriptionsApiKey, pushTelemetryApiKey } from '../protocol/telemetry.js';
import { produceApiKey } from '../protocol/produce.js';
import { listOffsetsApiKey } from '../protocol/list-offsets.js';
import { alterShareGroupOffsetsApiKey, describeShareGroupOffsetsApiKey, deleteShareGroupOffsetsApiKey } from '../protocol/share-offsets.js';
import { offsetForLeaderEpochApiKey } from '../protocol/leader-epoch.js';
import { describeTopicPartitionsApiKey } from '../protocol/topic-partitions.js';
import { describeClusterApiKey } from '../protocol/describe-cluster.js';
import { describeProducersApiKey } from '../protocol/describe-producers.js';
import { describeLogDirsApiKey } from '../protocol/log-dirs.js';
import { alterReplicaLogDirsApiKey } from '../protocol/alter-replica-log-dirs.js';
import { assignReplicasToDirsApiKey } from '../protocol/assign-replicas-to-dirs.js';
import { electLeadersApiKey } from '../protocol/elect-leaders.js';
import { alterPartitionReassignmentsApiKey, listPartitionReassignmentsApiKey } from '../protocol/partition-reassignments.js';
import { describeTransactionsApiKey, listTransactionsApiKey } from '../protocol/transaction-admin.js';
import { describeQuorumApiKey } from '../protocol/describe-quorum.js';
import { addRaftVoterApiKey, removeRaftVoterApiKey, updateRaftVoterApiKey } from '../protocol/raft-voters.js';






import type { KafkaSaslMechanismName } from './scram-authenticator.js';
import type { KafkaSASLOptions } from '../client/sasl.js';

import { saslAuthenticateApiKey, saslHandshakeApiKey } from '../protocol/sasl.js';
import { initProducerIdApiKey, allocateProducerIdsApiKey } from '../protocol/producer-id.js';
import { findCoordinatorApiKey, heartbeatApiKey, joinGroupApiKey, leaveGroupApiKey, offsetCommitApiKey, offsetFetchApiKey, syncGroupApiKey } from '../protocol/consumer.js';
import { consumerGroupHeartbeatApiKey } from '../protocol/consumer-group.js';
import { consumerGroupDescribeApiKey } from '../protocol/consumer-group-admin.js';
import { streamsGroupHeartbeatApiKey, streamsGroupDescribeApiKey, streamsGroupTopologyDescriptionUpdateApiKey } from '../protocol/streams-group.js';
import { shareAcknowledgeApiKey, shareGroupDescribeApiKey, shareGroupHeartbeatApiKey, shareFetchApiKey } from '../protocol/share.js';
import { deleteShareGroupStateApiKey, initializeShareGroupStateApiKey, readShareGroupStateApiKey, readShareGroupStateSummaryApiKey, writeShareGroupStateApiKey } from '../protocol/share-state.js';
import { addOffsetsToTxnApiKey, addPartitionsToTxnApiKey, endTxnApiKey, writeTxnMarkersApiKey, txnOffsetCommitApiKey } from '../protocol/transaction.js';
import { fetchSnapshotApiKey } from '../raft/fetch-snapshot-protocol.js';
import { alterPartitionApiKey } from '../raft/alter-partition-protocol.js';
import { describeGroupsApiKey, deleteGroupsApiKey, listGroupsApiKey } from '../protocol/group-admin.js';
import { offsetDeleteApiKey } from '../protocol/offset-admin.js';
import { beginQuorumEpochApiKey, endQuorumEpochApiKey } from '../raft/epoch-protocol.js';
import { voteApiKey } from '../raft/protocol.js';
import { fetchApiKey } from '../protocol/fetch.js';
import { isKafkaTopicName } from '../utils/topic-name.js';

export const defaultPort = 9092;

export const defaultDelegationTokenMaxLifetimeMs = 7 * 24 * 60 * 60 * 1_000;

export const defaultDelegationTokenExpiryTimeMs = 24 * 60 * 60 * 1_000;

export const defaultDelegationTokenExpiryCheckIntervalMs = 60 * 60 * 1_000;

export const brokerStartupDebug = debuglog('kafka:broker-startup');

export const brokerRequestDebug = debuglog('kafka:broker-request');

export const defaultMaxRequestBytes = 100 * 1024 * 1024;

export const defaultKafkaMessageMaxBytes = 1_048_588;

export const defaultMaxUnauthenticatedRequestBytes = 1024 * 1024;

export const defaultMaxBufferedRequestBytes = 512 * 1024 * 1024;

export const defaultMaxBufferedResponseBytes = 512 * 1024 * 1024;

export const defaultMaxResponseBytes = 100 * 1024 * 1024;

export const defaultEncodedResponseBytes = 100 * 1024 * 1024;

export const fetchResponseHeadroomBytes = 1_024;

export const defaultMaxConnections = 10_000;

export const defaultMaxConnectionsPerIp = 1_000;

export const defaultConnectionsMaxIdleMs = 10 * 60 * 1_000;

export const defaultRequestReceiveTimeoutMs = 5 * 60 * 1_000;

export const defaultResponseWriteTimeoutMs = 30_000;

export const internalTopicNames = new Set([internalOffsetsTopic, '__transaction_state', '__share_group_state']);

export const classicGroupApiKeys = new Set([
  findCoordinatorApiKey,
  joinGroupApiKey,
  heartbeatApiKey,
  leaveGroupApiKey,
  syncGroupApiKey,
  describeGroupsApiKey,
  listGroupsApiKey,
  deleteGroupsApiKey,
  offsetDeleteApiKey,
]);

export const consumerGroupApiKeys = new Set([
  consumerGroupHeartbeatApiKey,
  streamsGroupHeartbeatApiKey,
  consumerGroupDescribeApiKey,
  streamsGroupDescribeApiKey,
  streamsGroupTopologyDescriptionUpdateApiKey,
]);

export const shareGroupApiKeys = new Set([
  initializeShareGroupStateApiKey,
  readShareGroupStateApiKey,
  writeShareGroupStateApiKey,
  deleteShareGroupStateApiKey,
  readShareGroupStateSummaryApiKey,
  shareGroupHeartbeatApiKey,
  describeShareGroupOffsetsApiKey,
  alterShareGroupOffsetsApiKey,
  deleteShareGroupOffsetsApiKey,
  shareGroupDescribeApiKey,
  shareFetchApiKey,
  shareAcknowledgeApiKey,
]);

export const defaultReplicaLagTimeMaxMs = 30_000;
export const defaultNumReplicaFetchers = 1;
export const defaultReplicaFetchMaxBytes = 1024 * 1024;
export const defaultReplicaFetchResponseMaxBytes = 10 * 1024 * 1024;
export const defaultReplicaFetchMinBytes = 1;
export const defaultReplicaFetchWaitMaxMs = 500;
export const defaultReplicaFetchBackoffMs = 1_000;
export const defaultReplicaSocketTimeoutMs = 30_000;

type ApiRequestCategory = 'security' | 'protocol' | 'cluster' | 'topic' | 'record-offset' | 'transaction' | 'group';

export const apiRequestCategories = new Map<number, ApiRequestCategory>();

export function registerApiRequestCategory(category: ApiRequestCategory, apiKeys: readonly number[]): void {
  for (const apiKey of apiKeys) {
    apiRequestCategories.set(apiKey, category);
  }
}

registerApiRequestCategory('security', [
  saslHandshakeApiKey,
  saslAuthenticateApiKey,
  createDelegationTokenApiKey,
  renewDelegationTokenApiKey,
  expireDelegationTokenApiKey,
  describeDelegationTokenApiKey,
  describeUserScramCredentialsApiKey,
  alterUserScramCredentialsApiKey,
  describeAclsApiKey,
  createAclsApiKey,
  deleteAclsApiKey,
  describeClientQuotasApiKey,
  alterClientQuotasApiKey,
  envelopeApiKey,
]);

registerApiRequestCategory('protocol', [apiVersionsKey, getTelemetrySubscriptionsApiKey, pushTelemetryApiKey]);

registerApiRequestCategory('cluster', [
  remoteLogMetadataApiKey,
  updateFeaturesApiKey,
  describeClusterApiKey,
  describeQuorumApiKey,
  addRaftVoterApiKey,
  removeRaftVoterApiKey,
  updateRaftVoterApiKey,
  describeProducersApiKey,
  describeLogDirsApiKey,
  alterReplicaLogDirsApiKey,
  electLeadersApiKey,
  alterPartitionReassignmentsApiKey,
  listPartitionReassignmentsApiKey,
  voteApiKey,
  beginQuorumEpochApiKey,
  endQuorumEpochApiKey,
  alterPartitionApiKey,
  allocateProducerIdsApiKey,
  brokerRegistrationApiKey,
  assignReplicasToDirsApiKey,
  controllerRegistrationApiKey,
  brokerHeartbeatApiKey,
  unregisterBrokerApiKey,
  unregisterControllerApiKey,
]);

registerApiRequestCategory('topic', [
  createTopicsApiKey,
  deleteTopicsApiKey,
  deleteRecordsApiKey,
  describeConfigsApiKey,
  listConfigResourcesApiKey,
  alterConfigsApiKey,
  incrementalAlterConfigsApiKey,
  createPartitionsApiKey,
  metadataApiKey,
  describeTopicPartitionsApiKey,
]);

registerApiRequestCategory('record-offset', [
  produceApiKey,
  fetchApiKey,
  fetchSnapshotApiKey,
  listOffsetsApiKey,
  offsetForLeaderEpochApiKey,
  offsetCommitApiKey,
  offsetFetchApiKey,
]);

registerApiRequestCategory('transaction', [
  describeTransactionsApiKey,
  listTransactionsApiKey,
  initProducerIdApiKey,
  addPartitionsToTxnApiKey,
  addOffsetsToTxnApiKey,
  endTxnApiKey,
  writeTxnMarkersApiKey,
  txnOffsetCommitApiKey,
]);

registerApiRequestCategory('group', [
  findCoordinatorApiKey,
  joinGroupApiKey,
  heartbeatApiKey,
  leaveGroupApiKey,
  consumerGroupHeartbeatApiKey,
  streamsGroupHeartbeatApiKey,
  consumerGroupDescribeApiKey,
  streamsGroupDescribeApiKey,
  streamsGroupTopologyDescriptionUpdateApiKey,
  initializeShareGroupStateApiKey,
  readShareGroupStateApiKey,
  writeShareGroupStateApiKey,
  deleteShareGroupStateApiKey,
  readShareGroupStateSummaryApiKey,
  shareGroupHeartbeatApiKey,
  describeShareGroupOffsetsApiKey,
  alterShareGroupOffsetsApiKey,
  deleteShareGroupOffsetsApiKey,
  shareGroupDescribeApiKey,
  shareFetchApiKey,
  shareAcknowledgeApiKey,
  syncGroupApiKey,
  describeGroupsApiKey,
  listGroupsApiKey,
  deleteGroupsApiKey,
  offsetDeleteApiKey,
]);

export const controllerListenerApiKeys = new Set([
  remoteLogMetadataApiKey,
  saslHandshakeApiKey,
  saslAuthenticateApiKey,
  fetchApiKey,
  apiVersionsKey,
  createTopicsApiKey,
  deleteTopicsApiKey,
  describeConfigsApiKey,
  alterConfigsApiKey,
  createDelegationTokenApiKey,
  renewDelegationTokenApiKey,
  expireDelegationTokenApiKey,
  describeDelegationTokenApiKey,
  incrementalAlterConfigsApiKey,
  createPartitionsApiKey,
  describeAclsApiKey,
  createAclsApiKey,
  deleteAclsApiKey,
  alterClientQuotasApiKey,
  envelopeApiKey,
  voteApiKey,
  beginQuorumEpochApiKey,
  endQuorumEpochApiKey,
  alterPartitionApiKey,
  updateFeaturesApiKey,
  fetchSnapshotApiKey,
  allocateProducerIdsApiKey,
  brokerRegistrationApiKey,
  brokerHeartbeatApiKey,
  assignReplicasToDirsApiKey,
  controllerRegistrationApiKey,
  unregisterControllerApiKey,
  unregisterBrokerApiKey,
  describeQuorumApiKey,
  addRaftVoterApiKey,
  removeRaftVoterApiKey,
  updateRaftVoterApiKey,
  electLeadersApiKey,
  alterPartitionReassignmentsApiKey,
  listPartitionReassignmentsApiKey,
  describeClusterApiKey,
  describeUserScramCredentialsApiKey,
  alterUserScramCredentialsApiKey,
]);

export const brokerListenerRestrictedApiKeys = new Set([
  remoteLogMetadataApiKey,
  voteApiKey,
  beginQuorumEpochApiKey,
  endQuorumEpochApiKey,
  alterPartitionApiKey,
  allocateProducerIdsApiKey,
  updateRaftVoterApiKey,
]);

export function isApiKeySupportedOnListener(apiKey: number, listener: 'broker' | 'controller'): boolean {
  if (listener === 'controller') {
    return controllerListenerApiKeys.has(apiKey);
  }
  return !brokerListenerRestrictedApiKeys.has(apiKey);
}

export const ZERO_TOPIC_ID = Buffer.alloc(16).toString('base64url');

export function validateServerTlsOptions(listener: string, options: KafkaBrokerTlsOptions | undefined): void {
  if (options !== undefined && options.pfx === undefined &&
    (options.key === undefined || options.cert === undefined)) {
    throw new KafkaProtocolError(`${listener} TLS requires a certificate and private key or a PFX`);
  }
}

export function clientTlsOptions(options: KafkaBrokerTlsOptions | undefined): KafkaTLSOptions | undefined {
  if (options === undefined) {
    return undefined;
  }
  const tls: KafkaTLSOptions = {};
  if (options.ca !== undefined) {tls.ca = options.ca;}
  if (options.cert !== undefined) {tls.cert = options.cert;}
  if (options.key !== undefined) {tls.key = options.key;}
  if (options.pfx !== undefined) {tls.pfx = options.pfx;}
  if (options.passphrase !== undefined) {tls.passphrase = options.passphrase;}
  if (options.crl !== undefined) {tls.crl = options.crl;}
  if (options.ciphers !== undefined) {tls.ciphers = options.ciphers;}
  if (options.dhparam !== undefined) {tls.dhparam = options.dhparam;}
  if (options.ecdhCurve !== undefined) {tls.ecdhCurve = options.ecdhCurve;}
  if (options.secureOptions !== undefined) {tls.secureOptions = options.secureOptions;}
  if (options.secureProtocol !== undefined) {tls.secureProtocol = options.secureProtocol;}
  if (options.sigalgs !== undefined) {tls.sigalgs = options.sigalgs;}
  if (options.minVersion !== undefined) {tls.minVersion = options.minVersion;}
  if (options.maxVersion !== undefined) {tls.maxVersion = options.maxVersion;}
  if (options.ALPNProtocols !== undefined) {tls.ALPNProtocols = options.ALPNProtocols;}
  return tls;
}

export function isLoopbackBindHost(host: string): boolean {
  const address = host.toLowerCase().replace(/^\[|\]$/gu, '');
  if (address === 'localhost') {
    return true;
  }
  const addressType = isIP(address);
  return addressType === 4
    ? address.startsWith('127.')
    : addressType === 6 && (address === '::1' || address.startsWith('::ffff:127.'));
}

export function isValidTopicName(name: string): boolean {
  return typeof name === 'string' && name.length > 0 && Buffer.byteLength(name, 'utf8') <= 249 &&
    name !== '.' && name !== '..';
}

export function isValidKafkaTopicName(name: string): boolean {
  return isKafkaTopicName(name);
}

export function saslMechanismName(mechanism: KafkaSASLOptions['mechanism']): KafkaSaslMechanismName | undefined {
  switch (mechanism) {
    case 'scram-sha-256':
      return 'SCRAM-SHA-256';
    case 'scram-sha-512':
      return 'SCRAM-SHA-512';
    case 'plain':
      return 'PLAIN';
    case 'oauthbearer':
      return 'OAUTHBEARER';
    case 'gssapi':
      return 'GSSAPI';
    default:
      return undefined;
  }
}

export function compareTopicNames(left: string, right: string): number {
  return compareOrderedScalars(left, right);
}
