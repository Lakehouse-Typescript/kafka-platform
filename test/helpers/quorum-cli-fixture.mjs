import { appendFile } from 'node:fs/promises';
import { KafkaClient } from '../../dist/client/index.js';
import { KafkaBrokerError } from '../../dist/errors.js';
import { unsupportedVersion, voterNotFound } from '../../dist/protocol/error-codes.js';

const scenario = process.env.KAFKA_QUORUM_CLI_SCENARIO;
async function record(method, request) {
  if (!process.env.KAFKA_QUORUM_CLI_CALLS) {throw new Error(`Unexpected ${method}`);}
  await appendFile(process.env.KAFKA_QUORUM_CLI_CALLS, JSON.stringify({ method, request }) + '\n');
}

KafkaClient.prototype.describeCluster = async (options) => {
  await record('describeCluster', options);
  return { clusterId: 'cluster-a' };
};
KafkaClient.prototype.describeMetadataQuorum = async () => {
  const now = BigInt(Date.now());
  const partition = {
    partitionIndex: 0, errorCode: 0, leaderId: 1, leaderEpoch: 3, highWatermark: 90n,
    currentVoters: [
      { replicaId: 1, replicaDirectoryId: 'AAAAAAAAAAAAAAAAAAAAAA', logEndOffset: 95n, lastCaughtUpTimestamp: now - 10n },
      { replicaId: 2, replicaDirectoryId: 'AQEBAQEBAQEBAQEBAQEBAQ', logEndOffset: 90n,
        lastFetchTimestamp: now - 100n, lastCaughtUpTimestamp: now - 110n },
    ],
    observers: [{ replicaId: 3, logEndOffset: 80n, lastFetchTimestamp: -1n }],
  };
  if (scenario === 'error') {partition.errorCode = 16; partition.errorMessage = 'Quorum unavailable';}
  if (scenario === 'no-leader') {partition.leaderId = 99;}
  if (scenario === 'future') {partition.currentVoters[0].lastFetchTimestamp = now + 60_000n;}
  if (scenario === 'single') {partition.currentVoters.pop();}
  return {
    topics: scenario === 'missing' ? [] : [{ name: '__cluster_metadata', partitions: [partition] }],
    nodes: [{ nodeId: 2, listeners: [{ name: 'CONTROLLER', host: '::1', port: 9093 }] }],
  };
};
KafkaClient.prototype.addRaftVoter = async (request) => {await record('addRaftVoter', request);};
KafkaClient.prototype.removeRaftVoter = async (request) => {
  await record('removeRaftVoter', request);
  if (scenario === 'unsupported') {throw new KafkaBrokerError(unsupportedVersion, 'Unsupported version');}
  if (scenario === 'not-found') {throw new KafkaBrokerError(voterNotFound, 'Voter not found');}
};
KafkaClient.prototype.unregisterController = async (id) => {await record('unregisterController', id);};
