import { appendFileSync } from 'node:fs';
import { KafkaClient } from '../../dist/client/index.js';

const scenario = process.env.KAFKA_REASSIGNMENT_SCENARIO;
const calls = process.env.KAFKA_REASSIGNMENT_CALLS;
let directoryAttempts = 0;

function record(method, request) {
  if (calls) {
    appendFileSync(calls, JSON.stringify({ method, request }, (_key, value) =>
      typeof value === 'bigint' ? String(value) : value) + '\n');
  }
}

KafkaClient.prototype.fetchMetadata = async (names) => {
  record('metadata', names);
  const brokers = [1, 2, 3, 4].map((nodeId) => ({ nodeId,
    rack: scenario === 'rack-missing' && nodeId === 4 ? null : nodeId % 2 === 1 ? 'a' : 'b' }));
  const topics = (names ?? ['orders', 'billing']).flatMap((name) => {
    if (scenario === 'missing-topic' && name === 'orders') {return [];}
    return [{ name, errorCode: scenario === 'topic-error' ? 3 : 0, partitions: [0, 1].map((partitionIndex) => ({
      partitionIndex, errorCode: scenario === 'partition-error' && partitionIndex === 1 ? 5 : 0,
      replicas: partitionIndex === 0 && scenario === 'no-source-replicas' ? [] :
        partitionIndex === 0 ? scenario === 'complete' ? [1, 3] : [1, 2] : [3, 4],
    })) }];
  });
  return { brokers, topics };
};
KafkaClient.prototype.listPartitionReassignments = async (request) => {
  record('list', request);
  return { topics: ['active', 'active-other', 'future', 'future-missing'].includes(scenario) ? [
    { name: 'orders', partitions: [{ partitionIndex: scenario === 'active-other' ? 1 : 0,
      replicas: [1, 2, 3], addingReplicas: [3], removingReplicas: [2] }] },
  ] : [] };
};
KafkaClient.prototype.describeLogDirs = async (request) => {
  record('describe-directories', request);
  if (scenario === 'future-missing') {return [];}
  return request.brokerIds.map((brokerId) => ({ brokerId, response: { results: [
    { logDir: `/data/${brokerId}`, errorCode: 0, topics: request.topics.map(({ name, partitions }) => ({ name,
      partitions: partitions.map((partitionIndex) => ({ partitionIndex, isFuture: false })) })) },
    ...(scenario === 'future' ? [{ logDir: '/target', errorCode: 0, topics: request.topics.map(({ name, partitions }) => ({
      name, partitions: partitions.map((partitionIndex) => ({ partitionIndex, isFuture: true })),
    })) }] : []),
    { logDir: '/unavailable', errorCode: 3, topics: [] },
  ] } }));
};
KafkaClient.prototype.alterPartitionReassignments = async (request) => {
  record('alter-reassignments', request);
  return { responses: request.topics.map(({ name, partitions }) => ({ name, partitions: partitions.map(({ partitionIndex }) => ({
    partitionIndex, errorCode: scenario === 'alter-error' ? 3 : 0, errorMessage: null,
  })) })) };
};
KafkaClient.prototype.alterReplicaLogDirs = async (request) => {
  record('alter-directories', request);
  directoryAttempts += 1;
  if (scenario === 'directory-missing') {return [];}
  const byBroker = Map.groupBy(request.assignments, ({ brokerId }) => brokerId);
  return [...byBroker].map(([brokerId, assignments]) => ({ brokerId, response: { results:
    [...Map.groupBy(assignments, ({ topic }) => topic)].map(([name, entries]) => ({ name,
      partitions: entries.map(({ partition }) => ({ partitionIndex: partition,
        errorCode: scenario === 'directory-error' ? 3 : scenario === 'directory-unavailable' ||
          (scenario === 'directory-delayed' && directoryAttempts === 1) ? 9 : 0 })) })),
  } }));
};
KafkaClient.prototype.incrementalAlterConfigs = async (request) => {
  record('configs', request);
  return { responses: request.resources.map(({ resourceName }) => ({ resourceName,
    errorCode: scenario === 'config-error' ? 3 : 0, errorMessage: null })) };
};
KafkaClient.prototype.disconnect = () => {record('disconnect');};
