import { appendFileSync } from 'node:fs';
import { KafkaClient } from '../../dist/client/index.js';

const scenario = process.env.KAFKA_STREAMS_GROUPS_SCENARIO;
const calls = process.env.KAFKA_STREAMS_GROUPS_CALLS;

function record(method, request) {
  if (calls) {
    appendFileSync(calls, JSON.stringify({ method, request }, (_key, value) =>
      typeof value === 'bigint' ? String(value) : value) + '\n');
  }
}

const topology = {
  subtopologies: [{ sourceTopics: scenario === 'no-topology' ? [] : ['orders'],
    stateChangelogTopics: scenario === 'no-internal' ? [] : [{ name: 'app-store-changelog' }],
    repartitionSourceTopics: [], repartitionSinkTopics: [] }],
};

KafkaClient.prototype.listGroups = async (request) => {
  record('list-groups', request);
  if (scenario === 'no-groups') {return [];}
  if (scenario === 'partial-groups') {
    return ['app', 'app2'].map((groupId) => ({ groupId, type: 'streams', state: 'Empty' }));
  }
  return [
    { groupId: 'app', type: 'streams', state: scenario === 'active' ? 'Stable' : 'Empty' },
    { groupId: 'other', type: 'consumer', state: 'Empty' },
  ];
};
KafkaClient.prototype.describeStreamsGroups = async (request) => {
  record('describe-groups', request);
  if (scenario === 'describe-missing') {return [];}
  return request.groupIds.map((groupId) => ({
    groupId, errorCode: scenario === 'describe-error' ? 15 : 0, errorMessage: null,
    groupState: scenario === 'active' ? 'Stable' : 'Empty', groupEpoch: 4, assignmentEpoch: 3,
    assignorName: 'range', topology: scenario === 'partial-groups' && groupId === 'app2'
      ? { subtopologies: [{ sourceTopics: ['orders'], stateChangelogTopics: [{ name: 'app2-store-changelog' }],
        repartitionSourceTopics: [], repartitionSinkTopics: [] }] }
      : topology, members: [],
  }));
};
KafkaClient.prototype.fetchMetadata = async (names) => {
  record('metadata', names);
  return { topics: names.flatMap((name) => scenario === 'missing-topic' ? [] : [{
    name, errorCode: 0, partitions: (scenario === 'empty-partitions' ? [] : [0, 1]).map((partitionIndex) => ({
      partitionIndex, errorCode: scenario === 'partition-error' && partitionIndex === 1 ? 5 : 0,
    })),
  }]) };
};
KafkaClient.prototype.fetchGroupOffsets = async (request) => {
  record('fetch-offsets', request);
  return { errorCode: scenario === 'fetch-error' ? 15 : 0, topics: [
    { name: null, partitions: [] },
    { name: 'orders', partitions: [
      { partitionIndex: 0, committedOffset: 5n, errorCode: 0 },
      { partitionIndex: 1, committedOffset: -1n, errorCode: 0 },
    ] },
  ] };
};
KafkaClient.prototype.listOffsets = async (request) => {
  record('list-offsets', request);
  const grouped = new Map();
  for (const { topic, partition, timestamp } of request.partitions) {
    const partitions = grouped.get(topic) ?? [];
    if (scenario !== 'missing-bounds') {
      partitions.push({ partitionIndex: partition, errorCode: scenario === 'bounds-error' ? 5 : 0,
        offset: timestamp === -2n ? 2n : timestamp === -1n ? 10n : partition === 0 ? 7n : -1n });
    }
    grouped.set(topic, partitions);
  }
  return { topics: [...grouped].map(([name, partitions]) => ({ name, partitions })) };
};
KafkaClient.prototype.alterGroupOffsets = async (request) => {
  record('alter-offsets', request);
  if (scenario === 'partial-alter') {
    return { topics: [{ name: 'orders', partitions: [{ partitionIndex: 0, errorCode: 3 }] }] };
  }
  return { topics: request.topics.map(({ name, partitions }) => ({
    name, partitions: partitions.map(({ partitionIndex }) => ({ partitionIndex, errorCode: 0 })),
  })) };
};
KafkaClient.prototype.deleteOffsets = async (request) => {
  record('delete-offsets', request);
  return { errorCode: scenario === 'delete-offsets-error' ? 15 : 0,
    topics: request.topics.map(({ name, partitions }) => ({
      name, partitions: partitions.map((partitionIndex) => ({ partitionIndex, errorCode: 0 })),
    })) };
};
KafkaClient.prototype.deleteGroups = async (request) => {
  record('delete-groups', request);
  return request.groupIds.map((groupId) => ({ groupId,
    errorCode: scenario === 'delete-error' || (scenario === 'partial-groups' && groupId === 'app2') ? 15 : 0 }));
};
KafkaClient.prototype.deleteTopics = async (request) => {
  record('delete-topics', request);
  return { topics: request.topics.map((name) => ({ name, errorCode: scenario === 'topic-delete-error' ? 3 : 0 })) };
};
KafkaClient.prototype.disconnect = () => {record('disconnect');};
