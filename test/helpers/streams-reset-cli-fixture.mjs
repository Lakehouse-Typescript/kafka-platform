import { appendFileSync } from 'node:fs';
import { KafkaClient } from '../../dist/client/index.js';

const scenario = process.env.KAFKA_STREAMS_RESET_SCENARIO;
const calls = process.env.KAFKA_STREAMS_RESET_CALLS;
let removed = false;

function record(method, request) {
  if (calls) {
    appendFileSync(calls, JSON.stringify({ method, request }, (_key, value) =>
      typeof value === 'bigint' ? String(value) : value) + '\n');
  }
}

const topics = ['orders', 'bridge', 'app-store-changelog', 'app-repartition', 'other'];
KafkaClient.prototype.fetchMetadata = async (names) => {
  record('metadata', names);
  return { topics: (names ?? topics).flatMap((name) => {
    if ((scenario === 'missing-topic' && name === 'orders') ||
      (scenario === 'no-internal' && name.startsWith('app-'))) {return [];}
    return [{ name, errorCode: scenario === 'topic-error' && name === 'orders' ? 3 : 0,
      partitions: [0, 1].map((partitionIndex) => ({ partitionIndex,
        errorCode: scenario === 'partition-error' && name === 'orders' && partitionIndex === 1 ? 5 : 0 })) }];
  }) };
};
KafkaClient.prototype.fetchGroupOffsets = async ({ groupId }) => {
  record('fetch-offsets', groupId);
  return { errorCode: scenario === 'fetch-error' ? 15 : 0, topics: [
    { name: null, partitions: [] },
    { name: 'orders', partitions: [
      { partitionIndex: 0, committedOffset: 5n, errorCode: scenario === 'fetch-partition-error' ? 3 : 0 },
      { partitionIndex: 1, committedOffset: -1n, errorCode: 0 },
    ] },
  ] };
};
KafkaClient.prototype.fetchOffsetBounds = async (topic) => {
  record('bounds', topic);
  return scenario === 'missing-bounds' ? [] : [
    { partition: 0, low: 2n, high: 10n }, { partition: 1, low: 0n, high: 6n },
  ];
};
KafkaClient.prototype.fetchOffsetsAtTimestamp = async (topic, timestamp) => {
  record('timestamp', { topic, timestamp });
  return [{ partition: 0, offset: 7n }, { partition: 1, offset: -1n }];
};
KafkaClient.prototype.listGroups = async () => {
  record('list-groups');
  if (scenario === 'no-group') {return [];}
  const active = ['active', 'describe-missing', 'describe-error', 'no-members', 'became-empty', 'removal-error', 'member-error', 'stuck']
    .includes(scenario) && (!removed || scenario === 'stuck');
  return [{ groupId: 'app', type: scenario === 'streams-group' ? 'streams' : scenario === 'consumer-group' ? 'consumer' : 'classic',
    protocolType: scenario === 'other-protocol' ? 'connect' : 'consumer', state: active ? 'Stable' : 'Empty' }];
};
KafkaClient.prototype.describeGroups = async () => {
  record('describe-group');
  if (scenario === 'describe-missing') {return [];}
  return [{ groupId: 'app', groupState: scenario === 'became-empty' ? 'Empty' : 'Stable',
    errorCode: scenario === 'describe-error' ? 15 : 0,
    errorMessage: null, members: scenario === 'no-members' ? [] : [
      { memberId: 'member', groupInstanceId: 'instance' },
    ] }];
};
KafkaClient.prototype.removeMembersFromConsumerGroup = async (request) => {
  record('remove-members', request);
  removed = true;
  return { errorCode: scenario === 'removal-error' ? 15 : 0,
    members: [{ memberId: 'member', errorCode: scenario === 'member-error' ? 3 : 0 }] };
};
KafkaClient.prototype.alterGroupOffsets = async (request) => {
  record('alter-offsets', request);
  if (scenario === 'partial-offsets') {
    return { topics: [
      { name: null, partitions: [] },
      { name: 'orders', partitions: [{ partitionIndex: 0, errorCode: 3 }, { partitionIndex: 0, errorCode: 0 },
        { partitionIndex: 9, errorCode: 0 }] },
    ] };
  }
  return { topics: request.topics.map(({ name, partitions }) => ({ name,
    partitions: partitions.map(({ partitionIndex }) => ({ partitionIndex, errorCode: 0 })) })) };
};
KafkaClient.prototype.deleteTopics = async (request) => {
  record('delete-topics', request);
  return { topics: request.topics.filter((name) => scenario !== 'partial-delete' || name !== 'app-repartition')
    .map((name) => ({ name, errorCode: scenario === 'delete-error' ? 3 : 0 })) };
};
KafkaClient.prototype.disconnect = () => {record('disconnect');};
