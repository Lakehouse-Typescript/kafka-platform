import { appendFile } from 'node:fs/promises';
import { KafkaClient } from '../../dist/client/index.js';

const scenario = process.env.KAFKA_GROUP_ADMIN_SCENARIO;
const calls = process.env.KAFKA_GROUP_ADMIN_CALLS;
async function record(method, request) {
  if (calls) {
    await appendFile(calls, JSON.stringify({ method, request }, (_key, value) => typeof value === 'bigint' ? String(value) : value) + '\n');
  }
}

const groups = [
  { groupId: 'share-empty', type: 'share', state: 'Empty' },
  { groupId: 'share-active', type: 'share', state: 'Stable' },
  { groupId: 'streams-empty', type: 'streams', state: 'Empty' },
  { groupId: 'streams-active', type: 'streams', state: 'Stable' },
  { groupId: 'consumer', type: 'consumer', state: 'Stable' },
];
const state = (id) => scenario === 'active' || id.endsWith('active') ? 'Stable' : 'Empty';
const streamsTopology = {
  subtopologies: [{ subtopologyId: '0', sourceTopics: scenario === 'multi-streams' ? ['z-orders', 'a-orders'] : ['orders'],
    stateChangelogTopics: [{ name: 'app-store-changelog' }], repartitionSourceTopics: [{ name: 'app-repartition' }],
    repartitionSinkTopics: ['app-repartition'] }],
};
const topologyDescription = {
  subtopologies: [{ subtopologyId: '0', nodes: [
    { name: 'source', sourceTopics: ['orders'], sinkTopic: null, stores: [], successors: ['processor'] },
    { name: 'processor', sourceTopics: [], sinkTopic: null, stores: ['store'], successors: ['sink'] },
    { name: 'sink', sourceTopics: [], sinkTopic: 'output', stores: [], successors: [] },
  ] }],
  globalStores: [{ source: { name: 'global-source' }, processor: { name: 'global-processor' } }],
};
const tasks = { activeTasks: [{ subtopologyId: '0', partitions: [0, 1] }], standbyTasks: [], warmupTasks: [] };

KafkaClient.prototype.listGroups = async ({ typesFilter = [], statesFilter = [] } = {}) => (scenario === 'empty-list' ? [] : groups).filter((group) =>
  (typesFilter.length === 0 || typesFilter.includes(group.type)) &&
  (statesFilter.length === 0 || statesFilter.includes(group.state)));
KafkaClient.prototype.describeShareGroups = async ({ groupIds }) => (scenario === 'describe-omitted' ? [] : groupIds).map((groupId) => ({
  groupId, groupState: state(groupId), groupEpoch: 4, assignmentEpoch: 3, assignorName: 'simple',
  errorCode: scenario === 'describe-error' ? 15 : scenario === 'describe-not-found' ? 69 : 0, errorMessage: null,
  members: state(groupId) === 'Empty' ? [] : [{ memberId: 'member', clientId: 'client', clientHost: 'host',
    rackId: null, memberEpoch: 2, subscribedTopicNames: ['orders'],
    assignment: { topicPartitions: [{ topicName: 'orders', partitions: [1, 0] }] } }],
}));
KafkaClient.prototype.describeStreamsGroups = async ({ groupIds }) => (scenario === 'describe-omitted' ? [] : groupIds).map((groupId) => ({
  groupId, groupState: state(groupId), groupEpoch: 4, assignmentEpoch: 3, assignorName: 'sticky',
  errorCode: scenario === 'describe-error' ? 15 : 0, errorMessage: null,
  topology: scenario === 'topology-missing' ? null : streamsTopology,
  topologyDescription: scenario === 'topology-missing' ? null : topologyDescription,
  members: state(groupId) === 'Empty' ? [] : [{ memberId: 'member', clientId: 'client', clientHost: 'host',
    instanceId: null, rackId: null, memberEpoch: 2, topologyEpoch: 1, assignment: tasks, targetAssignment: tasks,
    taskOffsets: [{ subtopologyId: '0', partition: 0, offset: 5n }],
    taskEndOffsets: [{ subtopologyId: '0', partition: 0, offset: 10n }] },
    ...(scenario === 'multi-streams' ? [{ memberId: 'another', clientId: 'client-2', clientHost: 'host-2',
      instanceId: 'instance', rackId: 'rack', memberEpoch: 3, topologyEpoch: 1, assignment: tasks, targetAssignment: tasks,
      taskOffsets: [{ subtopologyId: '1', partition: 1, offset: 8n }, { subtopologyId: '1', partition: 0, offset: 4n }],
      taskEndOffsets: [{ subtopologyId: '1', partition: 0, offset: 3n }] }] : [])],
}));
KafkaClient.prototype.describeShareGroupOffsets = async ({ groups: requested }) => ({ groups: (scenario === 'share-offsets-omitted' ? [] : requested).map(({ groupId }) => ({
  groupId, errorCode: scenario === 'share-offsets-error' ? 15 : scenario === 'share-offsets-not-found' ? 69 : 0, topics: [{ topicName: 'orders', partitions: [
    { partitionIndex: 0, startOffset: 5n, lag: scenario === 'share-known-lag' ? 4n : -1n, leaderEpoch: 2,
      errorCode: scenario === 'share-partition-error' ? 3 : 0 },
    { partitionIndex: 1, startOffset: -1n, lag: -1n, leaderEpoch: -1, errorCode: 0 },
  ] }],
})) });
KafkaClient.prototype.fetchOffsetBounds = async () => scenario === 'empty-bounds' ? [] : [
  { partition: 0, low: 2n, high: 10n }, { partition: 1, low: 0n, high: 6n },
];
KafkaClient.prototype.fetchOffsetsAtTimestamp = async () => [{ partition: 0, offset: 7n }, { partition: 1, offset: -1n }];
KafkaClient.prototype.fetchMetadata = async (names) => ({ topics: names.map((name) => ({ name,
  errorCode: scenario === 'metadata-error' ? 3 : 0,
  partitions: [{ partitionIndex: 0, errorCode: scenario === 'metadata-partition-error' ? 5 : 0 }, { partitionIndex: 1, errorCode: 0 }] })) });
KafkaClient.prototype.listOffsets = async ({ partitions }) => ({ topics: [...new Set(partitions.map(({ topic }) => topic))].map((name) => ({
  name, partitions: partitions.filter(({ topic, partition }) => topic === name && !(scenario === 'list-offsets-omitted' && partition === 1)).map(({ partition, timestamp }) => ({
    partitionIndex: partition, errorCode: scenario === 'list-offsets-error' ? 3 : 0,
    offset: timestamp === -2n ? (partition === 0 ? 2n : 0n) : timestamp === -1n ? (partition === 0 ? 10n : 6n) : (partition === 0 ? 7n : -1n),
  })),
})) });
KafkaClient.prototype.fetchGroupOffsets = async () => ({ errorCode: scenario === 'group-offsets-error' ? 15 : 0, topics: [{ name: 'orders', partitions: [
  { partitionIndex: 0, committedOffset: 5n, errorCode: 0 },
] }] });

KafkaClient.prototype.alterShareGroupOffsets = async (request) => {
  await record('alterShareGroupOffsets', request);
  return { errorCode: scenario === 'share-alter-error' ? 15 : 0, responses: request.topics.map(({ topicName, partitions }) => ({ topicName,
    partitions: partitions.filter(({ partitionIndex }) => !(scenario === 'share-alter-partial' && partitionIndex === 1))
      .map(({ partitionIndex }) => ({ partitionIndex, errorCode: scenario === 'share-alter-partial' ? 3 : 0 })) })) };
};
KafkaClient.prototype.deleteShareGroupOffsets = async (request) => {
  await record('deleteShareGroupOffsets', request);
  return { errorCode: scenario === 'share-delete-error' ? 15 : 0, errorMessage: null,
    responses: request.topics.filter(({ topicName }) => !(scenario === 'share-delete-partial' && topicName === 'missing'))
    .map(({ topicName }) => ({ topicName, errorCode: scenario === 'share-delete-partial' ? 3 : 0 })) };
};
KafkaClient.prototype.alterGroupOffsets = async (request) => {
  await record('alterGroupOffsets', request);
  if (scenario === 'streams-alter-partial') {
    return { topics: [
      { name: null, partitions: [] },
      { name: 'unexpected', partitions: [{ partitionIndex: 0, errorCode: 0 }] },
      { name: 'orders', partitions: [{ partitionIndex: 0, errorCode: 3 }, { partitionIndex: 0, errorCode: 0 }] },
    ] };
  }
  return { topics: request.topics.map(({ name, partitions }) => ({ name,
    partitions: partitions.map(({ partitionIndex }) => ({ partitionIndex, errorCode: 0 })) })) };
};
KafkaClient.prototype.deleteOffsets = async (request) => {
  await record('deleteOffsets', request);
  if (scenario === 'streams-delete-offsets-error') {return { errorCode: 15, topics: [] };}
  return { errorCode: 0, topics: request.topics.map(({ name, partitions }) => ({ name,
    partitions: partitions.map((partitionIndex) => ({ partitionIndex,
      errorCode: scenario === 'streams-delete-partial' && partitionIndex === 1 ? 3 : 0 })) })) };
};
KafkaClient.prototype.deleteShareGroups = async ({ groupIds }) => {
  await record('deleteShareGroups', { groupIds });
  return groupIds.map((groupId) => ({ groupId, errorCode: scenario === 'delete-share-group-error' ? 15 : 0 }));
};
KafkaClient.prototype.deleteGroups = async ({ groupIds }) => {
  await record('deleteGroups', { groupIds });
  return groupIds.map((groupId) => ({ groupId, errorCode: scenario === 'delete-group-error' ? 15 : 0 }));
};
KafkaClient.prototype.deleteTopics = async ({ topics }) => {
  await record('deleteTopics', { topics });
  return { topics: topics.map((name) => ({ name, errorCode: scenario === 'delete-topic-error' ? 3 : 0 })) };
};
