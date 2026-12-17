import { KafkaClient } from '../../dist/client/index.js';
import { KafkaBrokerError } from '../../dist/errors.js';
import { encodeConsumerAssignment } from '../../dist/protocol/consumer.js';

const scenario = process.env.KAFKA_GROUP_CLI_SCENARIO;
const methods = [
  'listGroups', 'describeGroups', 'describeConsumerGroups', 'fetchGroupOffsets', 'fetchOffsetBounds',
  'fetchOffsetsAtTimestamp', 'deleteGroups', 'deleteOffsets', 'alterGroupOffsets',
];
for (const method of methods) {
  KafkaClient.prototype[method] = async () => { throw new Error(`Unexpected call to ${method}`); };
}
KafkaClient.prototype.disconnect = () => {};
KafkaClient.prototype.listGroups = async () => scenario === 'empty' ? [] : [
  { groupId: 'group', type: 'classic', protocolType: 'consumer', state: 'Empty' },
];
KafkaClient.prototype.describeGroups = async ({ groupIds: [groupId] }) => {
  if (groupId === 'broker') { throw new KafkaBrokerError(30, 'Access denied'); }
  if (groupId === 'offline') { throw 'Connection closed'; }
  if (groupId === 'unknown') { return [{ groupId, errorCode: 9999, errorMessage: 'Unknown error' }]; }
  if (groupId === 'missing') { return []; }
  const assignment = groupId === 'corrupt' ? Uint8Array.of(255) :
    encodeConsumerAssignment(0, [{ topic: 'orders', partitions: [0] }]);
  return [{ groupId, errorCode: 0, groupState: 'Stable', protocolData: 'range', members: [
    { memberId: 'member', clientId: 'client', clientHost: 'host', memberAssignment: assignment },
  ] }];
};
KafkaClient.prototype.fetchGroupOffsets = async () => {
  if (scenario === 'fetch-throw') { throw new KafkaBrokerError(30, 'Access denied'); }
  if (scenario === 'fetch-error') { return { errorCode: 15, topics: [] }; }
  if (scenario === 'describe-offsets') {
    return { errorCode: 0, topics: [
      { name: null, partitions: [] },
      { name: 'orders', partitions: [
        { partitionIndex: 0, committedOffset: 8n, errorCode: 0 },
        { partitionIndex: 1, committedOffset: -1n, errorCode: 0 },
        { partitionIndex: 2, committedOffset: -1n, errorCode: 3 },
      ] },
      { name: 'unavailable', partitions: [{ partitionIndex: 0, committedOffset: 1n, errorCode: 0 }] },
    ] };
  }
  if (scenario === 'delete-offsets') {
    return { errorCode: 0, topics: [{ name: 'orders', partitions: [
      { partitionIndex: 0, committedOffset: 2n, errorCode: 0 },
      { partitionIndex: 1, committedOffset: 3n, errorCode: 0 },
    ] }] };
  }
  return { errorCode: 0, topics: [{ name: 'orders', partitions: [
    { partitionIndex: 0, committedOffset: 2n, errorCode: 0 },
  ] }] };
};
KafkaClient.prototype.fetchOffsetBounds = async (topic) => {
  if (topic === 'unavailable') { throw new KafkaBrokerError(29, 'Topic unavailable'); }
  if (topic !== 'orders') { return []; }
  return [0, 1, 2].map((partition) => ({ partition, low: 1n, high: 5n }));
};
KafkaClient.prototype.deleteGroups = async ({ groupIds }) => groupIds.map((groupId) => ({
  groupId, errorCode: groupId === 'bad' ? 15 : 0, errorMessage: groupId === 'bad' ? 'Unavailable' : null,
}));
KafkaClient.prototype.deleteOffsets = async ({ topics }) => {
  if (topics.length !== 1 || topics[0].name !== 'orders' || String(topics[0].partitions) !== '0,1') {
    throw new Error('Unexpected offset deletion');
  }
  return { errorCode: 15, topics: [{ name: 'orders', partitions: [
    { partitionIndex: 0, errorCode: 0 }, { partitionIndex: 1, errorCode: 3 },
  ] }] };
};
KafkaClient.prototype.alterGroupOffsets = async ({ topics }) => ({ topics: topics.map(({ name, partitions }) => ({
  name, partitions: partitions.map(({ partitionIndex, committedOffset }) => ({
    partitionIndex, errorCode: committedOffset === 5n ? 3 : 0,
  })),
})) });
