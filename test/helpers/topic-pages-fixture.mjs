import { KafkaClient } from '../../dist/client/index.js';

const scenario = process.env.KAFKA_TOPIC_PAGE_SCENARIO;
const partition = (partitionIndex, leaderId = 1) => ({ errorCode: 0, partitionIndex, leaderId,
  replicaNodes: [1], isrNodes: [1] });
const topic = (partitions, topicId = 'id') => ({ name: 'orders', topicId, errorCode: 0, isInternal: false, partitions });

KafkaClient.prototype.describeTopicPartitions = async ({ cursor }) => {
  if (scenario === 'list-errors') {
    return { topics: [
      { ...topic([]), name: null, errorCode: 3 },
      { ...topic([]), name: '__internal', isInternal: true },
      topic([partition(0)]),
    ], nextCursor: null };
  }
  if (scenario === 'missing-topic') {
    return { topics: [{ ...topic([]), name: 'other' }], nextCursor: null };
  }
  if (scenario === 'partition-errors') {
    return { topics: [topic([partition(0, -1), { ...partition(1), errorCode: 6 }])], nextCursor: null };
  }
  if (scenario === 'internal') {
    return { topics: [topic([partition(0)]),
      { ...topic([partition(0)]), name: '__internal', isInternal: true }], nextCursor: null };
  }
  const nextCursor = { topicName: 'orders', partitionIndex: 1 };
  if (cursor === null) {return { topics: [topic([partition(0)])], nextCursor };}
  if (scenario === 'repeat') {return { topics: [], nextCursor };}
  if (scenario === 'identity') {return { topics: [topic([partition(1)], 'different')], nextCursor: null };}
  if (scenario === 'conflict') {return { topics: [topic([partition(0, 2)])], nextCursor: null };}
  return { topics: [topic([partition(0), partition(1)])], nextCursor: null };
};

KafkaClient.prototype.describeConfigs = async ({ resources }) => ({ results: scenario === 'missing-config' ? [] : resources.map(({ resourceName }) => ({
  resourceName, errorCode: 0, configs: [{ name: 'retention.ms', value: '60000', configSource: 1, isSensitive: false }],
})) });
