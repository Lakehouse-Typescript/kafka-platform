import { KafkaClient } from '../../dist/client/kafka-client.js';
import { describeTopicPartitionsApiKey } from '../../dist/protocol/topic-partitions.js';

const scenario = process.env.KAFKA_OFFSETS_SCENARIO;
const partition = (partitionIndex, errorCode = 0) => ({ partitionIndex, errorCode });
const topic = (name, partitions, isInternal = false, errorCode = 0) => ({ name, partitions, isInternal, errorCode });
const cursor = { topicName: 'orders', partitionIndex: 1 };

Object.defineProperty(KafkaClient.prototype, 'apiVersions', {
  get() {return scenario === 'legacy' ? [] : [{ apiKey: describeTopicPartitionsApiKey }];},
});
KafkaClient.prototype.connect = async () => {};
KafkaClient.prototype.disconnect = () => {};
KafkaClient.prototype.fetchMetadata = async () => ({ topics: [topic('orders', [partition(0), partition(1)]),
  topic('__internal', [partition(0)], true)] });
KafkaClient.prototype.describeTopicPartitions = async ({ cursor: current }) => {
  if (current === null) {
    return { topics: [topic('orders', [partition(0, scenario === 'partition-error' ? 3 : 0)], false,
      scenario === 'topic-error' ? 3 : 0), topic('__internal', [partition(0)], true), topic(null, [])], nextCursor: cursor };
  }
  return { topics: [topic('orders', [partition(1)])], nextCursor: scenario === 'repeat' ? cursor : null };
};
KafkaClient.prototype.listOffsets = async ({ partitions }) => {
  const names = [...new Set(partitions.map(({ topic: name }) => name))];
  return { topics: names.map((name) => ({ name, partitions: partitions.filter(({ topic }) => topic === name)
    .map(({ partition: partitionIndex }) => ({ partitionIndex,
      errorCode: scenario === 'offset-error' && partitionIndex === 0 ? 3 : 0,
      offset: scenario === 'offset-error' ? -1n : BigInt(partitionIndex + 10),
    })) })) };
};
