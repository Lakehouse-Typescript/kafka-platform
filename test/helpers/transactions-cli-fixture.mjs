import { appendFileSync } from 'node:fs';
import { KafkaClient } from '../../dist/client/kafka-client.js';

const scenario = process.env.KAFKA_TRANSACTIONS_CLI_SCENARIO;
const calls = process.env.KAFKA_TRANSACTIONS_CLI_CALLS;

function record(method, request) {
  if (calls) {
    appendFileSync(calls, JSON.stringify({ method, request }, (_key, value) =>
      typeof value === 'bigint' ? String(value) : value) + '\n');
  }
}

KafkaClient.prototype.describeTopicPartitions = async (request) => {
  record('topics', request);
  const cursor = { topicName: 'shipments', partitionIndex: 0 };
  if (!request.cursor) {
    return { topics: [{ name: 'orders', errorCode: scenario === 'topic-error' ? 3 : 0, partitions: [
      { partitionIndex: 0, errorCode: scenario === 'partition-error' ? 3 : 0, replicaNodes: [1, 2] },
      { partitionIndex: 1, errorCode: 0, replicaNodes: [1] },
    ] }], nextCursor: cursor };
  }
  return { topics: [{ name: 'shipments', errorCode: 0, partitions: [
    { partitionIndex: 0, errorCode: 0, replicaNodes: [2] },
    { partitionIndex: 1, errorCode: 0, replicaNodes: [2] },
  ] }], nextCursor: scenario === 'repeat-cursor' ? cursor : null };
};

KafkaClient.prototype.describeProducers = async (request) => {
  record('producers', request);
  if (scenario === 'producer-missing') {return { topics: [] };}
  const producer = (id, open = true, recent = false) => ({ producerId: BigInt(id), producerEpoch: 0,
    coordinatorEpoch: 0, lastTimestamp: BigInt(Date.now() - (recent ? 1000 : 3_600_000)),
    currentTxnStartOffset: open ? 10n : -1n });
  return { topics: request.topics.map(({ name, partitionIndexes }) => ({ name,
    partitions: partitionIndexes.map((partitionIndex) => ({ partitionIndex,
      errorCode: scenario === 'producer-error' ? 3 : 0,
      activeProducers: name === 'orders' ? [producer(1), producer(2, true, true), producer(3, false)]
        : partitionIndex === 0 ? [producer(4), producer(5)] : [producer(6), producer(7)],
    })),
  })) };
};

KafkaClient.prototype.listTransactions = async (request) => {
  record('list', request);
  return { unknownStateFilters: [], transactionStates: [
    { producerId: 1n, transactionalId: 'matched' }, { producerId: 4n, transactionalId: 'other-partition' },
    { producerId: 6n, transactionalId: 'not-found' }, { producerId: 7n, transactionalId: 'missing-description' },
  ] };
};

KafkaClient.prototype.describeTransactions = async (request) => {
  record('describe', request);
  if (scenario === 'describe-missing') {return { transactionStates: [] };}
  return { transactionStates: [
    { transactionalId: 'matched', errorCode: 0, topics: [{ name: 'orders', partitions: [0] }] },
    { transactionalId: 'other-partition', errorCode: scenario === 'describe-error' ? 3 : 0,
      topics: [{ name: 'shipments', partitions: [1] }] },
    { transactionalId: 'not-found', errorCode: 105, topics: [] },
  ] };
};

KafkaClient.prototype.disconnect = () => {};
