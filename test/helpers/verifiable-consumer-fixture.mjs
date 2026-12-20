import { appendFileSync } from 'node:fs';
import { KafkaClient } from '../../dist/client/kafka-client.js';

const scenario = process.env.KAFKA_VERIFIABLE_CONSUMER_SCENARIO;
const calls = process.env.KAFKA_VERIFIABLE_CONSUMER_CALLS;

function record(method, value) {
  if (calls) {
    appendFileSync(calls, JSON.stringify({ method, value }, (_key, item) =>
      typeof item === 'bigint' ? String(item) : item) + '\n');
  }
}

KafkaClient.prototype.consumer = (options) => {
  record('consumer', options);
  const partitions = [{ topic: 'orders', partition: 0 }, { topic: 'orders', partition: 1 }];
  return {
    async subscribe(topics) {
      record('subscribe', topics);
      options.rebalanceListener.onPartitionsAssigned(partitions);
    },
    async poll({ signal }) {
      record('poll');
      if (scenario === 'poll-failure') {throw 'poll failed';}
      if (scenario === 'signal') {
        return new Promise((_resolve, reject) => {
          const timeout = setTimeout(() => reject(new Error('Signal was not received')), 5_000);
          signal.addEventListener('abort', () => {
            clearTimeout(timeout);
            reject(signal.reason);
          }, { once: true });
          setImmediate(() => process.kill(process.pid, 'SIGTERM'));
        });
      }
      const entry = (partition, offset, value) => ({
        topic: 'orders', partition, offset, key: null, value: Buffer.from(value),
      });
      return [entry(1, 5n, 'c'), entry(0, 2n, 'b'), entry(1, 4n, 'd'), entry(0, 1n, 'a')];
    },
    async commit(offsets) {
      record('commit', offsets);
      if (scenario === 'commit-failure') {throw new Error('commit failed');}
    },
    async close() {
      record('close');
      options.rebalanceListener.onPartitionsRevoked(partitions);
      if (scenario === 'close-timeout') {return new Promise(() => {});}
      if (scenario === 'poll-failure' || scenario === 'close-failure') {throw new Error('close failed');}
    },
  };
};

KafkaClient.prototype.disconnectAsync = async () => {
  record('disconnect');
  if (scenario === 'poll-failure' || scenario === 'close-failure' || scenario === 'disconnect-failure') {
    throw new Error('disconnect failed');
  }
};
