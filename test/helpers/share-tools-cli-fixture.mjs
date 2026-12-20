import { appendFileSync } from 'node:fs';
import { setTimeout as delay } from 'node:timers/promises';
import { KafkaClient } from '../../dist/client/kafka-client.js';

const scenario = process.env.KAFKA_SHARE_TOOLS_SCENARIO;
const calls = process.env.KAFKA_SHARE_TOOLS_CALLS;

function record(method, request) {
  if (calls) {
    appendFileSync(calls, JSON.stringify({ method, request }, (_key, value) =>
      typeof value === 'bigint' ? String(value) : value) + '\n');
  }
}

const messages = [
  { topic: 'orders', partition: 1, offset: 2n, timestamp: 12n, key: Buffer.from('a'), value: Buffer.from('one'), headers: [] },
  { topic: 'orders', partition: 0, offset: 0n, timestamp: 10n, key: null, value: Buffer.from([1]), headers: [] },
  { topic: 'orders', partition: 1, offset: 1n, timestamp: 11n, key: Buffer.from('b'), value: null, headers: [] },
];

KafkaClient.prototype.shareConsumer = (options) => {
  record('consumer', options);
  let polls = 0;
  let commits = 0;
  let cancelPoll;
  return {
    async subscribe(topics) {record('subscribe', topics);},
    async poll(options) {
      record('poll', { maxWaitMs: options.maxWaitMs });
      polls += 1;
      if (scenario === 'interrupt-console') {
        process.stdout.write('startup_complete\n');
        return new Promise((_, reject) => {
          const timeout = setTimeout(() => reject(new Error('poll timed out')), 30_000);
          cancelPoll = () => {clearTimeout(timeout); reject(new Error('consumer closed'));};
        });
      }
      if (scenario === 'poll-error' && polls > 1) {throw new Error('poll failed');}
      if (scenario === 'wait') {
        if (options.signal?.aborted) {throw options.signal.reason;}
        await delay(5);
        return [];
      }
      if (scenario === 'renew') {return polls <= 2 ? [messages[1]] : [];}
      if (scenario === 'ascending') {return polls === 1 ? [messages[2], messages[0], messages[1]] : [];}
      return polls === 1 ? messages : [];
    },
    acknowledge(message, type) {record('acknowledge', { partition: message.partition, offset: message.offset, type });},
    async commitSync() {
      record('commit-sync');
      commits += 1;
      if (scenario === 'commit-error' && commits === 1) {throw new Error('commit failed');}
    },
    async commitAsync() {record('commit-async');},
    async close() {
      record('close');
      cancelPoll?.();
      if (scenario === 'close-error') {throw new Error('close failed');}
    },
  };
};
KafkaClient.prototype.incrementalAlterConfigs = async (request) => {
  record('configs', request);
  if (scenario === 'config-missing') {return { responses: [] };}
  return { responses: request.resources.map(({ resourceType, resourceName }) => ({ resourceType, resourceName,
    errorCode: scenario === 'config-error' ? 3 : 0, errorMessage: null })) };
};
KafkaClient.prototype.disconnectAsync = async () => {
  record('disconnect');
  if (scenario === 'disconnect-error') {throw new Error('disconnect failed');}
};
