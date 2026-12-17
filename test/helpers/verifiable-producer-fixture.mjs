import { appendFileSync } from 'node:fs';
import { setTimeout as sleep } from 'node:timers/promises';
import { KafkaClient } from '../../dist/client/kafka-client.js';

const scenario = process.env.KAFKA_VERIFIABLE_SCENARIO;
const calls = process.env.KAFKA_VERIFIABLE_CALLS;
function record(method, value) {
  if (calls) {appendFileSync(calls, JSON.stringify({ method, value }) + '\n');}
}

KafkaClient.prototype.connect = async () => {record('connect');};
KafkaClient.prototype.initTransactions = async () => {record('init');};
KafkaClient.prototype.beginTransaction = () => {record('begin');};
KafkaClient.prototype.commitTransaction = async () => {
  record('commit');
  if (scenario === 'commit-failure') {throw new Error('commit failed');}
};
KafkaClient.prototype.abortTransaction = async () => {record('abort');};
KafkaClient.prototype.disconnectAsync = async () => {record('disconnect');};
KafkaClient.prototype.send = async ({ topic, acks, messages }) => {
  const [message] = messages;
  record('send', { topic, acks, ...message });
  if (scenario === 'slow') {await sleep(5);}
  if (scenario === 'send-failure' && message.value === '0') {throw new Error('send failed');}
  if (scenario === 'send-failure' && message.value === '1') {return [];}
  return [{ topic, partition: 0, baseOffset: BigInt(message.value) }];
};
