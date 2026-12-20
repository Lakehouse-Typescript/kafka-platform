import { appendFileSync } from 'node:fs';
import { KafkaClient } from '../../dist/client/kafka-client.js';
import { KafkaBrokerError } from '../../dist/errors.js';

const scenario = process.env.KAFKA_LATENCY_SCENARIO;
const calls = process.env.KAFKA_LATENCY_CALLS;
let sent;
let created = false;
let partitionQueries = 0;

function record(method) {
  if (calls) {appendFileSync(calls, method + '\n');}
}

KafkaClient.prototype.consumer = () => ({
  async partitionsFor() {
    partitionQueries += 1;
    if (scenario === 'create-timeout' || (scenario?.startsWith('create-') && !created)) {return [];}
    if (scenario === 'create-delayed' && partitionQueries === 2) {return [];}
    return [{ partitionIndex: 0 }];
  },
  async assign() {record('assign');},
  async seekToEnd() {record('seek');},
  async poll() {
    record('poll');
    if (scenario === 'poll-timeout') {
      const now = Date.now();
      Date.now = () => now + 60_001;
      return [];
    }
    const result = { ...sent, headers: [...sent.headers] };
    if (scenario === 'wrong-value') {result.value = null;}
    if (scenario === 'wrong-value-length') {result.value = new Uint8Array();}
    if (scenario === 'wrong-key') {result.key = null;}
    if (scenario === 'wrong-key-bytes') {result.key = Uint8Array.from(sent.key, (byte) => byte ^ 1);}
    if (scenario === 'wrong-header-count') {result.headers = [];}
    if (scenario === 'wrong-header') {result.headers[0] = { ...result.headers[0], key: 'different' };}
    if (scenario === 'wrong-header-value') {result.headers[0] = { ...result.headers[0], value: Uint8Array.of(1) };}
    if (scenario === 'extra-record') {return [result, result];}
    return [result];
  },
  async commit() {record('consumer-commit');},
  async close() {
    record('close');
    if (scenario === 'close-error' || scenario === 'send-and-close-error') {throw new Error('close failed');}
  },
});

KafkaClient.prototype.createTopics = async ({ topics }) => {
  record('create');
  created = true;
  if (scenario === 'create-timeout') {
    const now = Date.now();
    let reads = 0;
    Date.now = () => now + (reads++ === 0 ? 0 : 60_001);
  }
  return { topics: topics.map(({ name }) => ({
    name, errorCode: scenario === 'create-error' ? 15 : scenario === 'create-exists' ? 36 : 0,
    errorMessage: null,
  })) };
};
KafkaClient.prototype.send = async ({ messages }) => {
  record('send');
  if (['send-error', 'abort-error', 'send-and-close-error'].includes(scenario)) {
    throw new KafkaBrokerError(15, 'send failed');
  }
  [sent] = messages;
};
KafkaClient.prototype.connect = async () => {record('connect');};
KafkaClient.prototype.initTransactions = async () => {record('init');};
KafkaClient.prototype.beginTransaction = () => {record('begin');};
KafkaClient.prototype.commitTransaction = async () => {
  record('transaction-commit');
  if (scenario === 'transaction-commit-error') {throw new Error('commit failed');}
};
KafkaClient.prototype.abortTransaction = async () => {
  record('abort');
  if (scenario === 'abort-error') {throw new Error('abort failed');}
};
KafkaClient.prototype.disconnect = () => {record('disconnect');};
