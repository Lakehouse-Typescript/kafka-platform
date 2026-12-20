import { appendFileSync } from 'node:fs';
import { KafkaClient } from '../../dist/client/index.js';

const record = (event) => appendFileSync(process.env.KAFKA_PERF_EVENTS, `${event}\n`);
let sends = 0;
KafkaClient.prototype.beginTransaction = function () {record('begin');};
KafkaClient.prototype.send = async function () {
  record('send');
  sends += 1;
  if (process.env.KAFKA_PERF_FAILURE === 'send' && sends === 2) {throw new Error('send failed');}
  if (process.env.KAFKA_PERF_FAILURE === 'interval-commit') {
    await new Promise((resolve) => setTimeout(resolve, 5));
  }
};
KafkaClient.prototype.commitTransaction = async function () {
  record('commit');
  if (process.env.KAFKA_PERF_FAILURE.endsWith('commit')) {throw new Error('commit failed');}
};
KafkaClient.prototype.abortTransaction = async function () {record('abort');};
KafkaClient.prototype.flush = async function () {record('flush');};
KafkaClient.prototype.disconnectAsync = async function () {record('disconnect');};
