import assert from 'node:assert/strict';
import test from 'node:test';
import { setImmediate } from 'node:timers/promises';
import { emitKafkaLog, emitKafkaMetric } from '../dist/observability.js';

test('log levels use the matching console method and include the cause', (t) => {
  const calls = [];
  for (const method of ['debug', 'info', 'warn', 'error']) {
    t.mock.method(console, method, (...args) => calls.push([method, ...args]));
  }
  const cause = new Error('failure');
  for (const level of ['trace', 'debug', 'info', 'warn', 'error', 'fatal']) {
    emitKafkaLog(undefined, { level, component: 'broker', message: level, cause: level === 'fatal' ? cause : undefined });
  }
  assert.deepEqual(calls, [
    ['debug', 'trace'], ['debug', 'debug'], ['info', 'info'], ['warn', 'warn'], ['error', 'error'], ['error', 'fatal', cause],
  ]);
});

test('observer failures do not interrupt logging or metrics', async () => {
  const event = { level: 'info', component: 'client', message: 'connected', cause: undefined };
  const metric = { name: 'requests', metricType: 'counter', unit: 'count', value: 1, tags: {} };
  const received = [];
  emitKafkaLog((value) => received.push(value), event);
  emitKafkaMetric((value) => received.push(value), metric);
  emitKafkaMetric(undefined, metric);
  for (const observer of [() => { throw new Error('synchronous'); }, async () => { throw new Error('asynchronous'); }]) {
    emitKafkaLog(observer, event);
    emitKafkaMetric(observer, metric);
  }
  await setImmediate();
  assert.deepEqual(received, [event, metric]);
});
