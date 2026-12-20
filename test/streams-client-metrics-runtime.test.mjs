import assert from 'node:assert/strict';
import test from 'node:test';
import { KafkaProtocolError } from '../dist/errors.js';
import { KafkaStreamsClientMetricsRuntime } from '../dist/streams/streams-metrics-runtime.js';
import { KafkaStreamsMetricsRegistry } from '../dist/streams/streams-metrics.js';

test('thread metrics validate inputs and record failed processing without counting records', async () => {
  const events = [];
  const registry = new KafkaStreamsMetricsRegistry({}, (event) => events.push(event));
  let processId;
  const metrics = new KafkaStreamsClientMetricsRuntime(
    registry, 'application', 'client', () => processId, () => 'running', () => 1, 'INFO',
  );
  assert.throws(() => metrics.setThreadState(0, 'STARTING'), /initialized process ID/u);
  processId = 'process';
  metrics.setThreadState(0, 'STARTING');
  metrics.setThreadState(0, 'RUNNING');
  for (const duration of [-1, NaN, Infinity]) {
    assert.throws(() => metrics.recordThreadLatency(0, 'poll', duration), KafkaProtocolError);
  }
  for (const count of [-1, 1.5, Infinity]) {
    assert.throws(() => metrics.recordThreadLatency(0, 'poll', 1, count), KafkaProtocolError);
    assert.throws(() => metrics.recordThreadRecords(0, 'poll', count), KafkaProtocolError);
  }
  assert.throws(() => metrics.recordThreadLatency(1, 'poll', 1), /not registered/u);
  assert.throws(() => metrics.recordThreadRecords(1, 'poll', 1), /not registered/u);
  metrics.recordThreadRecords(0, 'poll', 2);
  const failure = new Error('processing failed');
  await assert.rejects(metrics.measureThreadOperation(0, 'process', async () => { throw failure; }, 5),
    (cause) => cause === failure);
  assert.equal(await metrics.measureThreadOperation(0, 'process', async () => 'done', 3), 'done');
  metrics.setThreadStates('DEAD');
  const measured = Object.fromEntries([...registry.metrics()].map(([name, metric]) => [name.name, metric.metricValue()]));
  assert.equal(measured['process-total'], 3);
  assert.equal(measured['process-records-avg'], 1.5);
  assert.equal(measured['poll-records-avg'], 2);
  assert.ok(events.length > 0);
  assert.equal(metrics.activeThreadIndexes.size, 0);
});
