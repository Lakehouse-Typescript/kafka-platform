import assert from 'node:assert/strict';
import test from 'node:test';
import { setImmediate as nextTurn } from 'node:timers/promises';
import { KafkaProtocolError } from '../dist/errors.js';
import { KafkaStreamsMetricName, KafkaStreamsMetricsRegistry } from '../dist/streams/streams-metrics.js';

function values(registry, timestamp) {
  return Object.fromEntries([...registry.metrics()].map(([name, metric]) => [name.name, metric.metricValue(timestamp)]));
}

test('Streams sensors record rates, totals, latency, values and sums', () => {
  const events = [];
  const registry = new KafkaStreamsMetricsRegistry({
    'metrics.recording.level': 'DEBUG', 'metrics.sample.window.ms': '1000', 'metrics.num.samples': 1,
  }, (event) => events.push(event));
  const rate = registry.addRateTotalSensor('task', '0_0', 'process', 'INFO', 'thread-id', 'thread-1');
  const weighted = registry.addWeightedRateTotalSensor('task', '0_0', 'bytes', 'DEBUG');
  const latency = registry.addLatencyRateTotalSensor('task', '0_0', 'commit', 'INFO');
  const nano = registry.addNanosecondLatencySensor('task', '0_0', 'poll', 'INFO');
  const average = registry.addAverageMaxSensor('task', '0_0', 'queue', 'INFO', 'queue size');
  const latest = registry.addValueSensor('task', '0_0', 'depth', 'INFO', 'queue depth');
  const sum = registry.addSumSensor('task', '0_0', 'items', 'INFO', 'item count');
  for (const sensor of [rate, weighted, latency, nano, average, latest, sum]) {
    sensor.record(4, 1_000);
    sensor.record(8, 1_500);
    assert.equal(sensor.hasMetrics(), true);
    assert.equal(sensor.shouldRecord(), true);
  }
  const measured = values(registry, 1_500);
  assert.deepEqual([measured['process-rate'], measured['process-total']], [2, 2]);
  assert.deepEqual([measured['bytes-rate'], measured['bytes-total']], [12, 12]);
  assert.deepEqual([measured['commit-latency-avg'], measured['commit-latency-max'], measured['commit-total']], [6, 8, 2]);
  assert.deepEqual([measured['poll-latency-avg'], measured['poll-latency-max']], [6, 8]);
  assert.deepEqual([measured['queue-avg'], measured['queue-max'], measured.depth, measured.items], [6, 8, 8, 12]);
  assert.equal(values(registry, 3_000)['process-rate'], 0);
  assert.equal(values(registry, 3_000)['process-total'], 2);
  assert.ok(events.every((event) => Object.isFrozen(event) && event.timestampMs >= 1_000));
  assert.equal(rate, registry.addRateTotalSensor('task', '0_0', 'process', 'INFO', 'thread-id', 'thread-1'));
});

test('rolling rates handle out-of-order samples and inclusive window boundaries', () => {
  const registry = new KafkaStreamsMetricsRegistry({
    'metrics.sample.window.ms': 1000, 'metrics.num.samples': 1,
  });
  const rate = registry.addRateTotalSensor('task', '0_0', 'process', 'INFO');
  const weighted = registry.addWeightedRateTotalSensor('task', '0_0', 'bytes', 'INFO');
  for (const [timestamp, value] of [[3000, 7], [2500, 5], [2000, 3], [1999, 2], [3000, 11]]) {
    rate.record(value, timestamp);
    weighted.record(value, timestamp);
  }
  assert.deepEqual([values(registry, 2500)['process-rate'], values(registry, 2500)['bytes-rate']], [2, 8]);
  assert.deepEqual([values(registry, 3000)['process-rate'], values(registry, 3000)['bytes-rate']], [4, 26]);
  rate.record(13, 4000);
  weighted.record(13, 4000);
  assert.deepEqual([values(registry, 3999)['process-rate'], values(registry, 3999)['bytes-rate']], [2, 18]);
  assert.deepEqual([values(registry, 4000)['process-rate'], values(registry, 4000)['bytes-rate']], [3, 31]);
});

test('Streams sensor parents, gauges and removal retain independent metrics', () => {
  const registry = new KafkaStreamsMetricsRegistry({ 'metrics.recording.level': 'INFO' });
  const parent = registry.addSensor('parent', 'INFO');
  const child = registry.addSensor('child', 'INFO', parent);
  assert.equal(parent.name(), 'parent');
  assert.equal(child.name(), 'child');
  const stat = () => ({ count: 0, record(value) {this.count += value;}, measure() {return this.count;} });
  const name = new KafkaStreamsMetricName('total', 'group', 'total', { b: '2', a: '1' });
  const equivalent = new KafkaStreamsMetricName('total', 'group', '', { a: '1', b: '2' });
  assert.equal(name.equals(equivalent), true);
  assert.equal(name.hashCode(), equivalent.hashCode());
  assert.match(name.toString(), /group:total/u);
  assert.equal(parent.add(name, stat()), true);
  assert.equal(child.add(equivalent, stat()), false);
  child.record(3, 10);
  assert.equal(values(registry, 10).total, 3);
  const gauge = new KafkaStreamsMetricName('ready', 'group');
  let current = 1;
  registry.addGaugeMetric(gauge, () => current);
  current = 2;
  assert.equal(values(registry, 10).ready, 2);
  registry.recordGaugeMetric(gauge, 10);
  registry.removeSensor(parent);
  assert.equal(registry.metrics().size, 1);
  assert.throws(() => child.record(), KafkaProtocolError);
  current = NaN;
  assert.throws(() => values(registry, 10), KafkaProtocolError);
});

test('a shared sensor parent records each value once', () => {
  const registry = new KafkaStreamsMetricsRegistry({ 'metrics.recording.level': 'INFO' });
  const root = registry.addSensor('root', 'INFO');
  const left = registry.addSensor('left', 'INFO', root);
  const right = registry.addSensor('right', 'INFO', root);
  const child = registry.addSensor('child', 'INFO', left, right);
  const total = new KafkaStreamsMetricName('total', 'group');
  let count = 0;
  root.add(total, { record(value) {count += value;}, measure: () => count });

  child.record(3, 10);
  child.record(5, 20);
  assert.equal(values(registry, 20).total, 8);
});

test('Streams metrics reject invalid configuration and sensor operations', async () => {
  for (const config of [null, [], { 'metrics.recording.level': 'OFF' }, { 'metrics.recording.level': 2 },
    { 'metrics.sample.window.ms': '1e3' }, { 'metrics.num.samples': 0 },
    { 'metrics.sample.window.ms': Number.MAX_SAFE_INTEGER, 'metrics.num.samples': 2 }]) {
    assert.throws(() => new KafkaStreamsMetricsRegistry(config), KafkaProtocolError);
  }
  assert.throws(() => new KafkaStreamsMetricsRegistry({}, 2), KafkaProtocolError);
  assert.throws(() => new KafkaStreamsMetricName('', 'group'), KafkaProtocolError);
  assert.throws(() => new KafkaStreamsMetricName('name', 'group', '', { '': 'x' }), KafkaProtocolError);
  const registry = new KafkaStreamsMetricsRegistry({}, () => {throw new Error('observer failed');});
  const sensor = registry.addSensor('info', 'INFO');
  const name = new KafkaStreamsMetricName('value', 'group');
  assert.throws(() => registry.addSensor('', 'INFO'), KafkaProtocolError);
  assert.throws(() => registry.addSensor('bad', 'OFF'), KafkaProtocolError);
  assert.throws(() => registry.addSensor('info', 'DEBUG'), KafkaProtocolError);
  assert.throws(() => registry.addSensor('other', 'INFO', {}), KafkaProtocolError);
  assert.throws(() => registry.addRateTotalSensor('', 'id', 'op', 'INFO'), KafkaProtocolError);
  assert.throws(() => registry.addRateTotalSensor('task', 'id', 'op', 'INFO', 'key'), KafkaProtocolError);
  assert.throws(() => registry.addRateTotalSensor('task', 'id', 'op', 'INFO', '', 'value'), KafkaProtocolError);
  assert.throws(() => sensor.add(name, {}), KafkaProtocolError);
  assert.throws(() => sensor.record(Infinity), KafkaProtocolError);
  assert.throws(() => registry.recordGaugeMetric(name), KafkaProtocolError);
  const debug = registry.addSensor('debug', 'DEBUG');
  assert.equal(debug.shouldRecord(), false);
  debug.record(1, 10);
  sensor.add(name, { record() {}, measure: () => 1 });
  sensor.record(1, 10);
  assert.throws(() => [...registry.metrics().values()][0].metricValue(1.5), KafkaProtocolError);
  assert.throws(() => registry.addGaugeMetric(name, null), KafkaProtocolError);
  registry.addGaugeMetric(new KafkaStreamsMetricName('gauge', 'group'), () => 1);
  assert.throws(() => registry.addGaugeMetric(new KafkaStreamsMetricName('gauge', 'group'), () => 2), KafkaProtocolError);
  assert.throws(() => registry.removeSensor({}), KafkaProtocolError);
  const asyncRegistry = new KafkaStreamsMetricsRegistry({}, async () => {throw new Error('observer failed');});
  asyncRegistry.addValueSensor('task', 'id', 'value', 'INFO', '').record(1, 10);
  await nextTurn();
});
