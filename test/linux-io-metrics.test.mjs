import assert from 'node:assert/strict';
import fs from 'node:fs/promises';
import { syncBuiltinESMExports } from 'node:module';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { setImmediate as nextTurn } from 'node:timers/promises';
import test from 'node:test';
import { KafkaLinuxIoMetricsReporter } from '../dist/broker/linux-io-metrics.js';
import { KafkaBrokerServer } from '../dist/broker/server.js';
import { formatKafkaStorage } from '../dist/storage/storage-format.js';

const sample = [
  'rchar: 10', 'wchar: 20', 'syscr: 3', 'syscw: 4', 'read_bytes: 50',
  'write_bytes: 60', 'cancelled_write_bytes: -7', 'other: ignored', '',
].join('\n');

test('Linux I/O metrics handle collection, shutdown and invalid readings', {
  skip: process.platform !== 'linux',
}, async (t) => {
  const originalReadFile = fs.readFile;
  let read = async () => sample;
  fs.readFile = (...args) => read(...args);
  syncBuiltinESMExports();
  t.after(() => {
    fs.readFile = originalReadFile;
    syncBuiltinESMExports();
  });

  const metrics = [];
  const reporter = new KafkaLinuxIoMetricsReporter((metric) => metrics.push(metric), 42);
  t.after(() => reporter.stop());
  reporter.start();
  reporter.start();
  await nextTurn();
  assert.equal(metrics.length, 7);
  assert.deepEqual(metrics[0], {
    name: 'linux-disk-rchar', metricType: 'gauge', unit: 'bytes', value: 10, tags: { brokerId: '42' },
  });
  assert.equal(metrics.at(-1).value, -7);

  for (const invalid of [sample.replace('rchar: 10', 'rchar: invalid'),
    `${sample}\nrchar: 1`, sample.replace('syscr: 3', 'syscr: -3'), sample.replace('syscw: 4', '')]) {
    reporter.stop();
    read = async () => invalid;
    reporter.start();
    await nextTurn();
    assert.equal(reporter.enabled, false);
    assert.equal(metrics.length, 7);
  }

  let finish;
  read = () => new Promise((resolve) => { finish = resolve; });
  reporter.start();
  reporter.stop();
  finish(sample);
  await nextTurn();
  assert.equal(metrics.length, 7);
  read = async () => { throw new Error('process I/O unavailable'); };
  reporter.start();
  await nextTurn();
  assert.equal(reporter.enabled, false);
});

test('a broker publishes Linux I/O metrics and stops its reporter on close', {
  skip: process.platform !== 'linux', timeout: 30_000,
}, async (t) => {
  try {await fs.access('/proc/self/io');} catch {t.skip('Process I/O metrics are unavailable'); return;}
  const root = await fs.mkdtemp(join(tmpdir(), 'kafka-broker-metrics-'));
  const logDirectory = join(root, 'store');
  let broker;
  t.after(async () => {await broker?.close(); await fs.rm(root, { recursive: true, force: true });});
  await formatKafkaStorage({ logDirectory, clusterId: 'AQEBAQEBAQEBAQEBAQEBAQ', nodeId: 1 });
  let received;
  const metric = new Promise((resolve) => {received = resolve;});
  broker = new KafkaBrokerServer({
    logDirectory, nodeId: 1, host: '127.0.0.1', port: 0, controlledShutdownEnable: false,
    onMetric: (event) => {if (event.name === 'linux-disk-rchar') {received(event);}},
  });
  await broker.start();
  let timeout;
  try {
    const event = await Promise.race([metric, new Promise((_resolve, reject) => {
      timeout = setTimeout(() => reject(new Error('Broker I/O metrics were not reported')), 5_000);
    })]);
    assert.equal(event.tags.brokerId, '1');
    assert.ok(event.value >= 0);
  } finally {clearTimeout(timeout);}
  const reporter = broker.linuxIoMetricsReporter;
  assert.equal(reporter.enabled, true);
  await broker.close();
  assert.equal(reporter.enabled, false);
});
