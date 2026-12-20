import assert from 'node:assert/strict';
import test from 'node:test';
import { KafkaClient } from '../dist/client/index.js';
import { run, startBroker } from './helpers/cli-broker.mjs';

test('log directory descriptions support default, filtered and unknown selections', {timeout: 60_000}, async (t) => {
  const address = await startBroker(t);
  const client = new KafkaClient({brokers: [address], enableMetricsPush: false});
  t.after(() => client.disconnect());
  await client.connect();
  await client.createTopics({topics: [
    {name: 'orders', numPartitions: 2, replicationFactor: 1},
    {name: 'payments', numPartitions: 1, replicationFactor: 1},
  ]});
  const describe = (...args) => run('kafka-log-dirs', ['--bootstrap-server', address, '--describe', ...args]);
  const partitions = (output) => JSON.parse(output).brokers[0].logDirs
    .flatMap((directory) => directory.partitions.map(({partition}) => partition));

  const all = await describe();
  assert.equal(all.code, 0, all.stderr);
  assert.deepEqual(partitions(all.stdout).filter((name) => /^(orders|payments)-/u.test(name)),
    ['orders-0', 'orders-1', 'payments-0']);
  const filtered = await describe('--broker-list', '1,1', '--topic-list', ',payments,');
  assert.equal(filtered.code, 0, filtered.stderr);
  assert.deepEqual(partitions(filtered.stdout), ['payments-0']);
  const unknown = await describe('--broker-list', '3,2,3');
  assert.equal(unknown.code, 1);
  assert.match(unknown.stderr, /brokers do not exist.*2,3.*Current brokers: 1/u);
});
