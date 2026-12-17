import assert from 'node:assert/strict';
import { mkdtemp, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { KafkaClient } from '../dist/client/index.js';
import { run, startBroker } from './helpers/cli-broker.mjs';

test('offset reset files validate rows before contacting a broker', {timeout: 180_000}, async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-offset-file-'));
  t.after(() => rm(root, {recursive: true, force: true}));
  const file = join(root, 'offsets.csv');
  const args = ['--bootstrap-server', 'localhost:1', '--reset-offsets', '--group', 'orders-group', '--from-file'];
  const missing = await run('kafka-consumer-groups', [...args, file]);
  assert.equal(missing.code, 1);
  assert.match(missing.stderr, /could not be read/u);
  for (const [contents, expected] of [
    ['topic,partition,offset\n\n', /contains no offsets/u],
    ['another-group,orders,0,1\n', /belongs to group another-group/u],
    ['orders,0\n', /must contain topic,partition,offset/u],
    [',0,1\n', /empty topic/u],
    ['orders,x,1\n', /partition must be an integer/u],
    ['orders,0,-1\n', /offset must be between/u],
    ['orders,0,1\norders,0,2\n', /repeats orders:0/u],
  ]) {
    await writeFile(file, contents);
    const result = await run('kafka-consumer-groups', [...args, file]);
    assert.equal(result.code, 1);
    assert.match(result.stderr, expected);
  }
});

test('offset reset files accept grouped and ungrouped rows and export a plan', {timeout: 180_000}, async (t) => {
  const address = await startBroker(t);
  const client = new KafkaClient({brokers: [address], enableMetricsPush: false});
  t.after(() => client.disconnect());
  await client.connect();
  await client.createTopics({topics: [{name: 'orders', numPartitions: 2, replicationFactor: 1}]});
  await client.send({topic: 'orders', messages: [{partition: 0, value: 'one'}, {partition: 1, value: 'two'}]});
  const root = await mkdtemp(join(tmpdir(), 'kafka-offset-file-'));
  t.after(() => rm(root, {recursive: true, force: true}));
  const file = join(root, 'offsets.csv');
  await writeFile(file, 'topic,partition,offset\r\norders-group,orders,1,1\r\norders,0,0\r\n');
  const args = ['--bootstrap-server', address, '--reset-offsets', '--group', 'orders-group', '--from-file', file];
  const preview = await run('kafka-consumer-groups', [...args, '--export']);
  assert.equal(preview.code, 0, preview.stderr);
  assert.equal(preview.stdout, 'orders,0,0\norders,1,1\n');
  const applied = await run('kafka-consumer-groups', [...args, '--execute']);
  assert.equal(applied.code, 0, applied.stderr);
  assert.match(applied.stdout, /^orders\s+0\s+-\s+1\s+0$/mu);
  assert.match(applied.stdout, /^orders\s+1\s+-\s+1\s+1$/mu);
  assert.match(applied.stdout, /Reset 2 offsets for group orders-group/u);
  const offsets = await client.admin.groups.fetchOffsets({groupId: 'orders-group'});
  assert.deepEqual(offsets.topics[0].partitions.map(({partitionIndex, committedOffset}) => [partitionIndex, committedOffset]),
    [[0, 0n], [1, 1n]]);
});
