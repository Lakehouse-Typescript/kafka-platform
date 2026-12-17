import assert from 'node:assert/strict';
import { mkdtemp, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { encodeKafkaMetadataSnapshot } from '../dist/storage/metadata-snapshot.js';
import { run } from './helpers/cli-broker.mjs';

test('metadata shell browses the projected snapshot and handles command errors', { timeout: 180_000 }, async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'metadata-shell-'));
  t.after(() => rm(root, { recursive: true, force: true }));
  const file = join(root, 'snapshot.checkpoint');
  const directoryId = 'AQEBAQEBAQEBAQEBAQEBAQ';
  const topicId = 'AAAAAAAAAAAAAAAAAAAAAA';
  const endpoints = [{ name: 'CONTROLLER', host: 'localhost', port: 9093 }];
  const broker = {
    type: 'broker-registration', brokerId: 1, incarnationId: directoryId, brokerEpoch: 12n,
    endpoints: [{ name: 'PLAINTEXT', host: 'localhost', port: 9092, securityProtocol: 0 }],
    features: [], rack: null, fenced: false, inControlledShutdown: false,
    isMigratingZkBroker: false, logDirs: [directoryId], cordonedLogDirs: [],
  };
  const records = [
    { type: 'topic', name: 'orders', topicId },
    { type: 'partition', partitionId: 0, topicId, replicas: [1], isr: [1], removingReplicas: [], addingReplicas: [],
      leader: 1, leaderRecoveryState: 0, leaderEpoch: 3, partitionEpoch: 4, directories: [directoryId],
      eligibleLeaderReplicas: [], lastKnownElr: [] },
    { type: 'topic-config', topicName: 'orders', name: 'retention.ms', value: '60000' },
    { type: 'topic-config', topicName: 'orders', name: 'cleanup.policy', value: 'compact' },
    { type: 'topic-config', topicName: 'orders', name: 'cleanup.policy', value: null },
    broker,
    { type: 'broker-registration-change', brokerId: 1, brokerEpoch: 12n, fenced: 1, inControlledShutdown: -1 },
    { type: 'controller-registration', controllerId: 1, incarnationId: directoryId, zkMigrationReady: false,
      endpoints: endpoints.map((endpoint) => ({ ...endpoint, securityProtocol: 0 })), features: [] },
    { type: 'client-metrics-config', resourceName: 'client a', name: 'metrics', value: 'bytes-in' },
    { type: 'dynamic-config', resourceType: 4, resourceName: '1', name: 'setting', value: 'value' },
    { type: 'producer-ids', brokerId: 1, brokerEpoch: 12n, nextProducerId: 80n },
  ];
  await writeFile(file, encodeKafkaMetadataSnapshot({
    controllerVoters: [{ nodeId: 1, directoryId, endpoints, minSupportedKRaftVersion: 0, maxSupportedKRaftVersion: 1 }],
    records, leaderEpoch: 3, lastContainedLogTimestamp: 1000, maxBatchBytes: 1_000_000,
  }));
  const input = [
    'pwd', 'ls /', 'cd /topics/orders', 'pwd', 'ls', 'cat data', 'cat 0/data',
    'cat configs/retention.ms/data', 'ls configs', 'cd ../..', 'cat /brokers/1/data',
    'cat /local/controllers/1/data', 'cat /topicIds/AAAAAAAAAAAAAAAAAAAAAA/data',
    'cat /records/client-metrics-config/client%20a/metrics/data', 'ls /records/dynamic-config/4/1',
    'cat /records/producer-ids/1/data',
    'tree /topics', 'cat', 'ls /missing', 'ls /topics/orders/data', 'cd /topics/orders/data',
    'pwd extra path', 'unknown', 'pwd', 'exit', 'cat /after-exit', '',
  ].join('\n');
  const result = await run('kafka-metadata-shell', ['--snapshot', file], input);
  assert.equal(result.code, 0, result.stderr);
  assert.match(result.stdout, /Loaded KRaft snapshot .* with 11 metadata records/u);
  assert.match(result.stdout, /\/topics\/orders\n/u);
  assert.match(result.stdout, /"name": "orders"/u);
  assert.match(result.stdout, /"partitionId": 0/u);
  assert.match(result.stdout, /"value": "60000"/u);
  assert.doesNotMatch(result.stdout, /cleanup\.policy/u);
  assert.match(result.stdout, /"fenced": true/u);
  assert.match(result.stdout, /"controllerId": 1/u);
  assert.match(result.stdout, /"nextProducerId": "80"/u);
  assert.match(result.stdout, /Error: cat requires a file path/u);
  assert.match(result.stdout, /Error: No such metadata path: \/missing/u);
  assert.match(result.stdout, /Error: \/topics\/orders\/data is a file/u);
  assert.match(result.stdout, /Error: No such metadata directory/u);
  assert.match(result.stdout, /Error: pwd accepts at most one path/u);
  assert.match(result.stdout, /Error: Unknown command unknown/u);
  assert.doesNotMatch(result.stdout, /after-exit/u);
  const quit = await run('kafka-metadata-shell', ['--snapshot', file], 'quit\ncat /after-quit\n');
  assert.equal(quit.code, 0, quit.stderr);
  assert.doesNotMatch(quit.stdout, /after-quit/u);
});

test('metadata shell reports missing and invalid snapshots', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'metadata-shell-invalid-'));
  t.after(() => rm(root, { recursive: true, force: true }));
  const file = join(root, 'invalid.checkpoint');
  await writeFile(file, Buffer.of(1, 2, 3));
  assert.match((await run('kafka-metadata-shell', ['--help'])).stdout, /Usage: kafka-metadata-shell/u);
  const missing = await run('kafka-metadata-shell', []);
  assert.equal(missing.code, 1);
  assert.match(missing.stderr, /requires --snapshot/u);
  const invalid = await run('kafka-metadata-shell', ['--snapshot', file]);
  assert.equal(invalid.code, 1);
  assert.match(invalid.stderr, /incomplete batch header/u);
  const absent = await run('kafka-metadata-shell', ['--snapshot', join(root, 'absent')]);
  assert.equal(absent.code, 1);
  assert.match(absent.stderr, /could not be decoded/u);
});
