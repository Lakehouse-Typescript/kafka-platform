import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import { mkdtemp, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { fileURLToPath } from 'node:url';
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
    { ...broker, brokerId: 2, brokerEpoch: 13n },
    { type: 'unregister-broker', brokerId: 2, brokerEpoch: 13n },
    { type: 'controller-registration', controllerId: 2, incarnationId: directoryId, zkMigrationReady: false,
      endpoints: endpoints.map((endpoint) => ({ ...endpoint, securityProtocol: 0 })), features: [] },
    { type: 'unregister-controller', controllerId: 2 },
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
    'cat /records/producer-ids/1/data', 'cat /metadataQuorum/featureLevels/metadata.version/data',
    'cat /brokers/2/data', 'cat /local/controllers/2/data', 'cd', '', 'help',
    'tree /topics', 'cat', 'ls /missing', 'ls /topics/orders/data', 'cd /topics/orders/data',
    'pwd extra path', 'unknown', 'pwd', 'exit', 'cat /after-exit', '',
  ].join('\n');
  const result = await run('kafka-metadata-shell', ['--snapshot', file], input);
  assert.equal(result.code, 0, result.stderr);
  assert.match(result.stdout, /Loaded KRaft snapshot .* with 15 metadata records/u);
  assert.match(result.stdout, /\/topics\/orders\n/u);
  assert.match(result.stdout, /"name": "orders"/u);
  assert.match(result.stdout, /"partitionId": 0/u);
  assert.match(result.stdout, /"value": "60000"/u);
  assert.doesNotMatch(result.stdout, /cleanup\.policy/u);
  assert.match(result.stdout, /"fenced": true/u);
  assert.match(result.stdout, /"controllerId": 1/u);
  assert.match(result.stdout, /"nextProducerId": "80"/u);
  assert.match(result.stdout, /"name": "metadata\.version"/u);
  assert.match(result.stdout, /No metadata file at \/brokers\/2\/data/u);
  assert.match(result.stdout, /No metadata file at \/local\/controllers\/2\/data/u);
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

test('metadata shell prompts after commands and errors in terminal mode', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'metadata-shell-terminal-'));
  t.after(() => rm(root, { recursive: true, force: true }));
  const file = join(root, 'snapshot.checkpoint');
  const directoryId = 'AQEBAQEBAQEBAQEBAQEBAQ';
  await writeFile(file, encodeKafkaMetadataSnapshot({
    controllerVoters: [{ nodeId: 1, directoryId, endpoints: [{ name: 'CONTROLLER', host: 'localhost', port: 9093 }],
      minSupportedKRaftVersion: 0, maxSupportedKRaftVersion: 1 }],
    records: [], leaderEpoch: 1, lastContainedLogTimestamp: 1000, maxBatchBytes: 1_000_000,
  }));
  const cli = fileURLToPath(new URL('../dist/bin/kafka-metadata-shell.js', import.meta.url));
  const terminal = 'data:text/javascript,' + encodeURIComponent(
    'Object.defineProperty(process.stdin, "isTTY", { value: true });',
  );
  const result = spawnSync(process.execPath, ['--import', terminal, cli, '--snapshot', file], {
    input: 'pwd\nunknown\nexit\n', encoding: 'utf8', timeout: 10_000,
  });
  assert.equal(result.status, 0, result.stderr);
  assert.equal(result.stdout.match(/>> /gu)?.length, 3);
  assert.match(result.stdout, /Unknown command unknown/u);
});

test('metadata shell projects feature levels and remote segment metadata', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'metadata-shell-remote-'));
  t.after(() => rm(root, { recursive: true, force: true }));
  const file = join(root, 'snapshot.checkpoint');
  const clusterId = 'AQEBAQEBAQEBAQEBAQEBAQ';
  const topicId = 'AAAAAAAAAAAAAAAAAAAAAA';
  const segmentId = 'AgICAgICAgICAgICAgICAg';
  const records = [
    { type: 'remote-log-segment', clusterId, topicId, partition: 0, segmentId, startOffset: 0n, endOffset: 9n,
      maxTimestampMs: 10n, eventTimestampMs: 20n, brokerId: 1, segmentSizeBytes: 100,
      segmentLeaderEpochs: [{ epoch: 0, startOffset: 0n }], transactionIndexEmpty: true,
      customMetadata: Uint8Array.of(1, 2), state: 'COPY_SEGMENT_STARTED' },
  ];
  const controllerVoters = [{ nodeId: 1, directoryId: clusterId,
    endpoints: [{ name: 'CONTROLLER', host: 'localhost', port: 9093 }],
    minSupportedKRaftVersion: 0, maxSupportedKRaftVersion: 1 }];
  const featureLevels = new Map([['metadata.version', 33], ['transaction.version', 2]]);
  await writeFile(file, encodeKafkaMetadataSnapshot({ controllerVoters, featureLevels, records,
    leaderEpoch: 1, lastContainedLogTimestamp: 1000, maxBatchBytes: 1_000_000 }));
  const result = await run('kafka-metadata-shell', ['--snapshot', file], [
    'cat /metadataQuorum/featureLevels/transaction.version/data',
    `cat /records/remote-log-segment/${topicId}/0/${segmentId}/data`, 'exit', '',
  ].join('\n'));
  assert.equal(result.code, 0, result.stderr);
  assert.match(result.stdout, /"featureLevel": 2/u);
  assert.match(result.stdout, /"endOffset": "9"/u);
  assert.match(result.stdout, /"base64": "AQI="/u);
});
