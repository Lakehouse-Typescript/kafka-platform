import assert from 'node:assert/strict';
import { mkdtemp, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { encodeKafkaMetadataSnapshot } from '../dist/storage/metadata-snapshot.js';
import { run } from './helpers/cli-broker.mjs';

test('metadata shell shows active topics and preserves their record history', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'metadata-shell-replay-'));
  t.after(() => rm(root, { recursive: true, force: true }));
  const path = join(root, 'snapshot.checkpoint');
  const oldId = 'AAAAAAAAAAAAAAAAAAAAAA';
  const newId = 'AgICAgICAgICAgICAgICAg';
  const deletedId = 'AwMDAwMDAwMDAwMDAwMDAw';
  const directoryId = 'AQEBAQEBAQEBAQEBAQEBAQ';
  const partition = (topicId, partitionId) => ({
    type: 'partition', topicId, partitionId, replicas: [1, 2], isr: [1, 2], removingReplicas: [],
    addingReplicas: [], leader: 1, leaderRecoveryState: 0, leaderEpoch: 2, partitionEpoch: 3,
    directories: [], eligibleLeaderReplicas: [], lastKnownElr: [],
  });
  const records = [
    { type: 'topic', name: 'orders', topicId: oldId }, partition(oldId, 0), partition(oldId, 1),
    { type: 'topic-config', topicName: 'orders', name: 'retention.ms', value: '60000' },
    { type: 'remove-topic', topicId: oldId },
    { type: 'topic', name: 'orders', topicId: newId }, partition(newId, 0),
    { type: 'partition-change', topicId: newId, partitionId: 0, isr: null, leader: 2 },
    { type: 'topic-config', topicName: 'orders', name: 'cleanup.policy', value: 'compact' },
    { type: 'topic', name: 'obsolete', topicId: deletedId }, partition(deletedId, 0),
    { type: 'remove-topic', topicId: deletedId },
  ];
  await writeFile(path, encodeKafkaMetadataSnapshot({
    controllerVoters: [{ nodeId: 1, directoryId, endpoints: [{ name: 'CONTROLLER', host: 'localhost', port: 9093 }],
      minSupportedKRaftVersion: 0, maxSupportedKRaftVersion: 1 }],
    records, leaderEpoch: 1, lastContainedLogTimestamp: 1000, maxBatchBytes: 1_000_000,
  }));
  const result = await run('kafka-metadata-shell', ['--snapshot', path], [
    'ls /topics', 'ls /topics/orders', 'cat /topics/orders/0/data',
    'cat /topics/orders/configs/cleanup.policy/data', 'cat /topics/orders/1/data',
    'cat /topics/orders/configs/retention.ms/data', `cat /topicIds/${oldId}/data`,
    'cat /records/remove-topic/00000004/data', 'exit', '',
  ].join('\n'));
  assert.equal(result.code, 0, result.stderr);
  assert.match(result.stdout, /\norders\n0\nconfigs\ndata\n/u);
  assert.doesNotMatch(result.stdout, /\nobsolete\n/u);
  assert.match(result.stdout, /"topicId": "AgICAgICAgICAgICAgICAg"[\s\S]*?"leader": 2[\s\S]*?"leaderEpoch": 3/u);
  assert.match(result.stdout, /"name": "cleanup.policy"[\s\S]*?"value": "compact"/u);
  assert.match(result.stdout, /No metadata file at \/topics\/orders\/1\/data/u);
  assert.match(result.stdout, /No metadata file at \/topics\/orders\/configs\/retention.ms\/data/u);
  assert.match(result.stdout, /No metadata file at \/topicIds\/AAAAAAAAAAAAAAAAAAAAAA\/data/u);
  assert.match(result.stdout, /"type": "remove-topic"[\s\S]*?"topicId": "AAAAAAAAAAAAAAAAAAAAAA"/u);
});
