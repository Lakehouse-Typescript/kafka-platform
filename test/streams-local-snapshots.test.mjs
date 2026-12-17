import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import { mkdtemp, readFile, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { KafkaProtocolError } from '../dist/errors.js';
import {
  kafkaStreamsLocalStateStoreSnapshotPath, loadKafkaStreamsLocalStateStoreSnapshot,
  persistCommittedKafkaStreamsStateStoreSnapshots, prepareKafkaStreamsLocalStateStoreRestore,
  writeKafkaStreamsLocalStateStoreSnapshot,
} from '../dist/streams/streams-local-state-store.js';

const serde = {
  serialize: (value) => value === null ? null : Buffer.from(value),
  deserialize: (value) => value.toString(),
};
const store = { name: 'orders.store', sourceTopic: 'orders', keySerde: serde, valueSerde: serde, headersAware: true };
const identity = { applicationId: 'app', stateStore: store, changelogTopic: 'app-orders-changelog',
  changelogTopicId: 'id', partition: 0 };
const entries = new Map([['6162', { value: 'hello', timestamp: -10n, headers: [
  { key: 'text', value: 'value' }, { key: 'bytes', value: Uint8Array.of(1, 2, 3) }, { key: 'empty', value: null },
] }]]);

async function tempDirectory(t) {
  const root = await mkdtemp(join(tmpdir(), 'streams-snapshot-'));
  t.after(() => rm(root, { recursive: true, force: true }));
  return root;
}

function envelope(payload) {
  const serialized = JSON.stringify(payload);
  return JSON.stringify({ payload: serialized, sha256: createHash('sha256').update(serialized).digest('hex') });
}

test('local state snapshots round trip headers and reject damaged or mismatched data', async (t) => {
  const root = await tempDirectory(t);
  const path = kafkaStreamsLocalStateStoreSnapshotPath(root, 'app', store.name, 0);
  assert.match(path, /orders%2Estore/u);
  assert.deepEqual(await loadKafkaStreamsLocalStateStoreSnapshot(path, identity), { status: 'missing' });
  await writeKafkaStreamsLocalStateStoreSnapshot(path, identity, 12n, entries);
  const loaded = await loadKafkaStreamsLocalStateStoreSnapshot(path, identity);
  assert.equal(loaded.status, 'loaded');
  assert.equal(loaded.nextOffset, 12n);
  assert.deepEqual(loaded.values, entries);
  assert.equal((await loadKafkaStreamsLocalStateStoreSnapshot(path, { ...identity, partition: 1 })).status, 'invalid');
  const original = JSON.parse(await readFile(path, 'utf8'));
  const payload = JSON.parse(original.payload);
  for (const [serialized, reason] of [
    ['{', 'snapshot JSON is malformed'],
    ['{}', 'snapshot envelope is malformed'],
    [JSON.stringify({ ...original, sha256: 'bad' }), 'snapshot checksum does not match'],
    [envelope({ ...payload, nextOffset: '-1' }), 'snapshot identity or format is incompatible'],
    [envelope({ ...payload, entries: [payload.entries[0], payload.entries[0]] }), 'snapshot contains an invalid state entry'],
    [envelope({ ...payload, entries: [{ ...payload.entries[0], headers: [{ key: 'bad', value: '!', valueEncoding: 'base64' }] }] }),
      'snapshot contains invalid state headers'],
    [envelope({ ...payload, entries: [{ ...payload.entries[0], headers: undefined }] }), 'snapshot is missing headers for a headers-aware store'],
  ]) {
    await writeFile(path, serialized);
    assert.deepEqual(await loadKafkaStreamsLocalStateStoreSnapshot(path, identity), { status: 'invalid', reason });
  }
  await assert.rejects(writeKafkaStreamsLocalStateStoreSnapshot(path, identity, -1n, entries), KafkaProtocolError);
  await assert.rejects(writeKafkaStreamsLocalStateStoreSnapshot(path, identity, 1n, new Map([['xyz', entries.get('6162')]])), KafkaProtocolError);
  await assert.rejects(writeKafkaStreamsLocalStateStoreSnapshot(path, identity, 1n, new Map([['61', { value: null, timestamp: 0n }]])), KafkaProtocolError);
});

test('committed snapshots follow changelog offsets and checkpoint thresholds', async (t) => {
  const root = await tempDirectory(t);
  const changelogOffsets = new Map();
  const snapshotOffsets = new Map();
  let end = 5n;
  let queries = 0;
  const options = {
    consumer: { async endOffsets(partitions) {queries++; return partitions.map((partition) => ({ ...partition, offset: end }));} },
    stateDirectory: root, applicationId: 'app', stateStores: [store], topicIds: new Map([[store.name, 'id']]),
    committedStateValues: new Map([[store.name, new Map([[0, entries]])]]),
    stateStoreChangelogOffsets: changelogOffsets, stateStoreSnapshotOffsets: snapshotOffsets,
    committedOffsets: new Map([[store.name, new Map([[0, 5n]])]]),
  };
  await persistCommittedKafkaStreamsStateStoreSnapshots(options);
  assert.equal(queries, 1);
  assert.equal(snapshotOffsets.get(store.name).get(0), 5n);
  options.committedOffsets.get(store.name).set(0, 6n);
  await persistCommittedKafkaStreamsStateStoreSnapshots(options);
  assert.equal(queries, 1);
  assert.equal(changelogOffsets.get(store.name).get(0), 6n);
  await assert.rejects(persistCommittedKafkaStreamsStateStoreSnapshots({ ...options, force: true }), KafkaProtocolError);
  end = 6n;
  await persistCommittedKafkaStreamsStateStoreSnapshots({ ...options, force: true });
  assert.equal(snapshotOffsets.get(store.name).get(0), 6n);
  await assert.rejects(persistCommittedKafkaStreamsStateStoreSnapshots({ ...options, force: true, consumer: undefined }), KafkaProtocolError);
});

test('restore planning rebuilds snapshots outside the retained changelog', async (t) => {
  const root = await tempDirectory(t);
  const partitions = Array.from({ length: 8 }, (_, partition) => ({ topic: identity.changelogTopic, partition }));
  const pathFor = (partition) => kafkaStreamsLocalStateStoreSnapshotPath(root, 'app', store.name, partition);
  for (const [partition, offset] of [[0, 7n], [1, 11n], [2, 3n], [3, 7n]]) {
    await writeKafkaStreamsLocalStateStoreSnapshot(pathFor(partition), { ...identity, partition }, offset, entries);
  }
  await writeFile(pathFor(3), '{');
  const invalid = [];
  const resume = new Map([[4, { nextOffset: 11n, values: entries }],
    [5, { nextOffset: 3n, values: entries }], [6, { nextOffset: 8n, values: entries }]]);
  const options = {
    consumer: {
      async endOffsets(input) {return input.map((partition) => ({ ...partition, offset: 10n }));},
      async beginningOffsets(input) {return input.map((partition) => ({ ...partition, offset: 5n }));},
    },
    stateDirectory: root, applicationId: 'app', stateStore: store, changelogTopicId: 'id',
    partitions, resumeState: resume, signal: new AbortController().signal,
    onInvalidSnapshot: (...args) => invalid.push(args),
  };
  const plan = await prepareKafkaStreamsLocalStateStoreRestore(options);
  assert.deepEqual(plan.restoreFromBeginning.map(({ partition }) => partition), [1, 2, 3, 4, 5, 7]);
  assert.deepEqual([...plan.startOffsets], [[0, 7n], [6, 8n], [1, 5n], [2, 5n], [3, 5n], [4, 5n], [5, 5n], [7, 5n]]);
  assert.deepEqual([...plan.snapshotOffsets], [[0, 7n], [6, 8n]]);
  assert.deepEqual(plan.valuesByPartition.get(0), entries);
  assert.equal(plan.valuesByPartition.get(6), entries);
  assert.deepEqual(invalid, [
    [1, 'checkpoint is ahead of the changelog end offset'],
    [2, 'checkpoint is behind the retained changelog; rebuilding from its beginning'],
    [3, 'snapshot JSON is malformed'],
    [4, 'in-memory state is ahead of the changelog end offset'],
    [5, 'in-memory state is behind the retained changelog; rebuilding from its beginning'],
  ]);
});

test('snapshot decoding reports invalid payloads and serializer failures', async (t) => {
  const root = await tempDirectory(t);
  const path = kafkaStreamsLocalStateStoreSnapshotPath(root, 'app', store.name, 0);
  await writeKafkaStreamsLocalStateStoreSnapshot(path, identity, 1n, entries);
  for (const payload of ['null', '{']) {
    await writeFile(path, JSON.stringify({ payload, sha256: createHash('sha256').update(payload).digest('hex') }));
    assert.deepEqual(await loadKafkaStreamsLocalStateStoreSnapshot(path, identity),
      { status: 'invalid', reason: 'snapshot contents are malformed' });
  }
  await writeKafkaStreamsLocalStateStoreSnapshot(path, identity, 1n, entries);
  const broken = { ...store, valueSerde: { ...serde, deserialize() {throw new Error('invalid value');} } };
  assert.deepEqual(await loadKafkaStreamsLocalStateStoreSnapshot(path, { ...identity, stateStore: broken }),
    { status: 'invalid', reason: 'snapshot state value could not be decoded' });
});
