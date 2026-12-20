import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import { mkdtemp, open, readFile, readdir, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { KafkaProtocolError } from '../dist/errors.js';
import {
  kafkaStreamsLocalStateStoreSnapshotPath, loadKafkaStreamsLocalStateStoreSnapshot,
  persistCommittedKafkaStreamsStateStoreSnapshots, prepareKafkaStreamsLocalStateStoreRestore,
  restoreKafkaStreamsLocalStateStorePartitions, writeKafkaStreamsLocalStateStoreSnapshot,
} from '../dist/streams/streams-local-state-store.js';
import { timestampedValue } from '../dist/streams/streams-runtime-utils.js';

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
    [envelope({ ...payload, nextOffset: '01' }), 'snapshot identity or format is incompatible'],
    [envelope({ ...payload, entries: [payload.entries[0], payload.entries[0]] }), 'snapshot contains an invalid state entry'],
    [envelope({ ...payload, entries: [{ ...payload.entries[0], timestamp: '01' }] }), 'snapshot contains an invalid state entry'],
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
  await persistCommittedKafkaStreamsStateStoreSnapshots({ ...options, consumer: undefined,
    committedOffsets: new Map([[store.name, new Map([[0, 5n]])], ['removed.store', new Map([[0, 8n]])]]) });
  assert.equal(changelogOffsets.get(store.name).get(0), 6n);
  assert.equal(snapshotOffsets.get(store.name).get(0), 6n);
  assert.equal(changelogOffsets.has('removed.store'), false);
  assert.equal(queries, 3);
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

test('snapshot I/O failures preserve the previous checkpoint and remove temporary files', async (t) => {
  const root = await tempDirectory(t);
  const path = join(root, 'snapshot.json');
  await writeKafkaStreamsLocalStateStoreSnapshot(path, identity, 12n, entries);
  const original = await readFile(path);
  const probe = await open(path, 'r');
  const prototype = Object.getPrototypeOf(probe);
  await probe.close();
  const failure = new Error('snapshot sync failed');
  const sync = t.mock.method(prototype, 'sync', async () => {throw failure;});
  try {
    await assert.rejects(writeKafkaStreamsLocalStateStoreSnapshot(path, identity, 13n, entries), (error) => error === failure);
  } finally {
    sync.mock.restore();
  }
  assert.deepEqual(await readFile(path), original);
  assert.deepEqual(await readdir(root), ['snapshot.json']);
  await assert.rejects(loadKafkaStreamsLocalStateStoreSnapshot(root, identity), (error) => error.code === 'EISDIR');
  const nullSerde = { ...store, valueSerde: { ...serde, deserialize: () => null } };
  assert.deepEqual(await loadKafkaStreamsLocalStateStoreSnapshot(path, { ...identity, stateStore: nullSerde }),
    { status: 'invalid', reason: 'snapshot state value decoded to null' });
});

test('changelog restoration applies tombstones and skips null decoded values', async (t) => {
  const root = await tempDirectory(t);
  const partition = { topic: identity.changelogTopic, partition: 0 };
  const stateStore = { ...store, valueSerde: { ...serde, deserialize: (value) =>
    Buffer.from(value).toString() === 'drop' ? null : Buffer.from(value).toString() } };
  const initial = new Map([
    ['61', { value: 'old-a', timestamp: 1n, headers: [] }],
    ['62', { value: 'old-b', timestamp: 1n, headers: [] }],
  ]);
  let position = 0n;
  const consumer = {
    async endOffsets() {return [{ ...partition, offset: 3n }];},
    async beginningOffsets() {return [{ ...partition, offset: 0n }];},
    async assign() {},
    async seek(_partition, offset) {position = offset;},
    async position() {return position;},
    async poll() {
      position = 3n;
      return [
        { ...partition, offset: 0n, key: Buffer.from('a'), value: null, headers: [] },
        { ...partition, offset: 1n, key: Buffer.from('b'), value: timestampedValue(Buffer.from('drop'), 2n), headers: [] },
        { ...partition, offset: 2n, key: Buffer.from('c'), value: timestampedValue(Buffer.from('new'), 3n), headers: [] },
        { ...partition, offset: 3n, key: null, value: null, headers: [] },
      ];
    },
  };
  const options = { consumer, stateDirectory: root, applicationId: 'app', stateStore, changelogTopicId: 'id',
    partitions: [partition], resumeState: new Map([[0, { nextOffset: 0n, values: initial }]]),
    signal: new AbortController().signal, onInvalidSnapshot() {assert.fail('unexpected invalid snapshot');} };
  const restored = await restoreKafkaStreamsLocalStateStorePartitions(options);
  assert.deepEqual([...restored.valuesByPartition.get(0)], [['63', { value: 'new', timestamp: 3n, headers: [] }]]);
  assert.equal(restored.changelogOffsets.get(0), 3n);

  position = 0n;
  consumer.poll = async () => {
    position = 1n;
    return [{ ...partition, offset: 0n, key: null, value: null, headers: [] }];
  };
  await assert.rejects(restoreKafkaStreamsLocalStateStorePartitions(options), /changelog .*contains a null key/u);
});

test('restoration seeks past a stalled compacted changelog', async (t) => {
  const root = await tempDirectory(t);
  const partition = { topic: identity.changelogTopic, partition: 0 };
  let position = 0n;
  const seeks = [];
  const consumer = {
    async endOffsets() {return [{ ...partition, offset: 5n }];},
    async beginningOffsets() {return [{ ...partition, offset: 0n }];},
    async assign() {},
    async seek(_partition, offset) {seeks.push(offset); position = offset;},
    async position() {return position;},
    async poll() {return [];},
  };
  const restored = await restoreKafkaStreamsLocalStateStorePartitions({
    consumer, stateDirectory: root, applicationId: 'app', stateStore: store, changelogTopicId: 'id',
    partitions: [partition], resumeState: new Map([[0, { nextOffset: 0n, values: new Map() }]]),
    signal: new AbortController().signal, onInvalidSnapshot() {assert.fail('unexpected invalid snapshot');},
  });
  assert.deepEqual(seeks, [0n, 5n]);
  assert.equal(restored.changelogOffsets.get(0), 5n);
});
