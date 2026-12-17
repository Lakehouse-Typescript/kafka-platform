import assert from 'node:assert/strict';
import test from 'node:test';
import { kafkaStreamsStringSerde as serde } from '../dist/streams/serde.js';
import {
  configureKafkaStreamsStateStores, kafkaStreamsStateStoreSettings, kafkaStreamsUncommittedStateStoreBytesPerThread,
  queryableStateStoreNames, selectGlobalConsumerOptions, stateStoreSourceBranches, stateStoresForPosition,
  stateStoresForTopology, validateRepartitionTopology, validateStateStoreTopics, validateTopologyRuntimeOptions,
  windowedStateStoreChangelogLogConfigs, windowedStateStoreTypes,
} from '../dist/streams/streams-runtime-validation.js';

const store = (name, extra = {}) => ({ name, sourceTopic: 'orders', keySerde: serde, valueSerde: serde, ...extra });
const topology = (operations = [], extra = {}) => ({
  sourceTopics: ['orders'], branches: [{ sourceTopics: ['orders'], sinkTopic: null, operations }], ...extra,
});

test('state store settings parse supported values and reject malformed configuration', () => {
  assert.deepEqual(kafkaStreamsStateStoreSettings(), {
    enabled: false, maxUncommittedBytes: 64 * 1024 * 1024, queryIsolationLevel: 'READ_UNCOMMITTED', dslStoreFormat: 'DEFAULT',
  });
  assert.deepEqual(kafkaStreamsStateStoreSettings({
    'enable.transactional.statestores': 'TRUE', 'statestore.uncommitted.max.bytes': '-1',
    'default.interactive.query.isolation.level': 'read_committed', 'dsl.store.format': 'headers',
  }), { enabled: true, maxUncommittedBytes: -1, queryIsolationLevel: 'READ_COMMITTED', dslStoreFormat: 'HEADERS' });
  assert.equal(kafkaStreamsStateStoreSettings({ 'enable.transactional.statestores': false,
    'statestore.uncommitted.max.bytes': 0 }).maxUncommittedBytes, 0);
  assert.equal(kafkaStreamsUncommittedStateStoreBytesPerThread(-1, 4), -1);
  assert.equal(kafkaStreamsUncommittedStateStoreBytesPerThread(10, 0), 10);
  assert.equal(kafkaStreamsUncommittedStateStoreBytesPerThread(10, 3), 3);
  for (const config of [
    { 'enable.transactional.statestores': 1 }, { 'enable.transactional.statestores': 'yes' },
    { 'statestore.uncommitted.max.bytes': -2 }, { 'statestore.uncommitted.max.bytes': '1e2' },
    { 'statestore.uncommitted.max.bytes': Number.MAX_SAFE_INTEGER + 1 },
    { 'default.interactive.query.isolation.level': 0 }, { 'default.interactive.query.isolation.level': 'other' },
    { 'dsl.store.format': false }, { 'dsl.store.format': 'other' },
  ]) {assert.throws(() => kafkaStreamsStateStoreSettings(config));}
});

test('window and join stores retain their changelog settings and shared references', () => {
  const time = store('time'), session = store('session'), sliding = store('sliding');
  const clock = store('clock', { storeFormat: 'TIMESTAMPED' });
  const left = store('left'), right = store('right', { storeFormat: 'HEADERS' }), result = store('result');
  const operations = [
    { kind: 'windowed-aggregate', stateStore: time, streamTimeStore: clock, windowType: 'time', windows: { sizeMs: 10, graceMs: 5 } },
    { kind: 'windowed-aggregate', stateStore: session, streamTimeStore: clock, windowType: 'session', windows: { inactivityGapMs: 7, graceMs: 3 } },
    { kind: 'windowed-aggregate', stateStore: sliding, streamTimeStore: clock, windowType: 'sliding', windows: { timeDifferenceMs: 4, graceMs: 2 } },
    { kind: 'stream-stream-join', leftStateStore: left, rightStateStore: right, streamTimeStore: clock,
      side: 'left', windows: { beforeMs: 3, afterMs: 4, graceMs: 5 } },
    { kind: 'table-table-join', leftStateStore: left, rightStateStore: right, resultStateStore: result, side: 'right' },
    { kind: 'processor', stateStores: [result], streamTimeStores: [clock] },
  ];
  const tree = topology(operations);
  assert.deepEqual(stateStoresForPosition(operations[3]), [left, clock]);
  assert.deepEqual(stateStoresForPosition(operations[4]), [right, result]);
  assert.deepEqual(stateStoresForTopology(tree).map(({ name }) => name).sort(),
    ['clock', 'left', 'result', 'right', 'session', 'sliding', 'time']);
  assert.equal(stateStoreSourceBranches(tree).get('clock').length, 1);
  assert.deepEqual([...windowedStateStoreTypes(tree)], [['time', 'time'], ['session', 'session'], ['sliding', 'sliding']]);
  const configs = windowedStateStoreChangelogLogConfigs(tree, '20');
  for (const [name, retention] of [['time', '35'], ['session', '30'], ['sliding', '26'], ['left', '32'], ['right', '32']]) {
    assert.deepEqual(configs.get(name), { 'cleanup.policy': 'compact,delete', 'retention.ms': retention });
  }
  assert.equal(windowedStateStoreChangelogLogConfigs(tree, '9223372036854775807').get('time')['retention.ms'], '9223372036854775807');
  const configured = configureKafkaStreamsStateStores(tree, 'HEADERS', 20);
  assert.equal(configured.stateStores.find(({ name }) => name === 'time').headersAware, true);
  assert.equal(configured.stateStores.find(({ name }) => name === 'clock').headersAware, false);
  assert.equal(configured.branches[0].operations[0].stateStore, configured.stateStores.find(({ name }) => name === 'time'));
  assert.deepEqual([...queryableStateStoreNames(tree)].sort(), ['clock', 'left', 'result', 'right', 'session', 'sliding', 'time']
    .filter((name) => name !== 'clock').sort());
  assert.throws(() => windowedStateStoreTypes(topology([operations[0], { ...operations[1], stateStore: time }])), /incompatible window types/u);
  assert.throws(() => windowedStateStoreChangelogLogConfigs(topology([operations[0], { ...operations[1], stateStore: time }]), 0),
    /incompatible changelog retention/u);
  assert.throws(() => stateStoresForTopology(topology([{ kind: 'aggregate', stateStore: time },
    { kind: 'aggregate', stateStore: store('time') }])), /used more than once/u);
  for (const retention of [-1, 0.5, '-1', '9223372036854775808', {}, '1e3']) {
    assert.throws(() => windowedStateStoreChangelogLogConfigs(tree, retention), /INT64/u);
  }
});

test('topology validation detects source, sink and changelog conflicts', () => {
  const repartition = { name: 'repartition', sourceTopics: ['orders'], partitionCountSourceTopic: 'orders', numberOfPartitions: 2 };
  const tree = topology([], { repartitionTopics: [repartition] });
  assert.deepEqual([...validateRepartitionTopology(tree, 'app').names], ['repartition']);
  for (const invalid of [
    { ...tree, repartitionTopics: [repartition, repartition] },
    { ...tree, repartitionTopics: [{ ...repartition, sourceTopics: [] }] },
    { ...tree, repartitionTopics: [{ ...repartition, sourceTopics: ['missing'] }] },
    { ...tree, repartitionTopics: [{ ...repartition, sourceTopicPatterns: ['missing.*'] }] },
    { ...tree, repartitionTopics: [{ ...repartition, partitionCountSourceTopic: 'missing' }] },
    { ...tree, sourceTopics: ['orders', 'app-repartition'] },
    { ...tree, branches: [{ operations: [], sinkTopic: 'app-repartition' }] },
    { ...tree, branches: [{ operations: [], sinkTopic: 'unknown', internalSink: true }] },
    { ...tree, globalStores: [{ sourceTopic: 'repartition' }] },
  ]) {assert.throws(() => validateRepartitionTopology(invalid, 'app'));}
  const stores = [store('counts')];
  validateStateStoreTopics(tree, 'app', stores, [], [repartition], new Set(['repartition']));
  assert.throws(() => validateStateStoreTopics(tree, 'app', [store('bad', { sourceTopic: 'missing' })], [], [], new Set()), /unknown source/u);
  assert.throws(() => validateStateStoreTopics(tree, 'app', [...stores, ...stores], [], [], new Set()), /conflicts/u);
  assert.throws(() => validateStateStoreTopics({ ...tree, branches: [{ operations: [], sinkTopic: 'app-counts-changelog' }] },
    'app', stores, [], [], new Set()), /conflicts/u);
  validateStateStoreTopics(tree, 'app', [store('counts', { loggingEnabled: false }), ...stores], [], [], new Set());
  validateTopologyRuntimeOptions(tree, { brokers: ['localhost:9092'] }, {});
  assert.throws(() => validateTopologyRuntimeOptions(tree, { brokers: [] }, {}), /broker/u);
  assert.throws(() => validateTopologyRuntimeOptions(topology([], { branches: [] }), { brokers: ['localhost'] }, {}), /topology/u);
  assert.deepEqual(selectGlobalConsumerOptions({ rackId: 'rack', fetchMinBytes: 10, maxPollRecords: 5 }),
    { rackId: 'rack', fetchMinBytes: 10, maxPollRecords: 5 });
});
