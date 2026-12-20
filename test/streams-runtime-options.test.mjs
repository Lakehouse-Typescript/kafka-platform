import assert from 'node:assert/strict';
import test from 'node:test';
import { KafkaProtocolError } from '../dist/errors.js';
import { createKafkaStreamsWorkerConsumer } from '../dist/streams/streams-worker-consumer-runtime.js';
import {
  createKafkaStreamsConsumer, createKafkaStreamsControlConsumer, createKafkaStreamsStateRestoreConsumer,
  resolveKafkaStreamsGroupSettings, resolveKafkaStreamsThreadCount, streamsIsolationLevel,
} from '../dist/streams/streams-runtime-options.js';

test('Streams resolves group settings and validates application configuration', () => {
  assert.equal(resolveKafkaStreamsThreadCount(), 1);
  assert.equal(resolveKafkaStreamsThreadCount({ 'num.stream.threads': '+3' }), 3);
  assert.equal(resolveKafkaStreamsThreadCount({ 'num.stream.threads': 0x7fff_ffff }), 0x7fff_ffff);
  for (const value of [0, -1, 1.5, 0x8000_0000, '1.5', '', null, true]) {
    assert.throws(() => resolveKafkaStreamsThreadCount({ 'num.stream.threads': value }), KafkaProtocolError);
  }

  const settings = resolveKafkaStreamsGroupSettings({
    groupProtocol: 'STREAMS',
    applicationConfig: {
      'group.protocol': 'streams', 'topology.description.push.enabled': 'FALSE', 'num.standby.replicas': '2',
      'client.tag.zone': 'west', 'client.tag.rack': 3, 'rack.aware.assignment.tags': 'zone, rack',
    },
  });
  assert.equal(settings.groupProtocol, 'streams');
  assert.equal(settings.topologyDescriptionPushEnabled, false);
  assert.equal(settings.numStandbyReplicas, 2);
  assert.deepEqual(settings.clientTags, [{ key: 'rack', value: '3' }, { key: 'zone', value: 'west' }]);
  assert.deepEqual(settings.rackAwareAssignmentTags, ['zone', 'rack']);
  assert.ok(Object.isFrozen(settings.applicationConfig));
  const reordered = resolveKafkaStreamsGroupSettings({ applicationConfig: {
    'client.tag.rack': 3, 'client.tag.zone': 'west',
  } });
  assert.deepEqual(reordered.clientTags, settings.clientTags);
  assert.deepEqual(resolveKafkaStreamsGroupSettings({ applicationConfig: {
    'client.tag.rack': 'a', 'rack.aware.assignment.tags': [' rack '],
    'topology.description.push.enabled': true,
  } }).rackAwareAssignmentTags, ['rack']);
  for (const options of [
    { groupProtocol: 1 }, { groupProtocol: 'other' },
    { groupProtocol: 'classic', applicationConfig: { 'group.protocol': 'streams' } },
    { applicationConfig: { 'topology.description.push.enabled': 'yes' } },
    { applicationConfig: { 'num.standby.replicas': -1 } },
    { applicationConfig: { 'num.standby.replicas': '1.2' } },
    { applicationConfig: { 'client.tag.': 'x' } },
    { applicationConfig: { [`client.tag.${'x'.repeat(21)}`]: 'x' } },
    { applicationConfig: { 'client.tag.x': null } },
    { applicationConfig: { 'client.tag.x': ' '.repeat(2) } },
    { applicationConfig: { 'client.tag.x': 'x'.repeat(31) } },
    { applicationConfig: Object.fromEntries(Array.from({ length: 6 }, (_, i) => [`client.tag.k${i}`, 'v'])) },
    { applicationConfig: { 'rack.aware.assignment.tags': [1] } },
    { applicationConfig: { 'rack.aware.assignment.tags': 'x,' } },
    { applicationConfig: { 'rack.aware.assignment.tags': 'missing' } },
  ]) {
    assert.throws(() => resolveKafkaStreamsGroupSettings(options), KafkaProtocolError);
  }
  assert.equal(streamsIsolationLevel('exactly_once_v2'), 'read_committed');
  assert.equal(streamsIsolationLevel('at_least_once'), 'read_uncommitted');
});

test('Streams creates consumers with the appropriate rebalance and restore settings', async () => {
  const calls = [];
  const client = { consumer(options) { calls.push(options); return options; } };
  const events = [];
  const listener = {
    onPartitionsAssigned: () => events.push('assigned'),
    onPartitionsRevoked: () => events.push('revoked'),
    onPartitionsLost: () => events.push('lost'),
  };
  const options = { rebalanceListener: listener, groupInstanceId: 'instance', enableAutoCommit: true,
    partitionAssignmentStrategy: 'custom', autoCommitIntervalMs: 5 };
  const classic = createKafkaStreamsConsumer(client, 'app', 'classic', options, undefined, 'read_committed',
    () => events.push('clear'), () => events.push('pause'), 'range', {
      onAssigned: () => events.push('classic assigned'), onRevoked: () => events.push('classic revoked'),
    });
  assert.equal(classic.groupProtocol, 'classic');
  assert.equal(classic.enableAutoCommit, false);
  assert.equal(classic.classicGroupAssignor, 'range');
  assert.equal(classic.partitionAssignmentStrategy, undefined);
  assert.equal(classic.autoCommitIntervalMs, undefined);
  await classic.rebalanceListener.onPartitionsAssigned([]);
  await classic.rebalanceListener.onPartitionsRevoked([]);
  await classic.rebalanceListener.onPartitionsLost([]);
  assert.deepEqual(events, ['pause', 'classic assigned', 'assigned', 'clear', 'classic revoked', 'revoked',
    'clear', 'classic revoked', 'lost']);
  const modern = createKafkaStreamsConsumer(client, 'app', 'streams', options, 'latest', 'read_uncommitted',
    () => {}, () => {});
  assert.equal(modern.groupProtocol, 'consumer');
  assert.equal(modern.rebalanceListener, listener);
  const control = createKafkaStreamsControlConsumer(client, 'app', options, undefined, 'exactly_once_v2');
  assert.equal(control.groupInstanceId, undefined);
  assert.equal(control.rebalanceListener, undefined);
  assert.equal(control.isolationLevel, 'read_committed');
  assert.equal(createKafkaStreamsStateRestoreConsumer(client, 0), undefined);
  assert.deepEqual(createKafkaStreamsStateRestoreConsumer(client, 1), {
    autoOffsetReset: 'earliest', isolationLevel: 'read_committed',
  });
  assert.equal(calls.length, 4);
});

test('classic Streams workers use distinct static identities and report their assignments', async () => {
  const events = [];
  const assignment = Uint8Array.of(1, 2, 3);
  const options = {
    workerClient: { consumer: (config) => ({ ...config, assignmentUserData: assignment }) },
    applicationId: 'app', groupProtocol: 'classic', consumerOptions: { groupInstanceId: 'instance' },
    processingGuarantee: 'exactly_once_v2', classicAssignorOptions: {},
    stateRuntime: { transition: (state) => events.push(['state', state]) },
    clearQueryablePartitions: () => events.push(['clear']),
    getProcessingControl: () => ({ applyPause: (partitions) => events.push(['pause', partitions]) }),
    classicAssignmentMembership: {
      updateThreadAssignment: (index, data) => events.push(['assigned', index, data]),
      clearThreadAssignment: (index) => events.push(['revoked', index]),
    },
  };
  const first = createKafkaStreamsWorkerConsumer({ ...options, threadIndex: 0 });
  const third = createKafkaStreamsWorkerConsumer({ ...options, threadIndex: 2 });
  assert.equal(first.groupInstanceId, 'instance-StreamThread-1');
  assert.equal(third.groupInstanceId, 'instance-StreamThread-3');
  assert.equal(first.isolationLevel, 'read_committed');
  await first.rebalanceListener.onPartitionsAssigned([{ topic: 'orders', partition: 0 }]);
  await first.rebalanceListener.onPartitionsRevoked([]);
  assert.deepEqual(events, [
    ['pause', [{ topic: 'orders', partition: 0 }]], ['state', 'rebalancing'], ['assigned', 0, assignment],
    ['clear'], ['state', 'rebalancing'], ['revoked', 0],
  ]);
  const modern = createKafkaStreamsWorkerConsumer({ ...options, groupProtocol: 'streams', threadIndex: 2 });
  assert.equal(modern.groupInstanceId, 'instance');
  assert.equal(modern.groupProtocol, 'consumer');
});
