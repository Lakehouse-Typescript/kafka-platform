import assert from 'node:assert/strict';
import test from 'node:test';
import { KafkaEncoder } from '../dist/protocol/codec.js';
import { KafkaStreamsBuilder, kafkaStreamsStringSerde } from '../dist/streams/index.js';
import {
  createKafkaStreamsClassicGroupAssignor, decodeKafkaStreamsClassicAssignment,
  kafkaStreamsClassicTaskIdsForAssignment, KafkaStreamsClassicGroupMembership,
} from '../dist/streams/streams-classic-assignor.js';
import { createKafkaStreamsSubtopologyMapping } from '../dist/streams/streams-group-runtime.js';
import { KafkaStreamsApplicationShutdownError } from '../dist/streams/streams-errors.js';

const ids = ['00112233-4455-6677-8899-aabbccddeeff', '11223344-5566-7788-99aa-bbccddeeff00'];
const hosts = ['münchen.example', '東京.example'];

function fixture() {
  const builder = new KafkaStreamsBuilder();
  builder.stream('orders', { keySerde: kafkaStreamsStringSerde, valueSerde: kafkaStreamsStringSerde })
    .groupByKey().count({ storeName: 'counts' }).toStream().to('output');
  const topology = builder.build();
  const mapping = createKafkaStreamsSubtopologyMapping(topology);
  const shared = { topology, mapping, topicPatternBranches: [], internalPhysicalTopicNames: new Set(),
    physicalTopicName: (name) => name, numStandbyReplicas: 1, rackAwareAssignmentTags: [] };
  const options = (index, overrides = {}) => ({ ...shared, uniqueField: 127,
    shutdownRequested: () => false, processId: () => ids[index], onRebalanceStart: () => {},
    previousActiveTasks: () => [`0_${index}`], previousStandbyTasks: () => [`0_${1 - index}`],
    previousStandbyTaskOffsetSums: () => new Map([[`0_${1 - index}`, 45n]]),
    clientTags: [{ key: 'zone', value: String(index) }], applicationServer: { host: hosts[index], port: 8000 + index },
    ...overrides });
  const metadata = { brokers: [], topics: [{ name: 'orders', errorCode: 0, partitions:
    Array.from({ length: 4 }, (_, partitionIndex) => ({ partitionIndex, errorCode: 0, leaderId: 0, replicas: [0] })) },
  { name: null, errorCode: 3, partitions: [] }] };
  return { shared, options, metadata };
}

function subscription(version, index) {
  const output = new KafkaEncoder().writeInt32(version);
  if (version >= 3) {output.writeInt32(version);}
  output.writeRawBytes(Buffer.from(ids[index].replaceAll('-', ''), 'hex'));
  if (version <= 6) {
    for (const partition of [index, 1 - index]) {
      output.writeArray([partition], (value, writer) => writer.writeInt32(0).writeInt32(value));
    }
  }
  if (version >= 2) {output.writeBytes(Buffer.from(`${hosts[index]}:${8000 + index}`));}
  if (version >= 7) {
    if (version >= 10) {
      output.writeArray([index, 1 - index], (partition, writer) => writer.writeInt32(0).writeInt32(partition)
        .writeInt64(partition === index ? -1n : 45n).writeNullableString(null));
    } else {
      output.writeArray([0], (_value, writer) => {
        writer.writeInt32(0).writeArray([index, 1 - index], (partition, entry) =>
          entry.writeInt32(partition).writeInt64(partition === index ? -1n : 45n));
      });
    }
  }
  if (version >= 8) {output.writeInt8(0);}
  if (version >= 9) {output.writeInt32(0);}
  if (version >= 11) {output.writeArray([], () => {});}
  return output.toUint8Array();
}

test('classic Streams assigns active and standby tasks across protocol versions', async () => {
  const { shared, options, metadata } = fixture();
  for (let version = 1; version <= 11; version += 1) {
    const assignor = createKafkaStreamsClassicGroupAssignor(options(0));
    const members = [0, 1].map((index) => ({ memberId: `member-${index}`,
      subscription: { rackId: null, userData: subscription(version, index) } }));
    const assignments = await assignor.assign({ members, metadata });
    assert.equal(assignments.length, 2);
    const decoded = assignments.map(({ userData }) => decodeKafkaStreamsClassicAssignment(userData));
    assert.ok(decoded.every((assignment) => assignment.version === version));
    assert.equal(new Set(decoded.flatMap(({ activeTasks }) => activeTasks)).size, 4);
    assert.equal(decoded.flatMap(({ standbyTasks }) => standbyTasks).length, 4);
    if (version >= 2) {assert.deepEqual(decoded[0].partitionsByHost.map(({ hostInfo }) => hostInfo.host), hosts);}
    if (version >= 6) {assert.equal(decoded[0].standbyPartitionsByHost.length, 2);}
    const membership = new KafkaStreamsClassicGroupMembership(shared.topology, shared.mapping);
    membership.updateThreadAssignment(0, assignments[0].userData);
    assert.equal(membership.activeTasksForThread(0).length, decoded[0].activeTasks.length);
    assert.equal(membership.standbyTasksForThread(0).length, decoded[0].standbyTasks.length);
    assert.equal(membership.partitionsByUserEndpoint.length, version >= 2 ? 2 : 0);
    const branch = shared.topology.branches[0];
    const active = decoded[0].activeTasks.map((task) => Number(task.split('_')[1]));
    for (const partition of active) {assert.equal(membership.isBranchTaskActive(branch, partition), true);}
    assert.deepEqual([...kafkaStreamsClassicTaskIdsForAssignment({ ...shared,
      assignment: [{ topic: 'orders', partition: 2 }] })], ['0_2']);
    membership.clearThreadAssignment(0);
    assert.equal(membership.activeTasks.size, 0);
    assert.equal(membership.previousActiveTasksForThread(0).length, decoded[0].activeTasks.length);
  }
});

test('classic Streams subscriptions retain task history and propagate shutdown', async () => {
  const { shared, options, metadata } = fixture();
  let rebalances = 0;
  const assignor = createKafkaStreamsClassicGroupAssignor(options(0, {
    onRebalanceStart: () => {rebalances += 1;}, shutdownRequested: () => true,
    previousActiveTasks: () => ['0_0', '0_0'], previousStandbyTasks: () => ['0_0', '0_1'],
  }));
  const first = assignor.subscriptionUserData();
  const second = assignor.subscriptionUserData();
  assert.notDeepEqual(first, second);
  assert.equal(rebalances, 2);
  const assignments = await assignor.assign({ metadata, members: [{ memberId: 'one', subscription: { userData: first } }] });
  const membership = new KafkaStreamsClassicGroupMembership(shared.topology, shared.mapping);
  assert.throws(() => membership.updateThreadAssignment(0, assignments[0].userData), KafkaStreamsApplicationShutdownError);
  assert.throws(() => membership.updateThreadAssignment(0, null), /metadata is missing/u);
  assert.throws(() => createKafkaStreamsClassicGroupAssignor(options(0, { processId: () => undefined })).subscriptionUserData(),
    /identity must be initialized/u);
  assert.throws(() => createKafkaStreamsClassicGroupAssignor(options(0, { processId: () => 'bad' })).subscriptionUserData(),
    /must be a UUID/u);
  await assert.rejects(assignor.assign({ metadata, members: [{ memberId: 'one', subscription: { userData: null } }] }),
    /subscription is missing Streams metadata/u);
  assert.throws(() => decodeKafkaStreamsClassicAssignment(new KafkaEncoder().writeInt32(12).toUint8Array()),
    /version 12 is not supported/u);
});
