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
const hosts = ['münchen.example', '花束.example'];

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

test('classic Streams exposes hosts with only standby partitions', async () => {
  const {shared, options, metadata} = fixture();
  const membership = new KafkaStreamsClassicGroupMembership(shared.topology, shared.mapping);
  assert.deepEqual(membership.partitionsByUserEndpoint, []);
  const singlePartition = {...metadata, topics: metadata.topics.map((topic) => ({
    ...topic, partitions: topic.partitions.slice(0, 1),
  }))};
  const members = [0, 1].map((index) => ({memberId: `member-${index}`,
    subscription: {rackId: null, userData: subscription(6, index)}}));
  const assignments = await createKafkaStreamsClassicGroupAssignor(options(0)).assign({
    members, metadata: singlePartition,
  });
  membership.updateThreadAssignment(0, assignments[0].userData);
  const endpoints = membership.partitionsByUserEndpoint;
  assert.equal(endpoints.length, 2);
  const active = endpoints.find(({activePartitions}) => activePartitions.length > 0);
  const standby = endpoints.find(({standbyPartitions}) => standbyPartitions.length > 0);
  assert.notDeepEqual(active.userEndpoint, standby.userEndpoint);
  assert.deepEqual(active.activePartitions, [{topic: 'orders', partitions: [0]}]);
  assert.deepEqual(standby.activePartitions, []);
  assert.deepEqual(standby.standbyPartitions, [{topic: 'orders', partitions: [0]}]);
});

test('classic Streams omits unavailable partitions and members without endpoints from host metadata', async () => {
  const { options, metadata } = fixture();
  const noEndpoint = createKafkaStreamsClassicGroupAssignor(options(0, { applicationServer: null }));
  const members = [
    { memberId: 'member-0', subscription: { userData: noEndpoint.subscriptionUserData() } },
    { memberId: 'member-1', subscription: { userData: subscription(6, 1) } },
  ];
  const partialMetadata = { ...metadata, topics: metadata.topics.map((topic) => ({
    ...topic,
    partitions: topic.partitions.map((partition) => ({
      ...partition, errorCode: partition.partitionIndex === 3 ? 3 : 0,
    })),
  })) };
  const assignments = await noEndpoint.assign({ members, metadata: partialMetadata });
  const decoded = assignments.map(({ userData }) => decodeKafkaStreamsClassicAssignment(userData));
  assert.deepEqual(decoded.flatMap(({ activeTasks }) => activeTasks).sort(), ['0_0', '0_1', '0_2']);
  for (const assignment of decoded) {
    assert.ok([...assignment.partitionsByHost, ...assignment.standbyPartitionsByHost]
      .every(({ hostInfo }) => hostInfo.host === hosts[1]));
    assert.ok([...assignment.partitionsByHost, ...assignment.standbyPartitionsByHost]
      .flatMap(({ partitions }) => partitions).every(({ partition }) => partition !== 3));
  }
  assert.ok(decoded.some(({ partitionsByHost, standbyPartitionsByHost }) =>
    partitionsByHost.length + standbyPartitionsByHost.length > 0));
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

test('classic Streams assignments validate task IDs and host metadata', () => {
  const prefix = (version) => {
    const output = new KafkaEncoder().writeInt32(version);
    if (version >= 3) {output.writeInt32(11);}
    return output;
  };
  const javaBytes = (output, bytes) => output.writeUInt16(bytes.length).writeRawBytes(Uint8Array.from(bytes));
  const task = (output, subtopology, partition) => output.writeInt32(subtopology).writeInt32(partition);
  const badTask = prefix(1).writeInt32(1);
  task(badTask, -1, 0);
  assert.throws(() => decodeKafkaStreamsClassicAssignment(badTask.toUint8Array()), /invalid task ID/u);

  for (const [count, bytes, message] of [
    [-1, [], /invalid named topology ID/u], [1, [0, 65], /named topology assignments are not supported/u],
  ]) {
    const output = prefix(10).writeInt32(1);
    task(output, 0, 0).writeInt32(count).writeRawBytes(Uint8Array.from(bytes));
    assert.throws(() => decodeKafkaStreamsClassicAssignment(output.toUint8Array()), message);
  }
  const standby = prefix(1).writeInt32(0).writeInt32(1);
  task(standby, 0, 0).writeInt32(1);
  javaBytes(standby, [111]).writeInt32(-1);
  assert.throws(() => decodeKafkaStreamsClassicAssignment(standby.toUint8Array()), /standby assignment has a negative partition/u);

  for (const bytes of [[0xc2], [0xc2, 0x20], [0xe2, 0x82], [0xe2, 0x20, 0x80], [0xf0, 0x90, 0x80, 0x80]]) {
    const output = prefix(2).writeInt32(0).writeInt32(0).writeInt32(1);
    javaBytes(output, bytes);
    assert.throws(() => decodeKafkaStreamsClassicAssignment(output.toUint8Array()), /invalid modified UTF-8/u);
  }
  const host = () => javaBytes(prefix(2).writeInt32(0).writeInt32(0).writeInt32(1), [104]);
  assert.throws(() => decodeKafkaStreamsClassicAssignment(host().writeInt32(65536).toUint8Array()), /invalid host port/u);
  const negative = host().writeInt32(80).writeInt32(1);
  javaBytes(negative, [111]).writeInt32(-1);
  assert.throws(() => decodeKafkaStreamsClassicAssignment(negative.toUint8Array()), /host assignment has a negative partition/u);

  const unknown = prefix(5).writeInt32(0).writeInt32(0).writeInt32(0).writeInt32(1);
  javaBytes(unknown, [104]).writeInt32(80).writeInt32(1).writeInt32(99).writeInt32(0);
  assert.throws(() => decodeKafkaStreamsClassicAssignment(unknown.toUint8Array()), /unknown topic ID/u);
});

test('classic Streams ignores named subscription tasks and rejects unsupported errors', async () => {
  const { options, metadata } = fixture();
  const assignor = createKafkaStreamsClassicGroupAssignor(options(0));
  const subscriptionData = (errorCode) => new KafkaEncoder().writeInt32(10).writeInt32(0)
    .writeRawBytes(Buffer.from(ids[0].replaceAll('-', ''), 'hex')).writeBytes(Buffer.alloc(0))
    .writeInt32(1).writeInt32(0).writeInt32(1).writeInt64(-1n).writeNullableString('named')
    .writeInt8(0).writeInt32(errorCode).toUint8Array();
  const assign = (userData) => assignor.assign({ metadata, members: [{ memberId: 'one', subscription: { userData } }] });
  await assert.rejects(assign(new KafkaEncoder().writeInt32(12).toUint8Array()), /subscription version 12/u);
  await assert.rejects(assign(subscriptionData(8)), /unsupported error/u);
  const assignments = await assign(subscriptionData(0));
  assert.equal(decodeKafkaStreamsClassicAssignment(assignments[0].userData).activeTasks.length, 4);
});

test('classic Streams validates protocol negotiation, task history and host lengths', async () => {
  const { shared, options, metadata } = fixture();
  const assignor = createKafkaStreamsClassicGroupAssignor(options(0));
  const incompatible = Buffer.from(subscription(11, 0));
  incompatible.writeInt32BE(1, 4);
  await assert.rejects(assignor.assign({ metadata, members: [{ memberId: 'one',
    subscription: { userData: incompatible } }] }), /do not share an assignment protocol version/u);
  assert.throws(() => createKafkaStreamsClassicGroupAssignor(options(0, {
    previousActiveTasks: () => ['-1_0'],
  })).subscriptionUserData(), /task ID -1_0 is invalid/u);

  const longHost = createKafkaStreamsClassicGroupAssignor(options(0, {
    applicationServer: { host: 'a'.repeat(65536), port: 80 },
  }));
  await assert.rejects(longHost.assign({ metadata, members: [{ memberId: 'one',
    subscription: { userData: longHost.subscriptionUserData() } }] }), /exceeds the Java UTF limit/u);

  const membership = new KafkaStreamsClassicGroupMembership(shared.topology, shared.mapping);
  const error = new KafkaEncoder().writeInt32(4).writeInt32(4).writeInt32(0)
    .writeInt32(0).writeInt32(0).writeInt32(8).toUint8Array();
  assert.throws(() => membership.updateThreadAssignment(0, error), /assignment returned error 8/u);
  assert.equal(membership.isBranchTaskActive({}, 0), false);
  assert.equal(membership.isBranchTaskAssigned({}, 0), false);
});
