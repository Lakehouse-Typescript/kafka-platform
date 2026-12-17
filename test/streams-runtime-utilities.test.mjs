import assert from 'node:assert/strict';
import test from 'node:test';
import {
  kafkaStreamsBytesSerde, kafkaStreamsJsonSerde, kafkaStreamsLongSerde, kafkaStreamsStringSerde,
} from '../dist/streams/serde.js';
import {
  validateJoinOptions, validateRepartitionOptions, validateStreamsTopicName, validateWindowJoinOptions,
} from '../dist/streams/streams-options-validation.js';
import { normalizeMappedRecord, requireIterable } from '../dist/streams/streams-transform-runtime.js';
import { KafkaStreamsTaskId } from '../dist/streams/streams-task-id.js';
import {
  assertKafkaStreamsChangelogTopicCompacted, ensureKafkaStreamsChangelogTopic,
} from '../dist/streams/streams-changelog-runtime.js';

test('Streams serdes preserve nulls, boundaries and byte offsets', () => {
  const bytes = Uint8Array.of(1, 2, 3);
  for (const serde of [kafkaStreamsBytesSerde, kafkaStreamsStringSerde, kafkaStreamsLongSerde, kafkaStreamsJsonSerde()]) {
    assert.equal(serde.serialize(null), null);
    assert.equal(serde.deserialize(null), null);
  }
  assert.deepEqual(kafkaStreamsBytesSerde.deserialize(kafkaStreamsBytesSerde.serialize(bytes)), bytes);
  assert.throws(() => kafkaStreamsBytesSerde.serialize('bytes'), /requires Uint8Array/u);
  assert.equal(kafkaStreamsStringSerde.deserialize(kafkaStreamsStringSerde.serialize('héllo 🌍')), 'héllo 🌍');
  assert.throws(() => kafkaStreamsStringSerde.serialize(5), /requires string/u);
  assert.throws(() => kafkaStreamsStringSerde.deserialize(Uint8Array.of(255)));
  for (const value of [-(1n << 63n), -1n, 0n, 1n, (1n << 63n) - 1n]) {
    const encoded = kafkaStreamsLongSerde.serialize(value);
    const padded = new Uint8Array(12);
    padded.set(encoded, 2);
    assert.equal(kafkaStreamsLongSerde.deserialize(padded.subarray(2, 10)), value);
  }
  for (const value of [1, -(1n << 63n) - 1n, 1n << 63n]) {
    assert.throws(() => kafkaStreamsLongSerde.serialize(value), /signed 64-bit bigint/u);
  }
  assert.throws(() => kafkaStreamsLongSerde.deserialize(bytes), /exactly eight bytes/u);
  const json = kafkaStreamsJsonSerde();
  assert.deepEqual(json.deserialize(json.serialize({ count: 3, name: 'a' })), { count: 3, name: 'a' });
  assert.throws(() => json.serialize(undefined), /cannot encode an undefined value/u);
});

test('Streams options validate names, partition counts and callbacks', () => {
  for (const name of ['topic', 'a.b-c_1', 'a'.repeat(249)]) {
    assert.doesNotThrow(() => validateStreamsTopicName(name, 'topic'));
  }
  for (const name of ['', '.', '..', 'a b', 'a'.repeat(250)]) {
    assert.throws(() => validateStreamsTopicName(name, 'topic'), /valid Kafka topic name/u);
  }
  assert.doesNotThrow(() => validateRepartitionOptions({
    numberOfPartitions: 2, partitionCountSourceTopic: 'source', partitioner() {},
  }));
  for (const [options, error] of [
    [null, /must be an object/u], [{ numberOfPartitions: 0 }, /positive INT32/u],
    [{ numberOfPartitions: 2 ** 31 }, /positive INT32/u], [{ numberOfPartitions: 1.2 }, /positive INT32/u],
    [{ partitionCountSourceTopic: ' ' }, /non-empty topic name/u],
    [{ partitionCountSourceTopic: 2 }, /non-empty topic name/u], [{ partitioner: true }, /must be a function/u],
  ]) {
    assert.throws(() => validateRepartitionOptions(options), error);
  }
  assert.doesNotThrow(() => validateJoinOptions({ name: 'join' }));
  assert.throws(() => validateJoinOptions(null), /must be an object/u);
  assert.throws(() => validateJoinOptions({ name: ' ' }), /non-empty string/u);
  assert.doesNotThrow(() => validateWindowJoinOptions({ name: 'join', storeName: 'store', numberOfPartitions: 1 }));
  for (const [options, error] of [
    [null, /must be an object/u], [{ name: '' }, /non-empty string/u], [{ name: 'a b' }, /repartition topic/u],
    [{ storeName: 'a b' }, /state store/u], [{ numberOfPartitions: -1 }, /positive INT32/u],
  ]) {
    assert.throws(() => validateWindowJoinOptions(options), error);
  }
});

test('mapped records inherit context and flat maps require an iterable', () => {
  const previous = { key: 'a', value: 'old', timestamp: 3n, headers: [{ key: 'h', value: 'v' }], recordContext: { offset: 2n } };
  assert.deepEqual(normalizeMappedRecord({ key: null, value: 'new' }, previous),
    { key: null, value: 'new', timestamp: 3n, headers: previous.headers, recordContext: previous.recordContext });
  assert.deepEqual(normalizeMappedRecord({ key: 'b', value: null, timestamp: 5n, headers: [], recordContext: null }, previous),
    { key: 'b', value: null, timestamp: 5n, headers: [], recordContext: null });
  for (const mapped of [null, 1, {}, { key: 'a' }, { value: 'a' }]) {
    assert.throws(() => normalizeMappedRecord(mapped, previous), /map must return a record/u);
  }
  for (const mapped of [{ key: 'a', value: 'b', timestamp: 1 }, { key: 'a', value: 'b', headers: {} }]) {
    assert.throws(() => normalizeMappedRecord(mapped, previous), /invalid timestamp or headers/u);
  }
  assert.deepEqual([...requireIterable(new Set([1, 2]))], [1, 2]);
  assert.deepEqual([...requireIterable('ab')], ['a', 'b']);
  for (const value of [null, undefined, 1, {}, { [Symbol.iterator]: 1 }]) {
    assert.throws(() => requireIterable(value), /must return an iterable/u);
  }
});

test('task IDs validate, compare and retain their identity', () => {
  const id = KafkaStreamsTaskId.parse('2_3');
  assert.equal(id.toString(), '2_3');
  assert.ok(Object.isFrozen(id));
  assert.ok(id.equals(new KafkaStreamsTaskId(2, 3)));
  assert.equal(id.equals({ subtopology: 2, partition: 3 }), false);
  assert.equal(id.hashCode(), KafkaStreamsTaskId.parse('2_3').hashCode());
  assert.ok(id.compareTo(new KafkaStreamsTaskId(3, 0)) < 0);
  assert.ok(id.compareTo(new KafkaStreamsTaskId(2, 1)) > 0);
  assert.equal(id.compareTo(KafkaStreamsTaskId.parse('2_3')), 0);
  for (const value of [null, '', '01_2', '1_-2', '1_2_3', '2147483648_0', '0_999999999999999999999']) {
    assert.throws(() => KafkaStreamsTaskId.parse(value), /task ID/u);
  }
  assert.throws(() => new KafkaStreamsTaskId(-1, 0), /subtopology/u);
  assert.throws(() => new KafkaStreamsTaskId(0, 0.5), /partition/u);
});

test('changelog setup creates, verifies and reports topic configuration', async () => {
  const signal = new AbortController().signal;
  const calls = [];
  let partitions = [];
  let result = { topics: [{ name: 'app-store', errorCode: 0 }] };
  let config = { results: [{ resourceName: 'app-store', errorCode: 0, configs: [{ name: 'cleanup.policy', value: 'delete, compact' }] }] };
  const client = { admin: {
    topics: { createTopics: async (request) => { calls.push(request); partitions = [0, 1]; return result; } },
    configs: { describeConfigs: async () => config },
  } };
  const consumer = { partitionsFor: async (topic, options) => {
    assert.equal(topic, 'app-store');
    assert.deepEqual(options, { signal, allowAutoTopicCreation: false });
    return partitions;
  } };
  const options = { client, consumer, changelogTopic: 'app-store', partitionCount: 2, replicationFactor: 1, signal,
    logConfig: { 'retention.ms': '1000' } };
  await ensureKafkaStreamsChangelogTopic(options);
  assert.deepEqual(calls[0].topics[0], { name: 'app-store', numPartitions: 2, replicationFactor: 1,
    configs: [{ name: 'cleanup.policy', value: 'compact' }, { name: 'retention.ms', value: '1000' }] });
  await ensureKafkaStreamsChangelogTopic(options);
  assert.equal(calls.length, 1);
  await assertKafkaStreamsChangelogTopicCompacted(client, 'app-store');
  partitions = [0];
  await assert.rejects(ensureKafkaStreamsChangelogTopic(options), /invalid partitions/u);
  partitions = [];
  result = { topics: [{ name: 'app-store', errorCode: 42, errorMessage: 'creation failed' }] };
  await assert.rejects(ensureKafkaStreamsChangelogTopic(options), /creation failed/u);
  partitions = [];
  result = { topics: [] };
  await assert.rejects(ensureKafkaStreamsChangelogTopic(options), /Kafka error unknown/u);
  config = { results: [] };
  await assert.rejects(assertKafkaStreamsChangelogTopicCompacted(client, 'app-store'), /could not inspect/u);
  config = { results: [{ resourceName: 'app-store', errorCode: 0, configs: [{ name: 'cleanup.policy', value: 'delete' }] }] };
  await assert.rejects(assertKafkaStreamsChangelogTopicCompacted(client, 'app-store'), /must include compact/u);
});
