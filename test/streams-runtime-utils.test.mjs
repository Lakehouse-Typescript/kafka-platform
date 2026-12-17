import assert from 'node:assert/strict';
import test from 'node:test';
import { KafkaProtocolError } from '../dist/errors.js';
import { kafkaStreamsStringSerde } from '../dist/streams/index.js';
import {
  cloneKafkaRecordHeaders, cloneStateStoreValue, compareSerializedKeys, createRunController, decodeTimestampedValue,
  isKafkaStreamsStateStoreSource, timestampedValue, transactionIdForAssignment, validateGlobalStoreDefinitions,
  validateKafkaStreamsInternalTopicName, validateKafkaStreamsRepartitionTopicDefinition,
} from '../dist/streams/streams-runtime-utils.js';
import { KafkaStreamsProcessingControl } from '../dist/streams/streams-processing-control.js';

test('Streams validates source and internal topic definitions', () => {
  const store = { name: 'catalog', sourceTopic: 'orders' };
  const physical = (topic) => `app-${topic}`;
  assert.equal(isKafkaStreamsStateStoreSource('app-orders', store, undefined, physical), true);
  assert.equal(isKafkaStreamsStateStoreSource('app-orders', store, ['other'], physical), false);
  assert.doesNotThrow(() => validateKafkaStreamsInternalTopicName('app-store-changelog', 'changelog'));
  for (const name of ['.', '..', 'bad/name', 'x'.repeat(250)]) {
    assert.throws(() => validateKafkaStreamsInternalTopicName(name, 'changelog'), KafkaProtocolError);
  }
  assert.doesNotThrow(() => validateGlobalStoreDefinitions([store], []));
  for (const [globals, locals] of [[[store], [store]], [[{ ...store, name: '.' }], []],
    [[{ ...store, sourceTopic: '..' }], []]]) {
    assert.throws(() => validateGlobalStoreDefinitions(globals, locals), KafkaProtocolError);
  }
  const topic = { name: 'repartition', sourceTopics: ['orders'], numberOfPartitions: 2 };
  assert.doesNotThrow(() => validateKafkaStreamsRepartitionTopicDefinition(topic));
  for (const change of [{ sourceTopics: [] }, { sourceTopics: [''] }, { numberOfPartitions: 0 },
    { partitioner: 'invalid' }, { sourceTopicPatterns: ['['] }]) {
    assert.throws(() => validateKafkaStreamsRepartitionTopicDefinition({ ...topic, ...change }), KafkaProtocolError);
  }
});

test('Streams snapshots record data and validates timestamps and serdes', () => {
  const value = Uint8Array.of(1, 2);
  for (const timestamp of [-(1n << 63n), -1n, 0n, (1n << 63n) - 1n]) {
    const decoded = decodeTimestampedValue(timestampedValue(value, timestamp));
    assert.equal(decoded.timestamp, timestamp);
    assert.deepEqual([...decoded.value], [1, 2]);
  }
  assert.equal(timestampedValue(null, 0n), null);
  assert.throws(() => timestampedValue(value, 1n << 63n), KafkaProtocolError);
  assert.throws(() => decodeTimestampedValue(value), KafkaProtocolError);
  const headers = cloneKafkaRecordHeaders([{ key: 'x', value }, { key: 'text', value: 'v' }, { key: 'null', value: null }]);
  value[0] = 9;
  assert.deepEqual([...headers[0].value], [1, 2]);
  assert.ok(Object.isFrozen(headers));
  assert.throws(() => cloneKafkaRecordHeaders(null), KafkaProtocolError);
  assert.throws(() => cloneKafkaRecordHeaders([{ key: 'x', value: 1 }]), KafkaProtocolError);
  assert.equal(cloneStateStoreValue({ name: 's', valueSerde: kafkaStreamsStringSerde }, 'value'), 'value');
  for (const valueSerde of [{ serialize: () => null }, { serialize: () => value, deserialize: () => null }]) {
    assert.throws(() => cloneStateStoreValue({ name: 's', valueSerde }, 'value'), KafkaProtocolError);
  }
  assert.ok(compareSerializedKeys(Uint8Array.of(1), Uint8Array.of(1, 2)) < 0);
  assert.ok(compareSerializedKeys(Uint8Array.of(2), Uint8Array.of(1)) > 0);
});

test('Streams transaction identities and cancellation remain stable across ordering', () => {
  const assignment = [{ topic: 'b', partition: 0 }, { topic: 'a', partition: 2 }, { topic: 'a', partition: 1 }];
  assert.equal(transactionIdForAssignment('app', assignment), transactionIdForAssignment('app', [...assignment].reverse()));
  assert.notEqual(transactionIdForAssignment('app', assignment), transactionIdForAssignment('other', assignment));
  const external = new AbortController();
  const linked = createRunController(external.signal);
  const reason = new Error('stop');
  external.abort(reason);
  assert.equal(linked.controller.signal.reason, reason);
  assert.equal(createRunController(external.signal).controller.signal.reason, reason);
  const detached = new AbortController();
  const run = createRunController(detached.signal);
  run.removeExternalAbortListener();
  detached.abort();
  assert.equal(run.controller.signal.aborted, false);
  assert.equal(createRunController(undefined).controller.signal.aborted, false);
});

test('Streams keeps consumers paused across thread changes and resumes owned partitions', () => {
  const partition = (index) => ({ topic: 'orders', partition: index });
  const consumer = (...assignment) => ({
    assignment, paused: [],
    pause(parts) { this.paused.push(...parts); },
    resume(parts) { this.paused = this.paused.filter((part) => !parts.includes(part)); },
  });
  const first = consumer(partition(0));
  const second = consumer(partition(1));
  const replacement = consumer(partition(0));
  const control = new KafkaStreamsProcessingControl(first);
  control.pause();
  assert.equal(control.isPaused, true);
  assert.deepEqual(first.paused, [partition(0)]);
  control.addConsumer(second);
  assert.deepEqual(second.paused, [partition(1)]);
  control.replaceConsumer(0, replacement);
  assert.deepEqual(replacement.paused, [partition(0)]);
  assert.throws(() => control.removeLastConsumer(0), /removed from the end/u);
  control.removeLastConsumer(1);
  control.resume();
  assert.equal(control.isPaused, false);
  assert.deepEqual(replacement.paused, []);
});
