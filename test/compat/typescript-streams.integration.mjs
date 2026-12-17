import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { KafkaClient } from '../../dist/client/kafka-client.js';
import {
  KafkaStreams, KafkaStreamsBuilder, kafkaStreamsLongSerde, kafkaStreamsStringSerde,
} from '../../dist/streams/index.js';

const broker = process.env.KAFKA_TEST_BROKER ?? '127.0.0.1:9092';
const delay = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

for (const groupProtocol of ['classic', 'streams']) {
  test(`TypeScript Streams shares and restores state on Apache Kafka with ${groupProtocol} groups`, {
    timeout: 240_000,
  }, async (t) => {
    const id = `ts-streams-${randomUUID().replaceAll('-', '')}`;
    const left = `${id}-left`;
    const right = `${id}-right`;
    const output = `${id}-output`;
    const root = await mkdtemp(join(tmpdir(), 'kafka-streams-interop-'));
    const client = new KafkaClient({ brokers: [broker], requestTimeoutMs: 10_000 });
    const instances = [];
    const errors = [];
    const signal = AbortSignal.any([t.signal, AbortSignal.timeout(200_000)]);
    let reader;

    const tasks = ({ streams }) => streams.state === 'running'
      ? streams.metadataForLocalThreads().flatMap((thread) => thread.activeTasks.map(String))
      : [];
    const waitFor = async (predicate) => {
      for (;;) {
        signal.throwIfAborted();
        if (errors.length > 0) { throw errors[0]; }
        if (predicate()) { return; }
        await delay(100);
      }
    };

    try {
      const created = await client.createTopics({ topics: [left, right, output].map((name) => ({
        name, numPartitions: 2, replicationFactor: 1,
      })) });
      assert.deepEqual(created.topics.map(({ errorCode }) => errorCode), [0, 0, 0]);

      const builder = new KafkaStreamsBuilder();
      const serdes = { keySerde: kafkaStreamsStringSerde, valueSerde: kafkaStreamsStringSerde };
      builder.stream(left, serdes).groupByKey().cogroup((_key, _value, sum) => (sum ?? 0n) + 1n)
        .cogroup(builder.stream(right, serdes).groupByKey(), (_key, _value, sum) => (sum ?? 0n) + 10n)
        .aggregate(() => 0n, { storeName: 'sum', valueSerde: kafkaStreamsLongSerde }).toStream().to(output);
      const topology = builder.build();

      for (const name of ['first', 'second']) {
        const streams = new KafkaStreams(topology, {
          applicationId: id, brokers: [broker], stateDir: join(root, name), groupProtocol,
          processingGuarantee: 'exactly_once_v2', clientOptions: { requestTimeoutMs: 10_000 },
        });
        const run = streams.run({ signal });
        void run.catch((error) => errors.push(error));
        instances.push({ streams, run });
        await streams.waitUntilReady();
      }
      await waitFor(() => instances.every((instance) => tasks(instance).length === 1));

      reader = client.consumer({ groupId: `${id}-reader`, autoOffsetReset: 'earliest',
        isolationLevel: 'read_committed', fetchMaxWaitMs: 100 });
      await reader.subscribe([output]);
      const receive = async (expected) => {
        for (;;) {
          signal.throwIfAborted();
          if (errors.length > 0) { throw errors[0]; }
          const records = await reader.poll({ signal });
          if (records.length > 0) {
            assert.equal(Buffer.from(records[0].value).readBigInt64BE(), expected);
            return;
          }
        }
      };
      await client.send({ topic: left, messages: [{ partition: 0, key: 'key', value: 'left' }] });
      await receive(1n);
      await client.send({ topic: right, messages: [{ partition: 0, key: 'key', value: 'right' }] });
      await receive(11n);

      const owner = instances.find((instance) => tasks(instance).includes('0_0'));
      assert.ok(owner);
      const survivor = instances.find((instance) => instance !== owner);
      assert.equal(await owner.streams.close({ timeoutMs: 20_000, groupMembershipOperation: 'LEAVE_GROUP' }), true);
      await owner.run;
      await waitFor(() => tasks(survivor).length === 2);
      await client.send({ topic: right, messages: [{ partition: 0, key: 'key', value: 'again' }] });
      await receive(21n);
    } finally {
      await reader?.close().catch(() => undefined);
      for (const { streams, run } of instances) {
        await streams.close({ timeoutMs: 20_000, groupMembershipOperation: 'LEAVE_GROUP' }).catch(() => undefined);
        await run.catch(() => undefined);
      }
      await client.admin.groups.deleteGroups({ groupIds: [id, `${id}-reader`] }).catch(() => undefined);
      await client.admin.topics.deleteTopics({ topics: [left, right, output, `${id}-sum-changelog`] })
        .catch(() => undefined);
      client.disconnect();
      await rm(root, { recursive: true, force: true });
    }
  });
}

test('TypeScript Streams joins a pattern-based topology on Apache Kafka', { timeout: 180_000 }, async (t) => {
  const id = `ts-pattern-${randomUUID().replaceAll('-', '')}`;
  const source = `${id}-input-a`;
  const output = `${id}-output`;
  const root = await mkdtemp(join(tmpdir(), 'kafka-streams-pattern-'));
  const client = new KafkaClient({ brokers: [broker], requestTimeoutMs: 10_000 });
  const instances = [];
  const signal = AbortSignal.any([t.signal, AbortSignal.timeout(150_000)]);
  let reader;
  try {
    const created = await client.createTopics({ topics: [source, output].map((name) => ({
      name, numPartitions: 2, replicationFactor: 1,
    })) });
    assert.deepEqual(created.topics.map(({ errorCode }) => errorCode), [0, 0]);
    const builder = new KafkaStreamsBuilder();
    builder.stream(new RegExp(`^${id}-input-.+$`), {
      keySerde: kafkaStreamsStringSerde, valueSerde: kafkaStreamsStringSerde,
    }).groupByKey().count({ storeName: 'count', valueSerde: kafkaStreamsLongSerde }).toStream().to(output);
    const topology = builder.build();
    for (const name of ['first', 'second']) {
      const streams = new KafkaStreams(topology, {
        applicationId: id, brokers: [broker], stateDir: join(root, name), groupProtocol: 'streams',
        clientOptions: { requestTimeoutMs: 10_000 },
      });
      const run = streams.run({ signal });
      void run.catch(() => undefined);
      instances.push({ streams, run });
      await streams.waitUntilReady();
    }
    reader = client.consumer({ groupId: `${id}-reader`, autoOffsetReset: 'earliest', fetchMaxWaitMs: 100 });
    await reader.subscribe([output]);
    await client.send({ topic: source, messages: [{ partition: 0, key: 'key', value: 'value' }] });
    for (;;) {
      signal.throwIfAborted();
      const records = await reader.poll({ signal });
      if (records.length > 0) {
        assert.equal(Buffer.from(records[0].value).readBigInt64BE(), 1n);
        break;
      }
    }
  } finally {
    await reader?.close().catch(() => undefined);
    for (const { streams, run } of instances) {
      await streams.close({ timeoutMs: 20_000, groupMembershipOperation: 'LEAVE_GROUP' }).catch(() => undefined);
      await run.catch(() => undefined);
    }
    await client.admin.groups.deleteGroups({ groupIds: [id, `${id}-reader`] }).catch(() => undefined);
    await client.admin.topics.deleteTopics({ topics: [source, output, `${id}-count-changelog`] })
      .catch(() => undefined);
    client.disconnect();
    await rm(root, { recursive: true, force: true });
  }
});
