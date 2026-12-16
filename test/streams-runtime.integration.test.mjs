import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { createServer } from 'node:net';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { KafkaClient } from '../dist/client/kafka-client.js';
import { KafkaConsumer } from '../dist/client/kafka-consumer.js';
import { KafkaBrokerError } from '../dist/errors.js';
import { illegalGeneration, staleMemberEpoch } from '../dist/protocol/error-codes.js';
import { KafkaStreams, KafkaStreamsBuilder, kafkaStreamsLongSerde, kafkaStreamsStringSerde } from '../dist/streams/index.js';
import { formatKafkaStorage } from '../dist/storage/storage-format.js';
import { createTestBrokerServer } from './fixtures/broker-test-harness.mjs';
import { controllerTestTls } from './fixtures/controller-tls.mjs';
async function reservePort() {
  const listener = createServer();
  await new Promise((resolve, reject) => {
    listener.once('error', reject);
    listener.listen(0, '127.0.0.1', resolve);
  });
  const address = listener.address();
  assert.ok(address && typeof address !== 'string');
  await new Promise((resolve, reject) => listener.close((error) => error ? reject(error) : resolve()));
  return address.port;
}

async function withTimeout(operation, timeoutMs, description) {
  let timer;
  try {
    return await Promise.race([operation, new Promise((_, reject) => {
      timer = setTimeout(() => reject(new Error(`Timed out waiting for ${description}`)), timeoutMs);
    })]);
  } finally {
    clearTimeout(timer);
  }
}

async function waitForCondition(predicate, description, timeoutMs = 90_000) {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (predicate()) {
      return;
    }
    await new Promise((resolve) => setTimeout(resolve, 50));
  }
  throw new Error(`Timed out waiting for ${description}`);
}

async function startBroker(root, options = {}) {
  const logDirectory = join(root, 'broker');
  await formatKafkaStorage({
    logDirectory, clusterId: 'AQEBAQEBAQEBAQEBAQEBAQ', nodeId: 1,
    controllerEndpoint: { name: 'CONTROLLER', host: '127.0.0.1', port: await reservePort() },
  });
  const broker = createTestBrokerServer({
    host: '127.0.0.1', controllerBindHost: '127.0.0.1', port: 0, logDirectory,
    controllerTls: controllerTestTls, controlledShutdownEnable: false, groupInitialRebalanceDelayMs: 0,
    groupStreamsHeartbeatIntervalMs: 25, groupStreamsSessionTimeoutMs: 60_000,
    ...options,
  });
  try {
    const address = await broker.start();
    return { broker, brokers: [`${address.host}:${address.port}`] };
  } catch (cause) {
    await broker.close().catch(() => undefined);
    throw cause;
  }
}

test('Streams restores state across both processing guarantees and group protocols', { timeout: 180_000 }, async () => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-streams-runtime-'));
  let broker;
  let client;
  try {
    const started = await startBroker(root);
    broker = started.broker;
    const { brokers } = started;
    client = new KafkaClient({ brokers });
    for (const [guarantee, groupProtocol] of [
      ['at_least_once', 'classic'], ['exactly_once_v2', 'classic'],
      ['at_least_once', 'streams'], ['exactly_once_v2', 'streams'],
    ]) {
      const caseId = `${guarantee}-${groupProtocol}`;
      const input = `input-${caseId}`;
      const output = `output-${caseId}`;
      const counts = `counts-${caseId}`;
      const created = await client.createTopics({ topics: [input, output, counts].map((name) => ({
        name, numPartitions: 1, replicationFactor: 1,
      })) });
      assert.deepEqual(created.topics.map(({ errorCode }) => errorCode), [0, 0, 0]);
      const builder = new KafkaStreamsBuilder();
      const accepted = builder.stream(input, { keySerde: kafkaStreamsStringSerde, valueSerde: kafkaStreamsStringSerde })
        .filter(({ value }) => value !== 'skip');
      accepted
        .mapValues((value) => value?.toUpperCase() ?? null)
        .to(output);
      accepted.repartition({ name: 'by-key', numberOfPartitions: 1 })
        .groupByKey().count({ storeName: 'counts' }).toStream().to(counts);
      const topology = builder.build();
      const streams = new KafkaStreams(topology, {
        applicationId: `app-${caseId}`, brokers, stateDir: join(root, 'state'), processingGuarantee: guarantee, groupProtocol,
      });
      const consumer = client.consumer({ groupId: `reader-${caseId}`, autoOffsetReset: 'earliest', fetchMaxWaitMs: 100 });
      const countConsumer = client.consumer({ groupId: `count-reader-${caseId}`, autoOffsetReset: 'earliest', fetchMaxWaitMs: 100 });
      const run = streams.run();
      void run.catch(() => undefined);
      try {
        await withTimeout(Promise.race([
          streams.waitUntilReady(),
          run.then(() => { throw new Error('Streams stopped before becoming ready'); }),
        ]), 30_000, 'Streams readiness');
        const internalConfigs = await client.describeConfigs({ resources: [
          { resourceType: 2, resourceName: `app-${caseId}-counts-changelog`, configurationKeys: ['cleanup.policy'] },
          { resourceType: 2, resourceName: `app-${caseId}-by-key-repartition`, configurationKeys: ['cleanup.policy', 'retention.ms'] },
        ] });
        assert.deepEqual(internalConfigs.results.map(({ errorCode, configs }) => [
          errorCode, Object.fromEntries(configs.map(({ name, value }) => [name, value])),
        ]), [[0, { 'cleanup.policy': 'compact' }], [0, { 'cleanup.policy': 'delete', 'retention.ms': '-1' }]]);
        await consumer.subscribe([output]);
        await countConsumer.subscribe([counts]);
        await client.send({ topic: input, messages: [
          { key: 'a', value: 'first' }, { key: 'b', value: 'skip' }, { key: 'c', value: 'third' },
          { key: 'a', value: 'fourth' },
        ] });
        const received = [];
        const signal = AbortSignal.timeout(30_000);
        while (received.length < 3) {
          received.push(...await consumer.poll({ signal }));
        }
        assert.deepEqual(received.map(({ key, value }) => [Buffer.from(key).toString(), Buffer.from(value).toString()]),
          [['a', 'FIRST'], ['c', 'THIRD'], ['a', 'FOURTH']]);
        const aggregated = [];
        while (aggregated.length < 3) {
          aggregated.push(...await countConsumer.poll({ signal }));
        }
        assert.deepEqual(aggregated.map(({ key, value }) => [Buffer.from(key).toString(), Buffer.from(value).readBigInt64BE()]),
          [['a', 1n], ['c', 1n], ['a', 2n]]);
        await countConsumer.commit();
      } finally {
        await consumer.close();
        await countConsumer.close();
        assert.equal(await streams.close({ timeoutMs: 10_000, groupMembershipOperation: 'LEAVE_GROUP' }), true);
        await run;
      }
      assert.equal(streams.state, 'stopped');

      const restored = new KafkaStreams(topology, {
        applicationId: `app-${caseId}`, brokers, stateDir: join(root, 'restored-state'), processingGuarantee: guarantee, groupProtocol,
      });
      const restoredReader = client.consumer({
        groupId: `count-reader-${caseId}`, autoOffsetReset: 'earliest', fetchMaxWaitMs: 100,
      });
      const restoredRun = restored.run();
      void restoredRun.catch(() => undefined);
      try {
        await withTimeout(Promise.race([
          restored.waitUntilReady(),
          restoredRun.then(() => { throw new Error('Restored Streams stopped before becoming ready'); }),
        ]), 30_000, 'restored Streams readiness');
        await restoredReader.subscribe([counts]);
        await client.send({ topic: input, messages: [{ key: 'a', value: 'after-restart' }] });
        let records = [];
        const signal = AbortSignal.timeout(30_000);
        while (records.length === 0) {
          records = await restoredReader.poll({ signal });
        }
        assert.deepEqual(records.map(({ key, value }) => [Buffer.from(key).toString(), Buffer.from(value).readBigInt64BE()]),
          [['a', 3n]]);
      } finally {
        await restoredReader.close();
        assert.equal(await restored.close({ timeoutMs: 10_000, groupMembershipOperation: 'LEAVE_GROUP' }), true);
        await restoredRun;
      }
    }
  } finally {
    client?.disconnect();
    await broker?.close();
    await rm(root, { recursive: true, force: true });
  }
});

for (const [processingGuarantee, groupProtocol] of [
  ['at_least_once', 'classic'], ['at_least_once', 'streams'],
  ['exactly_once_v2', 'classic'], ['exactly_once_v2', 'streams'],
]) {
  for (const [transactionalStores, loggingEnabled] of [
    [false, true], [true, true], [false, false], [true, false],
  ]) {
    test(`Streams replays a failed stateful batch with ${processingGuarantee}, ${groupProtocol}, transactional stores ${transactionalStores}, logging ${loggingEnabled}`,
      { timeout: 90_000 }, () => verifyStatefulReplay({ processingGuarantee, groupProtocol, transactionalStores, loggingEnabled }));
  }
}

for (const groupProtocol of ['classic', 'streams']) {
  test(`Streams recovers a fenced transactional commit with the ${groupProtocol} protocol`, { timeout: 120_000 },
    (t) => verifyStatefulReplay({
      processingGuarantee: 'exactly_once_v2', groupProtocol, transactionalStores: false, loggingEnabled: true,
      migrationTest: t,
    }));
}

test('Streams retries an offset fetch when the group epoch changes', { timeout: 120_000 }, (t) =>
  verifyStatefulReplay({
    processingGuarantee: 'exactly_once_v2', groupProtocol: 'streams', transactionalStores: false, loggingEnabled: true,
    migrationTest: t, pollFault: true,
  }));

async function verifyStatefulReplay({ processingGuarantee, groupProtocol, transactionalStores, loggingEnabled, migrationTest, pollFault }) {
  const root = await mkdtemp(join(tmpdir(), 'kafka-streams-replay-'));
  let broker;
  let client;
  let streams;
  let reader;
  let run;
  try {
    let commitAttempts = 0;
    let pollInjected = false;
    if (pollFault) {
      const poll = KafkaConsumer.prototype.poll;
      migrationTest.mock.method(KafkaConsumer.prototype, 'poll', function (...args) {
        if (this.streamsGroupMetadataActive && !pollInjected) {
          pollInjected = true;
          return Promise.reject(new KafkaBrokerError(staleMemberEpoch, 'Injected group epoch change'));
        }
        return poll.apply(this, args);
      });
    } else if (migrationTest) {
      const sendOffsets = KafkaClient.prototype.sendOffsetsToTransaction;
      migrationTest.mock.method(KafkaClient.prototype, 'sendOffsetsToTransaction', function (...args) {
        commitAttempts += 1;
        if (commitAttempts === 2) {
          return Promise.reject(new KafkaBrokerError(groupProtocol === 'classic' ? illegalGeneration : staleMemberEpoch,
            'Injected group membership change'));
        }
        return sendOffsets.apply(this, args);
      });
    }
    const started = await startBroker(root);
    broker = started.broker;
    client = new KafkaClient({ brokers: started.brokers });
    const created = await client.createTopics({ topics: ['events', 'counts'].map((name) => ({
      name, numPartitions: 1, replicationFactor: 1,
    })) });
    assert.deepEqual(created.topics.map(({ errorCode }) => errorCode), [0, 0]);
    await client.send({ topic: 'events', messages: [{ key: 'a', value: 'seed' }] });

    let failed = false;
    let replacements = 0;
    const observedCounts = [];
    const builder = new KafkaStreamsBuilder();
    const source = builder.stream('events', { keySerde: kafkaStreamsStringSerde, valueSerde: kafkaStreamsStringSerde });
    const counts = loggingEnabled
      ? source.groupByKey().count({ storeName: 'event-counts' }).toStream()
      : source.process(() => {
        let context;
        let store;
        return {
          init(processorContext) {
            context = processorContext;
            store = context.getStateStore('event-counts');
          },
          process(record) {
            const count = (store.get(record.key) ?? 0n) + 1n;
            store.put(record.key, count);
            context.forward({ ...record, value: count });
          },
        };
      }, {
        keySerde: kafkaStreamsStringSerde, valueSerde: kafkaStreamsLongSerde,
        stateStores: [{ name: 'event-counts', keySerde: kafkaStreamsStringSerde, valueSerde: kafkaStreamsLongSerde, loggingEnabled: false }],
      });
    counts
      .peek(({ value }) => {
        observedCounts.push(value);
        if (!migrationTest && value === 3n && !failed) {
          failed = true;
          throw new Error('Injected processing failure');
        }
      }).to('counts');
    streams = new KafkaStreams(builder.build(), {
      applicationId: 'replay-app', brokers: started.brokers, stateDir: join(root, 'state'),
      processingGuarantee, groupProtocol,
      applicationConfig: transactionalStores
        ? { 'enable.transactional.statestores': true, 'statestore.uncommitted.max.bytes': -1 }
        : {},
      consumer: { maxPollRecords: 100, fetchMaxWaitMs: 100 },
      onLog: () => {},
    });
    streams.setUncaughtExceptionHandler(() => {
      replacements += 1;
      return replacements === 1 ? 'REPLACE_THREAD' : 'SHUTDOWN_APPLICATION';
    });
    reader = client.consumer({
      groupId: 'replay-reader', autoOffsetReset: 'earliest', isolationLevel: 'read_committed', fetchMaxWaitMs: 100,
    });
    await reader.subscribe(['counts']);
    run = streams.run();
    const stopped = run.then(() => { throw new Error('Streams stopped before replay completed'); });
    void stopped.catch(() => undefined);
    await withTimeout(Promise.race([streams.waitUntilReady(), stopped]), 30_000, 'Streams readiness');
    const records = [];
    const signal = AbortSignal.timeout(30_000);
    while (records.length < 1) {
      records.push(...await Promise.race([reader.poll({ signal }), stopped]));
    }
    await client.send({ topic: 'events', messages: [2, 3, 4].map((value) => ({ key: 'a', value: String(value) })) });
    while (records.length < 4) {
      records.push(...await Promise.race([reader.poll({ signal }), stopped]));
    }
    assert.deepEqual(records.map(({ value }) => Buffer.from(value).readBigInt64BE()), [1n, 2n, 3n, 4n]);
    assert.equal(replacements, migrationTest ? 0 : 1);
    if (pollFault) {
      assert.equal(pollInjected, true);
    } else if (migrationTest) {
      assert.ok(commitAttempts >= 3);
    } else {
      assert.deepEqual(observedCounts, [1n, 2n, 3n, 2n, 3n, 4n]);
    }
  } finally {
    try {
      await reader?.close();
      if (streams) {
        assert.equal(await streams.close({ timeoutMs: 10_000, groupMembershipOperation: 'LEAVE_GROUP' }), true);
      }
      await run?.catch(() => undefined);
    } finally {
      client?.disconnect();
      try {
        await broker?.close();
      } finally {
        await rm(root, { recursive: true, force: true });
      }
    }
  }
}

for (const groupProtocol of ['classic', 'streams']) {
  for (const standby of [false, true]) {
    test(`Streams hands off committed state with the ${groupProtocol} protocol, standby ${standby}`, { timeout: 240_000 },
      () => verifyStatefulHandoff(groupProtocol, standby));
  }
}

async function verifyStatefulHandoff(groupProtocol, standby) {
  const root = await mkdtemp(join(tmpdir(), 'kafka-streams-handoff-'));
  const instances = [];
  const failures = [];
  let broker;
  let client;
  let reader;
  try {
    const started = await startBroker(root, {
      groupStreamsHeartbeatIntervalMs: 250,
      ...(standby ? { groupStreamsNumStandbyReplicas: 1 } : {}),
    });
    broker = started.broker;
    client = new KafkaClient({ brokers: started.brokers });
    const created = await client.createTopics({ topics: ['events', 'counts'].map((name) => ({
      name, numPartitions: 2, replicationFactor: 1,
    })) });
    assert.deepEqual(created.topics.map(({ errorCode }) => errorCode), [0, 0]);
    const builder = new KafkaStreamsBuilder();
    builder.stream('events', { keySerde: kafkaStreamsStringSerde, valueSerde: kafkaStreamsStringSerde })
      .groupByKey().count({ storeName: 'event-counts' }).toStream()
      .to('counts');
    const topology = builder.build();
    const startInstance = (name) => {
      const streams = new KafkaStreams(topology, {
        applicationId: 'handoff-app', brokers: started.brokers, stateDir: join(root, name),
        processingGuarantee: 'exactly_once_v2', groupProtocol, transactionTimeoutMs: 60_000,
        onLog: () => {},
        applicationConfig: standby && groupProtocol === 'classic' ? { 'num.standby.replicas': 1 } : {},
      });
      const run = streams.run();
      void run.catch((cause) => failures.push(cause));
      const instance = { streams, run };
      instances.push(instance);
      return instance;
    };
    const tasks = (instance) => {
      if (failures.length > 0) {
        throw failures[0];
      }
      if (instance.streams.state !== 'running') {
        return [];
      }
      return instance.streams.metadataForLocalThreads().flatMap(({ activeTasks }) => activeTasks.map(String));
    };
    const first = startInstance('first');
    await waitForCondition(() => tasks(first).length === 2, 'the first instance to own both tasks');
    reader = client.consumer({ groupId: 'handoff-reader', autoOffsetReset: 'earliest', isolationLevel: 'read_committed', fetchMaxWaitMs: 100 });
    await reader.subscribe(['counts']);
    const sendPair = () => client.send({ topic: 'events', messages: [
      { partition: 0, key: 'a', value: 'event' }, { partition: 1, key: 'b', value: 'event' },
    ] });
    const readPair = async (expectedCount) => {
      const records = [];
      const signal = AbortSignal.timeout(90_000);
      while (records.length < 2) {
        records.push(...await reader.poll({ signal }));
        if (failures.length > 0) {
          throw failures[0];
        }
      }
      assert.deepEqual(records.map(({ key, value }) => [Buffer.from(key).toString(), Buffer.from(value).readBigInt64BE()])
        .sort(([left], [right]) => left.localeCompare(right)), [['a', expectedCount], ['b', expectedCount]]);
    };
    await sendPair();
    await readPair(1n);
    const second = startInstance('second');
    await waitForCondition(() => {
      const left = tasks(first);
      const right = tasks(second);
      return left.length === 1 && right.length === 1 && left[0] !== right[0];
    }, 'tasks to be split between instances');
    await sendPair();
    await readPair(2n);
    if (standby) {
      await waitForCondition(() => {
        const firstTasks = tasks(first);
        const secondTasks = tasks(second);
        if (firstTasks.length !== 1 || secondTasks.length !== 1) {
          return false;
        }
        const standbyTasks = first.streams.metadataForLocalThreads().flatMap((thread) => thread.standbyTasks);
        if (standbyTasks.length !== 1 || String(standbyTasks[0]) !== secondTasks[0]) {
          return false;
        }
        const store = first.streams.store('event-counts');
        return store.get('a')?.value === 2n && store.get('b')?.value === 2n;
      }, 'the standby store to catch up');
    }
    assert.equal(await second.streams.close({ timeoutMs: 20_000, groupMembershipOperation: 'LEAVE_GROUP' }), true);
    await second.run;
    await waitForCondition(() => tasks(first).length === 2, 'the first instance to take over both tasks');
    await sendPair();
    await readPair(3n);
  } finally {
    try {
      const closed = await Promise.allSettled([reader?.close(), ...instances.map(async ({ streams, run }) => {
        const stopped = await streams.close({ timeoutMs: 20_000, groupMembershipOperation: 'LEAVE_GROUP' });
        if (stopped) {
          await run.catch(() => undefined);
        }
        return stopped;
      })]);
      assert.deepEqual(closed.filter((result) => result.status === 'rejected'), [], 'All resources should close');
      assert.deepEqual(closed.slice(1).map((result) => result.value), instances.map(() => true));
    } finally {
      client?.disconnect();
      try {
        await broker?.close();
      } finally {
        await rm(root, { recursive: true, force: true });
      }
    }
  }
}
