import assert from 'node:assert/strict';
import test from 'node:test';
import { setImmediate as nextTurn } from 'node:timers/promises';
import { createKafkaTestBroker } from 'kafka-platform/testing';

const topic = 'iterator';
const partition = { topic, partition: 0 };

async function setup(t, options = {}) {
  const broker = await createKafkaTestBroker();
  t.after(() => broker.close());
  const client = broker.client();
  await client.send({
    topic,
    messages: ['one', 'two', 'three'].map((value) => ({ partition: 0, value })),
  });
  const open = async () => {
    const consumer = client.consumer({
      groupId: 'iterator-reader', autoOffsetReset: 'earliest', fetchMaxWaitMs: 20, ...options,
    });
    await consumer.assign([partition]);
    return consumer;
  };
  return { consumer: await open(), open };
}

test('breaking async iteration commits only the yielded prefix on close', async (t) => {
  const { consumer, open } = await setup(t);
  try {
    for await (const record of consumer) {
      assert.equal(record.offset, 0n);
      break;
    }
    assert.equal(await consumer.position(partition), 1n);
    const { recordsFetched, recordsDelivered, fetchLag } = consumer.metrics();
    assert.equal(recordsFetched, 3);
    assert.equal(recordsDelivered, 1);
    assert.equal(fetchLag[0].lag, 2n);
  } finally {
    await consumer.close();
  }

  const resumed = await open();
  try {
    assert.equal((await resumed.committed([partition]))[0].offset, 1n);
    assert.deepEqual((await resumed.poll()).map(({ offset }) => offset), [1n, 2n]);
  } finally {
    await resumed.close();
  }
});

test('explicit commits and interleaved polls share the iterator position and fetch buffer', async (t) => {
  const { consumer } = await setup(t, { enableAutoCommit: false, maxPollRecords: 2 });
  const iterator = consumer.records();
  try {
    assert.equal((await iterator.next()).value.offset, 0n);
    await consumer.commit();
    assert.equal((await consumer.committed([partition]))[0].offset, 1n);
    assert.deepEqual((await consumer.poll()).map(({ offset }) => offset), [1n, 2n]);
    assert.equal(consumer.metrics().recordsFetched, 3);
    await consumer.seek(partition, 0n);
    assert.equal((await iterator.next()).value.offset, 0n);
    await consumer.seek(partition, 2n);
    assert.equal((await iterator.next()).value.offset, 2n);
    assert.equal(await consumer.position(partition), 3n);
  } finally {
    await consumer.close();
  }
  assert.equal((await iterator.next()).done, true);
});

test('aborting queued operations leaves the active fetch and its position in order', async (t) => {
  const { consumer } = await setup(t, { enableAutoCommit: false, maxPollRecords: 1 });
  const started = Promise.withResolvers();
  const release = Promise.withResolvers();
  const fetch = consumer.fetchAssignedPartitions.bind(consumer);
  let fetches = 0;
  consumer.fetchAssignedPartitions = async (...args) => {
    fetches++;
    started.resolve();
    await release.promise;
    return fetch(...args);
  };
  try {
    const active = consumer.poll();
    await started.promise;
    const controller = new AbortController();
    const options = { signal: controller.signal };
    const reason = new Error('cancel queued work');
    const cancelled = Promise.all([
      consumer.poll(options),
      consumer.position(partition, options),
      consumer.committed([partition], options),
      consumer.seekToBeginning([partition], options),
      consumer.seekToEnd([partition], options),
    ].map((operation) => assert.rejects(operation, (error) => error === reason)));
    controller.abort(reason);
    const position = consumer.position(partition);
    assert.equal(await Promise.race([cancelled.then(() => 'cancelled'), nextTurn('waiting')]), 'cancelled');
    assert.equal(await Promise.race([position, nextTurn('waiting')]), 'waiting');
    assert.equal(consumer.pollActivityCount, 1);
    release.resolve();
    assert.deepEqual((await active).map((record) => record.offset), [0n]);
    assert.equal(await position, 1n);
    assert.equal(fetches, 1);
    assert.equal(consumer.pollActivityCount, 0);
    assert.deepEqual((await consumer.poll()).map((record) => record.offset), [1n]);
  } finally {
    release.resolve();
    await consumer.close();
  }
});

test('late cancellation drains the current iterator batch one record at a time', async (t) => {
  const { consumer } = await setup(t, { maxPollRecords: 2 });
  const controller = new AbortController();
  const iterator = consumer.records({ signal: controller.signal });
  try {
    assert.equal((await iterator.next()).value.offset, 0n);
    controller.abort();
    assert.equal((await iterator.next()).value.offset, 1n);
    await assert.rejects(iterator.next(), { name: 'AbortError' });
    assert.equal(await consumer.position(partition), 2n);
    assert.deepEqual((await consumer.poll()).map(({ offset }) => offset), [2n]);
    assert.equal(consumer.metrics().recordsFetched, 3);
  } finally {
    await consumer.close();
  }
});

test('group iteration tracks each partition independently through pause, resume and unsubscribe', async (t) => {
  const broker = await createKafkaTestBroker();
  t.after(() => broker.close());
  const client = broker.client();
  await client.createTopics({ topics: [{ name: topic, numPartitions: 2, replicationFactor: 1 }] });
  await client.send({ topic, messages: [
    { partition: 0, value: 'one' }, { partition: 0, value: 'two' }, { partition: 1, value: 'three' },
  ] });
  const other = { topic, partition: 1 };
  for (const groupProtocol of ['classic', 'consumer']) {
    const consumer = client.consumer({
      groupId: 'iteration-' + groupProtocol, groupProtocol, autoOffsetReset: 'earliest',
      enableAutoCommit: false, fetchMaxWaitMs: 20,
    });
    try {
      await consumer.subscribe([topic]);
      const iterator = consumer.records({ signal: AbortSignal.timeout(20_000) });
      const first = (await iterator.next()).value;
      assert.deepEqual([first.partition, first.offset], [0, 0n]);
      await consumer.commit();
      const stored = await consumer.committed([partition, other]);
      assert.deepEqual(stored.map(({ offset }) => offset), [1n, 0n]);
      consumer.pause([partition]);
      const second = (await iterator.next()).value;
      assert.deepEqual([second.partition, second.offset], [1, 0n]);
      consumer.resume([partition]);
      await iterator.return();
      assert.deepEqual((await consumer.poll()).map(({ partition, offset }) => [partition, offset]), [[0, 1n]]);
      await consumer.seek(partition, 0n);
      const suspended = consumer.records({ signal: AbortSignal.timeout(20_000) });
      assert.equal((await suspended.next()).value.offset, 0n);
      await consumer.unsubscribe();
      assert.equal(consumer.pendingPartitionFetches.size, 0);
      assert.equal(consumer.endOffsetsByPartition.size, 0);
      await suspended.return();
    } finally {
      await consumer.close();
    }
  }
});
