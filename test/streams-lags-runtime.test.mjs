import assert from 'node:assert/strict';
import test from 'node:test';
import { readKafkaStreamsLocalStorePartitionLags } from '../dist/streams/streams-lags-runtime.js';
import { KafkaBrokerError, KafkaProtocolError } from '../dist/errors.js';

const topic = 'app-orders-changelog';
const stores = [
  { name: 'orders' }, { name: 'unlogged', loggingEnabled: false }, { name: 'idle' },
];
const queryable = (name) => name === 'orders'
  ? new Map([[0, 'active'], [1, 'standby'], [2, 'standby'], [3, 'standby']]) : new Map();

function options(listOffsets) {
  return {
    applicationId: 'app', stateStores: stores, queryablePartitionsForStore: queryable,
    stateStoreChangelogOffsets: new Map([['orders', new Map([[0, 2n], [1, 7n], [3, 20n]])]]),
    client: { admin: { topics: { listOffsets } } },
  };
}

test('local store lags distinguish active and standby positions', async () => {
  const result = await readKafkaStreamsLocalStorePartitionLags(options(async (request) => {
    assert.equal(request.isolationLevel, 'read_committed');
    assert.deepEqual(request.partitions, [0, 1, 2, 3].map((partition) => ({ topic, partition, timestamp: -1n })));
    return { topics: [{ name: topic, partitions: [0, 1, 2, 3].map((partitionIndex) => ({
      partitionIndex, errorCode: 0, offset: 10n,
    })) }] };
  }));
  assert.deepEqual([...result.keys()], ['orders']);
  assert.deepEqual([...result.get('orders')].map(([partition, lag]) =>
    [partition, lag.currentOffsetPosition, lag.endOffsetPosition, lag.offsetLag]), [
    [0, 10n, 10n, 0n], [1, 7n, 10n, 3n], [2, 0n, 10n, 10n], [3, 20n, 10n, 0n],
  ]);
  assert.ok(Object.isFrozen(result.get('orders').get(0)));
});

test('local store lags skip unassigned stores and report broker or missing offsets', async () => {
  const unused = options(async () => {assert.fail('unexpected offset request');});
  unused.queryablePartitionsForStore = () => new Map();
  assert.equal((await readKafkaStreamsLocalStorePartitionLags(unused)).size, 0);
  await assert.rejects(readKafkaStreamsLocalStorePartitionLags(options(async () => ({
    topics: [{ name: topic, partitions: [{ partitionIndex: 1, errorCode: 6, offset: -1n }] }],
  }))), (error) => error instanceof KafkaBrokerError && error.errorCode === 6);
  await assert.rejects(readKafkaStreamsLocalStorePartitionLags(options(async () => ({ topics: [] }))),
    (error) => error instanceof KafkaProtocolError && /did not receive.*partition 0/u.test(error.message));
});
