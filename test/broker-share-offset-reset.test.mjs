import assert from 'node:assert/strict';
import test from 'node:test';
import { initializeShareGroupWithOffsetReset } from '../dist/broker/share-group-offset-reset.js';
import { shareOffsetIdentityKey } from '../dist/broker/share-group-offsets-api-handler.js';

test('share group initialization rejects the none reset policy before looking up offsets', async () => {
  await assert.rejects(initializeShareGroupWithOffsetReset({
    strategy: 'none',
    topicName: () => assert.fail('topic lookup should not run'),
    offsetsAt: () => assert.fail('offset lookup should not run'),
    initialize: () => assert.fail('initialization should not run'),
  }, 'group', [{ topicId: 'a', partition: 0 }]), /must be earliest, latest, or by_duration/u);
});

test('share group initialization uses the configured offset and preserves per-partition failures', async () => {
  const partitions = [
    { topicId: 'a', partition: 0, leaderEpoch: 1, stateEpoch: 2, startOffset: -1n },
    { topicId: 'a', partition: 1, leaderEpoch: 1, stateEpoch: 2, startOffset: -1n },
    { topicId: 'missing', partition: 0, leaderEpoch: 1, stateEpoch: 2, startOffset: -1n },
  ];
  const now = Date.now();
  for (const [strategy, expected] of [['earliest', -2n], ['latest', -1n], ['by_duration:PT1H', BigInt(now - 3_600_000)]]) {
    let timestamp;
    let initialized;
    const results = await initializeShareGroupWithOffsetReset({
      strategy,
      topicName: (id) => id === 'a' ? 'orders' : undefined,
      offsetsAt: async (requests, value) => {
        timestamp = value;
        assert.equal(requests.length, 2);
        return new Map([
          [shareOffsetIdentityKey('a', 0), { errorCode: 0, offset: 42n }],
          [shareOffsetIdentityKey('a', 1), { errorCode: 5, offset: -1n }],
        ]);
      },
      initialize: async (groupId, values) => {
        assert.equal(groupId, 'group');
        initialized = values;
        return values.map(({ topicId, partition }) => ({ topicId, partition, errorCode: 0 }));
      },
    }, 'group', partitions);
    if (strategy.startsWith('by_duration:')) {
      assert.ok(timestamp >= expected && timestamp < expected + 5_000n);
    } else {
      assert.equal(timestamp, expected);
    }
    assert.deepEqual(initialized, [{ ...partitions[0], startOffset: 42n }]);
    assert.deepEqual(results.map(({ errorCode }) => errorCode), [0, 5, 15]);
  }
});
