import assert from 'node:assert/strict';
import test from 'node:test';
import {
  computeConsumerGroupMetadataHash,
  computeGroupMetadataHash,
} from '../dist/broker/group-metadata-hash.js';

function fixture() {
  const ids = new Map([
    ['orders', '00112233-4455-6677-8899-aabbccddeeff'],
    ['orders-archive', 'ABEiM0RVZneImaq7zN3u_w'],
    ['payments', 'AAECAwQFBgcICQoLDA0ODw'],
  ]);
  const partitions = new Map([
    ['orders', [{ partition: 1, replicas: [2, 1] }, { partition: 0, replicas: [1, 3] }]],
    ['orders-archive', [{ partition: 0, replicas: [2] }]],
    ['payments', [{ partition: 0, replicas: [1] }]],
  ]);
  const brokers = new Map([[1, { rack: 'east' }], [2, { rack: 'west' }]]);
  const manager = {
    getTopicId: (name) => ids.get(name),
    getTopicPartitionMetadata: (name) => partitions.get(name) ?? [],
    getBrokerRegistration: (id) => brokers.get(id),
    listTopics: () => [...ids.keys()].map((name) => ({ name })),
  };
  return { ids, partitions, brokers, manager };
}

test('group metadata hashes are stable across input order and UUID representations', () => {
  const { ids, partitions, brokers, manager } = fixture();
  const hash = (names, racks = false) => computeGroupMetadataHash(names, manager, racks);
  assert.equal(hash(['missing']), 0n);
  const original = hash(['orders', 'payments']);
  const rackAware = hash(['orders', 'payments'], true);
  assert.notEqual(original, 0n);
  assert.notEqual(rackAware, original);
  assert.equal(hash(['payments', 'orders', 'orders', 'missing']), original);
  ids.set('orders', Buffer.from('00112233445566778899aabbccddeeff', 'hex').toString('base64url'));
  partitions.get('orders').reverse();
  partitions.get('orders')[1].replicas.reverse();
  assert.equal(hash(['orders', 'payments']), original);
  assert.equal(hash(['orders', 'payments'], true), rackAware);
  brokers.set(1, { rack: 'north' });
  assert.equal(hash(['orders', 'payments']), original);
  assert.notEqual(hash(['orders', 'payments'], true), rackAware);
  partitions.get('orders').push({ partition: 2, replicas: [2] });
  assert.notEqual(hash(['orders', 'payments']), original);
  ids.set('orders', 'invalid');
  const invalid = hash(['orders']);
  ids.set('orders', 'also-invalid');
  assert.equal(hash(['orders']), invalid);
});

test('consumer metadata hashes include resolved regex subscriptions and skip invalid patterns', () => {
  const { manager } = fixture();
  const group = { members: new Map([
    ['one', { metadata: { subscribedTopicNames: ['payments'], subscribedTopicRegex: 'orders.*' } }],
    ['two', { metadata: { subscribedTopicNames: ['payments'], subscribedTopicRegex: '[' } }],
  ]) };
  const expected = (names, racks = false) => computeGroupMetadataHash(names, manager, racks);
  assert.equal(computeConsumerGroupMetadataHash(group, manager), expected(['payments', 'orders', 'orders-archive']));
  assert.equal(computeConsumerGroupMetadataHash(group, manager, new Set(['orders', 'payments']), true),
    expected(['payments', 'orders'], true));
  assert.equal(computeConsumerGroupMetadataHash(group, manager, new Set()), expected(['payments']));
});
