import assert from 'node:assert/strict';
import test from 'node:test';
import { createKafkaBrokerServerRuntime } from '../dist/broker/server-runtime.js';
import { KafkaProtocolError } from '../dist/errors.js';
import { coordinatorNotAvailable, invalidGroupId, invalidRequest } from '../dist/protocol/error-codes.js';

test('broker addresses use the requested listener and registered endpoints', () => {
  const registrations = new Map([[2, {
    rack: 'registered-rack', endpoints: [{ name: 'public', host: 'registered', port: 9192 }],
  }]]);
  const host = {
    nodeId: 1, interBrokerListenerName: 'INTERNAL',
    brokerListeners: [
      { name: 'INTERNAL', advertisedHost: 'local', bindPort: 9092 },
      { name: 'PUBLIC', advertisedHost: 'public-local', bindPort: 9094, advertisedPort: 9194 },
    ],
    brokers: [
      { nodeId: 1, host: 'unused', port: 1, rack: 'local-rack' },
      { nodeId: 2, host: 'fallback', port: 9093, listeners: [{ name: 'PUBLIC', host: 'configured', port: 9095 }] },
      { nodeId: 3, host: 'third', port: 9096, rack: 'third-rack' },
    ],
    brokerServerForListener: (name) => name === 'INTERNAL' ? { address: () => ({ port: 19092 }) } : undefined,
    logManager: { getBrokerRegistration: (id) => registrations.get(id) },
  };
  const runtime = createKafkaBrokerServerRuntime(host);
  assert.deepEqual(runtime.brokerAddresses(), [
    { nodeId: 1, host: 'local', port: 19092, rack: 'local-rack' },
    { nodeId: 2, host: 'fallback', port: 9093, rack: 'registered-rack' },
    { nodeId: 3, host: 'third', port: 9096, rack: 'third-rack' },
  ]);
  assert.deepEqual(runtime.brokerMetadata(' public '), [
    { nodeId: 1, host: 'public-local', port: 9194, rack: 'local-rack' },
    { nodeId: 2, host: 'registered', port: 9192, rack: 'registered-rack' },
  ]);
  registrations.delete(2);
  assert.equal(runtime.brokerAddresses('PUBLIC')[1].host, 'configured');
  assert.throws(() => runtime.brokerAddresses('missing'), KafkaProtocolError);
});

test('coordinator lookup reports missing partitions and unavailable leaders', () => {
  let partitions = [];
  const host = {
    nodeId: 1, interBrokerListenerName: 'INTERNAL',
    brokerListeners: [{ name: 'INTERNAL', advertisedHost: 'local', bindPort: 9092 }],
    brokers: [{ nodeId: 1, host: 'local', port: 9092 }, { nodeId: 2, host: 'remote', port: 9093 }],
    brokerServerForListener: () => undefined,
    groupCoordinator: { partitionForGroup: () => 0 },
    logManager: { getBrokerRegistration: () => undefined, getTopicPartitionMetadata: () => partitions },
  };
  const runtime = createKafkaBrokerServerRuntime(host);
  assert.equal(runtime.findGroupCoordinator('').errorCode, invalidGroupId);
  assert.equal(runtime.findTransactionCoordinator('').errorCode, invalidRequest);
  for (const missing of [[], [{ partition: 0, leaderId: -1 }], [{ partition: 0, leaderId: 3, leaderEpoch: 1 }]]) {
    partitions = missing;
    assert.equal(runtime.findGroupCoordinator('group').errorCode, coordinatorNotAvailable);
    assert.equal(runtime.findTransactionCoordinator('txn').errorCode, coordinatorNotAvailable);
  }
  partitions = [{ partition: 0, leaderId: 2, leaderEpoch: 1 }];
  assert.equal(runtime.findGroupCoordinator('group').broker.nodeId, 2);
  assert.equal(runtime.findTransactionCoordinator('txn').broker.nodeId, 2);
  partitions = [{ partition: 0, leaderId: 2 }];
  assert.equal(runtime.findTransactionCoordinator('txn').errorCode, coordinatorNotAvailable);
  host.brokers = [];
  assert.throws(() => runtime.findGroupCoordinator('group'), /no configured broker address/u);
  assert.throws(() => runtime.findTransactionCoordinator('txn'), /no configured broker address/u);
});
