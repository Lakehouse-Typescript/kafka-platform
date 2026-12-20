import assert from 'node:assert/strict';
import test from 'node:test';
import { KafkaClient } from '../dist/client/kafka-client.js';

test('admin groups forward calls to the corresponding client operations', async (t) => {
  const client = new KafkaClient({ brokers: ['broker-a:9092'] });
  t.after(() => client.disconnect());
  const groups = {
    topics: ['fetchOffsetBounds', 'fetchOffsetsAtTimestamp', 'listOffsets', 'describeTopicPartitions',
      'describeProducers', 'describeLogDirs', 'alterReplicaLogDirs', 'electLeaders', 'alterPartitionReassignments',
      'listPartitionReassignments', 'deleteRecords', 'createTopics', 'createPartitions', 'deleteTopics'],
    transactions: ['describeTransactions', 'listTransactions', ['abortTransaction', 'abortAdminTransaction'],
      'forceTerminateTransaction'],
    cluster: ['describeMetadataQuorum', 'describeFeatures', 'addRaftVoter', 'removeRaftVoter', 'unregisterBroker',
      'registerController', 'unregisterController', 'describeCluster', 'updateFeatures', 'updateFeaturesWithResults'],
    quotas: ['describeClientQuotas', 'alterClientQuotas'],
    groups: ['listGroups', 'consumerGroupHeartbeat', 'shareGroupHeartbeat', 'streamsGroupHeartbeat',
      'streamsGroupTopologyDescriptionUpdate', 'describeShareGroups', 'describeShareGroupOffsets',
      'alterShareGroupOffsets', 'deleteShareGroupOffsets', 'describeGroups', 'describeConsumerGroups',
      'describeStreamsGroups', 'deleteGroups', 'removeMembersFromConsumerGroup', 'deleteShareGroups',
      'deleteOffsets', ['fetchOffsets', 'fetchGroupOffsets'], ['alterOffsets', 'alterGroupOffsets']],
    configs: ['listConfigResources', 'describeConfigs', 'incrementalAlterConfigs', 'alterConfigs'],
    telemetry: [['getSubscriptions', 'getTelemetrySubscriptions'], ['push', 'pushTelemetry']],
  };
  const request = { marker: 'request' };
  for (const [group, operations] of Object.entries(groups)) {
    assert.ok(Object.isFrozen(client.admin[group]));
    for (const operation of operations) {
      const [publicName, clientName] = Array.isArray(operation) ? operation : [operation, operation];
      const result = { group, publicName };
      let received;
      client[clientName] = function (...args) {
        assert.equal(this, client);
        received = args;
        return result;
      };
      let args = [request];
      if (publicName === 'fetchOffsetsAtTimestamp') {args = ['orders', 123n];}
      if (publicName === 'describeMetadataQuorum') {args = [];}
      assert.equal(client.admin[group][publicName](...args), result);
      assert.deepEqual(received, args);
    }
  }
  let defaults;
  client.listGroups = (options) => {defaults = options;};
  client.admin.groups.listGroups();
  assert.deepEqual(defaults, {});
});
