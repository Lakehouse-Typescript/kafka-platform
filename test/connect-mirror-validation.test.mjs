import assert from 'node:assert/strict';
import test from 'node:test';
import {
  buildKafkaMirrorMaker2ConnectorRequests, createKafkaMirrorMaker2Flow, deleteKafkaMirrorMaker2Flow,
  getKafkaMirrorMaker2FlowStatus, pauseKafkaMirrorMaker2Flow,
} from '../dist/connect/mirror-maker.js';

const clusters = {
  source: { alias: 'east', bootstrapServers: ['east:9092'] },
  target: { alias: 'west', bootstrapServers: ['west:9092'] },
};
const flow = { sourceAlias: 'east', targetAlias: 'west',
  connectorNames: { source: 'source', checkpoint: 'checkpoint', heartbeat: 'heartbeat' } };

test('MirrorMaker validates cluster settings and connector overrides at the boundary', () => {
  const cases = [
    [{ ...clusters, source: null }, /source cluster settings/u],
    [{ ...clusters, target: [] }, /target cluster settings/u],
    [{ ...clusters, source: { ...clusters.source, alias: 'east\n' } }, /source cluster alias/u],
    [{ ...clusters, target: { ...clusters.target, bootstrapServers: [] } }, /target bootstrapServers/u],
    [{ ...clusters, source: { ...clusters.source, bootstrapServers: [42] } }, /source bootstrapServers/u],
    [{ ...clusters, source: { ...clusters.source, clientConfig: [] } }, /source clientConfig.*string map/u],
    [{ ...clusters, target: { ...clusters.target, adminConfig: { timeout: 5 } } }, /values must be strings/u],
    [{ ...clusters, source: { ...clusters.source, consumerConfig: { '': 'x' } } }, /key.*non-empty/u],
    [{ ...clusters, connectorConfigOverrides: null }, /connectorConfigOverrides must be an object/u],
    [{ ...clusters, connectorConfigOverrides: { heartbeat: [] } }, /heartbeat.*string map/u],
    [{ ...clusters, connectorConfigOverrides: { checkpoint: { 'tasks.max': '2' } } }, /cannot override tasks.max/u],
    [{ ...clusters, target: { ...clusters.target, clientConfig: { alias: 'other' } } }, /cluster settings/u],
    [{ ...clusters, replicationPolicySeparator: '\n' }, /replicationPolicySeparator/u],
    [{ ...clusters, replicationPolicyClass: ' ' }, /replication policy class/u],
    [{ ...clusters, replicationPolicyInternalTopicSeparatorEnabled: 'true' }, /must be a boolean/u],
  ];
  for (const [options, message] of cases) {
    assert.throws(() => buildKafkaMirrorMaker2ConnectorRequests(options), message);
  }
  for (const key of ['tasksMax', 'replicationFactor', 'offsetSyncsTopicReplicationFactor',
    'checkpointsTopicReplicationFactor', 'heartbeatsTopicReplicationFactor', 'topicRefreshIntervalSeconds',
    'groupRefreshIntervalSeconds', 'checkpointIntervalSeconds', 'heartbeatIntervalSeconds']) {
    assert.throws(() => buildKafkaMirrorMaker2ConnectorRequests({ ...clusters, [key]: 0 }), new RegExp(key, 'u'));
  }
  for (const key of ['emitOffsetSyncs', 'emitCheckpoints', 'emitHeartbeats', 'syncGroupOffsets',
    'syncTopicConfigs', 'syncTopicAcls']) {
    assert.throws(() => buildKafkaMirrorMaker2ConnectorRequests({ ...clusters, [key]: 'true' }), new RegExp(key, 'u'));
  }
  assert.throws(() => buildKafkaMirrorMaker2ConnectorRequests({
    ...clusters, emitOffsetSyncs: false, emitCheckpoints: false, syncGroupOffsets: true,
  }), /emitOffsetSyncs/u);
});

test('MirrorMaker validates flow references before calling the worker', async () => {
  const client = { async pauseConnector() {throw new Error('Unexpected worker call');} };
  for (const [reference, message] of [
    [null, /flow is required/u], [{ ...flow, targetAlias: 'east' }, /aliases must be different/u],
    [{ ...flow, connectorNames: null }, /connector names are required/u],
    [{ ...flow, connectorNames: { ...flow.connectorNames, heartbeat: 'source' } }, /names must be different/u],
  ]) {
    await assert.rejects(pauseKafkaMirrorMaker2Flow(client, reference), message);
    await assert.rejects(deleteKafkaMirrorMaker2Flow(client, reference), message);
  }
});

test('MirrorMaker rolls back created connectors after an aborted request', async () => {
  const controller = new AbortController();
  const failure = new Error('Worker stopped');
  const removed = [];
  await assert.rejects(createKafkaMirrorMaker2Flow({
    async createConnector(request) {
      if (request.name.endsWith('checkpoint')) {controller.abort(); throw failure;}
    },
    async deleteConnector(name, options) {removed.push([name, options]);},
  }, clusters, { signal: controller.signal }), (error) => error === failure);
  assert.deepEqual(removed, [['east-to-west.mirror-source', {}]]);
  await assert.rejects(getKafkaMirrorMaker2FlowStatus({
    async getConnectorStatus() {throw failure;},
  }, flow), (error) => error === failure);
});
