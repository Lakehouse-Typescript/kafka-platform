import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { mkdtemp, rm } from 'node:fs/promises';
import { createServer } from 'node:net';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { KafkaClient } from '../../dist/client/kafka-client.js';
import { KafkaRaftPeerClient } from '../../dist/raft/peer-client.js';
import { clusterAuthorizationFailed, fencedLeaderEpoch, invalidRequest, notController, notLeaderOrFollower, staleBrokerEpoch } from '../../dist/protocol/error-codes.js';
import { decodeRemoteLogMetadataResponse } from '../../dist/protocol/remote-log-metadata.js';
import { KafkaFileSystemRemoteLogStorage } from '../../dist/storage/remote-log-storage.js';
import { formatKafkaStorage, generateKafkaUuid } from '../../dist/storage/storage-format.js';
import { controllerTestTls } from '../fixtures/controller-tls.mjs';
import { createTestBrokerServer } from '../fixtures/broker-test-harness.mjs';

async function reservePorts(count) {
  const listeners = Array.from({ length: count }, () => createServer());
  try {
    return await Promise.all(listeners.map(async (listener) => {
      await new Promise((resolve, reject) => {
        listener.once('error', reject);
        listener.listen(0, '127.0.0.1', resolve);
      });
      const address = listener.address();
      assert.ok(address && typeof address !== 'string');
      return address.port;
    }));
  } finally {
    await Promise.all(listeners.map((listener) => new Promise((resolve) => listener.close(resolve))));
  }
}

async function waitForValue(read, description, timeoutMs = 60_000) {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    const value = await read();
    if (value !== undefined && value !== null && value !== false) {
      return value;
    }
    await new Promise((resolve) => setTimeout(resolve, 100));
  }
  assert.fail(`Timed out waiting for ${description}`);
}

test('partition leaders tier segments through the metadata controller and resume after failover', {
  timeout: 360_000,
}, async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-tiered-cluster-'));
  const ports = await reservePorts(6);
  const nodes = [1, 2, 3].map((nodeId, index) => ({
    nodeId,
    directory: join(root, String(nodeId)),
    brokerPort: ports[index * 2],
    controllerPort: ports[index * 2 + 1],
    directoryId: generateKafkaUuid(),
  }));
  const voters = nodes.map(({ nodeId, controllerPort, directoryId }) => ({
    nodeId,
    directoryId,
    endpoints: [{ name: 'CONTROLLER', host: '127.0.0.1', port: controllerPort }],
    minSupportedKRaftVersion: 0,
    maxSupportedKRaftVersion: 1,
  }));
  const brokers = nodes.map(({ nodeId, brokerPort }) => ({ nodeId, host: '127.0.0.1', port: brokerPort }));
  const clusterId = generateKafkaUuid();
  const servers = [];
  const client = new KafkaClient({
    brokers: nodes.map(({ brokerPort }) => `127.0.0.1:${brokerPort}`),
    requestTimeoutMs: 30_000,
  });
  const storage = await KafkaFileSystemRemoteLogStorage.open({ rootDirectory: join(root, 'remote') });
  const closed = new Set();
  t.after(async () => {
    client.disconnect();
    await Promise.all(servers.filter((server) => !closed.has(server)).map((server) => server.close().catch(() => undefined)));
    await storage.close?.();
    await rm(root, { recursive: true, force: true });
  });

  async function createServer(node) {
    return createTestBrokerServer({
      nodeId: node.nodeId,
      host: '127.0.0.1',
      controllerBindHost: '127.0.0.1',
      port: node.brokerPort,
      logDirectory: node.directory,
      brokers,
      minInSyncReplicas: 2,
      offsetsTopicPartitions: 3,
      transactionStateTopicPartitions: 3,
      controllerTls: controllerTestTls,
      remoteLogStorageProvider: await KafkaFileSystemRemoteLogStorage.open({ rootDirectory: join(root, 'remote') }),
      logSegmentBytes: 1024 * 1024,
      logRetentionCheckIntervalMs: 500,
      logLocalRetentionMs: 0n,
      logRemoteCopyLagMs: 0n,
    });
  }

  for (const node of nodes) {
    await formatKafkaStorage({
      logDirectory: node.directory,
      clusterId,
      nodeId: node.nodeId,
      controllerEndpoint: { name: 'CONTROLLER', host: '127.0.0.1', port: node.controllerPort },
      controllerVoters: voters,
    });
    servers.push(await createServer(node));
  }
  const starts = await Promise.allSettled(servers.map((server) => server.start()));
  const startupErrors = starts.filter((result) => result.status === 'rejected').map((result) => result.reason);
  if (startupErrors.length > 0) {
    throw new AggregateError(startupErrors, 'The test cluster could not start');
  }
  await waitForValue(() => servers.every((server) =>
    server.logManager?.getTopicPartitionMetadata('__consumer_offsets').length === 3 &&
    server.logManager?.getTopicPartitionMetadata('__transaction_state').length === 3),
  'the configured internal topic partition counts');
  const controller = await waitForValue(() => servers.find((server) => server.controller?.isLeader &&
    server.controller.hasCurrentMetadataLeader), 'the metadata controller');
  const follower = servers.find((server) => server !== controller);
  const malformed = Uint8Array.of(0);
  assert.equal(decodeRemoteLogMetadataResponse(
    await controller.controller.handleRemoteLogMetadataRequest(malformed, false),
  ).errorCode, clusterAuthorizationFailed);
  assert.equal(decodeRemoteLogMetadataResponse(
    await controller.controller.handleRemoteLogMetadataRequest(malformed, true),
  ).errorCode, invalidRequest);
  assert.equal(decodeRemoteLogMetadataResponse(
    await follower.controller.handleRemoteLogMetadataRequest(malformed, true),
  ).errorCode, notController);
  const controllerId = controller.nodeId;
  const internalConfigs = await client.describeConfigs({ resources: [{
    resourceType: 4, resourceName: String(controllerId),
    configurationKeys: ['offsets.topic.num.partitions', 'transaction.state.log.num.partitions'],
  }] });
  assert.equal(internalConfigs.results[0]?.errorCode, 0);
  assert.deepEqual(internalConfigs.results[0]?.configs.map(({ value, readOnly }) => [value, readOnly]),
    [['3', true], ['3', true]]);
  const leaderId = nodes.find(({ nodeId }) => nodeId !== controllerId).nodeId;
  const topic = `tiered-${randomUUID().replaceAll('-', '')}`;
  const created = await client.createTopics({
    topics: [{
      name: topic,
      numPartitions: -1,
      replicationFactor: -1,
      assignments: [{ partitionIndex: 0, brokerIds: [leaderId, ...nodes.map(({ nodeId }) => nodeId).filter((id) => id !== leaderId)] }],
      configs: [{ name: 'remote.storage.enable', value: 'true' }],
    }],
    timeoutMs: 30_000,
  });
  assert.equal(created.topics[0]?.errorCode, 0);
  await waitForValue(() => servers.every((server) => {
    const partition = server.logManager?.getTopicPartitionMetadata(topic)[0];
    return partition?.leaderId === leaderId && partition.isr.length === 3 && server.logManager?.getTopic(topic)?.[0];
  }), 'three replicas with a non-controller partition leader');

  const first = 'a'.repeat(600_000);
  for (const value of [first, 'b'.repeat(600_000), 'c'.repeat(600_000)]) {
    const result = await client.send({ topic, messages: [{ value }], acks: -1, timeoutMs: 30_000 });
    assert.equal(result[0]?.partition, 0);
  }
  const leader = servers.find((server) => server.nodeId === leaderId);
  const topicId = leader.logManager.getTopicId(topic);
  const scope = { clusterId, topicId, partition: 0 };
  const stored = await waitForValue(async () => {
    const segments = await storage.listSegments(scope);
    const metadata = await leader.logManager.listRemoteLogSegments(scope);
    return segments.length >= 2 && metadata.filter((segment) => segment.state === 'COPY_SEGMENT_FINISHED').length >= 2 &&
      leader.logManager.getTopic(topic)[0].localLogStartOffset > 0n ? metadata : undefined;
  }, 'committed remote segments and local retention');

  for (const server of servers) {
    await waitForValue(async () => {
      const metadata = await server.logManager.listRemoteLogSegments(scope);
      return metadata.filter((segment) => segment.state === 'COPY_SEGMENT_FINISHED').length >= 2;
    }, `remote metadata on broker ${server.nodeId}`);
  }

  const consumer = client.consumer({ groupId: `tiered-${randomUUID()}`, autoOffsetReset: 'earliest' });
  consumer.subscribe([topic]);
  try {
    const records = await waitForValue(async () => {
      const polled = await consumer.poll();
      return polled.length > 0 ? polled : undefined;
    }, 'the first remote record');
    assert.equal(Buffer.from(records[0]?.value ?? []).toString(), first);
  } finally {
    await consumer.close();
  }

  const segment = stored.find((entry) => entry.state === 'COPY_SEGMENT_FINISHED');
  const registration = leader.logManager.getBrokerRegistration(leaderId);
  const partition = leader.logManager.getPartitionRecord(topicId, 0);
  const record = {
    type: 'remote-log-segment-update',
    clusterId,
    topicId,
    partition: 0,
    segmentId: segment.segmentId,
    brokerId: leaderId,
    eventTimestampMs: segment.eventTimestampMs,
    state: 'COPY_SEGMENT_FINISHED',
  };
  const peer = new KafkaRaftPeerClient({
    endpoint: controller.controller.leaderEndpoint,
    tls: controllerTestTls,
  });
  assert.equal((await peer.commitRemoteLogMetadata({
    brokerEpoch: registration.brokerEpoch + 1n, leaderEpoch: partition.leaderEpoch, record,
  })).errorCode, staleBrokerEpoch);
  assert.equal((await peer.commitRemoteLogMetadata({
    brokerEpoch: registration.brokerEpoch, leaderEpoch: partition.leaderEpoch + 1, record,
  })).errorCode, fencedLeaderEpoch);
  const otherId = nodes.find(({ nodeId }) => nodeId !== leaderId).nodeId;
  const otherRegistration = leader.logManager.getBrokerRegistration(otherId);
  assert.equal((await peer.commitRemoteLogMetadata({
    brokerEpoch: otherRegistration.brokerEpoch, leaderEpoch: partition.leaderEpoch,
    record: { ...record, brokerId: otherId },
  })).errorCode, notLeaderOrFollower);

  closed.add(controller);
  await controller.close();
  const replacementController = await waitForValue(() => servers.find((server) => !closed.has(server) &&
    server.controller?.isLeader && server.controller.hasCurrentMetadataLeader), 'a replacement metadata controller');
  assert.notEqual(replacementController.nodeId, controllerId);
  await waitForValue(() => servers.filter((server) => !closed.has(server)).every((server) =>
    server.logManager?.getTopicPartitionMetadata(topic)[0]?.isr.length === 2), 'the remaining replicas');

  const nextClient = new KafkaClient({
    brokers: nodes.filter(({ nodeId }) => nodeId !== controllerId).map(({ brokerPort }) => `127.0.0.1:${brokerPort}`),
    requestTimeoutMs: 30_000,
  });
  try {
    for (const value of ['d'.repeat(600_000), 'e'.repeat(600_000)]) {
      await nextClient.send({ topic, messages: [{ value }], acks: -1, timeoutMs: 30_000 });
    }
    await waitForValue(async () => {
      const segments = await leader.logManager.listRemoteLogSegments(scope);
      return segments.filter((entry) => entry.state === 'COPY_SEGMENT_FINISHED').length >= 3;
    }, 'an upload committed by the replacement controller');
  } finally {
    nextClient.disconnect();
  }

  const controllerIndex = servers.indexOf(controller);
  const restarted = await createServer(nodes[controllerIndex]);
  servers[controllerIndex] = restarted;
  await restarted.start();
  await waitForValue(() => servers.every((server) =>
    server.logManager?.getTopicPartitionMetadata(topic)[0]?.isr.length === 3), 'the restarted replica');

  closed.add(leader);
  await leader.close();
  const nextLeader = await waitForValue(() => servers.find((server) => !closed.has(server) &&
    server.logManager?.getTopicPartitionMetadata(topic)[0]?.leaderId === server.nodeId), 'a replacement partition leader');
  const failoverClient = new KafkaClient({
    brokers: nodes.filter(({ nodeId }) => nodeId !== leaderId).map(({ brokerPort }) => `127.0.0.1:${brokerPort}`),
    requestTimeoutMs: 30_000,
  });
  try {
    for (const value of ['f'.repeat(600_000), 'g'.repeat(600_000)]) {
      await failoverClient.send({ topic, messages: [{ value }], acks: -1, timeoutMs: 30_000 });
    }
    await waitForValue(async () => {
      const segments = await nextLeader.logManager.listRemoteLogSegments(scope);
      return segments.some((entry) => entry.state === 'COPY_SEGMENT_FINISHED' && entry.brokerId === nextLeader.nodeId);
    }, 'a segment uploaded by the replacement leader');
  } finally {
    failoverClient.disconnect();
  }
});
