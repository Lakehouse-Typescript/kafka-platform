import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { mkdtemp, rm } from 'node:fs/promises';
import { createServer } from 'node:net';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { KafkaClient } from '../../dist/client/kafka-client.js';
import { encodeFindCoordinatorRequestV0, findCoordinatorApiKey } from '../../dist/protocol/consumer.js';
import { decodeRecordSetWithPosition } from '../../dist/protocol/record-batch.js';
import { formatKafkaStorage, generateKafkaUuid } from '../../dist/storage/storage-format.js';
import { controllerTestTls } from '../fixtures/controller-tls.mjs';
import { createTestBrokerServer } from '../fixtures/broker-test-harness.mjs';

async function reservePorts(count) {
  const listeners = Array.from({ length: count }, () => createServer());
  try {
    const ports = await Promise.all(listeners.map(async (listener) => {
      await new Promise((resolve, reject) => {
        listener.once('error', reject);
        listener.listen(0, '127.0.0.1', resolve);
      });
      const address = listener.address();
      assert.ok(address && typeof address !== 'string');
      return address.port;
    }));
    return ports;
  } finally {
    await Promise.all(listeners.map(async (listener) => {
      if (listener.listening) {
        await new Promise((resolve, reject) => listener.close((error) => error ? reject(error) : resolve()));
      }
    }));
  }
}

async function waitForValue(read, description, timeoutMs = 20_000) {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    const value = await read();
    if (value !== undefined && value !== null) {
      return value;
    }
    await new Promise((resolve) => setTimeout(resolve, 100));
  }
  assert.fail(`Timed out waiting for ${description}`);
}

test('three brokers replicate acks=all writes and reassign a stopped leader', {
  timeout: 480_000,
}, async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-multi-broker-'));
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
  const brokerAddresses = nodes.map(({ nodeId, brokerPort }) => ({
    nodeId,
    host: '127.0.0.1',
    port: brokerPort,
  }));
  const clusterId = generateKafkaUuid();
  const servers = [];
  const client = new KafkaClient({
    brokers: nodes.map(({ brokerPort }) => `127.0.0.1:${brokerPort}`),
    requestTimeoutMs: 30_000,
  });
  const transactionalClient = new KafkaClient({
    brokers: nodes.map(({ brokerPort }) => `127.0.0.1:${brokerPort}`),
    requestTimeoutMs: 30_000,
    transactionalId: `multi-broker-${randomUUID().replaceAll('-', '')}`,
  });
  const chaosProducers = Array.from({ length: 8 }, () => new KafkaClient({
    brokers: nodes.map(({ brokerPort }) => `127.0.0.1:${brokerPort}`),
    requestTimeoutMs: 10_000,
    deliveryTimeoutMs: 30_000,
    idempotent: true,
  }));

  t.after(async () => {
    client.disconnect();
    transactionalClient.disconnect();
    for (const producer of chaosProducers) {
      producer.disconnect();
    }
    await Promise.all(servers.map((server) => server.close().catch(() => undefined)));
    await rm(root, { recursive: true, force: true });
  });

  for (const node of nodes) {
    await formatKafkaStorage({
      logDirectory: node.directory,
      clusterId,
      nodeId: node.nodeId,
      controllerEndpoint: { name: 'CONTROLLER', host: '127.0.0.1', port: node.controllerPort },
      controllerVoters: voters,
    });
    servers.push(createTestBrokerServer({
      nodeId: node.nodeId,
      host: '127.0.0.1',
      controllerBindHost: '127.0.0.1',
      port: node.brokerPort,
      logDirectory: node.directory,
      brokers: brokerAddresses,
      minInSyncReplicas: 2,
      offsetsTopicPartitions: 3,
      transactionStateTopicPartitions: 3,
      controllerTls: controllerTestTls,
    }));
  }

  await Promise.all(servers.slice(0, 2).map((server) => server.start()));
  await servers[2].start();

  const topic = `replicated-${randomUUID().replaceAll('-', '')}`;
  const created = await client.createTopics({
    topics: [{ name: topic, numPartitions: 1, replicationFactor: 3 }],
    timeoutMs: 30_000,
  });
  assert.equal(created.topics[0]?.errorCode, 0);

  const initialPartition = await waitForValue(() => {
    const states = servers.map((server) => ({
      metadata: server.logManager?.getTopicPartitionMetadata(topic)[0],
      localLog: server.logManager?.getTopic(topic)?.[0],
    }));
    const leaderId = states[0]?.metadata?.leaderId;
    return leaderId !== undefined && leaderId >= 0 && states.every(({ metadata, localLog }) =>
      metadata?.leaderId === leaderId && metadata.isr.length === 3 && localLog !== undefined)
      ? states[0]?.metadata
      : undefined;
  }, 'all three replicas to open', 60_000).catch((cause) => {
    const state = servers.map((server, index) => ({
      nodeId: nodes[index]?.nodeId,
      controllerLeaderId: server.controller?.leaderId,
      controllerEpoch: server.controller?.epoch,
      hasCurrentMetadataLeader: server.controller?.hasCurrentMetadataLeader,
      metadataLogHighWatermark: server.logManager?.metadataLogHighWatermark.toString(),
      metadataLogEndOffset: server.logManager?.metadataLogEndOffset.toString(),
      partition: server.logManager?.getTopicPartitionMetadata(topic)[0],
      hasLocalLog: server.logManager?.getTopic(topic)?.[0] !== undefined,
    }));
    throw new Error(`${cause.message}; broker state=${JSON.stringify(state)}`, { cause });
  });

  const produced = await client.send({
    topic,
    messages: [{ key: 'replication-check', value: 'present-on-all-three-brokers' }],
    acks: -1,
    timeoutMs: 30_000,
  });
  assert.deepEqual(produced.map(({ partition, baseOffset }) => [partition, baseOffset]), [[0, 0n]]);

  const replicas = servers.map((server, index) => {
    const log = server.logManager?.getTopic(topic)?.[0];
    return {
      nodeId: nodes[index].nodeId,
      leaderId: server.logManager?.getTopicPartitionMetadata(topic)?.[0]?.leaderId,
      logEndOffset: log?.logEndOffset,
      highWatermark: log?.highWatermark,
    };
  });
  assert.deepEqual(replicas.map(({ nodeId, logEndOffset }) => [nodeId, logEndOffset]), [
    [1, 1n], [2, 1n], [3, 1n],
  ]);
  const partitionLeader = replicas.find(({ nodeId, leaderId }) => nodeId === leaderId);
  assert.ok(partitionLeader);
  const partitionLeaderId = partitionLeader.nodeId;
  assert.equal(partitionLeaderId, initialPartition.leaderId);
  assert.equal(partitionLeader.highWatermark, 1n);

  const transactionTopic = `transactional-${randomUUID().replaceAll('-', '')}`;
  const transactionTopicCreated = await client.createTopics({
    topics: [{ name: transactionTopic, numPartitions: 3, replicationFactor: 3 }],
    timeoutMs: 30_000,
  });
  assert.equal(transactionTopicCreated.topics[0]?.errorCode, 0);
  await client.fetchMetadata([transactionTopic]);
  await waitForValue(() => {
    const metadata = servers[0]?.logManager?.getTopicPartitionMetadata(transactionTopic);
    const everyReplicaReady = servers.every((server) => {
      const localLogs = server.logManager?.getTopic(transactionTopic);
      const localMetadata = server.logManager?.getTopicPartitionMetadata(transactionTopic);
      return localLogs?.length === 3 && localLogs.every((log) => log !== undefined) &&
        localMetadata?.length === 3 && localMetadata.every((partition, index) =>
          partition.leaderId === metadata?.[index]?.leaderId &&
          partition.leaderEpoch === metadata?.[index]?.leaderEpoch && partition.isr.length === 3);
    });
    return metadata?.length === 3 && new Set(metadata.map(({ leaderId }) => leaderId)).size >= 2 &&
      metadata.every(({ isr }) => isr.length === 3) && everyReplicaReady
      ? metadata
      : undefined;
  }, 'transaction partitions to have leaders on multiple brokers and open replicas', 60_000);
  let nextCoordinatorLookupAt = 0;
  await waitForValue(async () => {
    const partitions = servers.map((server) => server.logManager?.getTopicPartitionMetadata('__consumer_offsets'));
    const first = partitions[0];
    if (first?.length === 3 && new Set(first.map(({ leaderId }) => leaderId)).size >= 2 &&
      partitions.every((current) => current?.length === 3 && current.every((partition, index) =>
        partition.leaderId === first[index]?.leaderId && partition.isr.length === 3))) {
      return partitions;
    }
    if (Date.now() >= nextCoordinatorLookupAt) {
      nextCoordinatorLookupAt = Date.now() + 1_000;
      await client.requestBootstrapBroker(findCoordinatorApiKey, { minimum: 0, maximum: 0 },
        encodeFindCoordinatorRequestV0('transactional-progress'));
    }
    return undefined;
  }, 'consumer offsets partitions to be ready on all brokers', 60_000);
  const transactionalProgressGroupId = 'transactional-progress';
  const transactionProgressCoordinator = servers[0].findGroupCoordinator(transactionalProgressGroupId);
  const transactionalVisibilityGroupId = Array.from({ length: 100 }, (_, index) =>
    index === 0 ? 'transactional-visibility' : `transactional-visibility-${index}`)
    .find((groupId) => {
      const coordinator = servers[0].findGroupCoordinator(groupId);
      return coordinator.errorCode === 0 &&
        coordinator.broker.nodeId !== transactionProgressCoordinator.broker.nodeId;
    });
  assert.ok(transactionalVisibilityGroupId, 'expected a group ID routed to a different broker');
  const visibilityCoordinator = servers[0].findGroupCoordinator(transactionalVisibilityGroupId);
  assert.equal(transactionProgressCoordinator.errorCode, 0);
  assert.equal(visibilityCoordinator.errorCode, 0);
  assert.notEqual(transactionProgressCoordinator.broker.nodeId, visibilityCoordinator.broker.nodeId);

  await transactionalClient.connect();
  transactionalClient.beginTransaction();
  await transactionalClient.send({
    topic: transactionTopic,
    messages: [
      { key: 'committed-zero', value: 'visible-zero', partition: 0 },
      { key: 'committed-one', value: 'visible-one', partition: 1 },
    ],
    acks: -1,
    timeoutMs: 30_000,
  });
  await transactionalClient.sendOffsetsToTransaction('transactional-progress', [{
    topic: transactionTopic,
    partition: 0,
    offset: 1n,
  }]);
  await transactionalClient.commitTransaction();

  transactionalClient.beginTransaction();
  await transactionalClient.send({
    topic: transactionTopic,
    messages: [{ key: 'aborted-two', value: 'hidden-two', partition: 2 }],
    acks: -1,
    timeoutMs: 30_000,
  });
  await transactionalClient.abortTransaction();

  await waitForValue(() => {
    const replicas = servers.map((server) => server.logManager?.getTopic(transactionTopic));
    return replicas.every((partitions) => partitions?.length === 3 &&
      partitions.every((log) => log?.logEndOffset === 2n && log.highWatermark === 2n))
      ? replicas
      : undefined;
  }, 'committed and aborted transaction markers to reach all replicas', 60_000);

  const offsetConsumer = client.consumer({
    groupId: transactionalProgressGroupId,
    groupProtocol: 'consumer',
    autoOffsetReset: 'earliest',
    isolationLevel: 'read_committed',
  });
  offsetConsumer.subscribe([transactionTopic]);
  const afterTransactionalOffset = await offsetConsumer.poll();
  assert.deepEqual(afterTransactionalOffset.map(({ partition, value }) => ({
    partition,
    value: Buffer.from(value ?? []).toString('utf8'),
  })).sort((left, right) => left.partition - right.partition), [
    { partition: 1, value: 'visible-one' },
  ]);
  await offsetConsumer.close();

  const committedConsumer = client.consumer({
    groupId: transactionalVisibilityGroupId,
    groupProtocol: 'consumer',
    autoOffsetReset: 'earliest',
    isolationLevel: 'read_committed',
  });
  committedConsumer.subscribe([transactionTopic]);
  const committedRecords = await committedConsumer.poll();
  assert.deepEqual(committedRecords.map(({ partition, value }) => ({
    partition,
    value: Buffer.from(value ?? []).toString('utf8'),
  })).sort((left, right) => left.partition - right.partition), [
    { partition: 0, value: 'visible-zero' },
    { partition: 1, value: 'visible-one' },
  ]);
  await committedConsumer.close();

  const parallelValues = ['parallel-zero', 'parallel-one', 'parallel-two'];
  const parallelWrites = await client.send({
    topic: transactionTopic,
    messages: parallelValues.map((value, partition) => ({ partition, value })),
    acks: -1,
    timeoutMs: 30_000,
  });
  assert.deepEqual(parallelWrites.map(({ partition }) => partition), [0, 1, 2]);
  for (const server of servers) {
    for (const { partition, baseOffset } of parallelWrites) {
      assert.equal(typeof baseOffset, 'bigint');
      const log = server.logManager?.getTopic(transactionTopic)?.[partition];
      assert.ok(log);
      const fetched = await log.fetch(baseOffset, 10_000_000);
      const record = decodeRecordSetWithPosition(fetched.records ?? new Uint8Array()).records
        .find(({ offset }) => offset === baseOffset);
      assert.equal(Buffer.from(record?.value ?? []).toString(), parallelValues[partition]);
    }
  }

  const stoppedServerIndex = nodes.findIndex(({ nodeId }) => nodeId === partitionLeaderId);
  const stoppedServer = servers[stoppedServerIndex];
  assert.ok(stoppedServer);

  const acknowledgedChaosRecords = [];
  const recordChaosAcknowledgement = (value) => {
    acknowledgedChaosRecords.push({ value, acknowledgedAt: Date.now() });
  };
  await Promise.all(chaosProducers.map(async (producer, producerIndex) => {
    const value = `leader-shutdown-${producerIndex}-baseline`;
    await producer.send({
      topic,
      messages: [{ key: value, value }],
      acks: -1,
      timeoutMs: 10_000,
    });
    recordChaosAcknowledgement(value);
  }));

  let produceChaosTraffic = true;
  let produceRequestsInFlight = 0;
  const chaosProducerTasks = chaosProducers.map(async (producer, producerIndex) => {
    let sequence = 0;
    while (produceChaosTraffic) {
      const value = `leader-shutdown-${producerIndex}-${sequence}`;
      sequence += 1;
      produceRequestsInFlight += 1;
      try {
        await producer.send({
          topic,
          messages: [{ key: value, value }],
          acks: -1,
          timeoutMs: 10_000,
        });
        recordChaosAcknowledgement(value);
      } catch {
        await new Promise((resolve) => setTimeout(resolve, 10));
        continue;
      } finally {
        produceRequestsInFlight -= 1;
      }
      await new Promise((resolve) => setTimeout(resolve, 10));
    }
  });

  await waitForValue(() => produceRequestsInFlight > 0 ? produceRequestsInFlight : undefined,
    'idempotent Produce requests to be in flight before leader shutdown');
  assert.ok(produceRequestsInFlight > 0,
    'leader shutdown should overlap at least one idempotent Produce request');
  await stoppedServer.close();
  const stoppedAt = Date.now();

  const activeNodes = nodes.filter(({ nodeId }) => nodeId !== partitionLeaderId);
  const activeServers = servers.filter((_server, index) => index !== stoppedServerIndex);
  const movedMetadata = await waitForValue(() => {
    for (const server of activeServers) {
      const partition = server.logManager?.getTopicPartitionMetadata(topic)[0];
      if (partition && partition.leaderId >= 0 && partition.leaderId !== partitionLeaderId &&
        partition.isr.length === 2 && !partition.isr.includes(partitionLeaderId)) {
        return partition;
      }
    }
    return undefined;
  }, 'partition leadership to move to a surviving broker').catch((cause) => {
    const diagnostic = servers.map((server, index) => {
      const controller = server.controller;
      const partition = server.logManager?.getTopicPartitionMetadata(topic)[0];
      const registration = server.logManager?.getBrokerRegistration(partitionLeaderId);
      return {
        nodeId: nodes[index]?.nodeId,
        controllerLeaderId: controller?.leaderId,
        controllerStopped: controller?.stopped,
        hasCurrentMetadataLeader: controller?.hasCurrentMetadataLeader,
        partitionLeadershipTask: Boolean(controller?.partitionLeadershipTask),
        partitionLeadershipTimer: Boolean(controller?.partitionLeadershipTimer),
        voterContactAgesMs: controller?.voterLastContactAt
          ? [...controller.voterLastContactAt].map(([nodeId, at]) => [nodeId, Date.now() - at])
          : [],
        replicaFetchOffsets: controller?.replicaFetchOffsets
          ? [...controller.replicaFetchOffsets].map(([nodeId, offset]) => [nodeId, offset.toString()])
          : [],
        metadataLogEndOffset: server.logManager?.metadataLogEndOffset.toString(),
        metadataLogHighWatermark: server.logManager?.metadataLogHighWatermark.toString(),
        partition,
        stoppedBroker: registration && {
          fenced: registration.fenced,
          inControlledShutdown: registration.inControlledShutdown,
        },
      };
    });
    throw new Error(`${cause.message}; diagnostic=${JSON.stringify(diagnostic)}`, { cause });
  }).finally(async () => {
    produceChaosTraffic = false;
    await Promise.allSettled(chaosProducerTasks);
  });
  assert.ok(activeNodes.some(({ nodeId }) => nodeId === movedMetadata.leaderId));

  const recoveredChaosRecords = await Promise.all(chaosProducers.map(async (producer, producerIndex) => {
    const value = `leader-shutdown-${producerIndex}-recovered`;
    await producer.send({
      topic,
      messages: [{ key: value, value }],
      acks: -1,
      timeoutMs: 10_000,
    });
    recordChaosAcknowledgement(value);
    return value;
  }));
  assert.ok(acknowledgedChaosRecords.some(({ acknowledgedAt }) => acknowledgedAt >= stoppedAt),
    'at least one write should be acknowledged after the original leader shuts down');

  const failedOverProduce = await client.send({
    topic,
    messages: [{ key: 'failover-check', value: 'written-after-leader-shutdown' }],
    acks: -1,
    timeoutMs: 30_000,
  });
  assert.equal(failedOverProduce.length, 1);
  assert.equal(failedOverProduce[0]?.partition, 0);
  assert.equal(typeof failedOverProduce[0]?.baseOffset, 'bigint');
  const expectedEndOffset = failedOverProduce[0].baseOffset + 1n;

  const recoveredReplicas = await waitForValue(() => {
    const current = activeServers.map((server, index) => {
      const nodeId = activeNodes[index]?.nodeId;
      const log = server.logManager?.getTopic(topic)?.[0];
      const partition = server.logManager?.getTopicPartitionMetadata(topic)[0];
      return { nodeId, logEndOffset: log?.logEndOffset, highWatermark: log?.highWatermark, partition };
    });
    return current.every(({ logEndOffset, highWatermark, partition }) =>
      logEndOffset === expectedEndOffset && highWatermark === expectedEndOffset &&
      partition?.leaderId === movedMetadata.leaderId &&
      partition.isr.length === 2 && !partition.isr.includes(partitionLeaderId))
      ? current
      : undefined;
  }, 'the failover write to reach both surviving replicas');
  assert.deepEqual(recoveredReplicas.map(({ nodeId, logEndOffset, highWatermark }) => [
    nodeId, logEndOffset, highWatermark,
  ]), activeNodes.map(({ nodeId }) => [nodeId, expectedEndOffset, expectedEndOffset]));

  const acknowledgedValues = acknowledgedChaosRecords.map(({ value }) => value);
  assert.equal(new Set(acknowledgedValues).size, acknowledgedValues.length);
  for (const server of activeServers) {
    const log = server.logManager?.getTopic(topic)?.[0];
    assert.ok(log);
    const fetched = await log.fetch(0n, 10_000_000);
    const valueCounts = new Map();
    for (const { value } of decodeRecordSetWithPosition(fetched.records ?? Buffer.alloc(0)).records) {
      const text = Buffer.from(value ?? []).toString('utf8');
      if (text.startsWith('leader-shutdown-')) {
        valueCounts.set(text, (valueCounts.get(text) ?? 0) + 1);
      }
    }
    for (const value of acknowledgedValues) {
      assert.equal(valueCounts.get(value), 1,
        `acknowledged record ${value} should appear exactly once on broker ${server.nodeId}`);
    }
    for (const value of recoveredChaosRecords) {
      assert.equal(valueCounts.get(value), 1,
        `post-failover record ${value} should appear exactly once on broker ${server.nodeId}`);
    }
  }

  const recoveredNode = nodes[stoppedServerIndex];
  assert.ok(recoveredNode);
  const recoveredServer = createTestBrokerServer({
    nodeId: recoveredNode.nodeId,
    host: '127.0.0.1',
    controllerBindHost: '127.0.0.1',
    port: recoveredNode.brokerPort,
    logDirectory: recoveredNode.directory,
    brokers: brokerAddresses,
    minInSyncReplicas: 2,
    offsetsTopicPartitions: 3,
    transactionStateTopicPartitions: 3,
    controllerTls: controllerTestTls,
  });
  servers[stoppedServerIndex] = recoveredServer;

  const rejoinProducer = chaosProducers[0];
  assert.ok(rejoinProducer);
  const rejoinValues = [];
  const rejoinErrors = new Map();
  const rejoinDiagnostics = () => servers.map((server) => {
    const manager = server.logManager;
    const tracker = server.replicaProgressTracker;
    const key = `${manager?.getTopicId(topic)}\0` + '0';
    return {
      nodeId: server.nodeId,
      partition: manager?.getTopicPartitionMetadata(topic)[0],
      endOffset: manager?.getTopic(topic)?.[0]?.logEndOffset,
      highWatermark: manager?.getTopic(topic)?.[0]?.highWatermark,
      controllerLeader: server.controller?.leaderId,
      brokerEpoch: server.brokerEpochValue,
      registrations: nodes.map(({ nodeId }) => {
        const registration = manager?.getBrokerRegistration(nodeId);
        return registration && { nodeId, epoch: registration.brokerEpoch, fenced: registration.fenced,
          inControlledShutdown: registration.inControlledShutdown };
      }),
      fetchOffsets: [...(tracker?.replicaFetchOffsets.get(key) ?? [])],
      fetchEpochs: [...(tracker?.replicaFetchBrokerEpochs.get(key) ?? [])],
      caughtUp: [...(tracker?.replicaLastCaughtUpTimes.get(key) ?? [])],
      contacts: [...(tracker?.replicaFetchContactTimes.get(key) ?? [])],
    };
  });
  const rejoinFailure = (cause) => new Error(`${cause.message}; writes=${rejoinValues.length}; ` +
    `errors=${JSON.stringify([...rejoinErrors])}; brokers=${JSON.stringify(rejoinDiagnostics(), (_, value) =>
      typeof value === 'bigint' ? value.toString() : value)}`, { cause });
  let produceRejoinTraffic = true;
  const rejoinTrafficTask = (async () => {
    let sequence = 0;
    while (produceRejoinTraffic) {
      const value = `follower-rejoin-${sequence}`;
      sequence += 1;
      try {
        await rejoinProducer.send({
          topic,
          messages: [{ key: value, value }],
          acks: -1,
          timeoutMs: 10_000,
        });
        rejoinValues.push(value);
      } catch (cause) {
        const description = `${cause.name}: ${cause.message}`;
        rejoinErrors.set(description, (rejoinErrors.get(description) ?? 0) + 1);
        await new Promise((resolve) => setTimeout(resolve, 20));
      }
      await new Promise((resolve) => setTimeout(resolve, 10));
    }
  })();

  try {
    await recoveredServer.start();
    await waitForValue(() => {
      const states = servers.map((server) => server.logManager?.getTopicPartitionMetadata(topic)[0]);
      return states.every((partition) => partition?.isr.length === 3 &&
        nodes.every(({ nodeId }) => partition.isr.includes(nodeId)))
        ? states
        : undefined;
    }, 'the recovered follower to rejoin ISR during steady writes', 60_000).catch((cause) => {
      throw rejoinFailure(cause);
    });
    assert.ok(rejoinValues.length > 0, 'writes should continue while the recovered follower rejoins');

    const targetCount = rejoinValues.length + 3;
    await waitForValue(() => rejoinValues.length >= targetCount ? rejoinValues.length : undefined,
      'steady writes to continue after the follower rejoins', 100_000).catch((cause) => {
      throw rejoinFailure(cause);
    });
  } finally {
    produceRejoinTraffic = false;
    await rejoinTrafficTask;
  }

  const finalReplicas = await waitForValue(() => {
    const replicas = servers.map((server) => ({
      nodeId: server.nodeId,
      log: server.logManager?.getTopic(topic)?.[0],
      partition: server.logManager?.getTopicPartitionMetadata(topic)[0],
    }));
    const endOffset = replicas[0]?.log?.logEndOffset;
    return endOffset !== undefined && replicas.every(({ log, partition }) =>
      log?.logEndOffset === endOffset && log.highWatermark === endOffset &&
      partition?.isr.length === 3 && nodes.every(({ nodeId }) => partition.isr.includes(nodeId)))
      ? replicas
      : undefined;
  }, 'all replicas to commit the writes sent during follower rejoin');
  for (const { nodeId, log } of finalReplicas) {
    assert.ok(log);
    const fetched = await log.fetch(0n, 10_000_000);
    const valueCounts = new Map();
    for (const { value } of decodeRecordSetWithPosition(fetched.records ?? Buffer.alloc(0)).records) {
      const text = Buffer.from(value ?? []).toString('utf8');
      if (rejoinValues.includes(text)) {
        valueCounts.set(text, (valueCounts.get(text) ?? 0) + 1);
      }
    }
    for (const value of rejoinValues) {
      assert.equal(valueCounts.get(value), 1,
        `rejoin write ${value} should appear exactly once on broker ${nodeId}`);
    }
  }
});
