import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { mkdtemp, rm } from 'node:fs/promises';
import { createServer } from 'node:net';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { KafkaClient } from '../../dist/client/kafka-client.js';
import { decodeRecordSetWithPosition } from '../../dist/protocol/record-batch.js';
import { formatKafkaStorage, generateKafkaUuid } from '../../dist/storage/storage-format.js';
import { controllerTestTls } from '../fixtures/controller-tls.mjs';
import { createTestBrokerServer } from '../fixtures/broker-test-harness.mjs';
import { installKafkaProduceFailureHook } from '../../dist/testing/index.js';

const partitionCount = 16;
const producerCount = 8;
const consumerCount = 4;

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

async function waitForValue(read, description, timeoutMs = 60_000) {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    try {
      const value = await read();
      if (value !== undefined && value !== null) {return value;}
    } catch {
      // Metadata and group requests can fail while brokers are changing state.
    }
    await new Promise((resolve) => setTimeout(resolve, 50));
  }
  assert.fail(`Timed out waiting for ${description}`);
}

function decodeValue(value) {
  return value === null ? '' : Buffer.from(value).toString('utf8');
}

test('eight idempotent producers and four consumers survive two leader bounces', {
  timeout: 480_000,
}, async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-producer-failover-'));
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
  const bootstrap = nodes.map(({ brokerPort }) => `127.0.0.1:${brokerPort}`);
  const clusterId = generateKafkaUuid();
  const groupId = `producer-failover-group-${randomUUID().replaceAll('-', '')}`;
  const servers = [];
  const clients = [];
  const producers = [];
  const consumers = [];
  const producerTasks = [];
  const consumerTasks = [];
  let produceTraffic = false;
  let consumeTraffic = false;
  const activeProduceByNode = new Map();
  const peakProduceByNode = new Map();
  const acknowledged = new Map();
  const consumerDeliveries = [];
  let producerSendFailures = 0;
  let consumerPollFailures = 0;
  let consumerCommitFailures = 0;

  const createBroker = (node) => createTestBrokerServer({
    nodeId: node.nodeId,
    host: '127.0.0.1',
    controllerBindHost: '127.0.0.1',
    port: node.brokerPort,
    logDirectory: node.directory,
    brokers: brokerAddresses,
    minInSyncReplicas: 2,
    controlledShutdownEnable: false,
    offsetsTopicPartitions: 3,
    transactionStateTopicPartitions: 3,
    controllerTls: controllerTestTls,
  });

  const admin = new KafkaClient({ brokers: bootstrap, clientId: 'producer-failover-admin', requestTimeoutMs: 10_000 });
  clients.push(admin);

  t.after(async () => {
    produceTraffic = false;
    consumeTraffic = false;
    await Promise.allSettled(consumers.map((consumer) => consumer.close()));
    await Promise.allSettled([...producerTasks, ...consumerTasks]);
    for (const client of clients) {client.disconnect();}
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
    servers.push(createBroker(node));
  }
  await Promise.all(servers.slice(0, 2).map((server) => server.start()));
  await servers[2].start();

  await admin.connect();
  const topic = `producer-failover-${randomUUID().replaceAll('-', '')}`;
  const created = await admin.createTopics({
    topics: [{ name: topic, numPartitions: partitionCount, replicationFactor: 3 }],
    timeoutMs: 30_000,
  });
  assert.equal(created.topics[0]?.errorCode, 0);

  const fullMetadata = await waitForValue(async () => {
    const metadata = await admin.fetchMetadata([topic]);
    const partitions = metadata.topics.find(({ name }) => name === topic)?.partitions ?? [];
    const localReady = servers.every((server) => {
      const localMetadata = server.logManager?.getTopicPartitionMetadata(topic);
      const localLogs = server.logManager?.getTopic(topic);
      return localMetadata?.length === partitionCount && localLogs?.length === partitionCount &&
        localMetadata.every((partition, index) => partition.leaderId >= 0 && partition.isr.length === 3 &&
          localLogs[index] !== undefined);
    });
    return partitions.length === partitionCount && partitions.every((partition) =>
      partition.leaderId >= 0 && partition.replicas.length === 3 && partition.inSyncReplicas.length === 3) && localReady
      ? metadata
      : undefined;
  }, 'all sixteen partitions to have three in-sync replicas');

  const controllerId = fullMetadata.controllerId;
  assert.ok(controllerId >= 0);
  const initialTarget = fullMetadata.topics.find(({ name }) => name === topic).partitions
    .find((partition) => partition.leaderId !== controllerId);
  assert.ok(initialTarget, 'expected a partition leader outside the active controller');
  const firstStoppedNodeId = initialTarget.leaderId;
  const firstStoppedNodeIndex = nodes.findIndex(({ nodeId }) => nodeId === firstStoppedNodeId);
  assert.ok(firstStoppedNodeIndex >= 0);

  for (let producerIndex = 0; producerIndex < producerCount; producerIndex += 1) {
    const producer = new KafkaClient({
      brokers: bootstrap,
      clientId: `failover-producer-${producerIndex}`,
      requestTimeoutMs: 5_000,
      deliveryTimeoutMs: 30_000,
      idempotent: true,
    });
    clients.push(producer);
    producers.push(producer);
    await producer.connect();
    const originalRequest = producer.requestToBrokerWithVersion.bind(producer);
    producer.requestToBrokerWithVersion = async (...args) => {
      const broker = args[0];
      const apiKey = args[1];
      if (apiKey === 0) {
        const active = (activeProduceByNode.get(broker.nodeId) ?? 0) + 1;
        activeProduceByNode.set(broker.nodeId, active);
        peakProduceByNode.set(broker.nodeId, Math.max(active, peakProduceByNode.get(broker.nodeId) ?? 0));
      }
      try {
        return await originalRequest(...args);
      } finally {
        if (apiKey === 0) {activeProduceByNode.set(broker.nodeId, activeProduceByNode.get(broker.nodeId) - 1);}
      }
    };
  }

  for (let consumerIndex = 0; consumerIndex < consumerCount; consumerIndex += 1) {
    const client = new KafkaClient({
      brokers: bootstrap,
      clientId: `failover-consumer-${consumerIndex}`,
      requestTimeoutMs: 5_000,
      connectionTimeoutMs: 2_000,
    });
    clients.push(client);
    await client.connect();
    const consumer = client.consumer({
      groupId,
      autoOffsetReset: 'earliest',
      fetchMaxWaitMs: 20,
      heartbeatIntervalMs: 100,
      sessionTimeoutMs: 10_000,
      partitionFetchMaxBytes: 4_096,
    });
    consumer.subscribe([topic]);
    consumers.push(consumer);
  }

  for (let producerIndex = 0; producerIndex < producers.length; producerIndex += 1) {
    const value = `baseline-${producerIndex}`;
    await producers[producerIndex].send({
      topic,
      messages: [{ key: value, value, partition: initialTarget.partitionIndex }],
      acks: -1,
      timeoutMs: 10_000,
    });
    acknowledged.set(value, { partition: initialTarget.partitionIndex });
  }

  const recordPolledDeliveries = async (consumerIndex, records) => {
    if (records.length === 0) {return;}
    for (const record of records) {
      consumerDeliveries.push({
        consumerIndex,
        partition: record.partition,
        offset: record.offset,
        value: decodeValue(record.value),
      });
    }
    try {
      await consumers[consumerIndex].commit();
    } catch {
      consumerCommitFailures += 1;
    }
  };

  await Promise.all(consumers.map(async (consumer, index) => {
    await recordPolledDeliveries(index, await consumer.poll());
  }));
  const initialAssignments = consumers.flatMap((consumer) => consumer.assignment.map(({ partition }) => partition));
  assert.equal(initialAssignments.length, partitionCount);
  assert.equal(new Set(initialAssignments).size, partitionCount);
  assert.ok(consumers.every((consumer) => consumer.assignment.length > 0));

  consumeTraffic = true;
  for (let consumerIndex = 0; consumerIndex < consumers.length; consumerIndex += 1) {
    consumerTasks.push((async () => {
      while (consumeTraffic) {
        try {
          await recordPolledDeliveries(consumerIndex, await consumers[consumerIndex].poll());
        } catch {
          consumerPollFailures += 1;
          await new Promise((resolve) => setTimeout(resolve, 10));
        }
      }
    })());
  }

  let forcedPartition = initialTarget.partitionIndex;
  produceTraffic = true;
  for (let producerIndex = 0; producerIndex < producers.length; producerIndex += 1) {
    producerTasks.push((async () => {
      let sequence = 0;
      while (produceTraffic) {
        const partition = forcedPartition ?? ((producerIndex * 3 + sequence) % partitionCount);
        const value = `producer-${producerIndex}-${sequence}`;
        sequence += 1;
        try {
          await producers[producerIndex].send({
            topic,
            messages: [{ key: value, value, partition }],
            acks: -1,
            timeoutMs: 10_000,
          });
          acknowledged.set(value, { partition });
        } catch {
          producerSendFailures += 1;
        }
        await new Promise((resolve) => setTimeout(resolve, 2));
      }
    })());
  }

  const waitForProduceRequest = async (nodeId, description) => waitForValue(
    () => (activeProduceByNode.get(nodeId) ?? 0) >= 2 ? activeProduceByNode.get(nodeId) : undefined,
    description,
    30_000,
  );
  await waitForProduceRequest(firstStoppedNodeId, 'producer requests to be in flight on the first leader');
  assert.ok(peakProduceByNode.get(firstStoppedNodeId) > 0);
  await servers[firstStoppedNodeIndex].close();

  const waitForMovedPartition = (partitionIndex, stoppedNodeId) => waitForValue(async () => {
    const metadata = await admin.fetchMetadata([topic]);
    const partition = metadata.topics.find(({ name }) => name === topic)?.partitions
      .find(({ partitionIndex: index }) => index === partitionIndex);
    return partition && partition.leaderId >= 0 && partition.leaderId !== stoppedNodeId &&
      partition.inSyncReplicas.length === 2 && !partition.inSyncReplicas.includes(stoppedNodeId)
      ? partition
      : undefined;
  }, `partition ${partitionIndex} to elect a leader after node ${stoppedNodeId} stops`);

  const movedFirst = await waitForMovedPartition(initialTarget.partitionIndex, firstStoppedNodeId);
  forcedPartition = undefined;
  const restartNode = async (nodeIndex) => {
    const replacement = createBroker(nodes[nodeIndex]);
    servers[nodeIndex] = replacement;
    await replacement.start();
  };
  await restartNode(firstStoppedNodeIndex);
  await waitForValue(async () => {
    const metadata = await admin.fetchMetadata([topic]);
    const partitions = metadata.topics.find(({ name }) => name === topic)?.partitions ?? [];
    return partitions.length === partitionCount && partitions.every((partition) => partition.inSyncReplicas.length === 3)
      ? metadata
      : undefined;
  }, 'all partitions to regain three in-sync replicas after the first restart');

  const secondMetadata = await admin.fetchMetadata([topic]);
  const secondTarget = secondMetadata.topics.find(({ name }) => name === topic).partitions
    .find((partition) => partition.leaderId !== controllerId && partition.leaderId !== firstStoppedNodeId);
  assert.ok(secondTarget, 'expected a second non-controller leader for the next bounce');
  const secondStoppedNodeId = secondTarget.leaderId;
  const secondStoppedNodeIndex = nodes.findIndex(({ nodeId }) => nodeId === secondStoppedNodeId);
  assert.ok(secondStoppedNodeIndex >= 0);
  forcedPartition = secondTarget.partitionIndex;
  await waitForProduceRequest(secondStoppedNodeId, 'producer requests to be in flight on the second leader');
  await servers[secondStoppedNodeIndex].close();
  const movedSecond = await waitForMovedPartition(secondTarget.partitionIndex, secondStoppedNodeId);
  forcedPartition = undefined;
  await restartNode(secondStoppedNodeIndex);
  await waitForValue(async () => {
    const metadata = await admin.fetchMetadata([topic]);
    const partitions = metadata.topics.find(({ name }) => name === topic)?.partitions ?? [];
    return partitions.length === partitionCount && partitions.every((partition) => partition.inSyncReplicas.length === 3)
      ? metadata
      : undefined;
  }, 'all partitions to regain three in-sync replicas after the second restart');

  produceTraffic = false;
  await Promise.all(producerTasks);
  const acknowledgedValues = new Set(acknowledged.keys());
  const finalMetadata = await admin.fetchMetadata([topic]);
  const acknowledgedPartitions = new Set([...acknowledged.values()].map(({ partition }) => partition));
  const expectedCommittedOffsets = new Map();
  for (const partition of acknowledgedPartitions) {
    const metadata = finalMetadata.topics.find(({ name }) => name === topic)?.partitions
      .find(({ partitionIndex }) => partitionIndex === partition);
    const leader = servers.find(({ nodeId }) => nodeId === metadata?.leaderId);
    const log = leader?.logManager?.getTopic(topic)?.[partition];
    assert.ok(log, `partition ${partition} should have a live leader log`);
    expectedCommittedOffsets.set(partition, log.highWatermark);
  }
  try {
    await waitForValue(() => {
      const polledValues = new Set(consumerDeliveries.map(({ value }) => value));
      return [...acknowledgedValues].every((value) => polledValues.has(value)) ? true : undefined;
    }, 'four consumers to poll every acknowledged producer record', 120_000);
    await waitForValue(async () => {
      const committed = await consumers[0].committed(
        [...expectedCommittedOffsets.keys()].map((partition) => ({ topic, partition })),
      );
      const committedByPartition = new Map(committed.map(({ partition, offset }) => [partition, offset]));
      return [...expectedCommittedOffsets].every(([partition, expectedOffset]) =>
        (committedByPartition.get(partition) ?? -1n) >= expectedOffset) ? committed : undefined;
    }, 'the consumer group to commit through every acknowledged producer record', 120_000);
  } catch (error) {
    const polledValues = new Set(consumerDeliveries.map(({ value }) => value));
    const missing = [...acknowledgedValues].filter((value) => !polledValues.has(value));
    const missingByPartition = new Map();
    for (const value of missing) {
      const partition = acknowledged.get(value).partition;
      const values = missingByPartition.get(partition) ?? new Set();
      values.add(value);
      missingByPartition.set(partition, values);
    }
    const replicaRecords = await Promise.all(servers.map(async (server) => {
      const partitions = [];
      for (const [partition, values] of missingByPartition) {
        const log = server.logManager?.getTopic(topic)?.[partition];
        if (!log) {
          partitions.push({ partition, missingValues: [...values], log: null });
          continue;
        }
        const fetched = await log.fetch(0n, 50 * 1024 * 1024);
        const records = decodeRecordSetWithPosition(fetched.records ?? new Uint8Array()).records;
        const counts = new Map();
        for (const record of records) {
          const value = decodeValue(record.value);
          if (values.has(value)) {counts.set(value, (counts.get(value) ?? 0) + 1);}
        }
        partitions.push({
          partition,
          logEndOffset: log.logEndOffset.toString(),
          highWatermark: log.highWatermark.toString(),
          counts: Object.fromEntries(counts),
          missingValues: [...values],
        });
      }
      return { nodeId: server.nodeId, partitions };
    }));
    const committedOffsets = await consumers[0]?.committed(
      Array.from({ length: partitionCount }, (_, partition) => ({ topic, partition })),
    ).catch((cause) => ({ error: cause instanceof Error ? cause.message : String(cause) }));
    const described = await admin.admin.groups.describeGroups({ groupIds: [groupId] }).catch(() => []);
    t.diagnostic(JSON.stringify({
      failure: error instanceof Error ? error.message : String(error),
      acknowledged: acknowledged.size,
      polledRecords: consumerDeliveries.length,
      uniquePolledValues: polledValues.size,
      missingAcknowledged: missing.length,
      missingExamples: missing.slice(0, 10),
      missingPartitions: Object.fromEntries([...missingByPartition].map(([partition, values]) => [partition, [...values]])),
      replicaRecords,
      committedOffsets,
      consumerAssignments: consumers.map((consumer) => consumer.assignment.map(({ topic: name, partition }) => `${name}:${partition}`)),
      group: described[0] && {
        state: described[0].groupState,
        members: described[0].members.length,
      },
      producerSendFailures,
      consumerPollFailures,
      consumerCommitFailures,
    }));
    throw error;
  }
  consumeTraffic = false;
  await Promise.all(consumers.map((consumer) => consumer.close()));
  await Promise.all(consumerTasks);

  const acknowledgedByPartition = new Map();
  for (const [value, { partition }] of acknowledged) {
    const values = acknowledgedByPartition.get(partition) ?? new Set();
    values.add(value);
    acknowledgedByPartition.set(partition, values);
  }
  const sequenceGaps = [];
  for (const server of servers) {
    for (let partition = 0; partition < partitionCount; partition += 1) {
      const log = server.logManager?.getTopic(topic)?.[partition];
      assert.ok(log, `broker ${server.nodeId} should have partition ${partition}`);
      const fetched = await log.fetch(0n, 50 * 1024 * 1024);
      const decoded = decodeRecordSetWithPosition(fetched.records ?? new Uint8Array());
      const recordCounts = new Map();
      const nextSequence = new Map();
      for (const batch of decoded.batches) {
        if (batch.isControlBatch || batch.producerId < 0n || batch.baseSequence < 0) {continue;}
        const producerKey = `${batch.producerId}/${batch.producerEpoch}`;
        const expectedSequence = nextSequence.get(producerKey) ?? 0;
        if (batch.baseSequence !== expectedSequence) {
          sequenceGaps.push(`broker ${server.nodeId} p${partition} pid ${producerKey}: ${batch.baseSequence} != ${expectedSequence}`);
        }
        nextSequence.set(producerKey, batch.baseSequence + batch.recordCount);
      }
      for (const record of decoded.records) {
        const value = decodeValue(record.value);
        if (acknowledgedValues.has(value)) {recordCounts.set(value, (recordCounts.get(value) ?? 0) + 1);}
      }
      for (const value of acknowledgedByPartition.get(partition) ?? []) {
        assert.equal(recordCounts.get(value), 1,
          `acknowledged record ${value} should appear once on broker ${server.nodeId}, partition ${partition}`);
      }
    }
  }

  const consumerCounts = new Map();
  for (const { value } of consumerDeliveries) {consumerCounts.set(value, (consumerCounts.get(value) ?? 0) + 1);}
  const consumerRedeliveries = [...consumerCounts.values()].reduce((sum, count) => sum + Math.max(0, count - 1), 0);
  assert.ok([...acknowledgedValues].filter((value) => value.startsWith('producer-')).length >= producerCount);
  assert.deepEqual(sequenceGaps, []);
  assert.equal([...acknowledgedValues].every((value) => consumerCounts.has(value)), true);
  assert.equal(movedFirst.inSyncReplicas.length, 2);
  assert.equal(movedSecond.inSyncReplicas.length, 2);
  assert.ok(peakProduceByNode.get(firstStoppedNodeId) >= 2);
  assert.ok(peakProduceByNode.get(secondStoppedNodeId) >= 2);
  t.diagnostic(JSON.stringify({
    acknowledgedRecords: acknowledged.size,
    producerSendFailures,
    consumerRedeliveries,
    consumerPollFailures,
    consumerCommitFailures,
    maxProduceRequestsInFlight: Object.fromEntries(peakProduceByNode),
    firstLeader: { nodeId: firstStoppedNodeId, partition: initialTarget.partitionIndex },
    secondLeader: { nodeId: secondStoppedNodeId, partition: secondTarget.partitionIndex },
  }));
});

test('idempotent produce survives a leader stop after replication and before acknowledgement', {
  timeout: 240_000,
}, async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-produce-failpoint-'));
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
  const brokerAddresses = nodes.map(({ nodeId, brokerPort }) => ({ nodeId, host: '127.0.0.1', port: brokerPort }));
  const bootstrap = nodes.map(({ brokerPort }) => `127.0.0.1:${brokerPort}`);
  const clusterId = generateKafkaUuid();
  const servers = [];
  const clients = [];
  let removeFailureHook;

  const createBroker = (node) => createTestBrokerServer({
    nodeId: node.nodeId,
    host: '127.0.0.1',
    controllerBindHost: '127.0.0.1',
    port: node.brokerPort,
    logDirectory: node.directory,
    brokers: brokerAddresses,
    minInSyncReplicas: 2,
    controlledShutdownEnable: false,
    offsetsTopicPartitions: 3,
    transactionStateTopicPartitions: 3,
    controllerTls: controllerTestTls,
  });

  const admin = new KafkaClient({ brokers: bootstrap, clientId: 'produce-failpoint-admin', requestTimeoutMs: 10_000 });
  clients.push(admin);
  t.after(async () => {
    removeFailureHook?.();
    for (const client of clients) {client.disconnect();}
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
    servers.push(createBroker(node));
  }
  await Promise.all(servers.map((server) => server.start()));
  await admin.connect();

  const topic = `produce-failpoint-${randomUUID().replaceAll('-', '')}`;
  const created = await admin.createTopics({
    topics: [{ name: topic, numPartitions: 3, replicationFactor: 3 }],
    timeoutMs: 30_000,
  });
  assert.equal(created.topics[0]?.errorCode, 0);
  const metadata = await waitForValue(async () => {
    const current = await admin.fetchMetadata([topic]);
    const partitions = current.topics.find(({ name }) => name === topic)?.partitions ?? [];
    const localReady = servers.every((server) => {
      const localMetadata = server.logManager?.getTopicPartitionMetadata(topic);
      const localLogs = server.logManager?.getTopic(topic);
      return localMetadata?.length === 3 && localLogs?.length === 3 &&
        localMetadata.every((partition, index) => partition.leaderId >= 0 && partition.isr.length === 3 &&
          localLogs[index] !== undefined);
    });
    return partitions.length === 3 && partitions.every((partition) => partition.inSyncReplicas.length === 3) && localReady
      ? current
      : undefined;
  }, 'all three partitions to have three in-sync replicas');
  const controllerId = metadata.controllerId;
  assert.ok(controllerId >= 0);
  const target = metadata.topics.find(({ name }) => name === topic).partitions
    .find((partition) => partition.leaderId !== controllerId);
  assert.ok(target, 'expected a partition leader outside the active controller');

  const producer = new KafkaClient({
    brokers: bootstrap,
    clientId: 'produce-failpoint-idempotent-producer',
    requestTimeoutMs: 5_000,
    deliveryTimeoutMs: 30_000,
    idempotent: true,
  });
  clients.push(producer);
  await producer.connect();

  let failurePoint;
  let hookInvocations = 0;
  const observedHookPoints = [];
  const stoppedServerIndex = nodes.findIndex(({ nodeId }) => nodeId === target.leaderId);
  assert.ok(stoppedServerIndex >= 0);
  removeFailureHook = installKafkaProduceFailureHook(servers[stoppedServerIndex], async (point) => {
    hookInvocations += 1;
    observedHookPoints.push(`${point.topic}:${point.partition}`);
    if (point.topic !== topic || point.partition !== target.partitionIndex) {return;}
    failurePoint = point;
    await new Promise((resolve, reject) => {
      const abortRequest = () => reject(point.signal.reason ?? new Error('Produce request connection closed at failpoint'));
      if (point.signal.aborted) {
        abortRequest();
      } else {
        point.signal.addEventListener('abort', abortRequest, { once: true });
      }
    });
  });

  let sendOutcome;
  const pendingSend = producer.send({
    topic,
    messages: [{ key: 'replicated-before-response', value: 'replicated-before-response', partition: target.partitionIndex }],
    acks: -1,
    timeoutMs: 20_000,
  }).then(
    (result) => { sendOutcome = { result }; },
    (cause) => { sendOutcome = { cause }; },
  );
  try {
    await waitForValue(() => failurePoint, 'Produce to reach the after-high-watermark hook', 15_000);
  } catch (error) {
    const current = await admin.fetchMetadata([topic]).catch(() => undefined);
    t.diagnostic(JSON.stringify({
      hookInvocations,
      observedHookPoints,
      sendOutcome: sendOutcome?.cause?.message ?? (sendOutcome ? 'resolved' : 'pending'),
      metadata: current?.topics.find(({ name }) => name === topic)?.partitions,
      brokers: servers.map((server) => ({
        nodeId: server.nodeId,
        controllerLeaderId: server.controller?.leaderId,
        partition: server.logManager?.getTopicPartitionMetadata(topic)?.[target.partitionIndex],
        log: server.logManager?.getTopic(topic)?.[target.partitionIndex] && {
          logEndOffset: server.logManager.getTopic(topic)[target.partitionIndex].logEndOffset.toString(),
          highWatermark: server.logManager.getTopic(topic)[target.partitionIndex].highWatermark.toString(),
        },
      })),
    }));
    throw error;
  }
  assert.equal(failurePoint.phase, 'after-high-watermark');
  assert.ok(failurePoint.highWatermark >= failurePoint.baseOffset + 1n,
    `high watermark ${failurePoint.highWatermark} should cover offset ${failurePoint.baseOffset}`);
  assert.ok(failurePoint.logEndOffset >= failurePoint.highWatermark);

  await servers[stoppedServerIndex].close();
  removeFailureHook();
  removeFailureHook = undefined;
  await pendingSend;
  assert.ok(sendOutcome, 'the idempotent producer should settle after the leader stops');
  assert.equal(sendOutcome.cause, undefined, sendOutcome.cause?.message);
  assert.equal(sendOutcome.result.length, 1);
  assert.equal(sendOutcome.result[0]?.partition, target.partitionIndex);

  const moved = await waitForValue(async () => {
    const current = await admin.fetchMetadata([topic]);
    const partition = current.topics.find(({ name }) => name === topic)?.partitions
      .find(({ partitionIndex }) => partitionIndex === target.partitionIndex);
    return partition && partition.leaderId >= 0 && partition.leaderId !== target.leaderId &&
      partition.inSyncReplicas.length === 2 && !partition.inSyncReplicas.includes(target.leaderId)
      ? partition
      : undefined;
  }, 'the partition to elect a surviving replica as leader');

  const previousServer = servers[stoppedServerIndex];
  servers[stoppedServerIndex] = createBroker(nodes[stoppedServerIndex]);
  await servers[stoppedServerIndex].start();
  await waitForValue(async () => {
    const current = await admin.fetchMetadata([topic]);
    const partitions = current.topics.find(({ name }) => name === topic)?.partitions ?? [];
    return partitions.length === 3 && partitions.every((partition) => partition.inSyncReplicas.length === 3)
      ? current
      : undefined;
  }, 'the stopped replica to rejoin every ISR');

  const next = await producer.send({
    topic,
    messages: [{ key: 'next-sequence', value: 'next-sequence', partition: target.partitionIndex }],
    acks: -1,
    timeoutMs: 20_000,
  });
  assert.equal(next.length, 1);
  const expectedEndOffset = next[0].baseOffset + 1n;
  await waitForValue(() => {
    const replicasReady = servers.every((server) => {
      const log = server.logManager?.getTopic(topic)?.[target.partitionIndex];
      return log?.logEndOffset === expectedEndOffset && log.highWatermark === expectedEndOffset;
    });
    return replicasReady ? true : undefined;
  }, 'all replicas to advance through the following producer sequence', 30_000);

  for (const server of servers) {
    const log = server.logManager?.getTopic(topic)?.[target.partitionIndex];
    assert.ok(log, `broker ${server.nodeId} should have the target partition log`);
    const fetched = await log.fetch(0n, 10 * 1024 * 1024);
    const decoded = decodeRecordSetWithPosition(fetched.records ?? new Uint8Array());
    const values = decoded.records.map((record) => decodeValue(record.value));
    assert.equal(values.filter((value) => value === 'replicated-before-response').length, 1,
      `broker ${server.nodeId} should retain the record whose response was lost`);
    assert.equal(values.filter((value) => value === 'next-sequence').length, 1,
      `broker ${server.nodeId} should retain the next producer sequence`);
    assert.deepEqual(decoded.batches
      .filter((batch) => !batch.isControlBatch && batch.producerId >= 0n && batch.baseSequence >= 0)
      .map(({ baseSequence, recordCount }) => [baseSequence, recordCount]), [[0, 1], [1, 1]]);
    assert.equal(log.highWatermark, log.logEndOffset);
  }
  assert.equal(previousServer.logManager, undefined);
  assert.notEqual(moved.leaderId, target.leaderId);
  t.diagnostic(JSON.stringify({
    phase: failurePoint.phase,
    topic,
    partition: target.partitionIndex,
    originalLeader: target.leaderId,
    replacementLeader: moved.leaderId,
    baseOffset: failurePoint.baseOffset.toString(),
    highWatermark: failurePoint.highWatermark.toString(),
    retriedProduceBaseOffset: sendOutcome.result[0]?.baseOffset?.toString(),
    followingSequenceBaseOffset: next[0]?.baseOffset?.toString(),
  }));
});

test('three static voters elect a controller and recover topic metadata after a cold restart', {
  timeout: 180_000,
}, async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-static-voters-'));
  const ports = await reservePorts(6);
  const brokers = [1, 2, 3].map((nodeId, index) => ({ nodeId, host: '127.0.0.1', port: ports[2 * index] }));
  const staticControllerVoters = brokers.map(({ nodeId, host }, index) => ({
    nodeId, endpoints: [{ name: 'CONTROLLER', host, port: ports[2 * index + 1] }],
  }));
  const clusterId = generateKafkaUuid();
  const configs = brokers.map(({ nodeId, host, port }) => ({
    nodeId, host, port, brokers, staticControllerVoters, controllerBindHost: host,
    logDirectory: join(root, String(nodeId)), controllerTls: controllerTestTls,
    controlledShutdownEnable: false, minInSyncReplicas: 2,
  }));
  let servers = [];
  let admin;
  const stop = async () => {
    admin?.disconnect();
    await Promise.all(servers.map((server) => server.close()));
    servers = [];
  };
  t.after(async () => {
    await stop();
    await rm(root, { recursive: true, force: true });
  });
  for (const { logDirectory, nodeId } of configs) {
    await formatKafkaStorage({ logDirectory, nodeId, clusterId, staticControllerVoters });
  }
  const name = 'static-voter-recovery';
  for (const restart of [false, true]) {
    servers = configs.map((config) => createTestBrokerServer(config));
    await Promise.all(servers.map(async (server, index) => {
      if (restart) {await new Promise((resolve) => setTimeout(resolve, index * 250));}
      await server.start();
    }));
    admin = new KafkaClient({ brokers: brokers.map(({ host, port }) => `${host}:${port}`) });
    await admin.connect();
    if (!restart) {
      const result = await admin.createTopics({ topics: [{ name, numPartitions: 1, replicationFactor: 3 }] });
      assert.equal(result.topics[0]?.errorCode, 0);
    }
    await waitForValue(async () => {
      const metadata = await admin.fetchMetadata([name]);
      const partition = metadata.topics.find((topic) => topic.name === name)?.partitions[0];
      return metadata.controllerId > 0 && partition?.leaderId > 0 && partition.inSyncReplicas.length === 3
        ? metadata : undefined;
    }, 'static controller and three in-sync replicas');
    await stop();
  }
});
