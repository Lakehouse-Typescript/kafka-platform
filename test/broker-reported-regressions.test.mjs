import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { metadataApiResponse } from '../dist/broker/metadata-api-handler.js';
import { decodeMetadataRequest } from '../dist/broker/protocol.js';
import { produceApiResponse } from '../dist/broker/produce-api-handler.js';
import { snapshotProduceMessage } from '../dist/client/kafka-client-shared.js';
import { KafkaProtocolError } from '../dist/errors.js';
import { decodeMetadataResponse, encodeMetadataRequest } from '../dist/protocol/metadata.js';
import { decodeProduceResponse, encodeProduceRequest, encodeRecordBatch } from '../dist/protocol/produce.js';
import { KafkaRaftControllerState } from '../dist/raft/controller-state.js';
import { KafkaLogManager } from '../dist/storage/log-manager.js';
import { formatKafkaStorage, generateKafkaUuid } from '../dist/storage/storage-format.js';
import { KafkaStreamsBuilder, kafkaStreamsStringSerde } from '../dist/streams/index.js';

test('metadata accepts librdkafka all-topics requests in flexible versions', () => {
  for (const version of [9, 10, 11, 12, 13]) {
    const flags = version <= 10 ? [1, 0, 0, 0] : [1, 0, 0];
    const request = Uint8Array.from([0, 0, 0, 0, ...flags]);
    assert.deepEqual(decodeMetadataRequest(version, request), {
      topics: null, allowAutoTopicCreation: true,
      includeClusterAuthorizedOperations: false, includeTopicAuthorizedOperations: false,
    });
    assert.deepEqual(decodeMetadataRequest(version, encodeMetadataRequest(version, [])).topics, []);
    assert.equal(decodeMetadataRequest(version, encodeMetadataRequest(version, null)).topics, null);
  }
});

test('an expiry queued behind a heartbeat rechecks the current session', async () => {
  const registration = { brokerId: 1, brokerEpoch: 5n, fenced: false };
  const calls = [];
  const controller = {
    isLeader: true, hasCurrentMetadataLeader: true, closing: false, stopped: false,
    brokerLifecycleTail: Promise.resolve(), brokerLastContactAt: new Map([[1, Date.now() - 60_000]]),
    brokerMetadataOffsets: new Map([[1, 10n]]), brokerControlledShutdownOffsets: new Map(),
    logManager: {
      getBrokerRegistrations: () => [registration],
      getAppliedBrokerRegistration: () => registration,
      appendBrokerRegistrationChangeRecord: async (record) => calls.push(record),
    },
    serializeBrokerLifecycle: KafkaRaftControllerState.prototype.serializeBrokerLifecycle,
    fenceOneExpiredBroker: KafkaRaftControllerState.prototype.fenceOneExpiredBroker,
  };
  let release;
  const gate = new Promise((resolve) => { release = resolve; });
  const heartbeat = controller.serializeBrokerLifecycle(async () => {
    await gate;
    controller.brokerLastContactAt.set(1, Date.now());
  });
  const expiry = controller.fenceOneExpiredBroker();
  release();
  await Promise.all([heartbeat, expiry]);
  assert.deepEqual(calls, []);
  assert.ok(controller.brokerLastContactAt.has(1));
  assert.equal(controller.brokerMetadataOffsets.get(1), 10n);
});

test('a failed broker fence can be retried', async () => {
  const registration = { brokerId: 1, brokerEpoch: 5n, fenced: false };
  let attempts = 0;
  const controller = {
    isLeader: true, hasCurrentMetadataLeader: true, closing: false, stopped: false,
    brokerLifecycleTail: Promise.resolve(), brokerLastContactAt: new Map([[1, Date.now() - 60_000]]),
    brokerMetadataOffsets: new Map([[1, 10n]]), brokerControlledShutdownOffsets: new Map(),
    logManager: {
      getBrokerRegistrations: () => [registration],
      getAppliedBrokerRegistration: () => registration,
      appendBrokerRegistrationChangeRecord: async () => {
        if (++attempts === 1) {
          throw new Error('timeout');
        }
      },
    },
    serializeBrokerLifecycle: KafkaRaftControllerState.prototype.serializeBrokerLifecycle,
    fenceOneExpiredBroker: KafkaRaftControllerState.prototype.fenceOneExpiredBroker,
  };
  await controller.fenceOneExpiredBroker();
  assert.ok(controller.brokerLastContactAt.has(1));
  await controller.fenceOneExpiredBroker();
  assert.equal(attempts, 2);
  assert.equal(controller.brokerLastContactAt.has(1), false);
});

test('stale broker changes never enter the metadata log', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-stale-registration-'));
  const logDirectory = join(root, 'store');
  const options = { logDirectory, nodeId: 1, maxBatchBytes: 1_000_000, defaultPartitions: 1 };
  await formatKafkaStorage({ logDirectory, clusterId: generateKafkaUuid(), nodeId: 1 });
  let manager = await KafkaLogManager.open(options);
  t.after(async () => { await manager.close(); await rm(root, { recursive: true, force: true }); });
  const registration = {
    type: 'broker-registration', brokerId: 1, incarnationId: generateKafkaUuid(), brokerEpoch: 0n,
    endpoints: [{ name: 'PLAINTEXT', host: '127.0.0.1', port: 9092, securityProtocol: 0 }],
    features: [], rack: null, fenced: false, inControlledShutdown: false,
    isMigratingZkBroker: false, logDirs: [], cordonedLogDirs: null,
  };
  const registered = await manager.appendBrokerRegistrationRecord(registration, 100, true);
  const end = manager.metadataLogEndOffset;
  await assert.rejects(manager.appendBrokerRegistrationChangeRecord({
    type: 'broker-registration-change', brokerId: 1, brokerEpoch: registered.brokerEpoch + 1n, fenced: 1,
  }, 100), /missing or stale/u);
  assert.equal(manager.metadataLogEndOffset, end);
  await manager.close();
  manager = await KafkaLogManager.open(options);
  assert.equal(manager.getBrokerRegistration(1)?.brokerEpoch, registered.brokerEpoch);
  for (const name of ['bad name', 'bad/name', 'é', '.', '..']) {
    await assert.rejects(async () => manager.createTopicIfAbsent(name, 1, 100), KafkaProtocolError);
  }
});

test('metadata and produce reject invalid names before auto-creation', async () => {
  let creations = 0;
  const manager = {
    clusterId: 'cluster', getTopicId: () => undefined, getTopic: () => undefined,
    getTopicPartitionMetadata: () => [], ensureTopic: async () => { creations += 1; },
  };
  const context = {
    autoCreateTopics: true, defaultPartitions: 1, zeroTopicId: 'AAAAAAAAAAAAAAAAAAAAAA',
    internalTopicNames: new Set(), clusterResourceName: 'cluster',
    brokerMetadata: () => [{ nodeId: 1, host: '127.0.0.1', port: 9092 }],
    requireLogManager: () => manager, requireController: () => ({ isLeader: true, leaderId: 1 }),
    isAuthorized: () => true, recordControllerMutation: () => ({ throttleTimeMs: 0 }),
    hasCurrentMetadataLeader: () => true,
    clientQuotaManager: { recordProducerBytes: () => 0 },
  };
  const quota = { throttleTimeMs: 0, awaitedWaitMs: 0 };
  const metadata = await metadataApiResponse(context, 13, encodeMetadataRequest(13, ['bad/name']), 'User:test',
    'localhost', 'client', quota);
  assert.equal(decodeMetadataResponse(13, metadata).topics[0].errorCode, 17);
  const request = encodeProduceRequest(9, {
    transactionalId: null, acks: 1, timeoutMs: 100,
    topics: [{ name: 'bad/name', partitions: [{ partitionIndex: 0, recordSet: encodeRecordBatch([{ value: 'v' }], 1_000_000) }] }],
  });
  const response = await produceApiResponse({ ...context, autoCreateTopics: () => true }, 9, request,
    new AbortController().signal, 'User:test', 'localhost', 'client', quota);
  assert.equal(decodeProduceResponse(9, response).topics[0].partitions[0].errorCode, 17);
  assert.equal(creations, 0);
});

test('produce headers are validated before they are copied', () => {
  for (const headers of [null, { name: 'value' }, [null], [{ key: 1, value: 'v' }], [{ key: 'k', value: undefined }]]) {
    assert.throws(() => snapshotProduceMessage({ value: 'v', headers }), /record headers must be an array/u);
  }
  const bytes = Uint8Array.of(1, 2);
  const copied = snapshotProduceMessage({ value: 'v', headers: [{ key: 'k', value: bytes }] });
  bytes[0] = 3;
  assert.deepEqual(copied.headers[0].value, Uint8Array.of(1, 2));
});

test('Streams materializes state-only aggregates without duplicating downstream paths', () => {
  const serdes = { keySerde: kafkaStreamsStringSerde, valueSerde: kafkaStreamsStringSerde };
  const builder = new KafkaStreamsBuilder();
  builder.stream('orders', serdes).groupByKey().count({ storeName: 'counts' });
  const topology = builder.build();
  assert.deepEqual(topology.stateStores.map(({ name }) => name), ['counts']);
  assert.equal(topology.branches.length, 1);
  assert.equal(topology.branches[0].sinkTopic, null);

  const withSink = new KafkaStreamsBuilder();
  withSink.stream('orders', serdes).groupByKey().count({ storeName: 'counts' }).toStream().to('output');
  const output = withSink.build();
  assert.equal(output.branches.length, 1);
  assert.equal(output.branches[0].sinkTopic, 'output');
  assert.deepEqual(output.stateStores.map(({ name }) => name), ['counts']);
});
