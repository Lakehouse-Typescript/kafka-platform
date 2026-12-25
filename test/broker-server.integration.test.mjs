import assert from 'node:assert/strict';
import { createHash, createHmac, pbkdf2Sync } from 'node:crypto';
import test from 'node:test';
import { EventEmitter } from 'node:events';
import { createConnection, createServer } from 'node:net';
import { connect as createTlsConnection } from 'node:tls';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { createTestBrokerServer as createBrokerHarness } from './fixtures/broker-test-harness.mjs';
import { KafkaClient } from '../dist/client/kafka-client.js';
import { KafkaConnection } from '../dist/network/kafka-connection.js';
import { authenticateKafkaConnection } from '../dist/client/sasl.js';
import { KafkaShareStateClient } from '../dist/broker/share-state-client.js';
import {
  KafkaBrokerError,
  KafkaCorruptMessageError,
  KafkaMetadataCommitTimeoutError,
  KafkaProduceError,
  KafkaProtocolError,
} from '../dist/errors.js';
import { createKafkaSaslSession } from '../dist/broker/scram-authenticator.js';
import { KafkaAclAuthorizer, kafkaAclOperations, kafkaAclResourceTypes } from '../dist/broker/acl-authorizer.js';
import { KafkaDecoder, KafkaEncoder } from '../dist/protocol/codec.js';
import {
  decodeDeleteRecordsResponseV1,
  decodeDeleteTopicsResponseV1,
  decodeCreatePartitionsResponseV1,
  decodeCreateTopicsResponseV2,
  encodeDeleteRecordsRequestV1,
} from '../dist/protocol/admin.js';
import {
  decodeDeleteGroupsResponse,
  decodeDescribeGroupsResponse,
  encodeDeleteGroupsRequest,
  encodeDescribeGroupsRequest,
} from '../dist/protocol/group-admin.js';
import {
  consumerGroupDescribeApiKey,
  decodeConsumerGroupDescribeResponse,
  encodeConsumerGroupDescribeRequest,
} from '../dist/protocol/consumer-group-admin.js';
import {
  decodeEnvelopeEmbeddedResponse,
  decodeEnvelopeResponse,
  encodeEnvelopeClientHostAddress,
  encodeEnvelopeEmbeddedRequest,
  encodeEnvelopePrincipal,
  encodeEnvelopeRequest,
} from '../dist/protocol/envelope.js';
import {
  decodeAlterClientQuotasResponse,
  decodeDescribeClientQuotasResponse,
  encodeAlterClientQuotasRequest,
  encodeDescribeClientQuotasRequest,
} from '../dist/protocol/client-quotas.js';
import {
  decodeListConfigResourcesResponse,
  encodeListConfigResourcesRequest,
  kafkaConfigResourceTypes,
} from '../dist/protocol/config-resources.js';
import { decodeFetchResponse, encodeFetchRequest } from '../dist/protocol/fetch.js';
import { decodeDescribeConfigsResponse, encodeDescribeConfigsRequest } from '../dist/protocol/configs.js';
import { decodeDescribeProducersResponse, encodeDescribeProducersRequest } from '../dist/protocol/describe-producers.js';
import {
  decodeDescribeClusterResponse,
  encodeDescribeClusterRequest,
  describeClusterControllerEndpoint,
} from '../dist/protocol/describe-cluster.js';
import { decodeProduceResponse, encodeProduceRequest, encodeRecordBatch } from '../dist/protocol/produce.js';
import { controllerTestTls } from './fixtures/controller-tls.mjs';
import {
  decodeHeartbeatResponse,
  decodeJoinGroupResponse,
  decodeLeaveGroupResponse,
  decodeSyncGroupResponse,
  decodeFindCoordinatorResponse,
  encodeConsumerAssignmentV0,
  encodeConsumerSubscriptionV0,
  encodeFindCoordinatorRequest,
  encodeHeartbeatRequest,
  encodeJoinGroupRequest,
  encodeLeaveGroupRequest,
  encodeSyncGroupRequest,
} from '../dist/protocol/consumer.js';
import {
  decodeCreateDelegationTokenResponse,
  decodeDescribeDelegationTokenResponse,
  decodeExpireDelegationTokenResponse,
  decodeRenewDelegationTokenResponse,
  encodeCreateDelegationTokenRequest,
  encodeDescribeDelegationTokenRequest,
  encodeExpireDelegationTokenRequest,
  encodeRenewDelegationTokenRequest,
} from '../dist/protocol/delegation-token.js';
import {
  decodeShareAcknowledgeResponse,
  decodeShareFetchResponse,
  decodeShareGroupHeartbeatResponse,
  encodeShareAcknowledgeRequest,
  encodeShareFetchRequest,
  encodeShareGroupHeartbeatRequest,
  shareAcknowledgeApiKey,
  shareFetchApiKey,
  shareGroupHeartbeatApiKey,
} from '../dist/protocol/share.js';
import {
  decodeDescribeAclsResponse,
  decodeDeleteAclsResponse,
  encodeDescribeAclsRequest,
  encodeDeleteAclsRequest,
} from '../dist/protocol/acl.js';
import {
  decodeAlterReplicaLogDirsResponse,
  encodeAlterReplicaLogDirsRequest,
} from '../dist/protocol/alter-replica-log-dirs.js';
import {
  decodeGetTelemetrySubscriptionsResponse,
  decodePushTelemetryResponse,
  encodeGetTelemetrySubscriptionsRequest,
  encodePushTelemetryRequest,
} from '../dist/protocol/telemetry.js';
import { requestHeaderVersionForApi, responseHeaderVersionForApi } from '../dist/protocol/frame.js';
import { decodeMetadataResponse, encodeMetadataRequest } from '../dist/protocol/metadata.js';
import {
  decodeListOffsetsResponse,
  encodeListOffsetsRequest,
  encodeListOffsetsResponse,
  listOffsetsEarliestLocalTimestamp,
  listOffsetsEarliestPendingUploadTimestamp,
  listOffsetsEarliestTimestamp,
  listOffsetsLatestTieredTimestamp,
  listOffsetsLatestTimestamp,
  listOffsetsMaxTimestamp,
} from '../dist/protocol/list-offsets.js';
import {
  decodeAlterShareGroupOffsetsResponse,
  decodeDeleteShareGroupOffsetsResponse,
  decodeDescribeShareGroupOffsetsResponse,
  encodeAlterShareGroupOffsetsRequest,
  encodeDeleteShareGroupOffsetsRequest,
  encodeDescribeShareGroupOffsetsRequest,
} from '../dist/protocol/share-offsets.js';
import {
  decodeAlterUserScramCredentialsResponse,
  encodeAlterUserScramCredentialsRequest,
  encodeAlterUserScramCredentialsResponse,
} from '../dist/protocol/scram-admin.js';
import {
  decodeOffsetDeleteResponseV0,
  encodeOffsetDeleteRequestV0,
} from '../dist/protocol/offset-admin.js';
import {
  decodeInitProducerIdResponseV0,
  decodeInitProducerIdResponse,
  encodeInitProducerIdRequest,
  encodeInitProducerIdRequestV0,
  initProducerIdApiKey,
} from '../dist/protocol/producer-id.js';
import { decodeUpdateFeaturesResponse, encodeUpdateFeaturesRequest } from '../dist/protocol/update-features.js';
import {
  decodeOffsetCommitResponse,
  decodeOffsetFetchResponse,
  encodeOffsetCommitRequest,
  encodeOffsetFetchRequest,
} from '../dist/protocol/offset.js';
import {
  decodeShareStateDeleteResponse,
  decodeShareStateInitializeResponse,
  decodeShareStateReadResponse,
  decodeShareStateSummaryResponse,
  decodeShareStateWriteResponse,
  encodeShareStateDeleteRequest,
  encodeShareStateInitializeRequest,
  encodeShareStateReadRequest,
  encodeShareStateSummaryRequest,
  encodeShareStateWriteRequest,
  deleteShareGroupStateApiKey,
  initializeShareGroupStateApiKey,
  readShareGroupStateApiKey,
  readShareGroupStateSummaryApiKey,
  writeShareGroupStateApiKey,
} from '../dist/protocol/share-state.js';
import { formatKafkaStorage } from '../dist/storage/storage-format.js';
import { KafkaLogManager } from '../dist/storage/log-manager.js';
import { encodeVoteRequest, decodeVoteResponse } from '../dist/raft/protocol.js';
import { KafkaRaftPeerClient } from '../dist/raft/peer-client.js';
import { decodeUnregisterBrokerResponse, encodeUnregisterBrokerRequest } from '../dist/protocol/broker-lifecycle.js';
import { decodeFetchSnapshotResponse } from '../dist/raft/fetch-snapshot-protocol.js';
import { decodeRaftFetchResponseV12 } from '../dist/raft/fetch-protocol.js';
import {
  decodeBeginQuorumEpochResponse,
  decodeEndQuorumEpochResponse,
  encodeBeginQuorumEpochRequest,
  encodeEndQuorumEpochRequest,
} from '../dist/raft/epoch-protocol.js';
import {
  decodeAlterPartitionResponseV2,
  encodeAlterPartitionRequestV2,
} from '../dist/raft/alter-partition-protocol.js';
import {
  decodeOffsetForLeaderEpochResponse,
  encodeOffsetForLeaderEpochRequest,
} from '../dist/protocol/leader-epoch.js';
import {
  decodeAddOffsetsToTxnResponse,
  decodeAddPartitionsToTxnResponse,
  decodeEndTxnResponse,
  decodeTxnOffsetCommitResponse,
  encodeAddOffsetsToTxnRequest,
  encodeAddPartitionsToTxnRequest,
  encodeEndTxnRequest,
  encodeTxnOffsetCommitRequest,
  decodeWriteTxnMarkersResponse,
  encodeWriteTxnMarkersRequest,
  encodeWriteTxnMarkersResponse,
  writeTxnMarkersApiKey,
} from '../dist/protocol/transaction.js';
import {
  decodeDescribeTransactionsResponse,
  decodeListTransactionsResponse,
  describeTransactionsApiKey,
  encodeDescribeTransactionsRequest,
  encodeListTransactionsRequest,
  listTransactionsApiKey,
} from '../dist/protocol/transaction-admin.js';
import {
  decodeStreamsGroupDescribeResponse,
  encodeStreamsGroupDescribeRequest,
  decodeStreamsGroupHeartbeatResponse,
  encodeStreamsGroupHeartbeatRequest,
  streamsGroupDescribeApiKey,
  streamsGroupHeartbeatApiKey,
} from '../dist/protocol/streams-group.js';
import {
  decodeConsumerGroupHeartbeatResponse,
  encodeConsumerGroupHeartbeatRequest,
  consumerGroupHeartbeatApiKey,
} from '../dist/protocol/consumer-group.js';

const clusterId = 'AQEBAQEBAQEBAQEBAQEBAQ';

function createTestBrokerServer(options) {
  // Most tests use a single broker and do not exercise leadership transfer on shutdown.
  return createBrokerHarness({ controlledShutdownEnable: false, ...options });
}

async function reservePort() {
  const server = createServer();
  await new Promise((resolve, reject) => {
    server.once('error', reject);
    server.listen(0, '127.0.0.1', resolve);
  });
  const address = server.address();
  assert.ok(address && typeof address !== 'string');
  await new Promise((resolve, reject) => server.close((error) => error ? reject(error) : resolve()));
  return address.port;
}

function openRawSocket({ host, port, localAddress }) {
  const socket = createConnection({ host, port, ...(localAddress === undefined ? {} : { localAddress }) });
  const connected = new Promise((resolve, reject) => {
    const onConnect = () => {
      socket.off('error', onError);
      resolve();
    };
    const onError = (error) => {
      socket.off('connect', onConnect);
      reject(error);
    };
    socket.once('connect', onConnect);
    socket.once('error', onError);
  });
  const closed = new Promise((resolve) => {
    socket.once('close', resolve);
    socket.once('error', resolve);
  });
  return { socket, connected, closed };
}

async function waitForSocketClose(closed, timeoutMs = 3_000) {
  let timeout;
  try {
    await Promise.race([
      closed,
      new Promise((_, reject) => {
        timeout = setTimeout(() => reject(new Error('Socket did not close before the timeout')), timeoutMs);
      }),
    ]);
  } finally {
    clearTimeout(timeout);
  }
}

async function startBroker(t, options = {}) {
  const root = await mkdtemp(join(tmpdir(), 'kafka-server-integration-'));
  const controllerTls = options.controllerTls ?? controllerTestTls;
  let logDirectory;
  let broker;
  let address;
  try {
    for (let attempt = 0; attempt < 5; attempt += 1) {
      logDirectory = join(root, `store-${attempt}`);
      await formatKafkaStorage({
        logDirectory,
        clusterId,
        nodeId: 1,
        controllerEndpoint: {
          name: 'CONTROLLER',
          host: '127.0.0.1',
          port: await reservePort(),
        },
      });
      broker = createTestBrokerServer({
        host: '127.0.0.1',
        controllerBindHost: '127.0.0.1',
        port: 0,
        logDirectory,
        groupConsumerHeartbeatIntervalMs: 25,
        groupConsumerSessionTimeoutMs: 60_000,
        groupShareHeartbeatIntervalMs: 25,
        groupShareSessionTimeoutMs: 60_000,
        groupStreamsHeartbeatIntervalMs: 25,
        groupStreamsSessionTimeoutMs: 60_000,
        ...options,
        ...(controllerTls === undefined ? {} : { controllerTls }),
      });
      try {
        address = await broker.start();
        break;
      } catch (error) {
        await broker.close().catch(() => undefined);
        if (error?.code !== 'EADDRINUSE' || attempt === 4) {
          throw error;
        }
      }
    }
  } catch (error) {
    await rm(root, { recursive: true, force: true });
    throw error;
  }
  assert.ok(broker && address);
  let consumer;
  const clients = [];
  t.after(async () => {
    try {
      await consumer?.close();
    } finally {
      for (const activeClient of clients) {
        activeClient.disconnect();
      }
      await broker.close();
      await rm(root, { recursive: true, force: true });
    }
  });
  const client = new KafkaClient({ brokers: [`${address.host}:${address.port}`], clientId: 'coverage-test' });
  clients.push(client);
  return {
    address,
    broker,
    client,
    createConsumer(options) {
      consumer = client.consumer(options);
      return consumer;
    },
    createClient(options) {
      const extra = new KafkaClient({
        brokers: [`${address.host}:${address.port}`],
        clientId: 'coverage-extra',
        ...options,
      });
      clients.push(extra);
      return extra;
    },
  };
}

test('broker rejects duplicate startup and restarts after repeated shutdown', async (t) => {
  const { broker } = await startBroker(t);
  await assert.rejects(broker.start(), /already started or starting/u);
  await broker.close();
  await broker.close();
  await broker.start();
  await broker.close();
});

test('broker can restart after shutdown reports a lifecycle failure', async (t) => {
  const { broker, createClient } = await startBroker(t);
  const stop = broker.runtime.stopBrokerLifecycle.bind(broker.runtime);
  const failure = new Error('controlled shutdown failed');
  broker.runtime.stopBrokerLifecycle = async () => {throw failure;};
  try {
    await assert.rejects(broker.close(), (error) => error === failure);
    assert.equal(broker.address, undefined);
    assert.equal(broker.controllerAddress, undefined);
  } finally {
    broker.runtime.stopBrokerLifecycle = stop;
  }

  const address = await broker.start();
  const client = createClient({ brokers: [`${address.host}:${address.port}`] });
  assert.ok(await client.fetchMetadata());
});

test('broker reports request traffic and failure details through its request observer', async (t) => {
  const events = [];
  const { address, client } = await startBroker(t, {
    onRequest: (event) => events.push(event),
  });
  await client.fetchMetadata();

  const metadataEvent = events.find((event) => event.apiKey === 3 && event.listener === 'broker');
  assert.ok(metadataEvent);
  assert.ok(metadataEvent.requestBytes > 0);
  assert.ok(metadataEvent.responseBytes > 0);
  assert.ok(metadataEvent.durationMs >= 0);
  assert.equal(metadataEvent.succeeded, true);
  assert.equal(metadataEvent.failure, undefined);

  const connection = new KafkaConnection({
    host: address.host,
    port: address.port,
    clientId: 'request-observer-test',
    connectionTimeoutMs: 5_000,
    requestTimeoutMs: 5_000,
  });
  t.after(() => connection.close());
  await connection.connect();
  await assert.rejects(connection.request({
    apiKey: 99,
    apiVersion: 0,
    body: new Uint8Array(),
    requestHeaderVersion: 1,
    responseHeaderVersion: 0,
  }));

  const failedEvent = events.find((event) => event.apiKey === 99);
  assert.ok(failedEvent);
  assert.equal(failedEvent.requestBytes, 0);
  assert.equal(failedEvent.responseBytes, 0);
  assert.equal(failedEvent.succeeded, false);
  assert.ok(failedEvent.failure instanceof Error);
});

test('request logging continues when request observers fail', async (t) => {
  const logs = [];
  let observed = 0;
  const { broker, client } = await startBroker(t, {
    onLog: (event) => logs.push(event),
    onRequest(event) {
      if (event.apiKey !== 3) {return;}
      observed += 1;
      if (observed === 1) {throw new Error('observer failed');}
      if (observed === 2) {return Promise.reject(new Error('observer rejected'));}
    },
  });
  broker.brokerLoggerManager.apply([{ name: 'kafka.request.logger', operation: 0, value: 'DEBUG' }]);
  for (let index = 0; index < 3; index += 1) {
    assert.ok(await client.fetchMetadata());
  }
  assert.ok(observed >= 3);
  const requests = logs.filter(({ loggerName, message }) => loggerName === 'kafka.request.logger' && /API 3 v/u.test(message));
  assert.equal(requests.length, observed);
  assert.ok(requests.every(({ message, level }) => level === 'debug' && /completed.*request \d+ B, response \d+ B/u.test(message)));
});

test('controller traffic remains available while the broker drains', async (t) => {
  const { broker, address } = await startBroker(t, { controlledShutdownEnable: true });
  const controllerAddress = broker.controllerAddress;
  assert.ok(controllerAddress);
  let enterDrain;
  const draining = new Promise((resolve) => { enterDrain = resolve; });
  let releaseDrain;
  const gate = new Promise((resolve) => { releaseDrain = resolve; });
  const stop = broker.runtime.stopBrokerLifecycle.bind(broker.runtime);
  broker.runtime.stopBrokerLifecycle = async (...args) => {
    enterDrain();
    await gate;
    return stop(false, ...args.slice(1));
  };
  const closing = broker.close();
  await draining;
  const connection = new KafkaConnection({
    host: controllerAddress.host, port: controllerAddress.port, clientId: 'shutdown-test',
    connectionTimeoutMs: 1_000, requestTimeoutMs: 1_000, tls: controllerTestTls,
  });
  try {
    await connection.connect();
    const response = await connection.request({
      apiKey: 18, apiVersion: 0, body: new Uint8Array(), requestHeaderVersion: 1, responseHeaderVersion: 0,
    });
    assert.ok(response.body.byteLength > 0);
    const client = new KafkaConnection({
      host: address.host, port: address.port, clientId: 'shutdown-test',
      connectionTimeoutMs: 1_000, requestTimeoutMs: 1_000,
    });
    try {
      await assert.rejects(async () => {
        await client.connect();
        await client.request({
          apiKey: 18, apiVersion: 0, body: new Uint8Array(), requestHeaderVersion: 1, responseHeaderVersion: 0,
        });
      });
    } finally {
      client.close();
    }
  } finally {
    connection.close();
    releaseDrain();
    await closing;
  }
});

test('controller listener requires a trusted client certificate on loopback', async (t) => {
  const { broker } = await startBroker(t);
  const controllerAddress = broker.controllerAddress;
  assert.ok(controllerAddress);

  const noCertificate = createTlsConnection({
    host: '127.0.0.1',
    port: controllerAddress.port,
    ca: controllerTestTls.ca,
  });
  try {
    await new Promise((resolve, reject) => {
      const timeout = setTimeout(() => reject(new Error('controller accepted a connection without a client certificate')),
        2_000);
      const finish = () => {
        clearTimeout(timeout);
        resolve();
      };
      noCertificate.once('close', finish);
      noCertificate.once('error', finish);
    });
  } finally {
    noCertificate.destroy();
  }

  const trustedCertificate = createTlsConnection({
    host: '127.0.0.1',
    port: controllerAddress.port,
    ca: controllerTestTls.ca,
    cert: controllerTestTls.cert,
    key: controllerTestTls.key,
  });
  try {
    await new Promise((resolve, reject) => {
      trustedCertificate.once('secureConnect', resolve);
      trustedCertificate.once('error', reject);
    });
  } finally {
    trustedCertificate.destroy();
  }
});

test('broker startup failure closes partially initialized services and permits shutdown', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-server-startup-failure-'));
  const logDirectory = join(root, 'store');
  await formatKafkaStorage({
    logDirectory,
    clusterId,
    nodeId: 1,
    controllerEndpoint: { name: 'CONTROLLER', host: '127.0.0.1', port: await reservePort() },
  });
  const broker = createTestBrokerServer({
    host: '127.0.0.1',
    controllerBindHost: '127.0.0.1',
    port: 0,
    logDirectory,
    controllerTls: controllerTestTls,
    groupConsumerAssignors: [],
  });
  t.after(async () => {
    await broker.close();
    await rm(root, { recursive: true, force: true });
  });

  await assert.rejects(broker.start(), /consumer group coordinator settings are invalid/u);
  assert.equal(broker.address, undefined);
  assert.equal(broker.controllerAddress, undefined);
  await broker.close();
});

test('broker validates listener, storage, membership, security, and size options', () => {
  const logDirectory = join(tmpdir(), 'kafka-server-options-coverage');
  const invalidOptions = [
    [{ logDirectories: 'not-a-list' }, /log directories must be a list/u],
    [{ logDirectories: Array.from({ length: 1_000 }, (_, index) => `/tmp/kafka-log-${index}`) },
      /log directories must be a list/u],
    [{ logDirectories: [null] }, /log directories must be a list/u],
    [{ logDirectories: [''] }, /log directories must be a list/u],
    [{ logDirectories: [logDirectory] }, /log directories must not repeat/u],
    [{ logDirectory: '' }, /log directories must be a list of non-empty paths/u],
    [{ host: '' }, /Kafka listener BROKER has an invalid address/u],
    [{ advertisedHost: '' }, /Kafka listener BROKER has an invalid address/u],
    [{ controllerBindHost: '' }, /listener host names must not be empty/u],
    [{ port: -1 }, /Kafka listener BROKER has an invalid address/u],
    [{ port: 65_536 }, /Kafka listener BROKER has an invalid address/u],
    [{ port: 1.5 }, /Kafka listener BROKER has an invalid address/u],
    [{ nodeId: -1 }, /node ID must be a non-negative/u],
    [{ nodeId: 0x8000_0000 }, /node ID must be a non-negative/u],
    [{ defaultPartitions: 0 }, /default partition count must be a positive/u],
    [{ brokers: [] }, /membership must contain unique IDs/u],
    [{ brokers: [{ nodeId: 1, host: '127.0.0.1', port: 9092 }, { nodeId: 1, host: '127.0.0.2', port: 9093 }] },
      /membership must contain unique IDs/u],
    [{ brokers: [{ nodeId: 2, host: '127.0.0.2', port: 1 }] }, /membership must contain unique IDs/u],
    [{ advertisedHost: '127.0.0.1', brokers: [
      { nodeId: 1, host: '127.0.0.1', port: 9092 }, { nodeId: 2, host: '', port: 1 },
    ] },
      /membership contains an invalid node address/u],
    [{ brokers: [{ nodeId: 1, host: '127.0.0.1', port: -1 }] }, /Kafka listener BROKER has an invalid address/u],
    [{ brokers: [{ nodeId: 1, host: '127.0.0.1', port: 9092, rack: 3 }] },
      /membership contains an invalid node address/u],
    [{ brokers: [
      { nodeId: 1, host: '127.0.0.1', port: 9092 },
      { nodeId: 2, host: 'same', port: 9092 },
      { nodeId: 3, host: 'same', port: 9092 },
    ] },
      /membership repeats a listener address/u],
    [{ defaultReplicationFactor: 2 }, /replication factor must fit/u],
    [{ replicaLagTimeMaxMs: 0 }, /replica lag time max must be a positive/u],
    [{ maxTransactionTimeoutMs: 0 }, /transaction coordinator options contain invalid/u],
    [{ maxTransactionTimeoutMs: 0x8000_0000 }, /transaction coordinator options contain invalid/u],
    [{ transaction2PcEnabled: 1 }, /transaction coordinator options contain invalid/u],
    [{ delegationTokenSecretKey: 1 }, /delegation token settings contain invalid/u],
    [{ delegationTokenMaxLifetimeMs: 0 }, /delegation token settings contain invalid/u],
    [{ delegationTokenExpiryTimeMs: 0 }, /delegation token settings contain invalid/u],
    [{ delegationTokenExpiryCheckIntervalMs: 0x8000_0000 }, /delegation token settings contain invalid/u],
    [{ saslMechanisms: ['SCRAM-SHA-256', 'SCRAM-SHA-256'] }, /mechanisms must be unique/u],
    [{ saslMechanisms: ['PLAIN'] }, /requires a plainSaslAuthenticator/u],
    [{ saslMechanisms: ['SCRAM-SHA-256'], interBrokerSasl: { mechanism: 'PLAIN' },
      controllerTls: { key: 'private-key', cert: 'certificate', ca: 'ca', requestCert: true } },
      /inter-broker SASL must use a mechanism enabled/u],
    [{ saslMechanisms: ['SCRAM-SHA-256'], interBrokerSasl: { mechanism: 'scram-sha-512' },
      controllerTls: { key: 'private-key', cert: 'certificate', ca: 'ca', requestCert: true } },
      /inter-broker SASL must use a mechanism enabled/u],
    [{ saslMechanisms: ['SCRAM-SHA-256'], brokers: [
      { nodeId: 1, host: '127.0.0.1', port: 9092 }, { nodeId: 2, host: '127.0.0.2', port: 1 },
    ], controllerTls: {
      key: 'private-key', cert: 'certificate', ca: 'ca', requestCert: true,
    } }, /credentials are required/u],
    [{ maxRequestBytes: 0 }, /request size limit must be a positive/u],
    [{ maxRequestBytes: 0x8000_0000 }, /request size limit must be a positive/u],
    [{ maxResponseBytes: 0 }, /response size limit must be a positive/u],
    [{ maxBatchBytes: 60 }, /record batch size limit must be between/u],
    [{ producerIdExpirationMs: 0 }, /producer ID expiration must be a positive/u],
    [{ logSegmentBytes: 0 }, /log segment size must be at least 1 MiB/u],
    [{ logSegmentMs: 0n }, /log segment, retention, and timestamp settings are invalid/u],
    [{ logRetentionMs: -2n }, /log segment, retention, and timestamp settings are invalid/u],
    [{ logRetentionBytes: -2n }, /log segment, retention, and timestamp settings are invalid/u],
    [{ logRetentionCheckIntervalMs: 0 }, /log segment, retention, and timestamp settings are invalid/u],
    [{ tls: { key: 'private-key' } }, /listener BROKER TLS requires/u],
    [{ controllerTls: { cert: 'certificate' } }, /Kafka controller TLS requires/u],
  ];

  for (const [options, message] of invalidOptions) {
    assert.throws(() => createTestBrokerServer({ logDirectory, ...options }), message,
      `expected invalid broker options to be rejected: ${JSON.stringify(options, (_key, value) =>
        typeof value === 'bigint' ? `${value}n` : value)}`);
  }

  const broker = createTestBrokerServer({
    logDirectory,
    host: '0.0.0.0',
    brokers: [{ nodeId: 1, host: 'broker.example', port: 9092, rack: null }],
    saslMechanisms: ['SCRAM-SHA-256'],
    interBrokerSasl: { mechanism: 'scram-sha-256', username: 'inter-broker', password: 'secret' },
    controllerTls: controllerTestTls,
    tls: {
      key: 'private-key', cert: 'certificate', ca: 'ca', pfx: 'pfx', passphrase: 'passphrase', crl: 'crl',
      ciphers: 'ciphers', dhparam: 'dhparam', ecdhCurve: 'curve', secureOptions: 1, secureProtocol: 'protocol',
      sigalgs: 'sigalgs', minVersion: 'TLSv1.2', maxVersion: 'TLSv1.3', ALPNProtocols: ['kafka'],
    },
  });
  assert.equal(broker.address, undefined);
  assert.equal(broker.controllerAddress, undefined);
});

test('broker reports unavailable internal services before startup', () => {
  const broker = createTestBrokerServer({
    host: '127.0.0.1',
    port: 0,
    logDirectory: join(tmpdir(), 'kafka-broker-not-started'),
  });
  assert.throws(() => broker.requireLogManager(), /broker is not started/u);
  assert.throws(() => broker.requireProducerIdManager(), /producer ID manager is not available/u);
  assert.throws(() => broker.requireTransactionManager(), /transaction manager is not available/u);
  assert.throws(() => broker.requireShareStateManager(), /share state manager is not available/u);
  assert.throws(() => broker.requireShareFetchManager(), /share fetch manager is not available/u);
  assert.throws(() => broker.createShareStateClient(), /group coordinator is not started/u);
  assert.throws(() => broker.requireController(), /controller is not started/u);
  assert.throws(() => broker.requireGroupCoordinator(), /group coordinator is not started/u);
});

test('broker dispatch enforces listener, authentication, and API version gates', async () => {
  const broker = createTestBrokerServer({ logDirectory: join(tmpdir(), 'kafka-dispatch-gates') });
  const dispatch = (apiKey, apiVersion, listener = 'broker', saslSession = createKafkaSaslSession()) =>
    broker.dispatch({ apiKey, apiVersion, correlationId: 1, clientId: 'dispatch-test', body: new Uint8Array() },
      new AbortController().signal, listener, '127.0.0.1', 'dispatch-test', saslSession,
      { throttleTimeMs: 0, awaitedWaitMs: 0 });

  await assert.rejects(dispatch(0, 0, 'controller'), /not supported on the controller listener/u);
  await assert.rejects(dispatch(82, 0), /not supported on the broker listener/u);
  await assert.rejects(dispatch(58, 0), /only supported on the controller listener/u);

  const unauthenticated = createKafkaSaslSession(['SCRAM-SHA-256']);
  await assert.rejects(dispatch(0, 3, 'broker', unauthenticated), /authentication is required/u);

  await assert.rejects(dispatch(61, -1), /DescribeProducers API version -1 is not supported/u);
  await assert.rejects(dispatch(61, 1), /DescribeProducers API version 1 is not supported/u);
  await assert.rejects(dispatch(71, -1), /GetTelemetrySubscriptions API version -1 is not supported/u);
  await assert.rejects(dispatch(72, 3), /PushTelemetry API version 3 is not supported/u);

  const routes = [
    ...broker.apiVersionsForListener('broker').map((version) => ({ ...version, listener: 'broker' })),
    ...broker.apiVersionsForListener('controller').map((version) => ({ ...version, listener: 'controller' })),
  ];
  for (const { apiKey, minVersion, maxVersion, listener } of routes) {
    for (const apiVersion of new Set([minVersion - 1, maxVersion + 1])) {
      try {
        const response = await broker.dispatch({
          apiKey,
          apiVersion,
          correlationId: 1,
          clientId: 'version-boundary-test',
          body: new Uint8Array(),
        }, new AbortController().signal, listener, '127.0.0.1', `version-boundary:${listener}:${apiKey}`,
        createKafkaSaslSession(), { throttleTimeMs: 0, awaitedWaitMs: 0 });
        assert.ok(response === null || response instanceof Uint8Array);
      } catch (cause) {
        assert.ok(cause instanceof Error);
      }
    }
  }
});

test('started broker dispatches malformed requests across its advertised APIs', async (t) => {
  const { broker } = await startBroker(t);
  const routes = [
    ...broker.apiVersionsForListener('broker').map((version) => ({ ...version, listener: 'broker' })),
    ...broker.apiVersionsForListener('controller').map((version) => ({ ...version, listener: 'controller' })),
  ];
  const distinctRoutes = [...new Map(routes.map((route) =>
    [`${route.listener}:${route.apiKey}`, route])).values()];

  for (const { apiKey, minVersion, listener } of distinctRoutes) {
    try {
      const response = await broker.dispatch({
        apiKey,
        apiVersion: minVersion,
        correlationId: 1,
        clientId: 'started-dispatch-test',
        body: new Uint8Array(),
      }, new AbortController().signal, listener, '127.0.0.1', `started-dispatch:${listener}:${apiKey}`,
      createKafkaSaslSession(), { throttleTimeMs: 0, awaitedWaitMs: 0 });
      assert.ok(response === null || response instanceof Uint8Array, `API ${apiKey} returned a response body`);
    } catch (cause) {
      assert.ok(cause instanceof Error, `API ${apiKey} should reject an empty request with an Error`);
    }
  }

  assert.ok(distinctRoutes.length > 70);
});

test('broker heartbeat retries controller endpoints and surfaces controller errors', async (t) => {
  const { broker } = await startBroker(t);
  const controller = broker.controller;
  const logManager = broker.logManager;
  assert.ok(controller);
  assert.ok(logManager);

  const originalQuorumState = controller.quorumState;
  const originalEndpoints = broker.brokerLifecycleEndpoints;
  const originalBrokerHeartbeat = KafkaRaftPeerClient.prototype.brokerHeartbeat;
  const originalBrokerEpoch = broker.brokerEpochValue;
  const originalBrokerFenced = broker.brokerFenced;
  const originalReadyToUnfence = broker.brokerReadyToUnfence;
  const endpoints = [1, 2, 3, 4].map((port) => ({ name: 'CONTROLLER', host: '127.0.0.1', port }));
  const attempts = [];
  const heartbeatTimeouts = [];
  broker.brokerEpochValue = 1n;
  controller.quorumState = { ...originalQuorumState, leaderId: originalQuorumState.leaderId + 1 };
  broker.brokerLifecycleEndpoints = () => endpoints;
  KafkaRaftPeerClient.prototype.brokerHeartbeat = async function brokerHeartbeat() {
    attempts.push(this.options.endpoint.port);
    heartbeatTimeouts.push(this.options.requestTimeoutMs);
    if (this.options.endpoint.port === 1) {
      return { errorCode: 41, isFenced: true, shouldShutDown: false };
    }
    if (this.options.endpoint.port === 2) {
      return { errorCode: 8, isFenced: true, shouldShutDown: false };
    }
    if (this.options.endpoint.port === 3) {
      throw new Error('controller endpoint is temporarily unavailable');
    }
    return { errorCode: 0, isFenced: false, shouldShutDown: false };
  };
  try {
    assert.equal((await broker.sendBrokerHeartbeat(logManager, controller))?.errorCode, 0);
    assert.deepEqual(attempts, [1, 2, 3, 4]);
    assert.deepEqual(heartbeatTimeouts, [1_000, 1_000, 1_000, 1_000]);

    broker.brokerFenced = true;
    broker.brokerReadyToUnfence = true;
    assert.equal((await broker.sendBrokerHeartbeat(logManager, controller))?.errorCode, 0);
    assert.deepEqual(heartbeatTimeouts.slice(4), [35_000, 35_000, 35_000, 35_000]);
    broker.brokerFenced = originalBrokerFenced;
    broker.brokerReadyToUnfence = originalReadyToUnfence;

    broker.brokerLifecycleEndpoints = () => [endpoints[0]];
    KafkaRaftPeerClient.prototype.brokerHeartbeat = async () => ({
      errorCode: 31,
      isFenced: true,
      shouldShutDown: false,
    });
    await assert.rejects(broker.sendBrokerHeartbeat(logManager, controller),
      (error) => error instanceof KafkaBrokerError && error.errorCode === 31);

    broker.brokerEpochValue = undefined;
    assert.equal(await broker.sendBrokerHeartbeat(logManager, controller), undefined);
  } finally {
    broker.brokerFenced = originalBrokerFenced;
    broker.brokerReadyToUnfence = originalReadyToUnfence;
    broker.brokerEpochValue = originalBrokerEpoch;
    broker.brokerLifecycleEndpoints = originalEndpoints;
    controller.quorumState = originalQuorumState;
    KafkaRaftPeerClient.prototype.brokerHeartbeat = originalBrokerHeartbeat;
  }
});

test('broker registration retries controller endpoints and reports terminal failures', async (t) => {
  const { broker } = await startBroker(t);
  const controller = broker.controller;
  const logManager = broker.logManager;
  assert.ok(controller);
  assert.ok(logManager);

  const originalEndpoints = broker.brokerLifecycleEndpoints;
  const originalRegisterBroker = KafkaRaftPeerClient.prototype.registerBroker;
  const originalClosing = broker.closing;
  const endpoints = [1, 2, 3, 4, 5].map((port) => ({ name: 'CONTROLLER', host: '127.0.0.1', port }));
  const attempts = [];
  const requests = [];
  broker.brokerLifecycleEndpoints = () => endpoints;
  KafkaRaftPeerClient.prototype.registerBroker = async function registerBroker(apiVersion, request) {
    attempts.push(this.options.endpoint.port);
    requests.push({ apiVersion, request });
    if (this.options.endpoint.port === 1) {
      throw new Error('controller endpoint is temporarily unavailable');
    }
    if (this.options.endpoint.port === 2) {
      return { errorCode: 41, brokerEpoch: -1n };
    }
    if (this.options.endpoint.port === 3) {
      return { errorCode: 8, brokerEpoch: -1n };
    }
    if (this.options.endpoint.port === 4) {
      return { errorCode: 101, brokerEpoch: -1n };
    }
    return { errorCode: 0, brokerEpoch: 17n };
  };
  try {
    assert.deepEqual(await broker.registerBrokerWithController(logManager, controller), { brokerEpoch: 17n });
    assert.deepEqual(attempts, [1, 2, 3, 4, 5]);
    assert.equal(requests.at(-1)?.apiVersion, 4);
    assert.equal(requests.at(-1)?.request.brokerId, 1);
    assert.equal(requests.at(-1)?.request.clusterId, logManager.clusterId);
    assert.equal(requests.at(-1)?.request.previousBrokerEpoch,
      logManager.getBrokerRegistration(1)?.brokerEpoch ?? -1n);

    broker.brokerLifecycleEndpoints = () => [endpoints[0]];
    KafkaRaftPeerClient.prototype.registerBroker = async () => ({ errorCode: 31, brokerEpoch: -1n });
    await assert.rejects(broker.registerBrokerWithController(logManager, controller),
      (error) => error instanceof KafkaBrokerError && error.errorCode === 31);

    KafkaRaftPeerClient.prototype.registerBroker = async () => ({ errorCode: 0, brokerEpoch: -1n });
    await assert.rejects(broker.registerBrokerWithController(logManager, controller),
      (error) => error instanceof KafkaBrokerError && error.errorCode === 0);

    broker.closing = true;
    await assert.rejects(broker.registerBrokerWithController(logManager, controller),
      (error) => error instanceof KafkaProtocolError && /Timed out waiting/.test(error.message));
    broker.closing = originalClosing;

    Object.defineProperty(broker, 'address', { configurable: true, value: undefined });
    await assert.rejects(broker.registerBrokerWithController(logManager, controller),
      (error) => error instanceof KafkaProtocolError && /failed to acquire a listening address/.test(error.message));
    delete broker.address;
  } finally {
    broker.closing = originalClosing;
    delete broker.address;
    broker.brokerLifecycleEndpoints = originalEndpoints;
    KafkaRaftPeerClient.prototype.registerBroker = originalRegisterBroker;
  }
});

test('UpdateFeatures validates, authorizes, forwards, and applies requests by listener role', async (t) => {
  const { broker } = await startBroker(t);
  const controller = broker.controller;
  assert.ok(controller);
  const originalAuthorization = broker.isAuthorized;
  const originalEndpoints = broker.brokerAddresses;
  const originalForward = broker.forwardUpdateFeaturesRequest;
  const originalHandleUpdate = controller.handleUpdateFeaturesRequest;
  const originalQuorumState = controller.quorumState;
  const requestBody = encodeUpdateFeaturesRequest(2, {
    timeoutMs: 0,
    featureUpdates: [],
    validateOnly: true,
  });
  try {
    const malformed = decodeUpdateFeaturesResponse(2,
      await broker.updateFeaturesResponse(2, new Uint8Array(), 'broker', 'User:coverage', '127.0.0.1'));
    assert.equal(malformed.errorCode, 42);
    assert.match(malformed.errorMessage ?? '', /malformed/);

    broker.isAuthorized = () => false;
    const denied = decodeUpdateFeaturesResponse(2,
      await broker.updateFeaturesResponse(2, requestBody, 'broker', 'User:coverage', '127.0.0.1'));
    assert.equal(denied.errorCode, 31);
    assert.match(denied.errorMessage ?? '', /not authorized/);

    broker.isAuthorized = () => true;
    controller.quorumState = { ...originalQuorumState, leaderId: originalQuorumState.leaderId + 1 };
    broker.brokerAddresses = () => [{ nodeId: controller.leaderId, host: '127.0.0.1', port: 19094 }];
    broker.forwardUpdateFeaturesRequest = async () => {
      throw new Error('controller feature endpoint is unavailable');
    };
    const forwardingFailure = decodeUpdateFeaturesResponse(2,
      await broker.updateFeaturesResponse(2, requestBody, 'broker', 'User:coverage', '127.0.0.1'));
    assert.equal(forwardingFailure.errorCode, 96);
    assert.equal(forwardingFailure.errorMessage, 'controller feature endpoint is unavailable');

    const appliedBody = Uint8Array.of(4, 5, 6);
    controller.handleUpdateFeaturesRequest = async () => appliedBody;
    assert.deepEqual(await broker.updateFeaturesResponse(2, requestBody, 'controller', 'User:coverage', '127.0.0.1'),
      appliedBody);
    broker.brokerAddresses = () => [];
    assert.deepEqual(await broker.updateFeaturesResponse(2, requestBody, 'broker', 'User:coverage', '127.0.0.1'),
      appliedBody);
  } finally {
    broker.isAuthorized = originalAuthorization;
    broker.brokerAddresses = originalEndpoints;
    broker.forwardUpdateFeaturesRequest = originalForward;
    controller.handleUpdateFeaturesRequest = originalHandleUpdate;
    controller.quorumState = originalQuorumState;
  }
});

test('UnregisterBroker authorizes mutations and routes requests to the active controller', async (t) => {
  const { broker } = await startBroker(t);
  const controller = broker.controller;
  assert.ok(controller);
  const originalAuthorization = broker.isAuthorized;
  const originalAddresses = broker.brokerAddresses;
  const originalForward = broker.forwardUnregisterBrokerRequest;
  const originalHandle = controller.handleUnregisterBrokerRequest;
  const originalQuorumState = controller.quorumState;
  const requestBody = encodeUnregisterBrokerRequest(0, { brokerId: 1 });
  try {
    broker.isAuthorized = () => false;
    const denied = decodeUnregisterBrokerResponse(await broker.unregisterBrokerResponse(
      0, requestBody, 'broker', 'User:coverage', '127.0.0.1',
    ));
    assert.equal(denied.errorCode, 31);

    broker.isAuthorized = () => true;
    controller.quorumState = { ...originalQuorumState, leaderId: originalQuorumState.leaderId + 1 };
    broker.brokerAddresses = () => [{ nodeId: controller.leaderId, host: '127.0.0.1', port: 19094 }];
    broker.forwardUnregisterBrokerRequest = async () => {
      throw new Error('controller unregister endpoint is unavailable');
    };
    const forwardingFailure = decodeUnregisterBrokerResponse(await broker.unregisterBrokerResponse(
      0, requestBody, 'broker', 'User:coverage', '127.0.0.1',
    ));
    assert.equal(forwardingFailure.errorCode, 8);
    assert.equal(forwardingFailure.errorMessage, 'controller unregister endpoint is unavailable');

    const controllerResponse = Uint8Array.of(7, 8, 9);
    controller.handleUnregisterBrokerRequest = async () => controllerResponse;
    broker.brokerAddresses = () => [];
    assert.deepEqual(await broker.unregisterBrokerResponse(
      0, requestBody, 'broker', 'User:coverage', '127.0.0.1',
    ), controllerResponse);
    assert.deepEqual(await broker.unregisterBrokerResponse(
      0, requestBody, 'controller', 'User:coverage', '127.0.0.1',
    ), controllerResponse);
  } finally {
    broker.isAuthorized = originalAuthorization;
    broker.brokerAddresses = originalAddresses;
    broker.forwardUnregisterBrokerRequest = originalForward;
    controller.handleUnregisterBrokerRequest = originalHandle;
    controller.quorumState = originalQuorumState;
  }
});

test('topic creation validates each supported configuration value and accepts boundary values', async (t) => {
  const { client } = await startBroker(t);
  const invalidConfigs = [
    { name: 'bad-cleanup-policy', configs: [{ name: 'cleanup.policy', value: 'compact,delete,compact' }] },
    { name: 'bad-cleanup-name', configs: [{ name: 'cleanup.policy', value: 'archive' }] },
    { name: 'unsupported-config-name', configs: [{ name: 'unsupported.config', value: 'value' }] },
    { name: 'bad-segment-bytes-text', configs: [{ name: 'segment.bytes', value: '1MiB' }] },
    { name: 'bad-segment-bytes-range', configs: [{ name: 'segment.bytes', value: '1024' }] },
    { name: 'bad-segment-ms-text', configs: [{ name: 'segment.ms', value: 'soon' }] },
    { name: 'bad-segment-ms-range', configs: [{ name: 'segment.ms', value: '0' }] },
    { name: 'bad-retention-ms-range', configs: [{ name: 'retention.ms', value: '-2' }] },
    { name: 'bad-retention-bytes-text', configs: [{ name: 'retention.bytes', value: 'unlimited' }] },
    { name: 'bad-min-insync-zero', configs: [{ name: 'min.insync.replicas', value: '0' }] },
    { name: 'bad-min-insync-text', configs: [{ name: 'min.insync.replicas', value: 'many' }] },
    { name: 'bad-min-insync-range', configs: [{ name: 'min.insync.replicas', value: '2147483648' }] },
    { name: 'bad-min-compaction-range', configs: [{ name: 'min.compaction.lag.ms', value: '-1' }] },
    { name: 'bad-max-compaction-range', configs: [{ name: 'max.compaction.lag.ms', value: '0' }] },
    { name: 'bad-cleanable-ratio-empty', configs: [{ name: 'min.cleanable.dirty.ratio', value: ' ' }] },
    { name: 'bad-cleanable-ratio-range', configs: [{ name: 'min.cleanable.dirty.ratio', value: '1.1' }] },
  ];
  const invalid = await client.createTopics({
    topics: invalidConfigs.map(({ name, configs }) => ({ name, numPartitions: 1, replicationFactor: 1, configs })),
  });
  assert.deepEqual(invalid.topics.map(({ errorCode }) => errorCode), Array(invalidConfigs.length).fill(40));

  const valid = await client.createTopics({ topics: [{
    name: 'valid-topic-config-boundaries',
    numPartitions: 1,
    replicationFactor: 1,
    configs: [
      { name: 'cleanup.policy', value: 'delete,compact' },
      { name: 'segment.bytes', value: '1048576' },
      { name: 'segment.ms', value: '1' },
      { name: 'retention.ms', value: '-1' },
      { name: 'retention.bytes', value: '-1' },
      { name: 'delete.retention.ms', value: '0' },
      { name: 'min.insync.replicas', value: '2' },
      { name: 'min.compaction.lag.ms', value: '0' },
      { name: 'max.compaction.lag.ms', value: '1' },
      { name: 'min.cleanable.dirty.ratio', value: '0' },
    ],
  }] });
  assert.equal(valid.topics[0]?.errorCode, 0);
  const nullValue = await client.createTopics({ topics: [{
    name: 'null-topic-config-value',
    numPartitions: 1,
    replicationFactor: 1,
    configs: [{ name: 'retention.ms', value: null }],
  }] });
  assert.equal(nullValue.topics[0]?.errorCode, 0);
});

test('broker connection acceptance rechecks readiness after quota and destroys malformed frames', async (t) => {
  const { broker } = await startBroker(t);
  const originalClosing = broker.closing;
  const originalBrokerFenced = broker.brokerFenced;
  const originalRecordConnectionCreation = broker.clientQuotaManager.recordConnectionCreation;
  const originalAcceptWithQuota = broker.acceptWithQuota;
  const fakeSocket = () => ({
    destroyed: false,
    remoteAddress: '127.0.0.1',
    destroy() { this.destroyed = true; },
  });
  try {
    broker.brokerFenced = true;
    const notReady = fakeSocket();
    await broker.acceptWithQuota(notReady, 'broker');
    assert.equal(notReady.destroyed, true);

    broker.brokerFenced = false;
    broker.clientQuotaManager.recordConnectionCreation = async () => false;
    const quotaDenied = fakeSocket();
    await broker.acceptWithQuota(quotaDenied, 'broker');
    assert.equal(quotaDenied.destroyed, true);

    let resolveQuota;
    broker.clientQuotaManager.recordConnectionCreation = () => new Promise((resolve) => { resolveQuota = resolve; });
    const setup = fakeSocket();
    const pendingAcceptance = broker.acceptWithQuota(setup, 'broker');
    broker.closing = true;
    resolveQuota(true);
    await pendingAcceptance;
    assert.equal(setup.destroyed, true);

    broker.closing = false;
    broker.clientQuotaManager.recordConnectionCreation = async () => true;
    const accepted = new EventEmitter();
    Object.assign(accepted, {
      destroyed: false,
      remoteAddress: '127.0.0.1',
      remotePort: 50_000,
      setNoDelay() {},
      pause() {},
      resume() {},
      destroy() { this.destroyed = true; },
    });
    await broker.acceptWithQuota(accepted, 'broker');
    accepted.emit('data', Buffer.from([255, 255, 255, 255]));
    await new Promise((resolve) => setImmediate(resolve));
    assert.equal(accepted.destroyed, true);
    accepted.emit('error', new Error('accepted socket failed'));
    accepted.emit('close');

    const closingData = new EventEmitter();
    Object.assign(closingData, {
      destroyed: false,
      remoteAddress: '127.0.0.1',
      remotePort: 50_001,
      setNoDelay() {},
      pause() {},
      resume() {},
      destroy() { this.destroyed = true; },
    });
    await broker.acceptWithQuota(closingData, 'broker');
    broker.closing = true;
    closingData.emit('data', Buffer.from([0, 0, 0, 0]));
    assert.equal(closingData.destroyed, true);
    broker.closing = false;

    const pendingError = new EventEmitter();
    Object.assign(pendingError, {
      pause() {},
      destroyed: false,
      destroy() { this.destroyed = true; },
    });
    let rejectAcceptance;
    broker.acceptWithQuota = () => new Promise((_resolve, reject) => { rejectAcceptance = reject; });
    broker.accept(pendingError, 'broker', 'BROKER');
    pendingError.emit('error', new Error('pending socket failed'));
    assert.equal(pendingError.destroyed, true);
    rejectAcceptance(new Error('connection setup failed'));
    await new Promise((resolve) => setImmediate(resolve));
    assert.equal(pendingError.destroyed, true);
  } finally {
    broker.closing = originalClosing;
    broker.brokerFenced = originalBrokerFenced;
    broker.clientQuotaManager.recordConnectionCreation = originalRecordConnectionCreation;
    broker.acceptWithQuota = originalAcceptWithQuota;
  }
});

test('broker pauses socket reads until the connection request queue drains', async (t) => {
  const { broker } = await startBroker(t);
  const originalDispatch = broker.dispatch;
  let resolveDispatch;
  let paused = false;
  const socket = new EventEmitter();
  Object.assign(socket, {
    destroyed: false,
    remoteAddress: '127.0.0.1',
    remotePort: 50_002,
    setNoDelay() {},
    pause() { paused = true; },
    resume() { paused = false; },
    destroy() { this.destroyed = true; },
    end() { this.destroyed = true; },
  });
  try {
    broker.dispatch = () => new Promise((resolve) => { resolveDispatch = resolve; });
    await broker.acceptWithQuota(socket, 'broker');
    assert.equal(paused, false);

    socket.emit('data', Buffer.from([0, 0, 0, 10, 0, 18, 0, 0, 0, 0, 0, 7, 255, 255]));
    assert.equal(paused, true);
    await new Promise((resolve) => setImmediate(resolve));
    assert.equal(typeof resolveDispatch, 'function');

    resolveDispatch(null);
    await new Promise((resolve) => setImmediate(resolve));
    assert.equal(paused, false);
  } finally {
    broker.dispatch = originalDispatch;
    socket.destroy();
    socket.emit('close');
  }
});

test('broker enforces total and per-IP connection caps and releases slots on close', async (t) => {
  const { address } = await startBroker(t, {
    host: '127.0.0.1',
    maxConnections: 2,
    maxConnectionsPerIp: 1,
    connectionsMaxIdleMs: 0,
  });
  const connect = (localAddress) => openRawSocket({
    host: '127.0.0.1',
    port: address.port,
    localAddress,
  });
  const first = connect('127.0.0.1');
  let perIpRejected;
  let otherIp;
  let globalRejected;
  let releasedIp;
  try {
    await first.connected;
    perIpRejected = connect('127.0.0.1');
    await waitForSocketClose(perIpRejected.closed);
    otherIp = connect('127.0.0.2');
    await otherIp.connected;
    globalRejected = connect('127.0.0.3');
    await waitForSocketClose(globalRejected.closed);
    assert.equal(first.socket.destroyed, false);
    assert.equal(otherIp.socket.destroyed, false);

    first.socket.destroy();
    await waitForSocketClose(first.closed);
    releasedIp = connect('127.0.0.1');
    await releasedIp.connected;
    releasedIp.socket.destroy();
    otherIp.socket.destroy();
    await Promise.all([waitForSocketClose(releasedIp.closed), waitForSocketClose(otherIp.closed)]);
  } finally {
    first.socket.destroy();
    perIpRejected?.socket.destroy();
    otherIp?.socket.destroy();
    globalRejected?.socket.destroy();
    releasedIp?.socket.destroy();
  }
});

test('broker closes idle sockets while preserving requests that are still running', async (t) => {
  const { address, broker } = await startBroker(t, { connectionsMaxIdleMs: 100 });
  const idle = openRawSocket({ host: address.host, port: address.port });
  await idle.connected;
  await waitForSocketClose(idle.closed, 2_000);

  const originalDispatch = broker.dispatch;
  broker.dispatch = () => new Promise((resolve) => setTimeout(() => resolve(null), 300));
  const active = openRawSocket({ host: address.host, port: address.port });
  try {
    await active.connected;
    const requestBody = new KafkaEncoder()
      .writeInt16(18)
      .writeInt16(0)
      .writeInt32(7)
      .writeString('idle-timeout-test')
      .toUint8Array();
    active.socket.write(new KafkaEncoder()
      .writeInt32(requestBody.byteLength)
      .writeRawBytes(requestBody)
      .toUint8Array());
    await new Promise((resolve) => setTimeout(resolve, 180));
    assert.equal(active.socket.destroyed, false);
    await waitForSocketClose(active.closed, 2_000);
  } finally {
    active.socket.destroy();
    broker.dispatch = originalDispatch;
  }
});

test('SASL listener rejects an oversized unauthenticated frame from its length prefix', async (t) => {
  const { address } = await startBroker(t, {
    saslMechanisms: ['SCRAM-SHA-256'],
    maxUnauthenticatedRequestBytes: 32,
  });
  const socket = createConnection({ host: address.host, port: address.port });
  try {
    await new Promise((resolve, reject) => {
      let settled = false;
      const finish = (callback, value) => {
        if (settled) {return;}
        settled = true;
        clearTimeout(timeout);
        callback(value);
      };
      const timeout = setTimeout(() => {
        socket.destroy();
        finish(reject, new Error('SASL listener kept an oversized unauthenticated frame open'));
      }, 3_000);
      socket.once('error', (error) => {
        if (error.code !== 'ECONNRESET') {finish(reject, error);}
      });
      socket.once('close', () => finish(resolve));
      socket.once('connect', () => {
        const oversizedFramePrefix = Buffer.alloc(4);
        oversizedFramePrefix.writeInt32BE(33);
        socket.write(oversizedFramePrefix);
      });
    });
  } finally {
    socket.destroy();
  }
});

test('broker quota throttle wait handles an abort during listener registration', async (t) => {
  const { broker } = await startBroker(t);
  const originalAbortController = globalThis.AbortController;
  const originalRecordRequestTime = broker.clientQuotaManager.recordRequestTime;
  let aborted = false;
  let listenerRegistered = false;
  let abortListener;
  const signal = {
    get aborted() {
      return aborted;
    },
    addEventListener(_type, listener) {
      listenerRegistered = true;
      aborted = true;
      abortListener = listener;
    },
    removeEventListener(_type, listener) {
      if (abortListener === listener) {
        abortListener = undefined;
      }
    },
  };
  globalThis.AbortController = class {
    signal = signal;
    abort() {
      aborted = true;
      abortListener?.();
    }
  };
  broker.clientQuotaManager.recordRequestTime = () => 25;
  const socket = new EventEmitter();
  Object.assign(socket, {
    destroyed: false,
    remoteAddress: '127.0.0.1',
    remotePort: 50_002,
    writes: 0,
    setNoDelay() {},
    pause() {},
    resume() {},
    write() {
      this.writes += 1;
      return true;
    },
    destroy() {
      this.destroyed = true;
    },
  });
  try {
    await broker.acceptWithQuota(socket, 'broker');
    const requestBody = new KafkaEncoder()
      .writeInt16(18)
      .writeInt16(0)
      .writeInt32(1)
      .writeString('quota-abort-race')
      .toUint8Array();
    socket.emit('data', new KafkaEncoder()
      .writeInt32(requestBody.byteLength)
      .writeRawBytes(requestBody)
      .toUint8Array());
    const writeDeadline = Date.now() + 3_000;
    while (socket.writes === 0 && Date.now() < writeDeadline) {
      await new Promise((resolve) => setTimeout(resolve, 5));
    }
    assert.equal(socket.writes, 1);
    await Promise.all(broker.requestTasks);
    assert.equal(listenerRegistered, true);
    assert.equal(aborted, true);
  } finally {
    socket.emit('close');
    broker.clientQuotaManager.recordRequestTime = originalRecordRequestTime;
    globalThis.AbortController = originalAbortController;
  }
});

test('broker background refresh workers contain failures and gate token sweeps by leadership', async (t) => {
  const warnings = [];
  const { broker } = await startBroker(t, {
    delegationTokenSecretKey: 'worker-coverage-secret',
    onLog: (event) => warnings.push(event),
  });
  const logManager = broker.logManager;
  const controller = broker.controller;
  assert.ok(logManager && controller);

  const progressTracker = broker.replicaProgressTracker;
  const refreshReplicas = progressTracker.refreshAllInSyncReplicas;
  await broker.stopReplicaIsrRefresh();
  progressTracker.refreshAllInSyncReplicas = async () => { throw new Error('replica refresh failed'); };
  const originalSetInterval = globalThis.setInterval;
  let refreshTick;
  try {
    globalThis.setInterval = (callback, delay, ...args) => {
      if (!refreshTick) {
        refreshTick = callback;
      }
      return Reflect.apply(originalSetInterval, globalThis, [callback, delay, ...args]);
    };
    broker.startReplicaIsrRefresh(logManager);
    refreshTick?.();
    broker.startReplicaIsrRefresh(logManager);
    await broker.replicaIsrRefreshTask;
    assert.ok(warnings.some((event) => event.component === 'replica' &&
      event.message.includes('in-sync replica refresh failed')));
  } finally {
    globalThis.setInterval = originalSetInterval;
    await broker.stopReplicaIsrRefresh();
    progressTracker.refreshAllInSyncReplicas = refreshReplicas;
  }

  const getDelegationTokens = logManager.getDelegationTokens;
  await broker.stopDelegationTokenExpirySweep();
  logManager.getDelegationTokens = () => { throw new Error('delegation token storage unavailable'); };
  try {
    broker.startDelegationTokenExpirySweep(logManager, controller);
    await broker.delegationTokenExpiryTask;
    assert.ok(warnings.some((event) => event.component === 'broker' &&
      event.message.includes('delegation token expiry sweep failed')));
    await broker.stopDelegationTokenExpirySweep();

    const serializeMutation = broker.serializeDelegationTokenMutation;
    broker.serializeDelegationTokenMutation = async (operation) => {
      Object.defineProperty(controller, 'isLeader', { configurable: true, value: false });
      return operation();
    };
    try {
      await broker.sweepExpiredDelegationTokens(logManager, controller);
    } finally {
      broker.serializeDelegationTokenMutation = serializeMutation;
      delete controller.isLeader;
    }

    Object.defineProperty(controller, 'isLeader', { configurable: true, value: false });
    broker.startDelegationTokenExpirySweep(logManager, controller);
    await broker.stopDelegationTokenExpirySweep();
  } finally {
    logManager.getDelegationTokens = getDelegationTokens;
    delete controller.isLeader;
  }
});

test('Metadata handles topic-ID lookups and maps automatic topic creation outcomes', async (t) => {
  const { broker, client } = await startBroker(t);
  await client.connect();
  const createdName = 'metadata-auto-created-orders';
  const created = await client.fetchMetadata([createdName]);
  assert.equal(created.topics.find(({ name }) => name === createdName)?.errorCode, 0);
  assert.ok(broker.logManager?.getTopicId(createdName));

  const dispatchMetadata = (apiVersion, body) => broker.dispatch({
    apiKey: 3,
    apiVersion,
    correlationId: 1,
    clientId: 'metadata-auto-create-test',
    body,
  }, new AbortController().signal, 'broker', '127.0.0.1', 'metadata-auto-create-test',
  createKafkaSaslSession(), { throttleTimeMs: 0, awaitedWaitMs: 0 });

  const duplicateNames = decodeMetadataResponse(13, await dispatchMetadata(13,
    encodeMetadataRequest(13, ['orders', 'orders'], false)));
  assert.equal(duplicateNames.topics.filter(({ name }) => name === 'orders').length, 1);

  const nonzeroTopicId = Uint8Array.from({ length: 16 }, (_, index) => Number(index === 0));
  const unsupportedTopicIdLookup = new KafkaEncoder()
    .writeCompactNullableArray([null], (_topic, output) => output
      .writeRawBytes(nonzeroTopicId)
      .writeCompactString('orders')
      .writeTaggedFields())
    .writeBoolean(false)
    .writeBoolean(false)
    .writeBoolean(false)
    .writeTaggedFields()
    .toUint8Array();
  await assert.rejects(dispatchMetadata(10, unsupportedTopicIdLookup), /does not support topic ID lookups/u);

  const missingTopicName = new KafkaEncoder()
    .writeCompactNullableArray([null], (_topic, output) => output
      .writeRawBytes(new Uint8Array(16))
      .writeCompactNullableString(null)
      .writeTaggedFields())
    .writeBoolean(false)
    .writeBoolean(false)
    .writeTaggedFields()
    .toUint8Array();
  await assert.rejects(dispatchMetadata(12, missingTopicName), /requires a topic name for name lookups/u);

  const unknownTopicId = decodeMetadataResponse(12, await dispatchMetadata(12,
    encodeMetadataRequest(12, [{ name: null, topicId: 'AgICAgICAgICAgICAgICAg' }], false)));
  assert.equal(unknownTopicId.topics[0]?.errorCode, 100);

  const originalAuthorization = broker.isAuthorized;
  broker.isAuthorized = (principal, host, resourceType, resourceName, operation) =>
    operation === kafkaAclOperations.create
      ? false
      : originalAuthorization.call(broker, principal, host, resourceType, resourceName, operation);
  try {
    const denied = decodeMetadataResponse(13, await dispatchMetadata(13,
      encodeMetadataRequest(13, ['metadata-create-denied'], true)));
    assert.equal(denied.topics[0]?.errorCode, 29);
  } finally {
    broker.isAuthorized = originalAuthorization;
  }

  const logManager = broker.logManager;
  assert.ok(logManager);
  const originalEnsureTopic = logManager.ensureTopic;
  try {
    logManager.ensureTopic = async (name) => { throw new KafkaMetadataCommitTimeoutError(name); };
    const timedOut = decodeMetadataResponse(13, await dispatchMetadata(13,
      encodeMetadataRequest(13, ['metadata-create-timeout'], true)));
    assert.equal(timedOut.topics[0]?.errorCode, 3);
    logManager.ensureTopic = async () => { throw new Error('metadata storage unavailable'); };
    await assert.rejects(dispatchMetadata(13, encodeMetadataRequest(13, ['metadata-create-failed'], true)),
      /metadata storage unavailable/u);
  } finally {
    logManager.ensureTopic = originalEnsureTopic;
  }
});

test('broker forwards feature, unregistration, and SCRAM mutations with matching API versions', async (t) => {
  const { broker } = await startBroker(t);
  const prototype = KafkaConnection.prototype;
  const originalConnect = prototype.connect;
  const originalRequest = prototype.request;
  const originalClose = prototype.close;
  const requests = [];
  let closedConnections = 0;
  const requestBody = Uint8Array.of(1, 2, 3);
  const responseBody = Uint8Array.of(4, 5, 6);
  prototype.connect = async function connect() {};
  prototype.request = async function request(options) {
    requests.push(options);
    return { body: responseBody };
  };
  prototype.close = function close() {
    closedConnections += 1;
  };
  try {
    const controller = { nodeId: 2, host: '127.0.0.1', port: 19094 };
    assert.deepEqual(await broker.forwardUpdateFeaturesRequest(2, requestBody, controller), responseBody);
    assert.deepEqual(await broker.forwardUnregisterBrokerRequest(0, requestBody, controller), responseBody);
    assert.deepEqual(await broker.forwardScramAlterRequest(requestBody, controller), responseBody);
  } finally {
    prototype.connect = originalConnect;
    prototype.request = originalRequest;
    prototype.close = originalClose;
  }

  assert.deepEqual(requests.map(({ apiKey, apiVersion, body, requestHeaderVersion, responseHeaderVersion }) => ({
    apiKey, apiVersion, body, requestHeaderVersion, responseHeaderVersion,
  })), [
    { apiKey: 57, apiVersion: 2, body: requestBody, requestHeaderVersion: 2, responseHeaderVersion: 1 },
    { apiKey: 64, apiVersion: 0, body: requestBody, requestHeaderVersion: 2, responseHeaderVersion: 1 },
    { apiKey: 51, apiVersion: 0, body: requestBody, requestHeaderVersion: 2, responseHeaderVersion: 1 },
  ]);
  assert.equal(closedConnections, 3);
});

test('controller listener dispatches Raft vote, epoch, and partition APIs', async (t) => {
  const { broker } = await startBroker(t);
  const controller = broker.controller;
  const logManager = broker.logManager;
  assert.ok(controller);
  assert.ok(logManager);
  const identity = logManager.storageIdentity;
  const session = createKafkaSaslSession();
  const dispatch = (apiKey, apiVersion, body) => broker.dispatch({
    apiKey,
    apiVersion,
    correlationId: 1,
    clientId: 'raft-dispatch-test',
    body,
  }, new AbortController().signal, 'controller', '127.0.0.1', 'raft-dispatch-test:1', session, {
    throttleTimeMs: 0,
    awaitedWaitMs: 0,
  });

  const vote = decodeVoteResponse(2, await dispatch(52, 2, encodeVoteRequest({
    apiVersion: 2,
    clusterId,
    voterId: identity.nodeId,
    topics: [{ name: '__cluster_metadata', partitions: [{
      partitionIndex: 0,
      replicaEpoch: controller.epoch + 1,
      replicaId: identity.nodeId,
      replicaDirectoryId: identity.directoryId,
      voterDirectoryId: identity.directoryId,
      lastOffsetEpoch: logManager.metadataLogLastFetchedEpoch,
      lastOffset: logManager.metadataLogEndOffset,
      preVote: false,
    }] }],
  })));
  assert.equal(vote.topics[0]?.partitions[0]?.voteGranted, true);

  const beginEpoch = decodeBeginQuorumEpochResponse(await dispatch(53, 1, encodeBeginQuorumEpochRequest({
    clusterId,
    voterId: identity.nodeId,
    topics: [{ name: '__cluster_metadata', partitions: [{
      partitionIndex: 0,
      voterDirectoryId: identity.directoryId,
      leaderId: identity.nodeId,
      leaderEpoch: controller.epoch,
    }] }],
    leaderEndpoints: [],
  })));
  assert.equal(beginEpoch.topics[0]?.partitions[0]?.errorCode, 0);

  const endEpoch = decodeEndQuorumEpochResponse(await dispatch(54, 1, encodeEndQuorumEpochRequest({
    clusterId,
    topics: [{ name: '__cluster_metadata', partitions: [{
      partitionIndex: 0,
      leaderId: controller.leaderId,
      leaderEpoch: controller.epoch,
      preferredCandidates: [],
    }] }],
    leaderEndpoints: [],
  })));
  assert.equal(endEpoch.topics[0]?.partitions[0]?.errorCode, 0);

  const created = await logManager.createTopicIfAbsent('raft-dispatch-orders', 1, 100);
  const topicId = logManager.getTopicId('raft-dispatch-orders');
  const partition = topicId ? logManager.getPartitionRecord(topicId, 0) : undefined;
  assert.ok(topicId);
  assert.ok(partition);
  const alteredPartition = decodeAlterPartitionResponseV2(await dispatch(56, 2,
    encodeAlterPartitionRequestV2({
      brokerId: identity.nodeId,
      brokerEpoch: broker.brokerEpochValue,
      topics: [{ topicId, partitions: [{
        partitionIndex: 0,
        leaderEpoch: partition.leaderEpoch,
        newIsr: partition.isr,
        leaderRecoveryState: partition.leaderRecoveryState,
        partitionEpoch: partition.partitionEpoch,
      }] }],
    })));
  assert.equal(created.created, true);
  assert.equal(alteredPartition.topics[0]?.partitions[0]?.errorCode, 0);
});

test('controller listener denies Raft mutations and fetches before decoding their payloads', async (t) => {
  const { broker } = await startBroker(t);
  const originalAuthorization = broker.isAuthorized;
  broker.isAuthorized = () => false;
  const dispatch = (apiKey, apiVersion, body = new Uint8Array()) => broker.dispatch({
    apiKey,
    apiVersion,
    correlationId: 1,
    clientId: 'raft-authz-test',
    body,
  }, new AbortController().signal, 'controller', '127.0.0.1', 'raft-authz-test:1', createKafkaSaslSession(), {
    throttleTimeMs: 0,
    awaitedWaitMs: 0,
  });
  try {
    assert.equal(decodeVoteResponse(2, await dispatch(52, 2)).errorCode, 31);
    assert.equal(decodeBeginQuorumEpochResponse(await dispatch(53, 1)).errorCode, 31);
    assert.equal(decodeEndQuorumEpochResponse(await dispatch(54, 1)).errorCode, 31);
    assert.equal(decodeAlterPartitionResponseV2(await dispatch(56, 2)).errorCode, 31);
    assert.equal(decodeRaftFetchResponseV12(await dispatch(1, 12)).errorCode, 31);
    assert.equal(decodeFetchSnapshotResponse(0, await dispatch(59, 0)).errorCode, 31);
    for (const version of [4, 6]) {
      const body = encodeFetchRequest(version, {
        maxWaitMs: 0, minBytes: 1, maxBytes: 1024,
        topics: [{ name: '__cluster_metadata', partitions: [{ partitionIndex: 0, fetchOffset: 0n, maxBytes: 1024 }] }],
      });
      const response = decodeFetchResponse(version, await dispatch(1, version, body));
      assert.equal(response.topics[0]?.partitions[0]?.errorCode, 31);
    }
  } finally {
    broker.isAuthorized = originalAuthorization;
  }
});

test('ListOffsets handles timestamp queries, duplicate partitions, and epoch validation', async (t) => {
  const { broker, client } = await startBroker(t);
  const logManager = broker.logManager;
  assert.ok(logManager);
  await client.connect();
  await client.createTopics({ topics: [{ name: 'offset-lookups', numPartitions: 10, replicationFactor: 1 }] });
  await client.send({ topic: 'offset-lookups', messages: Array.from({ length: 10 }, (_, partition) => [
    { value: `first-${partition}`, timestamp: 1_000, partition },
    { value: `second-${partition}`, timestamp: 2_000, partition },
  ]).flat() });

  const query = async (version, partitions, options = {}) => decodeListOffsetsResponse(version,
    await broker.listOffsetsResponse(version, encodeListOffsetsRequest(version, {
      replicaId: -1,
      isolationLevel: 0,
      timeoutMs: 0,
      topics: [{ name: 'offset-lookups', partitions }],
      ...options,
    }), 'User:ANONYMOUS', '127.0.0.1'));
  const offsets = await query(11, [
    { partitionIndex: 0, timestamp: listOffsetsEarliestTimestamp },
    { partitionIndex: 1, timestamp: listOffsetsLatestTimestamp },
    { partitionIndex: 2, timestamp: 1_500n },
    { partitionIndex: 3, timestamp: listOffsetsMaxTimestamp },
    { partitionIndex: 4, timestamp: listOffsetsEarliestLocalTimestamp },
    { partitionIndex: 5, timestamp: listOffsetsLatestTieredTimestamp },
    { partitionIndex: 6, timestamp: listOffsetsEarliestPendingUploadTimestamp },
    { partitionIndex: 7, timestamp: -7n },
    { partitionIndex: 8, timestamp: listOffsetsLatestTimestamp, currentLeaderEpoch: 0 },
    { partitionIndex: 9, timestamp: listOffsetsLatestTimestamp, currentLeaderEpoch: 2 },
    { partitionIndex: 12, timestamp: listOffsetsLatestTimestamp },
  ]);
  assert.deepEqual(offsets.topics[0]?.partitions.map(({ errorCode, offset }) => [errorCode, offset]), [
    [0, 0n],
    [0, 2n],
    [0, 1n],
    [0, 1n],
    [0, 0n],
    [0, -1n],
    [0, -1n],
    [35, -1n],
    [74, -1n],
    [75, -1n],
    [3, -1n],
  ]);
  const duplicate = await query(11, [
    { partitionIndex: 0, timestamp: listOffsetsLatestTimestamp },
    { partitionIndex: 0, timestamp: listOffsetsEarliestTimestamp },
  ]);
  assert.deepEqual(duplicate.topics[0]?.partitions.map(({ errorCode }) => errorCode), [42]);

  const stable = await query(11, [{ partitionIndex: 1, timestamp: listOffsetsLatestTimestamp }], {
    isolationLevel: 1,
  });
  assert.equal(stable.topics[0]?.partitions[0]?.offset, 2n);
  const timestampUnsupported = await query(6, [{ partitionIndex: 1, timestamp: listOffsetsMaxTimestamp }]);
  assert.equal(timestampUnsupported.topics[0]?.partitions[0]?.errorCode, 35);

  const maxTimestampLog = logManager.getTopic('offset-lookups')?.[3];
  assert.ok(maxTimestampLog);
  await maxTimestampLog.resetHighWatermark(1n);
  const aboveStableMaximum = await query(11, [{ partitionIndex: 3, timestamp: listOffsetsMaxTimestamp }]);
  assert.equal(aboveStableMaximum.topics[0]?.partitions[0]?.offset, -1n);

  const originalAuthorization = broker.isAuthorized;
  broker.isAuthorized = () => false;
  try {
    assert.equal((await query(11, [{ partitionIndex: 0, timestamp: listOffsetsLatestTimestamp }]))
      .topics[0]?.partitions[0]?.errorCode, 29);
  } finally {
    broker.isAuthorized = originalAuthorization;
  }

  const originalMetadataLookup = logManager.getTopicPartitionMetadata.bind(logManager);
  const originalTopicLookup = logManager.getTopic.bind(logManager);
  const metadata = originalMetadataLookup('offset-lookups');
  try {
    logManager.getTopicPartitionMetadata = (name) => name === 'offset-lookups'
      ? metadata.map((partition, index) => index === 0 ? { ...partition, leaderId: -1 } : partition)
      : originalMetadataLookup(name);
    assert.equal((await query(11, [{ partitionIndex: 0, timestamp: listOffsetsLatestTimestamp }]))
      .topics[0]?.partitions[0]?.errorCode, 78);
    assert.equal((await query(4, [{ partitionIndex: 0, timestamp: listOffsetsLatestTimestamp }]))
      .topics[0]?.partitions[0]?.errorCode, 5);

    logManager.getTopicPartitionMetadata = (name) => name === 'offset-lookups'
      ? metadata.map((partition, index) => index === 0 ? { ...partition, leaderId: 2 } : partition)
      : originalMetadataLookup(name);
    assert.equal((await query(11, [{ partitionIndex: 0, timestamp: listOffsetsLatestTimestamp }]))
      .topics[0]?.partitions[0]?.errorCode, 6);

    logManager.getTopicPartitionMetadata = originalMetadataLookup;
    logManager.getTopic = (name) => name === 'offset-lookups' ? undefined : originalTopicLookup(name);
    assert.equal((await query(11, [{ partitionIndex: 0, timestamp: listOffsetsLatestTimestamp }]))
      .topics[0]?.partitions[0]?.errorCode, 56);
  } finally {
    logManager.getTopicPartitionMetadata = originalMetadataLookup;
    logManager.getTopic = originalTopicLookup;
  }
});

test('DeleteRecords maps authorization, leadership, storage, replication, and abort outcomes', async (t) => {
  const { broker, client } = await startBroker(t);
  await client.connect();
  await client.createTopics({ topics: [{ name: 'delete-records-coverage', numPartitions: 1, replicationFactor: 1 }] });
  await client.send({ topic: 'delete-records-coverage', messages: [{ value: 'record' }] });
  const logManager = broker.logManager;
  assert.ok(logManager);
  const partitionLog = logManager.getTopic('delete-records-coverage')?.[0];
  assert.ok(partitionLog);

  const body = encodeDeleteRecordsRequestV1([{
    name: 'delete-records-coverage',
    partitions: [{ partitionIndex: 0, offset: 1n }],
  }], 1_000);
  const query = async (signal = new AbortController().signal) => {
    const response = await broker.deleteRecordsResponse(1, body, signal, 'User:ANONYMOUS', '127.0.0.1');
    return response === null ? null : decodeDeleteRecordsResponseV1(response);
  };

  const originalAuthorization = broker.isAuthorized;
  broker.isAuthorized = () => false;
  try {
    assert.equal((await query())?.topics[0]?.partitions[0]?.errorCode, 29);
  } finally {
    broker.isAuthorized = originalAuthorization;
  }

  const originalMetadataLookup = logManager.getTopicPartitionMetadata.bind(logManager);
  const metadata = originalMetadataLookup('delete-records-coverage');
  try {
    logManager.getTopicPartitionMetadata = (name) => name === 'delete-records-coverage'
      ? [{ ...metadata[0], leaderId: -1 }]
      : originalMetadataLookup(name);
    assert.equal((await query())?.topics[0]?.partitions[0]?.errorCode, 5);
    logManager.getTopicPartitionMetadata = (name) => name === 'delete-records-coverage'
      ? [{ ...metadata[0], leaderId: 2 }]
      : originalMetadataLookup(name);
    assert.equal((await query())?.topics[0]?.partitions[0]?.errorCode, 6);
    logManager.getTopicPartitionMetadata = originalMetadataLookup;

    const originalAdvanceStart = partitionLog.advanceLogStartOffset;
    partitionLog.advanceLogStartOffset = async () => { throw new Error('log start checkpoint failed'); };
    try {
      assert.equal((await query())?.topics[0]?.partitions[0]?.errorCode, 56);
    } finally {
      partitionLog.advanceLogStartOffset = originalAdvanceStart;
    }

    const originalLowWatermark = broker.logStartOffsetLowWatermark;
    let lowWatermarkReads = 0;
    broker.logStartOffsetLowWatermark = () => lowWatermarkReads++ === 0 ? 0n : 1n;
    try {
      assert.equal((await query())?.topics[0]?.partitions[0]?.errorCode, 0);
      assert.equal(lowWatermarkReads, 3);
    } finally {
      broker.logStartOffsetLowWatermark = originalLowWatermark;
    }

    const aborted = new AbortController();
    aborted.abort();
    broker.logStartOffsetLowWatermark = () => 0n;
    assert.equal(await query(aborted.signal), null);
  } finally {
    logManager.getTopicPartitionMetadata = originalMetadataLookup;
    delete broker.logStartOffsetLowWatermark;
  }
});

test('broker records follower progress, advances the high watermark, and removes a lagging replica', async (t) => {
  const { broker, client } = await startBroker(t);
  await client.connect();
  await client.createTopics({ topics: [{ name: 'replica-progress', numPartitions: 1, replicationFactor: 1 }] });
  const logManager = broker.logManager;
  assert.ok(logManager);
  const metadata = {
    leaderId: broker.nodeId,
    leaderEpoch: 1,
    replicas: [broker.nodeId, 2],
    isr: [broker.nodeId, 2],
  };
  const log = {
    logEndOffset: 5n,
    highWatermark: 0n,
    advanceHighWatermark: async function advanceHighWatermark(offset) {
      this.highWatermark = offset;
    },
  };
  const isrUpdates = [];
  const originalSubmit = broker.submitInSyncReplicaChange;
  const originalMetadataLookup = logManager.getTopicPartitionMetadata.bind(logManager);
  const originalPartitionMetadataLookup = logManager.getTopicPartitionMetadataForPartition.bind(logManager);
  const key = broker.replicaPartitionKey('replica-progress', 0, logManager);
  logManager.getTopicPartitionMetadata = (topic) => topic === 'replica-progress'
    ? [metadata]
    : originalMetadataLookup(topic);
  logManager.getTopicPartitionMetadataForPartition = (topic, partition) => topic === 'replica-progress' && partition === 0
    ? metadata
    : originalPartitionMetadataLookup(topic, partition);
  broker.partitionLeaderEpochs.set(key, metadata.leaderEpoch);
  broker.partitionFirstSeenAt.set(key, Date.now() - broker.replicaLagTimeMaxMs - 1);
  broker.replicaLastCaughtUpTimes.set(key, new Map([[2, Date.now() - broker.replicaLagTimeMaxMs - 1]]));
  broker.submitInSyncReplicaChange = async (_topic, _topicId, _partition, _metadata, newIsr) => {
    isrUpdates.push([...newIsr]);
  };
  try {
    await broker.recordFollowerFetch('replica-progress', 0, broker.nodeId, -1n, 5n, 0n, metadata, log, logManager);
    await broker.recordFollowerFetch('replica-progress', 0, 3, -1n, 5n, 0n, metadata, log, logManager);
    await broker.recordFollowerFetch('replica-progress', 0, 2, -1n, 0n, -1n, metadata, log, logManager);
    assert.deepEqual(isrUpdates, [[broker.nodeId]]);

    await broker.recordFollowerFetch('replica-progress', 0, 2, -1n, 6n, 0n, metadata, log, logManager);
    await broker.recordFollowerFetch('replica-progress', 0, 2, -1n, 5n, 1n, metadata, log, logManager);
    assert.equal(log.highWatermark, 5n);
    assert.equal(broker.replicaFetchOffsets.get(key).get(2), 5n);
    assert.equal(broker.replicaLogStartOffsets.get(key).get(2), 1n);
    assert.deepEqual(isrUpdates, [[broker.nodeId]]);
  } finally {
    broker.submitInSyncReplicaChange = originalSubmit;
    logManager.getTopicPartitionMetadata = originalMetadataLookup;
    logManager.getTopicPartitionMetadataForPartition = originalPartitionMetadataLookup;
  }
});

test('broker lets an out-of-sync follower rejoin ISR while writes continue', async (t) => {
  const { broker, client } = await startBroker(t);
  await client.connect();
  await client.createTopics({ topics: [{ name: 'replica-rejoin', numPartitions: 1, replicationFactor: 1 }] });
  const logManager = broker.logManager;
  assert.ok(logManager);
  const metadata = {
    leaderId: broker.nodeId,
    leaderEpoch: 1,
    replicas: [broker.nodeId, 2],
    isr: [broker.nodeId],
  };
  const log = {
    logEndOffset: 10n,
    highWatermark: 9n,
    endOffsetForLeaderEpoch: () => ({ epoch: 0, endOffset: 0n }),
    advanceHighWatermark: async function advanceHighWatermark(offset) {
      this.highWatermark = offset;
    },
  };
  const isrUpdates = [];
  const originalSubmit = broker.submitInSyncReplicaChange;
  const originalMetadataLookup = logManager.getTopicPartitionMetadata.bind(logManager);
  const originalPartitionMetadataLookup = logManager.getTopicPartitionMetadataForPartition.bind(logManager);
  const originalRegistration = logManager.getBrokerRegistration.bind(logManager);
  logManager.getTopicPartitionMetadata = (topic) => topic === 'replica-rejoin'
    ? [metadata]
    : originalMetadataLookup(topic);
  logManager.getTopicPartitionMetadataForPartition = (topic, partition) => topic === 'replica-rejoin' && partition === 0
    ? metadata
    : originalPartitionMetadataLookup(topic, partition);
  broker.submitInSyncReplicaChange = async (_topic, _topicId, _partition, _metadata, newIsr) => {
    isrUpdates.push([...newIsr]);
  };
  logManager.getBrokerRegistration = (brokerId) => brokerId === 2
    ? { fenced: false, inControlledShutdown: false }
    : originalRegistration(brokerId);
  try {
    await broker.recordFollowerFetch('replica-rejoin', 0, 2, -1n, 8n, 0n, metadata, log, logManager);
    assert.equal(log.highWatermark, 10n);
    assert.deepEqual(isrUpdates, []);

    log.logEndOffset = 11n;
    await broker.recordFollowerFetch('replica-rejoin', 0, 2, -1n, 10n, 0n, metadata, log, logManager);
    assert.equal(log.highWatermark, 10n);
    assert.deepEqual(isrUpdates, [[broker.nodeId, 2]]);
  } finally {
    broker.submitInSyncReplicaChange = originalSubmit;
    logManager.getTopicPartitionMetadata = originalMetadataLookup;
    logManager.getTopicPartitionMetadataForPartition = originalPartitionMetadataLookup;
    logManager.getBrokerRegistration = originalRegistration;
  }
});

test('broker offset wait helpers honor replica progress, aborts, and deadlines', async () => {
  const broker = createTestBrokerServer({
    logDirectory: join(tmpdir(), 'kafka-server-offset-waits'),
    brokers: [{ nodeId: 1, host: '127.0.0.1', port: 9092 }],
  });
  const controller = new AbortController();
  const highWatermarkManager = {
    async waitForHighWatermark(log, offset, timeoutMs, signal) {
      return !signal.aborted && timeoutMs > 0 && log.highWatermark >= offset;
    },
  };
  assert.equal(await broker.waitForHighWatermark(highWatermarkManager, { highWatermark: 5n }, 5n, 10, controller.signal), true);
  assert.equal(await broker.waitForHighWatermark(highWatermarkManager, { highWatermark: 0n }, 6n, 0, controller.signal), false);
  controller.abort();
  assert.equal(await broker.waitForHighWatermark(highWatermarkManager, { highWatermark: 0n }, 1n, 100, controller.signal), false);

  const progressingLog = { highWatermark: 0n };
  const progressingManager = {
    dataGeneration: 3,
    async waitForHighWatermark(log, offset, timeoutMs, signal) {
      if (log.highWatermark >= offset) {
        return true;
      }
      await this.waitForDataAfter(this.dataGeneration, timeoutMs, signal);
      return !signal.aborted && log.highWatermark >= offset;
    },
    async waitForDataAfter(generation) {
      assert.equal(generation, 3);
      progressingLog.highWatermark = 7n;
    },
  };
  assert.equal(await broker.waitForHighWatermark(
    progressingManager,
    progressingLog,
    7n,
    100,
    new AbortController().signal,
  ), true);

  const topicId = 'AQEBAQEBAQEBAQEBAQEBAQ';
  const logManager = {
    getTopicId: () => topicId,
    getTopicPartitionMetadata: () => [{ isr: [1, 2] }],
    getTopicPartitionMetadataForPartition: () => ({ isr: [1, 2] }),
    dataGeneration: 8,
    async waitForDataAfter(generation) {
      assert.equal(generation, 8);
      broker.replicaLogStartOffsets.set(key, new Map([[2, 4n]]));
    },
  };
  const key = broker.replicaPartitionKey('orders', 0, logManager);
  broker.replicaLogStartOffsets.set(key, new Map([[2, 0n]]));
  assert.equal(await broker.waitForLogStartOffset(
    'orders', 0, 4n, { isr: [1, 2] }, { logStartOffset: 5n }, logManager,
    Date.now() + 100, new AbortController().signal,
  ), true);
  assert.equal(await broker.waitForLogStartOffset(
    'orders', 0, 6n, { isr: [1] }, { logStartOffset: 5n }, logManager,
    Date.now() - 1, new AbortController().signal,
  ), false);
  const aborted = new AbortController();
  aborted.abort();
  assert.equal(await broker.waitForLogStartOffset(
    'orders', 0, 6n, { isr: [1] }, { logStartOffset: 5n }, logManager,
    Date.now() + 100, aborted.signal,
  ), false);
});

test('broker submits ISR changes to the controller and skips missing voter or partition state', async (t) => {
  const { broker, client } = await startBroker(t);
  await client.connect();
  await client.createTopics({ topics: [{ name: 'isr-submit-orders', numPartitions: 1, replicationFactor: 1 }] });
  const logManager = broker.logManager;
  const controller = broker.controller;
  assert.ok(logManager);
  assert.ok(controller);
  const topicId = logManager.getTopicId('isr-submit-orders');
  const metadata = logManager.getTopicPartitionMetadata('isr-submit-orders')[0];
  assert.ok(topicId);
  assert.ok(metadata);

  const originalStorageIdentity = Object.getOwnPropertyDescriptor(logManager, 'storageIdentity');
  Object.defineProperty(logManager, 'storageIdentity', {
    configurable: true,
    value: { ...logManager.storageIdentity, controllerVoters: [] },
  });
  try {
    await broker.submitInSyncReplicaChange('isr-submit-orders', topicId, 0, metadata, metadata.isr, [], logManager);
  } finally {
    if (originalStorageIdentity) {
      Object.defineProperty(logManager, 'storageIdentity', originalStorageIdentity);
    } else {
      delete logManager.storageIdentity;
    }
  }
  await broker.submitInSyncReplicaChange(
    'isr-submit-orders', 'AgICAgICAgICAgICAgICAg', 0, metadata, metadata.isr, [], logManager,
  );

  const originalAlterPartition = KafkaRaftPeerClient.prototype.alterPartition;
  const requests = [];
  let response = { errorCode: 15, topics: [] };
  KafkaRaftPeerClient.prototype.alterPartition = async function alterPartition(request) {
    requests.push(request);
    return response;
  };
  try {
    await broker.submitInSyncReplicaChange('isr-submit-orders', topicId, 0, metadata, metadata.isr, [], logManager);
    assert.equal(requests[0]?.brokerId, broker.nodeId);
    assert.equal(requests[0]?.topics[0]?.partitions[0]?.partitionIndex, 0);
    assert.deepEqual(requests[0]?.topics[0]?.partitions[0]?.newIsr, metadata.isr);

    response = {
      errorCode: 0,
      topics: [{ topicId, partitions: [{
        partitionIndex: 0,
        errorCode: 5,
        isr: [],
        leaderEpoch: metadata.leaderEpoch,
      }] }],
    };
    await broker.submitInSyncReplicaChange('isr-submit-orders', topicId, 0, metadata, metadata.isr, [], logManager);

    response = {
      errorCode: 0,
      topics: [{ topicId, partitions: [{
        partitionIndex: 0,
        errorCode: 0,
        isr: metadata.isr,
        leaderEpoch: metadata.leaderEpoch,
      }] }],
    };
    await broker.submitInSyncReplicaChange('isr-submit-orders', topicId, 0, metadata, metadata.isr, [], logManager);
    assert.equal(requests.length, 3);

    const originalLookup = logManager.getTopicPartitionMetadataForPartition;
    const originalWait = logManager.waitForDataAfter;
    let replayed = false;
    let waits = 0;
    logManager.getTopicPartitionMetadataForPartition = function lookupAfterReplay(...args) {
      return replayed ? originalLookup.apply(this, args) : undefined;
    };
    logManager.waitForDataAfter = async function waitForMetadataReplay(generation, timeoutMs) {
      assert.equal(generation, this.dataGeneration);
      assert.ok(timeoutMs > 0 && timeoutMs <= 5_000);
      waits += 1;
      replayed = true;
    };
    try {
      await broker.submitInSyncReplicaChange('isr-submit-orders', topicId, 0, metadata, metadata.isr, [], logManager);
      assert.equal(waits, 1);
      assert.equal(requests.length, 4);
    } finally {
      logManager.getTopicPartitionMetadataForPartition = originalLookup;
      logManager.waitForDataAfter = originalWait;
    }
  } finally {
    KafkaRaftPeerClient.prototype.alterPartition = originalAlterPartition;
  }
});

test('broker routes transaction markers across coordinator, local, and remote outcomes', async () => {
  const broker = createTestBrokerServer({
    logDirectory: join(tmpdir(), 'kafka-transaction-marker-routing'),
    brokers: [
      { nodeId: 1, host: '127.0.0.1', port: 9092 },
      { nodeId: 2, host: '127.0.0.1', port: 9093 },
    ],
  });
  let transactionState = [{}];
  let coordinatorMetadata = [{ leaderId: 1, leaderEpoch: 5 }];
  const partitionMetadata = new Map();
  const logManager = {
    getTopic(name) {
      return name === '__transaction_state' ? transactionState : partitionMetadata.get(name);
    },
    getTopicPartitionMetadata(name) {
      return name === '__transaction_state' ? coordinatorMetadata : partitionMetadata.get(name) ?? [];
    },
  };
  const request = {
    transactionalId: 'route-transaction',
    producerId: 17n,
    producerEpoch: 3,
    committed: true,
    coordinatorEpoch: 5,
    transactionVersion: 1,
    partitions: [{ topic: 'local-route-orders', partition: 0 }],
  };
  const originalAuthorization = broker.isAuthorized;
  const originalAppend = broker.appendTransactionMarkerPartitions;
  const originalSend = broker.sendTransactionMarkersToBroker;
  const originalAddresses = broker.brokerAddresses;
  const authorizationCalls = [];
  const appended = [];
  const sent = [];
  let appendResults;
  let sendFailure;
  broker.isAuthorized = (...args) => {
    authorizationCalls.push(args.at(-1));
    return true;
  };
  broker.appendTransactionMarkerPartitions = async (_logManager, marker) => {
    appended.push(marker);
    return appendResults ?? marker.topics.map((topic) => ({
      name: topic.name,
      partitions: topic.partitions.map((partitionIndex) => ({ partitionIndex, errorCode: 0 })),
    }));
  };
  broker.sendTransactionMarkersToBroker = async (address, marker) => {
    sent.push({ address, marker });
    if (sendFailure) {
      throw sendFailure;
    }
  };
  try {
    transactionState = [];
    await assert.rejects(broker.writeTransactionMarkers(logManager, request),
      (error) => error instanceof KafkaProduceError && error.errorCode === 15);

    transactionState = [{}];
    coordinatorMetadata = [{ leaderId: 2, leaderEpoch: 5 }];
    await assert.rejects(broker.writeTransactionMarkers(logManager, request),
      (error) => error instanceof KafkaProduceError && error.errorCode === 15);
    coordinatorMetadata = [{ leaderId: 1, leaderEpoch: 4 }];
    await assert.rejects(broker.writeTransactionMarkers(logManager, request),
      (error) => error instanceof KafkaProduceError && error.errorCode === 15);
    coordinatorMetadata = [{ leaderId: 1, leaderEpoch: 5 }];

    await broker.writeTransactionMarkers(logManager, {
      ...request,
      partitions: [{ topic: 'missing-route-orders', partition: 0 }],
    });
    partitionMetadata.set('unavailable-route-orders', [{ leaderId: -1, leaderEpoch: 1 }]);
    await assert.rejects(broker.writeTransactionMarkers(logManager, {
      ...request,
      partitions: [{ topic: 'unavailable-route-orders', partition: 1 }],
    }), (error) => error instanceof KafkaProduceError && error.errorCode === 3);
    await assert.rejects(broker.writeTransactionMarkers(logManager, {
      ...request,
      partitions: [{ topic: 'unavailable-route-orders', partition: 0 }],
    }), (error) => error instanceof KafkaProduceError && error.errorCode === 5);

    partitionMetadata.set('local-route-orders', [{ leaderId: 1, leaderEpoch: 3 }]);
    await broker.writeTransactionMarkers(logManager, request);
    assert.deepEqual(authorizationCalls, [7]);
    assert.equal(appended.at(-1)?.producerId, request.producerId);
    assert.deepEqual(appended.at(-1)?.topics, [{ name: 'local-route-orders', partitions: [0] }]);

    authorizationCalls.length = 0;
    broker.isAuthorized = (...args) => {
      authorizationCalls.push(args.at(-1));
      return authorizationCalls.length === 2;
    };
    await broker.writeTransactionMarkers(logManager, request);
    assert.equal(authorizationCalls.length, 2);

    broker.isAuthorized = () => false;
    await assert.rejects(broker.writeTransactionMarkers(logManager, request),
      (error) => error instanceof KafkaProduceError && error.errorCode === 31);
    appendResults = [{ name: 'local-route-orders', partitions: [{ partitionIndex: 0, errorCode: 56 }] }];
    broker.isAuthorized = () => true;
    await assert.rejects(broker.writeTransactionMarkers(logManager, request),
      (error) => error instanceof KafkaProduceError && error.errorCode === 56);
    appendResults = [];
    await assert.rejects(broker.writeTransactionMarkers(logManager, request),
      (error) => error instanceof KafkaProduceError && error.errorCode === 15);
    appendResults = undefined;

    partitionMetadata.set('remote-route-orders', [{ leaderId: 2, leaderEpoch: 8 }]);
    const remoteRequest = {
      ...request,
      partitions: [{ topic: 'remote-route-orders', partition: 0 }],
    };
    await broker.writeTransactionMarkers(logManager, remoteRequest);
    assert.equal(sent.at(-1)?.address.nodeId, 2);
    assert.deepEqual(sent.at(-1)?.marker.topics, [{ name: 'remote-route-orders', partitions: [0] }]);

    broker.brokerAddresses = () => [];
    await assert.rejects(broker.writeTransactionMarkers(logManager, remoteRequest),
      (error) => error instanceof KafkaProduceError && error.errorCode === 8);
    broker.brokerAddresses = originalAddresses;
    sendFailure = new KafkaProduceError(54, 'remote marker rejected');
    await assert.rejects(broker.writeTransactionMarkers(logManager, remoteRequest), (error) => error === sendFailure);
    sendFailure = new Error('remote route failed');
    await assert.rejects(broker.writeTransactionMarkers(logManager, remoteRequest),
      (error) => error instanceof KafkaProduceError && error.errorCode === 15);
    await broker.writeTransactionMarkers(logManager, { ...request, partitions: [] });
  } finally {
    broker.isAuthorized = originalAuthorization;
    broker.appendTransactionMarkerPartitions = originalAppend;
    broker.sendTransactionMarkersToBroker = originalSend;
    broker.brokerAddresses = originalAddresses;
  }
});

test('WriteTxnMarkers dispatch authorizes and encodes each marker result', async () => {
  const broker = createTestBrokerServer({ logDirectory: join(tmpdir(), 'kafka-write-markers-dispatch') });
  const originalAuthorization = broker.isAuthorized;
  const originalLogManager = broker.requireLogManager;
  const originalAppend = broker.appendTransactionMarkerPartitions;
  const appended = [];
  let authorized = true;
  broker.isAuthorized = () => authorized;
  broker.requireLogManager = () => ({});
  broker.appendTransactionMarkerPartitions = async (_logManager, marker) => {
    appended.push(marker);
    return marker.topics.map((topic) => ({
      name: topic.name,
      partitions: topic.partitions.map((partitionIndex) => ({ partitionIndex, errorCode: 0 })),
    }));
  };
  const session = createKafkaSaslSession();
  const marker = {
    producerId: 17n,
    producerEpoch: 2,
    committed: true,
    topics: [{ name: 'orders', partitions: [0] }],
    coordinatorEpoch: 4,
    transactionVersion: 1,
  };
  const request = {
    apiKey: writeTxnMarkersApiKey,
    apiVersion: 2,
    correlationId: 1,
    clientId: 'write-markers-dispatch-test',
    body: encodeWriteTxnMarkersRequest(2, { markers: [marker] }),
  };
  const dispatch = (listener = 'broker') => broker.dispatch(
    request,
    new AbortController().signal,
    listener,
    '127.0.0.1',
    'write-markers-dispatch-test',
    session,
    { throttleTimeMs: 0, awaitedWaitMs: 0 },
  );

  try {
    const result = await dispatch();
    assert.ok(result);
    assert.deepEqual(decodeWriteTxnMarkersResponse(2, result).markers[0]?.topics, [{
      name: 'orders', partitions: [{ partitionIndex: 0, errorCode: 0 }],
    }]);
    assert.deepEqual(appended, [marker]);

    authorized = false;
    const denied = await dispatch();
    assert.ok(denied);
    assert.deepEqual(decodeWriteTxnMarkersResponse(2, denied).markers[0]?.topics[0]?.partitions, [
      { partitionIndex: 0, errorCode: 31 },
    ]);
    assert.equal(appended.length, 1);

    await assert.rejects(broker.dispatch({ ...request, apiVersion: 3 },
      new AbortController().signal, 'broker', '127.0.0.1', 'write-markers-dispatch-test', session,
      { throttleTimeMs: 0, awaitedWaitMs: 0 }), /version 3 is not supported/u);
    await assert.rejects(dispatch('controller'), /not supported on the controller listener/u);
  } finally {
    broker.isAuthorized = originalAuthorization;
    broker.requireLogManager = originalLogManager;
    broker.appendTransactionMarkerPartitions = originalAppend;
  }
});

test('broker validates remote transaction marker responses and wraps transport failures', async (t) => {
  const { broker } = await startBroker(t);
  const marker = {
    producerId: 7n,
    producerEpoch: 2,
    committed: true,
    topics: [{ name: 'marker-orders', partitions: [0] }],
    coordinatorEpoch: 3,
    transactionVersion: 1,
  };
  const remote = { nodeId: 2, host: '127.0.0.1', port: 9093 };
  const originalConnect = KafkaConnection.prototype.connect;
  const originalRequest = KafkaConnection.prototype.request;
  let requestFailure;
  let response = encodeWriteTxnMarkersResponse(2, { markers: [{
    producerId: marker.producerId,
    topics: [{ name: 'marker-orders', partitions: [{ partitionIndex: 0, errorCode: 0 }] }],
  }] });
  KafkaConnection.prototype.connect = async function connect() {};
  KafkaConnection.prototype.request = async function request() {
    if (requestFailure) {
      throw requestFailure;
    }
    return { correlationId: 1, body: response };
  };
  try {
    await broker.sendTransactionMarkersToBroker(remote, marker);

    response = encodeWriteTxnMarkersResponse(2, { markers: [] });
    await assert.rejects(broker.sendTransactionMarkersToBroker(remote, marker),
      (error) => error instanceof KafkaProduceError && error.errorCode === 15);

    response = encodeWriteTxnMarkersResponse(2, { markers: [{
      producerId: marker.producerId,
      topics: [],
    }] });
    await assert.rejects(broker.sendTransactionMarkersToBroker(remote, marker),
      (error) => error instanceof KafkaProduceError && error.errorCode === 15);

    response = encodeWriteTxnMarkersResponse(2, { markers: [{
      producerId: marker.producerId,
      topics: [{ name: 'marker-orders', partitions: [{ partitionIndex: 0, errorCode: 5 }] }],
    }] });
    await assert.rejects(broker.sendTransactionMarkersToBroker(remote, marker),
      (error) => error instanceof KafkaProduceError && error.errorCode === 5);

    const markerFailure = new KafkaProduceError(56, 'marker append failed');
    requestFailure = markerFailure;
    await assert.rejects(broker.sendTransactionMarkersToBroker(remote, marker), (error) => error === markerFailure);
    requestFailure = new Error('remote broker unavailable');
    await assert.rejects(broker.sendTransactionMarkersToBroker(remote, marker),
      (error) => error instanceof KafkaProduceError && error.errorCode === 8);
  } finally {
    KafkaConnection.prototype.connect = originalConnect;
    KafkaConnection.prototype.request = originalRequest;
  }
});

test('broker appends local transaction markers and maps partition append outcomes', async (t) => {
  const { broker, client } = await startBroker(t);
  await client.connect();
  await client.createTopics({ topics: [{ name: 'local-marker-orders', numPartitions: 1, replicationFactor: 1 }] });
  const logManager = broker.logManager;
  assert.ok(logManager);
  const marker = {
    producerId: 9n,
    producerEpoch: 1,
    committed: false,
    topics: [{ name: 'local-marker-orders', partitions: [0] }],
    coordinatorEpoch: 2,
    transactionVersion: 1,
  };
  const log = logManager.getTopic('local-marker-orders')?.[0];
  assert.ok(log);
  const originalMetadata = logManager.getTopicPartitionMetadata.bind(logManager);
  const originalGetTopic = logManager.getTopic.bind(logManager);
  const originalAppend = log.appendTransactionMarker;
  const originalWait = broker.waitForHighWatermark;
  const readError = async (activeMarker = marker) => (await broker.appendTransactionMarkerPartitions(logManager, activeMarker))[0]
    ?.partitions[0]?.errorCode;
  try {
    assert.equal(await readError({
      ...marker,
      topics: [{ name: 'missing-local-marker-topic', partitions: [0] }],
    }), 3);

    logManager.getTopicPartitionMetadata = (name) => name === marker.topics[0].name
      ? [{ ...originalMetadata(name)[0], leaderId: -1 }]
      : originalMetadata(name);
    assert.equal(await readError(), 5);
    logManager.getTopicPartitionMetadata = (name) => name === marker.topics[0].name
      ? [{ ...originalMetadata(name)[0], leaderEpoch: undefined }]
      : originalMetadata(name);
    assert.equal(await readError(), 5);
    logManager.getTopicPartitionMetadata = originalMetadata;

    logManager.getTopic = (name) => name === marker.topics[0].name ? undefined : originalGetTopic(name);
    assert.equal(await readError(), 3);
    logManager.getTopic = originalGetTopic;

    log.appendTransactionMarker = async () => 0n;
    broker.waitForHighWatermark = async () => true;
    assert.equal(await readError(), 0);
    broker.waitForHighWatermark = async () => false;
    assert.equal(await readError(), 7);
    log.appendTransactionMarker = async () => { throw new KafkaProduceError(56, 'marker storage rejected'); };
    assert.equal(await readError(), 56);
    log.appendTransactionMarker = async () => { throw new Error('marker storage unavailable'); };
    assert.equal(await readError(), 56);
  } finally {
    logManager.getTopicPartitionMetadata = originalMetadata;
    logManager.getTopic = originalGetTopic;
    log.appendTransactionMarker = originalAppend;
    broker.waitForHighWatermark = originalWait;
  }
});

test('broker resolves share offsets locally and remotely, including missing broker responses', async (t) => {
  const { broker, client } = await startBroker(t);
  await client.connect();
  await client.createTopics({ topics: [
    { name: 'offset-local', numPartitions: 1, replicationFactor: 1 },
    { name: 'offset-unavailable', numPartitions: 1, replicationFactor: 1 },
    { name: 'offset-no-broker', numPartitions: 1, replicationFactor: 1 },
    { name: 'offset-remote', numPartitions: 1, replicationFactor: 1 },
  ] });
  const logManager = broker.logManager;
  assert.ok(logManager);
  const originalMetadata = logManager.getTopicPartitionMetadata.bind(logManager);
  const originalAddresses = broker.brokerAddresses;
  const originalForward = broker.forwardBrokerRequest;
  logManager.getTopicPartitionMetadata = (topicName) => {
    const metadata = originalMetadata(topicName);
    if (topicName === 'offset-unavailable') {
      return metadata.map((partition) => ({ ...partition, leaderId: -1 }));
    }
    if (topicName === 'offset-no-broker') {
      return metadata.map((partition) => ({ ...partition, leaderId: 3 }));
    }
    if (topicName === 'offset-local') {
      return [...metadata, { ...metadata[0], partition: 1 }];
    }
    if (topicName === 'offset-remote') {
      return [...metadata.map((partition) => ({ ...partition, leaderId: 2 })),
        { ...metadata[0], partition: 1, leaderId: 2 }];
    }
    return metadata;
  };
  broker.brokerAddresses = () => [{ nodeId: 2, host: '127.0.0.1', port: 9093 }];
  broker.forwardBrokerRequest = async (apiKey, apiVersion, body, remoteBroker) => {
    assert.equal(apiKey, 2);
    assert.equal(apiVersion, 6);
    assert.equal(remoteBroker.nodeId, 2);
    assert.ok(body.byteLength > 0);
    return encodeListOffsetsResponse(6, {
      throttleTimeMs: 0,
      topics: [{ name: 'offset-remote', partitions: [{
        partitionIndex: 0,
        errorCode: 0,
        timestamp: -1n,
        offset: 7n,
      }] }],
    });
  };
  try {
    const results = await broker.latestShareGroupPartitionOffsets([
      { topicName: 'offset-local', partitionIndex: 0, leaderEpoch: 0 },
      { topicName: 'offset-local', partitionIndex: 1, leaderEpoch: 0 },
      { topicName: 'missing-topic', partitionIndex: 0, leaderEpoch: 0 },
      { topicName: 'offset-unavailable', partitionIndex: 0, leaderEpoch: 0 },
      { topicName: 'offset-no-broker', partitionIndex: 0, leaderEpoch: 0 },
      { topicName: 'offset-remote', partitionIndex: 0, leaderEpoch: 0 },
      { topicName: 'offset-remote', partitionIndex: 1, leaderEpoch: 0 },
    ]);
    assert.deepEqual([...results.values()], [
      { errorCode: 0, offset: 0n },
      { errorCode: 56, offset: -1n },
      { errorCode: 3, offset: -1n },
      { errorCode: 5, offset: -1n },
      { errorCode: 15, offset: -1n },
      { errorCode: 0, offset: 7n },
      { errorCode: 15, offset: -1n },
    ]);

    broker.forwardBrokerRequest = async () => { throw new Error('broker connection failed'); };
    const failedForward = await broker.latestShareGroupPartitionOffsets([
      { topicName: 'offset-remote', partitionIndex: 0, leaderEpoch: 0 },
    ]);
    assert.deepEqual([...failedForward.values()], [{ errorCode: 15, offset: -1n }]);
  } finally {
    logManager.getTopicPartitionMetadata = originalMetadata;
    broker.brokerAddresses = originalAddresses;
    broker.forwardBrokerRequest = originalForward;
  }
});

test('OffsetForLeaderEpoch reports authorization, replica, storage, and epoch errors per partition', async (t) => {
  const { broker, client } = await startBroker(t, {
    aclAuthorizer: { allowEveryoneIfNoAclFound: true },
  });
  await client.connect();
  await client.createTopics({ topics: [{ name: 'leader-epoch-lookups', numPartitions: 5, replicationFactor: 1 }] });
  await client.send({ topic: 'leader-epoch-lookups', messages: Array.from({ length: 5 }, (_, partition) => ({
    value: `record-${partition}`,
    partition,
  })) });

  const logManager = broker.logManager;
  assert.ok(logManager);
  const originalMetadata = logManager.getTopicPartitionMetadata.bind(logManager);
  const originalAuthorization = broker.isAuthorized;
  const leaderEpoch = originalMetadata('leader-epoch-lookups')[0]?.leaderEpoch ?? 0;
  logManager.getTopicPartitionMetadata = (topicName) => {
    const metadata = originalMetadata(topicName);
    if (topicName !== 'leader-epoch-lookups') {
      return metadata;
    }
    return [
      ...metadata.map((partition, index) => {
        if (index === 1) {
          return { ...partition, replicas: [2] };
        }
        if (index === 2) {
          return { ...partition, leaderEpoch: leaderEpoch + 1 };
        }
        if (index === 3) {
          return { ...partition, leaderId: 2, replicas: [broker.nodeId, 2] };
        }
        if (index === 4) {
          return { ...partition, leaderId: -1 };
        }
        return partition;
      }),
      { ...metadata[0], partition: 5 },
    ];
  };
  const request = (partitions) => encodeOffsetForLeaderEpochRequest(4, {
    replicaId: -1,
    topics: [{ name: 'leader-epoch-lookups', partitions }],
  });
  try {
    const result = decodeOffsetForLeaderEpochResponse(4, await broker.offsetForLeaderEpochResponse(
      4,
      request([
        { partitionIndex: 0, currentLeaderEpoch: leaderEpoch, leaderEpoch: 0 },
        { partitionIndex: 1, currentLeaderEpoch: leaderEpoch, leaderEpoch: 0 },
        { partitionIndex: 2, currentLeaderEpoch: leaderEpoch, leaderEpoch: 0 },
        { partitionIndex: 2, currentLeaderEpoch: leaderEpoch + 2, leaderEpoch: 0 },
        { partitionIndex: 2, currentLeaderEpoch: leaderEpoch + 1, leaderEpoch: 0 },
        { partitionIndex: 3, currentLeaderEpoch: leaderEpoch, leaderEpoch: 0 },
        { partitionIndex: 4, currentLeaderEpoch: leaderEpoch, leaderEpoch: 0 },
        { partitionIndex: 5, currentLeaderEpoch: leaderEpoch, leaderEpoch: 0 },
        { partitionIndex: 9, currentLeaderEpoch: leaderEpoch, leaderEpoch: 0 },
      ]),
      'User:ANONYMOUS',
      '127.0.0.1',
    ));
    assert.deepEqual(result.topics[0]?.partitions.map(({ errorCode }) => errorCode), [0, 6, 74, 75, 0, 6, 6, 56, 3]);

    broker.isAuthorized = () => false;
    const denied = decodeOffsetForLeaderEpochResponse(4, await broker.offsetForLeaderEpochResponse(
      4,
      request([{ partitionIndex: 0, currentLeaderEpoch: leaderEpoch, leaderEpoch: 0 }]),
      'User:denied',
      '127.0.0.1',
    ));
    assert.equal(denied.topics[0]?.partitions[0]?.errorCode, 29);
  } finally {
    logManager.getTopicPartitionMetadata = originalMetadata;
    broker.isAuthorized = originalAuthorization;
  }
});

test('broker serves classic JoinGroup, SyncGroup, heartbeat, and leave requests over Kafka frames', async (t) => {
  const { client } = await startBroker(t);
  await client.connect();
  await client.createTopics({ topics: [{ name: 'classic-network-orders', numPartitions: 2, replicationFactor: 1 }] });

  const request = async (apiKey, apiVersion, body) => {
    const response = await client.connection.request({
      apiKey,
      apiVersion,
      body,
      requestHeaderVersion: requestHeaderVersionForApi(apiKey, apiVersion),
      responseHeaderVersion: responseHeaderVersionForApi(apiKey, apiVersion),
    });
    return response.body;
  };
  const protocol = { name: 'range', metadata: encodeConsumerSubscriptionV0(['classic-network-orders']) };
  const join = (memberId) => encodeJoinGroupRequest(4, {
    groupId: 'classic-network-group',
    sessionTimeoutMs: 10_000,
    rebalanceTimeoutMs: 100,
    memberId,
    protocolType: 'consumer',
    protocols: [protocol],
  });
  const reservation = decodeJoinGroupResponse(4, await request(11, 4, join('')));
  assert.equal(reservation.errorCode, 79);
  assert.ok(reservation.memberId);
  const joined = decodeJoinGroupResponse(4, await request(11, 4, join(reservation.memberId)));
  assert.equal(joined.errorCode, 0);
  assert.equal(joined.members.length, 1);

  const assignment = encodeConsumerAssignmentV0([{ topic: 'classic-network-orders', partitions: [0, 1] }]);
  const synced = decodeSyncGroupResponse(3, await request(14, 3, encodeSyncGroupRequest(3, {
    groupId: 'classic-network-group',
    generationId: joined.generationId,
    memberId: joined.memberId,
    assignments: [{ memberId: joined.memberId, assignment }],
  })));
  assert.equal(synced.errorCode, 0);
  assert.deepEqual(synced.assignment, assignment);

  const heartbeat = decodeHeartbeatResponse(3, await request(12, 3, encodeHeartbeatRequest(3, {
    groupId: 'classic-network-group',
    generationId: joined.generationId,
    memberId: joined.memberId,
  })));
  assert.equal(heartbeat.errorCode, 0);

  const left = decodeLeaveGroupResponse(3, await request(13, 3, encodeLeaveGroupRequest(3, {
    groupId: 'classic-network-group',
    members: [{ memberId: joined.memberId }],
  })));
  assert.equal(left.errorCode, 0);
  assert.equal(left.members[0]?.errorCode, 0);
});

test('broker commits offsets and maps group, topic, topic ID, and partition errors', async (t) => {
  const { broker, client } = await startBroker(t);
  await client.connect();
  await client.createTopics({ topics: [{ name: 'offset-commit-orders', numPartitions: 1, replicationFactor: 1 }] });
  const topicId = broker.logManager?.getTopicId('offset-commit-orders');
  assert.ok(topicId);
  const run = async (apiVersion, request) => {
    const response = await client.connection.request({
      apiKey: 8,
      apiVersion,
      body: encodeOffsetCommitRequest(apiVersion, request),
      requestHeaderVersion: requestHeaderVersionForApi(8, apiVersion),
      responseHeaderVersion: responseHeaderVersionForApi(8, apiVersion),
    });
    return decodeOffsetCommitResponse(apiVersion, response.body);
  };
  const originalAuthorization = broker.isAuthorized;
  const coordinator = broker.groupCoordinator;
  assert.ok(coordinator);
  const originalCommitOffsets = coordinator.commitOffsets;
  try {
    const committed = await run(2, {
      groupId: 'offset-commit-group',
      generationId: -1,
      memberId: '',
      topics: [{ name: 'offset-commit-orders', partitions: [{
        partitionIndex: 0,
        committedOffset: 5n,
        committedMetadata: 'saved',
      }] }],
    });
    assert.equal(committed.topics[0]?.partitions[0]?.errorCode, 0);

    const errors = await run(2, {
      groupId: 'offset-commit-errors',
      generationId: -1,
      memberId: '',
      topics: [
        { name: 'offset-commit-orders', partitions: [
          { partitionIndex: 0, committedOffset: -1n },
          { partitionIndex: 4, committedOffset: 1n },
        ] },
        { name: '__consumer_offsets', partitions: [{ partitionIndex: 0, committedOffset: 1n }] },
        { name: 'missing-offset-commit-topic', partitions: [{ partitionIndex: 0, committedOffset: 1n }] },
      ],
    });
    assert.deepEqual(errors.topics.map(({ partitions }) => partitions.map(({ errorCode }) => errorCode)), [
      [28, 3], [17], [3],
    ]);

    broker.isAuthorized = (_principal, _clientHost, _resourceType, resourceName) => resourceName !== 'denied-offset-group';
    const deniedGroup = await run(2, {
      groupId: 'denied-offset-group', generationId: -1, memberId: '',
      topics: [{ name: 'offset-commit-orders', partitions: [{ partitionIndex: 0, committedOffset: 1n }] }],
    });
    assert.equal(deniedGroup.topics[0]?.partitions[0]?.errorCode, 30);

    broker.isAuthorized = (_principal, _clientHost, _resourceType, resourceName) => resourceName !== 'offset-commit-orders';
    const deniedTopic = await run(2, {
      groupId: 'denied-offset-topic', generationId: -1, memberId: '',
      topics: [{ name: 'offset-commit-orders', partitions: [{ partitionIndex: 0, committedOffset: 1n }] }],
    });
    assert.equal(deniedTopic.topics[0]?.partitions[0]?.errorCode, 29);

    broker.isAuthorized = originalAuthorization;
    const topicIdResponse = await run(10, {
      groupId: 'offset-commit-topic-ids', generationId: -1, memberId: '',
      topics: [
        { name: null, topicId, partitions: [{ partitionIndex: 0, committedOffset: 8n }] },
        { name: null, topicId: 'AAAAAAAAAAAAAAAAAAAAAA', partitions: [{ partitionIndex: 0, committedOffset: 8n }] },
      ],
    });
    assert.deepEqual(topicIdResponse.topics.map(({ name, partitions }) => [name, partitions[0]?.errorCode]), [
      [null, 0], [null, 100],
    ]);

    coordinator.commitOffsets = async () => [];
    const missingResult = await run(2, {
      groupId: 'offset-commit-missing-result', generationId: -1, memberId: '',
      topics: [{ name: 'offset-commit-orders', partitions: [{ partitionIndex: 0, committedOffset: 10n }] }],
    });
    assert.equal(missingResult.topics[0]?.partitions[0]?.errorCode, 15);
  } finally {
    broker.isAuthorized = originalAuthorization;
    coordinator.commitOffsets = originalCommitOffsets;
  }
});

test('single-node broker serves metadata, produce, and consumer group polling over Kafka frames', async (t) => {
  const { client, createConsumer } = await startBroker(t, {
    metadataSnapshotMaxRecordBytesBetweenSnapshots: 1_000_000,
    metadataSnapshotMaxIntervalMs: 60_000,
    groupConsumerMaxSize: 100,
    groupShareMaxSize: 100,
    groupStreamsMaxSize: 100,
    groupStreamsInternalTopicCreationTimeoutMs: 100,
    streamsGroupTopologyDescriptionPlugin: {
      async setTopology() {},
      async getTopology() { return null; },
      async deleteTopology() {},
    },
  });
  await client.connect();
  const created = await client.createTopics({ topics: [{ name: 'orders', numPartitions: 2, replicationFactor: 1 }] });
  assert.equal(created.topics[0]?.errorCode, 0);

  const metadata = await client.fetchMetadata();
  assert.equal(metadata.clusterId, clusterId);
  assert.equal(metadata.topics.find(({ name }) => name === 'orders')?.partitions.length, 2);
  const produced = await client.send({
    topic: 'orders',
    messages: [{ key: 'order-1', value: 'created', partition: 0 }],
  });
  assert.equal(produced[0]?.partition, 0);
  assert.equal(produced[0]?.baseOffset, 0n);

  const consumer = createConsumer({
    groupId: 'orders-reader',
    groupProtocol: 'consumer',
    autoOffsetReset: 'earliest',
  });
  consumer.subscribe(['orders']);
  const records = await consumer.poll();
  assert.deepEqual(records.map(({ key, value, topic, partition }) => ({
    key: Buffer.from(key ?? []).toString(),
    value: Buffer.from(value ?? []).toString(),
    topic,
    partition,
  })), [{ key: 'order-1', value: 'created', topic: 'orders', partition: 0 }]);
  await consumer.commit();

  const genericDescription = await client.describeGroups({ groupIds: ['orders-reader'] });
  assert.equal(genericDescription[0]?.groupId, 'orders-reader');
  const described = await client.describeConsumerGroups({ groupIds: ['orders-reader'] });
  assert.equal(described[0]?.groupId, 'orders-reader');
  assert.equal(described[0]?.members.length, 1);
  assert.equal((await client.listGroups()).some(({ groupId }) => groupId === 'orders-reader'), true);
  await consumer.close();
  assert.equal((await client.deleteGroups({ groupIds: ['orders-reader'] }))[0]?.errorCode, 0);
});

test('small polls commit and resume buffered records across consumer restarts', async (t) => {
  const { client, createConsumer } = await startBroker(t);
  const topic = 'buffered-orders';
  const created = await client.createTopics({ topics: [{ name: topic, numPartitions: 2, replicationFactor: 1 }] });
  assert.equal(created.topics[0]?.errorCode, 0);
  const messages = Array.from({ length: 8 }, (_, index) => ({
    value: `order-${index}`, partition: Math.floor(index / 4),
  }));
  await client.send({ topic, messages });

  const options = {
    groupId: 'buffered-orders-reader', groupProtocol: 'consumer', autoOffsetReset: 'earliest',
    enableAutoCommit: false, maxPollRecords: 1, fetchMaxWaitMs: 50,
  };
  const first = createConsumer(options);
  const second = client.consumer(options);
  const received = [];
  const pollUntil = async (consumer, count) => {
    const deadline = Date.now() + 15_000;
    while (received.length < count && Date.now() < deadline) {
      const records = await consumer.poll();
      assert.ok(records.length <= 1);
      for (const record of records) {
        received.push(record);
      }
    }
    assert.equal(received.length, count);
  };
  try {
    first.subscribe([topic]);
    await pollUntil(first, 3);
    await first.commit();
    await first.close();

    second.subscribe([topic]);
    await pollUntil(second, messages.length);
    assert.deepEqual(received.map(({ value }) => Buffer.from(value).toString()).sort(),
      messages.map(({ value }) => value).sort());
    for (const partition of [0, 1]) {
      assert.deepEqual(received.filter((record) => record.partition === partition).map(({ offset }) => offset),
        [0n, 1n, 2n, 3n]);
    }
    await second.commit();
  } finally {
    await Promise.all([first.close(), second.close()]);
  }
});

test('classic consumers sharing one KafkaClient join over isolated broker connections', async (t) => {
  const { client, createClient } = await startBroker(t);
  const groupClient = createClient({ requestTimeoutMs: 5_000 });
  await client.createTopics({ topics: [{ name: 'shared-client-orders', numPartitions: 2, replicationFactor: 1 }] });
  await client.send({
    topic: 'shared-client-orders',
    messages: [
      { value: 'partition-zero', partition: 0 },
      { value: 'partition-one', partition: 1 },
    ],
  });

  const options = {
    groupId: 'shared-client-readers',
    sessionTimeoutMs: 2_000,
    rebalanceTimeoutMs: 3_000,
    heartbeatIntervalMs: 200,
    autoOffsetReset: 'earliest',
  };
  const first = groupClient.consumer(options);
  const second = groupClient.consumer(options);
  first.subscribe(['shared-client-orders']);
  second.subscribe(['shared-client-orders']);
  try {
    const [firstRecords, secondRecords] = await Promise.all([first.poll(), second.poll()]);
    const assignments = [first.assignment, second.assignment];
    assert.deepEqual(assignments.map((assignment) => assignment.length), [1, 1]);
    assert.notEqual(assignments[0]?.[0]?.partition, assignments[1]?.[0]?.partition);
    assert.deepEqual([
      ...firstRecords.map(({ value }) => Buffer.from(value ?? []).toString()),
      ...secondRecords.map(({ value }) => Buffer.from(value ?? []).toString()),
    ].sort(), ['partition-one', 'partition-zero']);
  } finally {
    await Promise.all([first.close(), second.close()]);
  }
});

test('Produce handler reports authorization, topic, leader, and storage outcomes', async (t) => {
  const { broker } = await startBroker(t);
  const logManager = broker.logManager;
  assert.ok(logManager);
  await logManager.createTopicIfAbsent('produce-coverage', 1, 1);
  const topicId = logManager.getTopicId('produce-coverage');
  assert.ok(topicId);

  const invoke = async (apiVersion, options = {}) => {
    const { name = 'produce-coverage', topic = name, partitionIndex = 0, acks = 1,
      transactionalId = null, recordSet, topicId: requestTopicId } = options;
    const body = encodeProduceRequest(apiVersion, {
      transactionalId,
      acks,
      timeoutMs: 100,
      topics: [{
        ...(apiVersion >= 13 ? { topicId: requestTopicId ?? topicId } : { name: topic }),
        partitions: [{
          partitionIndex,
          ...(recordSet === undefined ? { records: [{ key: 'key', value: 'value' }] } : { recordSet }),
        }],
      }],
    });
    const quotaContext = { throttleTimeMs: 0, awaitedWaitMs: 0 };
    const responseBody = await broker.produceResponse(
      apiVersion,
      body,
      new AbortController().signal,
      'User:produce-coverage',
      '127.0.0.1',
      'produce-coverage-client',
      quotaContext,
    );
    return responseBody === null ? null : decodeProduceResponse(apiVersion, responseBody);
  };

  const produced = await invoke(9, { acks: -1 });
  assert.equal(produced?.topics[0]?.partitions[0]?.errorCode, 0);
  assert.ok((await invoke(13))?.topics[0]?.topicId);
  assert.equal((await invoke(9, { topic: 'missing-produce-topic' }))?.topics[0]?.partitions[0]?.errorCode, 0);
  assert.ok(logManager.getTopic('missing-produce-topic'));
  assert.equal((await invoke(9, { topic: '__consumer_offsets' }))?.topics[0]?.partitions[0]?.errorCode, 17);
  assert.equal((await invoke(13, { topicId: Buffer.alloc(16, 2).toString('base64url') }))
    ?.topics[0]?.partitions[0]?.errorCode, 100);
  assert.notEqual((await invoke(9, { recordSet: null }))?.topics[0]?.partitions[0]?.errorCode, 0);

  const originalEnsureTopic = logManager.ensureTopic;
  try {
    logManager.ensureTopic = async (topicName) => { throw new KafkaMetadataCommitTimeoutError(topicName); };
    assert.equal((await invoke(9, { topic: 'timeout-create-topic' }))?.topics[0]?.partitions[0]?.errorCode, 7);
    logManager.ensureTopic = async () => { throw new Error('topic creation storage failed'); };
    await assert.rejects(invoke(9, { topic: 'failed-create-topic' }), /topic creation storage failed/u);
  } finally {
    logManager.ensureTopic = originalEnsureTopic;
  }

  const originalIsAuthorized = broker.isAuthorized;
  broker.isAuthorized = (principal, clientHost, resourceType, resourceName, operation) =>
    resourceType === 5 && resourceName === 'denied-transaction' ||
      resourceType === 2 && resourceName === 'denied-topic'
      ? false
      : originalIsAuthorized.call(broker, principal, clientHost, resourceType, resourceName, operation);
  try {
    assert.equal((await invoke(9, { transactionalId: 'denied-transaction' }))
      ?.topics[0]?.partitions[0]?.errorCode, 53);
    assert.equal((await invoke(9, { topic: 'denied-topic' }))?.topics[0]?.partitions[0]?.errorCode, 29);
  } finally {
    broker.isAuthorized = originalIsAuthorized;
  }

  const originalMetadata = logManager.getTopicPartitionMetadata;
  logManager.getTopicPartitionMetadata = (topicName) => topicName === 'produce-coverage'
    ? [{ partition: 0, leaderId: 42, leaderEpoch: 4, replicas: [42], isr: [42] }]
    : originalMetadata.call(logManager, topicName);
  try {
    const movedLeader = await invoke(10);
    assert.equal(movedLeader?.topics[0]?.partitions[0]?.errorCode, 6);
    assert.equal(movedLeader?.topics[0]?.partitions[0]?.currentLeader?.leaderId, 42);
    logManager.getTopicPartitionMetadata = () => [];
    assert.equal((await invoke(9))?.topics[0]?.partitions[0]?.errorCode, 3);
    logManager.getTopicPartitionMetadata = () => [
      { partition: 0, leaderId: -1, leaderEpoch: 4, replicas: [1], isr: [] },
    ];
    assert.equal((await invoke(9))?.topics[0]?.partitions[0]?.errorCode, 5);
  } finally {
    logManager.getTopicPartitionMetadata = originalMetadata;
  }

  const originalRefreshInSyncReplicas = broker.refreshInSyncReplicas;
  const originalPartitionMetadata = logManager.getTopicPartitionMetadataForPartition;
  let partitionMetadataReads = 0;
  broker.refreshInSyncReplicas = async () => {};
  logManager.getTopicPartitionMetadataForPartition = (topicName, partition) => {
    const current = originalPartitionMetadata.call(logManager, topicName, partition);
    if (topicName !== 'produce-coverage') {return current;}
    assert.ok(current);
    partitionMetadataReads += 1;
    return { ...current, leaderId: 42 };
  };
  try {
    assert.equal((await invoke(9))?.topics[0]?.partitions[0]?.errorCode, 6);
    assert.equal(partitionMetadataReads, 1);
  } finally {
    logManager.getTopicPartitionMetadataForPartition = originalPartitionMetadata;
    broker.refreshInSyncReplicas = originalRefreshInSyncReplicas;
  }

  const controller = broker.controller;
  assert.ok(controller);
  Object.defineProperty(controller, 'hasCurrentMetadataLeader', { configurable: true, value: false });
  try {
    assert.equal((await invoke(9))?.topics[0]?.partitions[0]?.errorCode, 6);
  } finally {
    delete controller.hasCurrentMetadataLeader;
  }

  const partitionLog = logManager.getTopic('produce-coverage')?.[0];
  assert.ok(partitionLog);
  const originalAppend = partitionLog.append;
  try {
    for (const [failure, errorCode] of [
      [new KafkaProduceError(45, 'producer fenced'), 45],
      [new KafkaCorruptMessageError('record batch is corrupt'), 2],
      [Object.assign(new Error('no space left on device'), { code: 'ENOSPC' }), 56],
    ]) {
      partitionLog.append = async () => { throw failure; };
      const failed = await invoke(9);
      assert.equal(failed?.topics[0]?.partitions[0]?.errorCode, errorCode);
    }
    partitionLog.append = async () => { throw new KafkaProduceError(46, 'duplicate sequence', 0n, 1n); };
    const duplicate = await invoke(9, { acks: -1 });
    assert.equal(duplicate?.topics[0]?.partitions[0]?.errorCode, 0);
    assert.equal(duplicate?.topics[0]?.partitions[0]?.baseOffset, 0n);
    partitionLog.append = async () => { throw new KafkaProduceError(46, 'duplicate sequence', 0n, 100n); };
    const duplicateTimedOut = await invoke(9, { acks: -1 });
    assert.equal(duplicateTimedOut?.topics[0]?.partitions[0]?.errorCode, 7);

    partitionLog.append = async () => { throw new Error('acks zero failure'); };
    await assert.rejects(invoke(9, { acks: 0 }), /acks=0 failed/u);
  } finally {
    partitionLog.append = originalAppend;
  }

  const originalWait = broker.waitForHighWatermark;
  broker.waitForHighWatermark = async () => false;
  try {
    assert.equal((await invoke(9, { acks: -1 }))?.topics[0]?.partitions[0]?.errorCode, 7);
  } finally {
    broker.waitForHighWatermark = originalWait;
  }

  let highWatermarkReads = 0;
  const highWatermarkRace = {
    get highWatermark() {
      highWatermarkReads += 1;
      return highWatermarkReads < 3 ? 0n : 1n;
    },
  };
  assert.equal(await broker.waitForHighWatermark(
    logManager, highWatermarkRace, 1n, 1_000, new AbortController().signal,
  ), true);
  assert.equal(highWatermarkReads, 3);
  assert.equal(await invoke(9, { acks: 0 }), null);
});

test('Produce appends independent partitions concurrently and preserves response order', async (t) => {
  const { broker } = await startBroker(t);
  const logManager = broker.logManager;
  assert.ok(logManager);
  const topicName = 'produce-parallel-partitions';
  const partitionCount = 20;
  await logManager.createTopicIfAbsent(topicName, partitionCount, 1);
  const topicLogs = logManager.getTopic(topicName);
  assert.equal(topicLogs?.length, partitionCount);
  const partitionLogs = topicLogs;
  const originalAppends = partitionLogs.map((partitionLog) => partitionLog.append);
  let resolveFirstBatchStarted;
  let releaseAppends;
  const firstBatchStarted = new Promise((resolve) => { resolveFirstBatchStarted = resolve; });
  const appendGate = new Promise((resolve) => { releaseAppends = resolve; });
  let startedCount = 0;
  let activeCount = 0;
  let maximumActiveCount = 0;
  partitionLogs.forEach((partitionLog, index) => {
    const originalAppend = originalAppends[index];
    assert.ok(originalAppend);
    partitionLog.append = async (...args) => {
      startedCount += 1;
      activeCount += 1;
      maximumActiveCount = Math.max(maximumActiveCount, activeCount);
      if (startedCount === 16) {resolveFirstBatchStarted();}
      try {
        await appendGate;
        return await originalAppend.apply(partitionLog, args);
      } finally {
        activeCount -= 1;
      }
    };
  });

  const request = encodeProduceRequest(9, {
    transactionalId: null,
    acks: 1,
    timeoutMs: 5_000,
    topics: [{
      name: topicName,
      partitions: Array.from({ length: partitionCount }, (_, index) => {
        const partitionIndex = partitionCount - index - 1;
        return { partitionIndex, records: [{ key: `p${partitionIndex}`, value: `value-${partitionIndex}` }] };
      }),
    }],
  });
  const pendingResponse = broker.produceResponse(
    9,
    request,
    new AbortController().signal,
    'User:produce-parallel',
    '127.0.0.1',
    'produce-parallel-client',
    { throttleTimeMs: 0, awaitedWaitMs: 0 },
  );
  void pendingResponse.catch(() => {});
  const observeWithin = async (promise, timeoutMs = 1_000) => {
    let timer;
    try {
      return await Promise.race([
        promise.then(() => true),
        new Promise((resolve) => { timer = setTimeout(() => resolve(false), timeoutMs); }),
      ]);
    } finally {
      clearTimeout(timer);
    }
  };

  try {
    assert.equal(await observeWithin(firstBatchStarted), true,
      'distinct partitions should begin appending without waiting for each other');
    assert.equal(startedCount, 16, 'Produce should bound concurrent partition work');
    assert.equal(maximumActiveCount, 16);
  } finally {
    releaseAppends();
    partitionLogs.forEach((partitionLog, index) => {
      const originalAppend = originalAppends[index];
      if (originalAppend) {partitionLog.append = originalAppend;}
    });
  }

  const response = await pendingResponse;
  assert.ok(response);
  const decoded = decodeProduceResponse(9, response);
  assert.deepEqual(decoded.topics[0]?.partitions.map(({ partitionIndex }) => partitionIndex),
    Array.from({ length: partitionCount }, (_, index) => partitionCount - index - 1));
  assert.ok(decoded.topics[0]?.partitions.every(({ errorCode }) => errorCode === 0));
});

test('Produce enforces min.insync.replicas for all acknowledgements', async (t) => {
  const brokerPort = await reservePort();
  const { broker, client } = await startBroker(t, {
    port: brokerPort,
    minInSyncReplicas: 2,
    brokers: [
      { nodeId: 1, host: '127.0.0.1', port: brokerPort },
      { nodeId: 2, host: '127.0.0.1', port: 9093 },
    ],
  });
  const logManager = broker.logManager;
  assert.ok(logManager);
  await logManager.createTopicIfAbsent('min-isr-orders', 1, 100, 2, undefined, new Map([
    ['min.insync.replicas', '3'],
  ]));
  const described = await client.describeConfigs({ resources: [
    { resourceType: 2, resourceName: 'min-isr-orders', configurationKeys: ['min.insync.replicas'] },
    { resourceType: 4, resourceName: '1', configurationKeys: ['min.insync.replicas'] },
  ] });
  assert.deepEqual(described.results.map(({ configs }) => configs[0]?.value), ['3', '2']);
  assert.deepEqual(described.results.map(({ configs }) => configs[0]?.configSource), [1, 4]);
  const topicId = logManager.getTopicId('min-isr-orders');
  assert.ok(topicId);
  const partitionLog = logManager.getTopic('min-isr-orders')?.[0];
  assert.ok(partitionLog);
  const changeIsr = async (isr) => {
    const current = logManager.getPartitionRecord(topicId, 0);
    assert.ok(current);
    const results = await logManager.commitPartitionChanges([{
      topicId,
      partitionId: 0,
      expectedLeaderEpoch: current.leaderEpoch,
      expectedPartitionEpoch: current.partitionEpoch,
      isr,
    }]);
    assert.equal(results[0]?.status, 'updated');
  };
  const execute = async (acks) => {
    const body = encodeProduceRequest(9, {
      acks,
      timeoutMs: 100,
      topics: [{
        name: 'min-isr-orders',
        partitions: [{ partitionIndex: 0, records: [{ key: 'key', value: 'value' }] }],
      }],
    });
    const response = await broker.produceResponse(
      9,
      body,
      new AbortController().signal,
      'User:min-isr-orders',
      '127.0.0.1',
      'min-isr-client',
      { throttleTimeMs: 0, awaitedWaitMs: 0 },
    );
    return response === null ? null : decodeProduceResponse(9, response).topics[0]?.partitions[0]?.errorCode;
  };
  const originalRefresh = broker.refreshInSyncReplicas;
  const originalWait = broker.waitForHighWatermark;
  broker.refreshInSyncReplicas = async () => {};
  try {
    await changeIsr([1]);
    assert.equal(await execute(-1), 19);
    assert.equal(partitionLog.logEndOffset, 0n);
    assert.equal(await execute(1), 0);
    assert.equal(partitionLog.highWatermark, 0n);

    await changeIsr([1, 2]);
    broker.waitForHighWatermark = async () => {
      await changeIsr([1]);
      return true;
    };
    assert.equal(await execute(-1), 20);
  } finally {
    broker.refreshInSyncReplicas = originalRefresh;
    broker.waitForHighWatermark = originalWait;
  }
});

test('DescribeProducers maps topic, authorization, partition, and replica outcomes', async (t) => {
  const { broker } = await startBroker(t);
  const logManager = broker.logManager;
  assert.ok(logManager);
  await logManager.createTopicIfAbsent('producer-describe-orders', 1, 1);

  const body = encodeDescribeProducersRequest(0, { topics: [
    { name: '', partitionIndexes: [0] },
    { name: 'missing-producer-topic', partitionIndexes: [0] },
    { name: 'producer-describe-orders', partitionIndexes: [9, 0] },
  ] });
  const response = decodeDescribeProducersResponse(0,
    broker.describeProducersResponse(0, body, 'User:ANONYMOUS', '127.0.0.1'));
  assert.deepEqual(response.topics.map(({ partitions }) => partitions.map(({ errorCode }) => errorCode)), [
    [17],
    [3],
    [3, 0],
  ]);

  const originalIsAuthorized = broker.isAuthorized;
  broker.isAuthorized = () => false;
  try {
    const denied = decodeDescribeProducersResponse(0, broker.describeProducersResponse(
      0,
      encodeDescribeProducersRequest(0, { topics: [{ name: 'producer-describe-orders', partitionIndexes: [0] }] }),
      'User:ANONYMOUS',
      '127.0.0.1',
    ));
    assert.equal(denied.topics[0]?.partitions[0]?.errorCode, 29);
  } finally {
    broker.isAuthorized = originalIsAuthorized;
  }

  const originalGetTopic = logManager.getTopic;
  logManager.getTopic = function getTopicWithMissingReplica(name) {
    return name === 'producer-describe-orders' ? undefined : originalGetTopic.call(this, name);
  };
  try {
    const missingReplica = decodeDescribeProducersResponse(0, broker.describeProducersResponse(
      0,
      encodeDescribeProducersRequest(0, { topics: [{ name: 'producer-describe-orders', partitionIndexes: [0] }] }),
      'User:ANONYMOUS',
      '127.0.0.1',
    ));
    assert.equal(missingReplica.topics[0]?.partitions[0]?.errorCode, 6);
  } finally {
    logManager.getTopic = originalGetTopic;
  }
});

test('broker validates flexible Fetch sessions, topic IDs, epochs, and offsets', async (t) => {
  const { client } = await startBroker(t);
  await client.connect();
  await client.createTopics({ topics: [{ name: 'fetch-orders', numPartitions: 1, replicationFactor: 1 }] });
  await client.send({ topic: 'fetch-orders', messages: [{ value: 'available', partition: 0 }] });
  const topic = client.metadataSnapshot.topics.find(({ name }) => name === 'fetch-orders');
  assert.ok(topic?.topicId);
  const leaderEpoch = topic.partitions[0]?.leaderEpoch ?? 0;

  const baseRequest = {
    replicaId: -1,
    replicaEpoch: -1n,
    maxWaitMs: 0,
    minBytes: 0,
    maxBytes: 1_000_000,
    isolationLevel: 0,
    sessionId: 0,
    sessionEpoch: -1,
    topics: [{ name: null, topicId: topic.topicId, partitions: [{
      partitionIndex: 0,
      currentLeaderEpoch: leaderEpoch,
      fetchOffset: 0n,
      lastFetchedEpoch: -1,
      logStartOffset: 0n,
      maxBytes: 1_000_000,
    }] }],
    forgottenTopics: [],
    rackId: '',
    clusterId: null,
  };
  const fetch = async (request) => {
    const { body } = await client.connection.request({
      apiKey: 1,
      apiVersion: 16,
      body: encodeFetchRequest(16, request),
      requestHeaderVersion: requestHeaderVersionForApi(1, 16),
      responseHeaderVersion: responseHeaderVersionForApi(1, 16),
    });
    return decodeFetchResponse(16, body);
  };

  assert.equal((await fetch({ ...baseRequest, clusterId: 'wrong-cluster' })).errorCode, 129);
  assert.equal((await fetch({ ...baseRequest, sessionId: 1, sessionEpoch: 0 })).errorCode, 70);
  const missingTopicId = await fetch({
    ...baseRequest,
    topics: [{ ...baseRequest.topics[0], topicId: 'AQEBAQEBAQEBAQEBAQEBAQ' }],
  });
  assert.equal(missingTopicId.topics[0]?.partitions[0]?.errorCode, 100);

  const invalidPartition = await fetch({
    ...baseRequest,
    topics: [{ ...baseRequest.topics[0], partitions: [{
      ...baseRequest.topics[0].partitions[0], partitionIndex: 10,
    }] }],
  });
  assert.equal(invalidPartition.topics[0]?.partitions[0]?.errorCode, 3);

  const futureEpoch = await fetch({
    ...baseRequest,
    topics: [{ ...baseRequest.topics[0], partitions: [{
      ...baseRequest.topics[0].partitions[0], currentLeaderEpoch: leaderEpoch + 1,
    }] }],
  });
  assert.equal(futureEpoch.topics[0]?.partitions[0]?.errorCode, 75);

  if (leaderEpoch > 0) {
    const staleEpoch = await fetch({
      ...baseRequest,
      topics: [{ ...baseRequest.topics[0], partitions: [{
        ...baseRequest.topics[0].partitions[0], currentLeaderEpoch: leaderEpoch - 1,
      }] }],
    });
    assert.equal(staleEpoch.topics[0]?.partitions[0]?.errorCode, 74);
  }

  const outOfRange = await fetch({
    ...baseRequest,
    topics: [{ ...baseRequest.topics[0], partitions: [{
      ...baseRequest.topics[0].partitions[0], fetchOffset: 2n,
    }] }],
  });
  assert.equal(outOfRange.topics[0]?.partitions[0]?.errorCode, 1);

  const valid = await fetch(baseRequest);
  assert.equal(valid.errorCode, 0);
  assert.equal(valid.topics[0]?.partitions[0]?.errorCode, 0);
  assert.ok(valid.topics[0]?.partitions[0]?.records?.byteLength);
});

test('broker bounds Fetch reads before loading data when maxBytes is large', async (t) => {
  const { broker, client } = await startBroker(t, {
    maxResponseBytes: 16_384,
    maxBufferedResponseBytes: 32_768,
  });
  await client.connect();
  await client.createTopics({ topics: [{ name: 'bounded-fetch', numPartitions: 1, replicationFactor: 1 }] });
  await client.send({ topic: 'bounded-fetch', messages: [{ value: 'available', partition: 0 }] });

  const topic = client.metadataSnapshot.topics.find(({ name }) => name === 'bounded-fetch');
  const partitionLog = broker.logManager?.getTopic('bounded-fetch')?.[0];
  assert.ok(topic?.topicId);
  assert.ok(partitionLog);
  const originalFetch = partitionLog.fetch;
  let fetchArguments;
  partitionLog.fetch = function observedFetch(...args) {
    fetchArguments = args;
    return originalFetch.apply(this, args);
  };
  try {
    const { body } = await client.connection.request({
      apiKey: 1,
      apiVersion: 16,
      body: encodeFetchRequest(16, {
        replicaId: -1,
        replicaEpoch: -1n,
        maxWaitMs: 0,
        minBytes: 0,
        maxBytes: 0x7fff_ffff,
        isolationLevel: 0,
        sessionId: 0,
        sessionEpoch: -1,
        topics: [{
          name: null,
          topicId: topic.topicId,
          partitions: [{
            partitionIndex: 0,
            currentLeaderEpoch: topic.partitions[0]?.leaderEpoch ?? 0,
            fetchOffset: 0n,
            lastFetchedEpoch: -1,
            logStartOffset: 0n,
            maxBytes: 0x7fff_ffff,
          }],
        }],
        forgottenTopics: [],
        rackId: '',
        clusterId: null,
      }),
      requestHeaderVersion: requestHeaderVersionForApi(1, 16),
      responseHeaderVersion: responseHeaderVersionForApi(1, 16),
    });
    const response = decodeFetchResponse(16, body);
    assert.equal(response.topics[0]?.partitions[0]?.errorCode, 0);
    assert.ok(response.topics[0]?.partitions[0]?.records?.byteLength);
    assert.equal(fetchArguments?.[1], 15_360);
    assert.equal(fetchArguments?.[5], 15_360);
  } finally {
    partitionLog.fetch = originalFetch;
  }
});

test('single-node broker acquires and acknowledges share records through the share state service', async (t) => {
  const { client } = await startBroker(t);
  await client.connect();
  const reset = await client.incrementalAlterConfigs({ resources: [{
    resourceType: 32, resourceName: 'share-readers',
    configs: [{ name: 'share.auto.offset.reset', operation: 0, value: 'earliest' }],
  }] });
  assert.equal(reset.responses[0]?.errorCode, 0);
  await client.createTopics({ topics: [{ name: 'orders', numPartitions: 1, replicationFactor: 1 }] });
  await client.send({ topic: 'orders', messages: [{ key: 'order-2', value: 'ready', partition: 0 }] });
  const joined = await client.shareGroupHeartbeat({
    groupId: 'share-readers',
    memberId: 'share-member',
    memberEpoch: 0,
    rackId: null,
    subscribedTopicNames: ['orders'],
  });
  assert.equal(joined.errorCode, 0);
  const topicId = client.metadataSnapshot.topics.find(({ name }) => name === 'orders')?.topicId;
  const broker = client.metadataSnapshot.brokers[0];
  assert.ok(topicId);
  assert.ok(broker);

  const fetch = async (shareSessionEpoch, acknowledgementBatches = []) => {
    const { body } = await client.requestBroker(broker, 78, { minimum: 2, maximum: 2 }, encodeShareFetchRequest(2, {
      groupId: 'share-readers',
      memberId: 'share-member',
      shareSessionEpoch,
      maxWaitMs: 0,
      minBytes: 0,
      maxBytes: 1_000_000,
      maxRecords: 10,
      batchSize: 10,
      shareAcquireMode: 0,
      isRenewAck: false,
      topics: [{ topicId, partitions: [{ partitionIndex: 0, acknowledgementBatches }] }],
      forgottenTopicsData: [],
    }));
    return decodeShareFetchResponse(2, body);
  };
  const acquired = await fetch(0);
  assert.equal(acquired.errorCode, 0);
  assert.deepEqual(acquired.responses[0]?.partitions[0]?.acquiredRecords, [{
    firstOffset: 0n,
    lastOffset: 0n,
    deliveryCount: 1,
  }]);
  assert.equal(acquired.responses[0]?.partitions[0]?.errorCode, 0);

  const acknowledged = await fetch(1, [{
    firstOffset: 0n,
    lastOffset: 0n,
    acknowledgeTypes: [1],
  }]);
  assert.equal(acknowledged.errorCode, 0);
  assert.equal(acknowledged.responses[0]?.partitions[0]?.acknowledgeErrorCode, 0);
  assert.deepEqual(acknowledged.responses[0]?.partitions[0]?.acquiredRecords, []);
  const described = await client.describeShareGroups({ groupIds: ['share-readers'] });
  assert.equal(described[0]?.members[0]?.memberId, 'share-member');

  const released = await fetch(-1);
  assert.equal(released.errorCode, 0);
  assert.deepEqual(released.responses, []);
});

test('broker share-state APIs persist initialized, written, summarized, and deleted partition state', async (t) => {
  const { broker, client } = await startBroker(t, { aclAuthorizer: { allowEveryoneIfNoAclFound: true } });
  await client.connect();
  await client.createTopics({ topics: [{ name: 'share-state-orders', numPartitions: 1, replicationFactor: 1 }] });
  await client.fetchMetadata(['share-state-orders']);
  const topicId = client.metadataSnapshot.topics.find(({ name }) => name === 'share-state-orders')?.topicId;
  assert.ok(topicId);
  const session = createKafkaSaslSession();
  const dispatch = async (apiKey, apiVersion, body) => {
    const response = await broker.dispatch({
      apiKey,
      apiVersion,
      correlationId: 1,
      clientId: 'share-state-api-test',
      body,
    }, new AbortController().signal, 'broker', '127.0.0.1', 'share-state-api-test', session, {
      throttleTimeMs: 0,
      awaitedWaitMs: 0,
    });
    assert.ok(response);
    return response;
  };
  const stateTopic = { topicId, partitions: [{ partition: 0, leaderEpoch: 1 }] };
  const initialized = decodeShareStateInitializeResponse(await dispatch(
    initializeShareGroupStateApiKey,
    0,
    encodeShareStateInitializeRequest({
      groupId: 'share-state-group',
      topics: [{ topicId, partitions: [{ partition: 0, stateEpoch: 1, startOffset: 0n }] }],
    }),
  ));
  assert.equal(initialized.results[0]?.partitions[0]?.errorCode, 0);

  const read = decodeShareStateReadResponse(await dispatch(
    readShareGroupStateApiKey,
    0,
    encodeShareStateReadRequest({
      groupId: 'share-state-group',
      topics: [{ topicId, partitions: [{ partition: 0, leaderEpoch: 1 }] }],
    }),
  ));
  assert.equal(read.results[0]?.partitions[0]?.errorCode, 0);
  assert.equal(read.results[0]?.partitions[0]?.stateEpoch, 1);
  assert.equal(read.results[0]?.partitions[0]?.startOffset, 0n);

  const summary = decodeShareStateSummaryResponse(1, await dispatch(
    readShareGroupStateSummaryApiKey,
    1,
    encodeShareStateSummaryRequest(1, {
      groupId: 'share-state-group',
      topics: [stateTopic],
    }),
  ));
  assert.equal(summary.results[0]?.partitions[0]?.errorCode, 0);
  assert.equal(summary.results[0]?.partitions[0]?.leaderEpoch, 1);

  const written = decodeShareStateWriteResponse(await dispatch(
    writeShareGroupStateApiKey,
    1,
    encodeShareStateWriteRequest(1, {
      groupId: 'share-state-group',
      topics: [{ topicId, partitions: [{
        partition: 0,
        stateEpoch: 2,
        leaderEpoch: 1,
        startOffset: 0n,
        deliveryCompleteCount: 1,
        stateBatches: [{ firstOffset: 0n, lastOffset: 0n, deliveryState: 2, deliveryCount: 1 }],
      }] }],
    }),
  ));
  assert.equal(written.results[0]?.partitions[0]?.errorCode, 0);

  const updated = decodeShareStateReadResponse(await dispatch(
    readShareGroupStateApiKey,
    0,
    encodeShareStateReadRequest({
      groupId: 'share-state-group',
      topics: [{ topicId, partitions: [{ partition: 0, leaderEpoch: 1 }] }],
    }),
  ));
  assert.equal(updated.results[0]?.partitions[0]?.stateEpoch, 2);
  assert.deepEqual(updated.results[0]?.partitions[0]?.stateBatches, [{
    firstOffset: 0n, lastOffset: 0n, deliveryState: 2, deliveryCount: 1,
  }]);

  const deleted = decodeShareStateDeleteResponse(await dispatch(
    deleteShareGroupStateApiKey,
    0,
    encodeShareStateDeleteRequest({
      groupId: 'share-state-group',
      topics: [{ topicId, partitions: [{ partition: 0 }] }],
    }),
  ));
  assert.equal(deleted.results[0]?.partitions[0]?.errorCode, 0);

  const originalAuthorization = broker.isAuthorized;
  broker.isAuthorized = () => false;
  try {
    const deniedInitialize = decodeShareStateInitializeResponse(await dispatch(
      initializeShareGroupStateApiKey,
      0,
      encodeShareStateInitializeRequest({
        groupId: 'share-state-group',
        topics: [{ topicId, partitions: [{ partition: 0, stateEpoch: 1, startOffset: 0n }] }],
      }),
    ));
    const deniedRead = decodeShareStateReadResponse(await dispatch(
      readShareGroupStateApiKey,
      0,
      encodeShareStateReadRequest({ groupId: 'share-state-group', topics: [stateTopic] }),
    ));
    const deniedSummary = decodeShareStateSummaryResponse(1, await dispatch(
      readShareGroupStateSummaryApiKey,
      1,
      encodeShareStateSummaryRequest(1, { groupId: 'share-state-group', topics: [stateTopic] }),
    ));
    const deniedWrite = decodeShareStateWriteResponse(await dispatch(
      writeShareGroupStateApiKey,
      1,
      encodeShareStateWriteRequest(1, {
        groupId: 'share-state-group',
        topics: [{ topicId, partitions: [{
          partition: 0,
          stateEpoch: 2,
          leaderEpoch: 1,
          startOffset: 0n,
          deliveryCompleteCount: 1,
          stateBatches: [],
        }] }],
      }),
    ));
    const deniedDelete = decodeShareStateDeleteResponse(await dispatch(
      deleteShareGroupStateApiKey,
      0,
      encodeShareStateDeleteRequest({
        groupId: 'share-state-group',
        topics: [{ topicId, partitions: [{ partition: 0 }] }],
      }),
    ));
    assert.deepEqual([
      deniedInitialize.results[0]?.partitions[0]?.errorCode,
      deniedRead.results[0]?.partitions[0]?.errorCode,
      deniedSummary.results[0]?.partitions[0]?.errorCode,
      deniedWrite.results[0]?.partitions[0]?.errorCode,
      deniedDelete.results[0]?.partitions[0]?.errorCode,
    ], [31, 31, 31, 31, 31]);
  } finally {
    broker.isAuthorized = originalAuthorization;
  }
});

test('share state client routes coordinator operations over Kafka requests and reports unavailable brokers', async (t) => {
  const { address, client } = await startBroker(t);
  await client.connect();
  await client.createTopics({ topics: [{ name: 'share-state-client-orders', numPartitions: 2, replicationFactor: 1 }] });
  await client.fetchMetadata();
  const topicId = client.metadataSnapshot.topics.find(({ name }) => name === 'share-state-client-orders')?.topicId;
  assert.ok(topicId);

  const remoteBroker = { nodeId: 2, host: address.host, port: address.port };
  const router = {
    findCoordinator: () => ({ errorCode: 0, broker: remoteBroker }),
  };
  const stateClient = new KafkaShareStateClient(1, router, () => [remoteBroker], () => remoteBroker, undefined, undefined);
  assert.deepEqual(await stateClient.initializeStates('client-state-group', [
    { topicId, partition: 0, leaderEpoch: 1, stateEpoch: 1, startOffset: 0n },
    { topicId, partition: 1, leaderEpoch: 1, stateEpoch: 1, startOffset: 0n },
  ]), [
    { topicId, partition: 0, errorCode: 0 },
    { topicId, partition: 1, errorCode: 0 },
  ]);
  assert.deepEqual(await stateClient.initializeStates('client-state-group', []), []);

  const summaryTopics = [{ topicId, partitions: [{ partition: 0, leaderEpoch: 1 }, { partition: 1, leaderEpoch: 1 }] }];
  const summary = await stateClient.readStateSummary('client-state-group', summaryTopics);
  assert.deepEqual(summary.results[0]?.partitions.map(({ errorCode, stateEpoch }) => ({ errorCode, stateEpoch })), [
    { errorCode: 0, stateEpoch: 1 },
    { errorCode: 0, stateEpoch: 1 },
  ]);

  const identity = { groupId: 'client-state-group', topicId, partition: 0 };
  assert.equal((await stateClient.initializeState(identity, 1, 0n)).errorCode, 0);
  assert.equal((await stateClient.readState(identity, 1)).errorCode, 0);
  assert.equal((await stateClient.writeState(identity, {
    partition: 0,
    stateEpoch: 1,
    leaderEpoch: 1,
    startOffset: 1n,
    deliveryCompleteCount: 0,
    stateBatches: [{ firstOffset: 0n, lastOffset: 2n, deliveryState: 2, deliveryCount: 1 }],
  })).errorCode, 0);
  assert.deepEqual(await stateClient.alterStates('client-state-group', [
    { topicId, partition: 1, leaderEpoch: 1, stateEpoch: 1, startOffset: 2n },
  ]), [{ topicId, partition: 1, errorCode: 0 }]);
  assert.deepEqual(await stateClient.deleteStates('client-state-group', [
    { topicId, partition: 0 },
    { topicId, partition: 1 },
  ]), [
    { topicId, partition: 0, errorCode: 0 },
    { topicId, partition: 1, errorCode: 0 },
  ]);
  assert.equal((await stateClient.readStateSummary('client-state-group', summaryTopics))
    .results[0]?.partitions[0]?.errorCode, 42);
  assert.equal((await stateClient.deleteState(identity)).errorCode, 0);

  const unreachableBroker = { nodeId: 2, host: address.host, port: 1 };
  const unreachableRouter = { findCoordinator: () => ({ errorCode: 0, broker: unreachableBroker }) };
  const unavailableClient = new KafkaShareStateClient(
    1, unreachableRouter, () => [unreachableBroker], () => unreachableBroker, undefined, undefined,
  );
  assert.equal((await unavailableClient.initializeStates('client-state-group', [
    { topicId, partition: 0, leaderEpoch: 1, stateEpoch: 1, startOffset: 0n },
  ]))[0]?.errorCode, 15);
  assert.equal((await unavailableClient.alterStates('client-state-group', [
    { topicId, partition: 0, leaderEpoch: 1, stateEpoch: 1, startOffset: 0n },
  ]))[0]?.errorCode, 15);
  assert.equal((await unavailableClient.deleteStates('client-state-group', [
    { topicId, partition: 0 },
  ]))[0]?.errorCode, 15);
  assert.equal((await unavailableClient.readStateSummary('client-state-group', summaryTopics))
    .results[0]?.partitions[0]?.errorCode, 15);
  await assert.rejects(unavailableClient.initializeState(identity, 1, 0n));
  await assert.rejects(unavailableClient.readState(identity, 1));
  await assert.rejects(unavailableClient.writeState(identity, {
    partition: 0,
    stateEpoch: 1,
    leaderEpoch: 1,
    startOffset: 0n,
    deliveryCompleteCount: 0,
    stateBatches: [],
  }));
  await assert.rejects(unavailableClient.deleteState(identity));
});

test('FindCoordinator v6 validates share coordinator keys and resolves valid share partitions', async (t) => {
  const { client } = await startBroker(t);
  await client.connect();
  const created = await client.createTopics({
    topics: [{ name: 'share-coordinator-orders', numPartitions: 1, replicationFactor: 1 }],
  });
  assert.equal(created.topics[0]?.errorCode, 0);
  await client.fetchMetadata();
  const topicId = client.metadataSnapshot.topics.find(({ name }) => name === 'share-coordinator-orders')?.topicId;
  assert.ok(topicId);
  const keys = [
    'missing-separators',
    `:${topicId}:0`,
    `share-readers:not-a-uuid:0`,
    `share-readers:${topicId}:not-a-partition`,
    `share-readers:${topicId}:2147483648`,
    `share-readers:${topicId}:0`,
  ];
  const response = await client.connection.request({
    apiKey: 10,
    apiVersion: 6,
    body: encodeFindCoordinatorRequest(6, { keys, keyType: 2 }),
    requestHeaderVersion: requestHeaderVersionForApi(10, 6),
    responseHeaderVersion: responseHeaderVersionForApi(10, 6),
  });
  const decoded = decodeFindCoordinatorResponse(6, response.body);
  assert.deepEqual(decoded.coordinators.slice(0, 5).map(({ errorCode }) => errorCode), [42, 42, 42, 42, 42]);
  assert.equal(decoded.coordinators[5]?.errorCode, 0);
  assert.equal(decoded.coordinators[5]?.nodeId, 1);
  assert.equal(decoded.coordinators[5]?.key, `share-readers:${topicId}:0`);
});

test('FindCoordinator routes transactional IDs to their transaction-state partition leader', async (t) => {
  const brokerPort = await reservePort();
  const { broker, client } = await startBroker(t, {
    port: brokerPort,
    brokers: [
      { nodeId: 1, host: '127.0.0.1', port: brokerPort },
      { nodeId: 2, host: '127.0.0.1', port: 9093 },
    ],
  });
  await client.connect();
  const logManager = broker.logManager;
  assert.ok(logManager);
  const getTopicPartitionMetadata = logManager.getTopicPartitionMetadata;
  logManager.getTopicPartitionMetadata = function reportRemoteCoordinatorLeaders(topic) {
    const metadata = getTopicPartitionMetadata.call(this, topic);
    return topic === '__transaction_state' || topic === '__consumer_offsets'
      ? metadata.map((partition) => ({ ...partition, leaderId: 2 }))
      : metadata;
  };

  const response = await client.requestBootstrapBroker(
    10,
    { minimum: 6, maximum: 6 },
    encodeFindCoordinatorRequest(6, { keys: ['orders-transaction'], keyType: 1 }),
  );
  const decoded = decodeFindCoordinatorResponse(6, response.body).coordinators[0];
  assert.equal(decoded?.errorCode, 0);
  assert.equal(decoded?.nodeId, 2);
  assert.equal(decoded?.host, '127.0.0.1');
  assert.equal(decoded?.port, 9093);

  const groupResponse = await client.requestBootstrapBroker(
    10,
    { minimum: 6, maximum: 6 },
    encodeFindCoordinatorRequest(6, { keys: ['orders-group'], keyType: 0 }),
  );
  const groupCoordinator = decodeFindCoordinatorResponse(6, groupResponse.body).coordinators[0];
  assert.equal(groupCoordinator?.errorCode, 0);
  assert.equal(groupCoordinator?.nodeId, 2);
});

test('FindCoordinator requests missing internal topics with the broker configuration', async (t) => {
  const { broker, client } = await startBroker(t, {
    offsetsTopicPartitions: 2,
    transactionStateTopicPartitions: 3,
  });
  await client.connect();
  const logManager = broker.logManager;
  assert.ok(logManager);
  const internalTopics = new Set(['__consumer_offsets', '__transaction_state', '__share_group_state']);
  const getTopic = logManager.getTopic;
  const getPartitions = logManager.getTopicPartitionMetadata;
  const createTopicIfAbsent = logManager.createTopicIfAbsent;
  const creations = [];
  logManager.getTopic = function (name) {
    return internalTopics.has(name) ? undefined : getTopic.call(this, name);
  };
  logManager.getTopicPartitionMetadata = function (name) {
    return internalTopics.has(name) ? [] : getPartitions.call(this, name);
  };
  logManager.createTopicIfAbsent = async function (...args) {
    creations.push(args);
    return { committed: true };
  };
  try {
    const topicId = Buffer.alloc(16, 1).toString('base64url');
    for (const [keyType, key] of [[0, 'group'], [1, 'transaction'], [2, `group:${topicId}:0`]]) {
      const response = await client.requestBootstrapBroker(
        10, { minimum: 6, maximum: 6 }, encodeFindCoordinatorRequest(6, { keys: [key], keyType }),
      );
      assert.equal(decodeFindCoordinatorResponse(6, response.body).coordinators[0]?.errorCode, 15);
    }
    assert.deepEqual(creations.map((args) => args.slice(0, 4)), [
      ['__consumer_offsets', 2, 10_000, 1],
      ['__transaction_state', 3, 10_000, 1],
      ['__share_group_state', 50, 10_000, 1],
    ]);
    assert.deepEqual(creations[2][5], new Map([['cleanup.policy', 'delete'], ['retention.ms', '-1']]));
  } finally {
    logManager.getTopic = getTopic;
    logManager.getTopicPartitionMetadata = getPartitions;
    logManager.createTopicIfAbsent = createTopicIfAbsent;
  }
});

test('local fetches retain transactional records across a broker restart', async (t) => {
  const { broker, client, createClient } = await startBroker(t);
  const topic = 'restart-fetch-isolation';
  await client.connect();
  const created = await client.createTopics({ topics: [{ name: topic, numPartitions: 1, replicationFactor: 1 }] });
  assert.equal(created.topics[0]?.errorCode, 0);
  const producer = createClient({ transactionalId: 'restart-fetch-producer' });
  await producer.connect();
  producer.beginTransaction();
  await producer.send({ topic, messages: [
    { value: 'committed-1', partition: 0 }, { value: 'committed-2', partition: 0 },
  ] });
  await producer.commitTransaction();
  producer.beginTransaction();
  await producer.send({ topic, messages: [{ value: 'aborted', partition: 0 }] });
  await producer.abortTransaction();

  async function checkFetch(reader, phase) {
    const body = encodeFetchRequest(12, {
      maxWaitMs: 0, minBytes: 0, maxBytes: 1_000_000,
      topics: [{ name: topic, partitions: [{ partitionIndex: 0, fetchOffset: 0n, maxBytes: 1_000_000 }] }],
    });
    const response = await reader.requestBootstrapBroker(1, { minimum: 12, maximum: 12 }, body);
    const partition = decodeFetchResponse(12, response.body).topics[0]?.partitions[0];
    assert.equal(partition?.errorCode, 0);
    assert.equal(partition?.preferredReadReplica, -1);
    assert.ok(partition?.records?.byteLength);

    for (const isolationLevel of ['read_uncommitted', 'read_committed']) {
      const expected = ['committed-1', 'committed-2', ...(isolationLevel === 'read_uncommitted' ? ['aborted'] : [])];
      const consumer = reader.consumer({
        groupId: `${topic}-${phase}-${isolationLevel}`, isolationLevel, autoOffsetReset: 'earliest',
        enableAutoCommit: false, fetchMaxWaitMs: 50,
      });
      try {
        consumer.subscribe([topic]);
        const values = [];
        const deadline = Date.now() + 15_000;
        while (values.length < expected.length && Date.now() < deadline) {
          values.push(...(await consumer.poll()).map(({ value }) => Buffer.from(value ?? []).toString()));
        }
        assert.deepEqual(values, expected);
        assert.deepEqual(await consumer.poll(), []);
      } finally {
        await consumer.close();
      }
    }
  }

  await checkFetch(client, 'before');
  producer.disconnect();
  client.disconnect();
  await broker.close();
  const address = await broker.start();
  const restartedClient = createClient({ brokers: [`${address.host}:${address.port}`] });
  await restartedClient.connect();
  await checkFetch(restartedClient, 'after');
});

test('the broker accepts legacy transactional produce for an active partition', async (t) => {
  const { broker, client, createClient } = await startBroker(t, { transactionPartitionVerificationEnabled: true });
  await client.connect();
  await client.createTopics({ topics: [{ name: 'legacy-transaction', numPartitions: 1, replicationFactor: 1 }] });
  const producer = createClient({ transactionalId: 'legacy-produce' });
  await producer.connect();
  producer.beginTransaction();
  await producer.send({ topic: 'legacy-transaction', messages: [{ value: 'first', partition: 0 }] });

  const recordSet = encodeRecordBatch([{ value: 'second' }], 1_000_000, {
    producerId: producer.producerId, producerEpoch: producer.producerEpoch, baseSequence: 1, isTransactional: true,
  });
  const body = encodeProduceRequest(9, { transactionalId: 'legacy-produce', acks: -1, timeoutMs: 10_000,
    topics: [{ name: 'legacy-transaction', partitions: [{ partitionIndex: 0, recordSet }] }] });
  const response = await broker.produceResponse(9, body, new AbortController().signal,
    'User:legacy-produce', '127.0.0.1', 'legacy-produce', { throttleTimeMs: 0, awaitedWaitMs: 0 });
  assert.equal(decodeProduceResponse(9, response).topics[0].partitions[0].errorCode, 0);
  await producer.commitTransaction();
});

test('a deleted topic does not block transaction completion or reuse after restart', { timeout: 60_000 }, async (t) => {
  const { broker, client, createClient } = await startBroker(t);
  await client.connect();
  const topics = ['transaction-deleted', 'transaction-retained'];
  const created = await client.createTopics({
    topics: topics.map((name) => ({ name, numPartitions: 1, replicationFactor: 1 })),
  });
  assert.deepEqual(created.topics.map(({ errorCode }) => errorCode), [0, 0]);
  const producer = createClient({ transactionalId: 'deleted-topic-transaction' });
  await producer.connect();
  producer.beginTransaction();
  for (const topic of topics) {
    await producer.send({ topic, messages: [{ partition: 0, value: 'before' }] });
  }
  const deleted = await client.deleteTopics({ topics: [topics[0]] });
  assert.equal(deleted.topics[0]?.errorCode, 0);
  await producer.commitTransaction();
  producer.disconnect();
  client.disconnect();
  await broker.close();

  const address = await broker.start();
  const resumed = createClient({
    brokers: [`${address.host}:${address.port}`], transactionalId: 'deleted-topic-transaction',
  });
  await resumed.connect();
  resumed.beginTransaction();
  await resumed.send({ topic: topics[1], messages: [{ partition: 0, value: 'after' }] });
  await resumed.commitTransaction();
});

test('single-node broker commits and aborts transactions for read-committed consumers', async (t) => {
  const { broker, client, createClient, createConsumer } = await startBroker(t, { transaction2PcEnabled: true });
  await client.connect();
  await client.createTopics({ topics: [{ name: 'transactional-orders', numPartitions: 1, replicationFactor: 1 }] });
  const producer = createClient({
    transactionalId: 'coverage-producer',
    enable2Pc: true,
  });
  await producer.connect();

  producer.beginTransaction();
  await producer.send({
    topic: 'transactional-orders',
    messages: [{ key: 'committed', value: 'visible', partition: 0 }],
  });
  await producer.sendOffsetsToTransaction('transactional-offsets', [{
    topic: 'transactional-orders',
    partition: 0,
    offset: 1n,
  }]);
  await producer.commitTransaction();

  producer.beginTransaction();
  await producer.send({
    topic: 'transactional-orders',
    messages: [{ key: 'aborted', value: 'hidden', partition: 0 }],
  });
  await producer.abortTransaction();

  const session = createKafkaSaslSession();
  const dispatchAdminRequest = (apiKey, apiVersion, body) => broker.dispatch({
    apiKey,
    apiVersion,
    correlationId: 1,
    clientId: 'transaction-admin-test',
    body,
  }, new AbortController().signal, 'broker', '127.0.0.1', 'transaction-admin-test', session, {
    throttleTimeMs: 0,
    awaitedWaitMs: 0,
  });
  const described = decodeDescribeTransactionsResponse(await dispatchAdminRequest(
    describeTransactionsApiKey,
    0,
    encodeDescribeTransactionsRequest({ transactionalIds: ['coverage-producer'] }),
  ));
  assert.equal(described.transactionStates.length, 1);
  assert.equal(described.transactionStates[0]?.transactionalId, 'coverage-producer');

  const listed = decodeListTransactionsResponse(await dispatchAdminRequest(
    listTransactionsApiKey,
    2,
    encodeListTransactionsRequest(2, { transactionalIdPattern: '^coverage-producer$' }),
  ));
  assert.equal(listed.errorCode, 0);
  assert.deepEqual(listed.transactionStates.map(({ transactionalId }) => transactionalId), ['coverage-producer']);

  const invalidPattern = decodeListTransactionsResponse(await dispatchAdminRequest(
    listTransactionsApiKey,
    2,
    encodeListTransactionsRequest(2, { transactionalIdPattern: '[' }),
  ));
  assert.equal(invalidPattern.errorCode, 128);

  const originalIsAuthorized = broker.isAuthorized;
  broker.isAuthorized = (_principal, _clientHost, _resourceType, resourceName) =>
    resourceName !== 'coverage-producer';
  try {
    const denied = decodeDescribeTransactionsResponse(await dispatchAdminRequest(
      describeTransactionsApiKey,
      0,
      encodeDescribeTransactionsRequest({ transactionalIds: ['coverage-producer'] }),
    ));
    assert.equal(denied.transactionStates[0]?.errorCode, 53);
  } finally {
    broker.isAuthorized = originalIsAuthorized;
  }

  const consumer = createConsumer({
    groupId: 'transactional-reader',
    isolationLevel: 'read_committed',
    autoOffsetReset: 'earliest',
  });
  consumer.subscribe(['transactional-orders']);
  const records = await consumer.poll();
  assert.deepEqual(records.map(({ key, value }) => ({
    key: Buffer.from(key ?? []).toString(),
    value: Buffer.from(value ?? []).toString(),
  })), [{ key: 'committed', value: 'visible' }]);
  await consumer.commit();
  await consumer.close();
});

test('broker dispatch maps transaction coordinator authorization and legacy error codes', async (t) => {
  const { broker, client } = await startBroker(t, { transaction2PcEnabled: true });
  await client.connect();
  await client.createTopics({ topics: [{ name: 'transaction-route-topic', numPartitions: 1, replicationFactor: 1 }] });
  const topicName = 'transaction-route-topic';
  const transactionalId = 'transaction-route-id';
  const groupId = 'transaction-route-group';
  const logManager = broker.logManager;
  const transactionManager = broker.transactionManager;
  const groupCoordinator = broker.groupCoordinator;
  assert.ok(logManager && transactionManager && groupCoordinator);

  const dispatch = async (apiKey, apiVersion, body, isDenied = () => false) => {
    const originalAuthorization = broker.isAuthorized;
    broker.isAuthorized = (...args) => !isDenied(...args);
    try {
      return await broker.dispatch({
        apiKey,
        apiVersion,
        correlationId: 1,
        clientId: 'transaction-route-test',
        body,
      }, new AbortController().signal, 'broker', '127.0.0.1', 'transaction-route-test',
      createKafkaSaslSession(), { throttleTimeMs: 0, awaitedWaitMs: 0 });
    } finally {
      broker.isAuthorized = originalAuthorization;
    }
  };
  const partitionRequest = encodeAddPartitionsToTxnRequest(0, {
    transactionalId,
    producerId: 9n,
    producerEpoch: 0,
    topics: [
      { name: topicName, partitions: [0] },
      { name: 'transaction-route-missing-topic', partitions: [0] },
    ],
  });
  const topicIdDenied = (principal, host, resourceType, resourceName) =>
    resourceType === kafkaAclResourceTypes.topic && resourceName === topicName;
  assert.deepEqual(decodeAddPartitionsToTxnResponse(0, await dispatch(24, 0, partitionRequest,
    (_principal, _host, resourceType) => resourceType === kafkaAclResourceTypes.transactionalId))
    .topics.map(({ partitions }) => partitions[0]?.errorCode), [53, 53]);
  assert.deepEqual(decodeAddPartitionsToTxnResponse(0, await dispatch(24, 0, partitionRequest, topicIdDenied))
    .topics.map(({ partitions }) => partitions[0]?.errorCode), [29, 3]);
  const originalAddPartitions = transactionManager.addPartitions;
  transactionManager.addPartitions = async () => 90;
  try {
    const validPartitionRequest = encodeAddPartitionsToTxnRequest(0, {
      transactionalId,
      producerId: 9n,
      producerEpoch: 0,
      topics: [{ name: topicName, partitions: [0] }],
    });
    assert.deepEqual(decodeAddPartitionsToTxnResponse(0, await dispatch(24, 0, validPartitionRequest))
      .topics.map(({ partitions }) => partitions[0]?.errorCode), [47]);
  } finally {
    transactionManager.addPartitions = originalAddPartitions;
  }

  const originalGetTopicPartitionMetadata = logManager.getTopicPartitionMetadata;
  const originalAddPartitionsForRemoteLeader = transactionManager.addPartitions;
  logManager.getTopicPartitionMetadata = function remoteDataPartitionLeader(topic) {
    const metadata = originalGetTopicPartitionMetadata.call(this, topic);
    return topic === topicName ? metadata.map((partition) => ({ ...partition, leaderId: 2 })) : metadata;
  };
  transactionManager.addPartitions = async () => 0;
  try {
    const remotePartitionRequest = encodeAddPartitionsToTxnRequest(0, {
      transactionalId,
      producerId: 9n,
      producerEpoch: 0,
      topics: [{ name: topicName, partitions: [0] }],
    });
    assert.deepEqual(decodeAddPartitionsToTxnResponse(0, await dispatch(24, 0, remotePartitionRequest))
      .topics.map(({ partitions }) => partitions[0]?.errorCode), [0]);
  } finally {
    logManager.getTopicPartitionMetadata = originalGetTopicPartitionMetadata;
    transactionManager.addPartitions = originalAddPartitionsForRemoteLeader;
  }

  const offsetsRequest = encodeAddOffsetsToTxnRequest(0, {
    transactionalId, producerId: 9n, producerEpoch: 0, groupId,
  });
  assert.equal(decodeAddOffsetsToTxnResponse(0, await dispatch(25, 0, offsetsRequest,
    (_principal, _host, resourceType) => resourceType === kafkaAclResourceTypes.transactionalId)).errorCode, 53);
  assert.equal(decodeAddOffsetsToTxnResponse(0, await dispatch(25, 0, offsetsRequest,
    (_principal, _host, resourceType) => resourceType === kafkaAclResourceTypes.group)).errorCode, 30);
  const originalGroupPartitionMetadata = logManager.getTopicPartitionMetadata;
  const originalAddOffsets = transactionManager.addOffsetsToTransaction;
  logManager.getTopicPartitionMetadata = function reportRemoteOffsetLeader(topic) {
    const metadata = originalGroupPartitionMetadata.call(this, topic);
    return topic === '__consumer_offsets'
      ? metadata.map((partition) => ({ ...partition, leaderId: 2 }))
      : metadata;
  };
  transactionManager.addOffsetsToTransaction = async (_transactionalId, _producerId, _producerEpoch, partition) => {
    assert.ok(partition >= 0);
    return 0;
  };
  try {
    assert.equal(decodeAddOffsetsToTxnResponse(0, await dispatch(25, 0, offsetsRequest)).errorCode, 0);
  } finally {
    logManager.getTopicPartitionMetadata = originalGroupPartitionMetadata;
    transactionManager.addOffsetsToTransaction = originalAddOffsets;
  }
  transactionManager.addOffsetsToTransaction = async () => 15;
  try {
    assert.equal(decodeAddOffsetsToTxnResponse(0, await dispatch(25, 0, offsetsRequest)).errorCode, 15);
  } finally {
    transactionManager.addOffsetsToTransaction = originalAddOffsets;
  }
  transactionManager.addOffsetsToTransaction = async () => 90;
  try {
    assert.equal(decodeAddOffsetsToTxnResponse(0, await dispatch(25, 0, offsetsRequest)).errorCode, 47);
  } finally {
    transactionManager.addOffsetsToTransaction = originalAddOffsets;
  }

  const endRequest = (apiVersion) => encodeEndTxnRequest(apiVersion, {
    transactionalId, producerId: 9n, producerEpoch: 0, committed: true,
  });
  assert.equal(decodeEndTxnResponse(0, await dispatch(26, 0, endRequest(0),
    (_principal, _host, resourceType) => resourceType === kafkaAclResourceTypes.transactionalId)).errorCode, 53);
  const originalEndTransaction = transactionManager.endTransaction;
  transactionManager.endTransaction = async () => ({ errorCode: 90, producerId: 9n, producerEpoch: 0 });
  try {
    assert.equal(decodeEndTxnResponse(0, await dispatch(26, 0, endRequest(0))).errorCode, 47);
    assert.equal(decodeEndTxnResponse(2, await dispatch(26, 2, endRequest(2))).errorCode, 90);
  } finally {
    transactionManager.endTransaction = originalEndTransaction;
  }

  const offsetCommit = encodeTxnOffsetCommitRequest(0, {
    transactionalId, groupId, producerId: 9n, producerEpoch: 0,
    generationIdOrMemberEpoch: -1, memberId: '', groupInstanceId: null,
    topics: [{ name: topicName, partitions: [{
      partitionIndex: 0, committedOffset: 4n, committedLeaderEpoch: -1, committedMetadata: null,
    }] }],
  });
  assert.equal(decodeTxnOffsetCommitResponse(0, await dispatch(28, 0, offsetCommit,
    (_principal, _host, resourceType) => resourceType === kafkaAclResourceTypes.transactionalId))
    .topics[0]?.partitions[0]?.errorCode, 53);
  assert.equal(decodeTxnOffsetCommitResponse(0, await dispatch(28, 0, offsetCommit,
    (_principal, _host, resourceType) => resourceType === kafkaAclResourceTypes.group))
    .topics[0]?.partitions[0]?.errorCode, 30);
  assert.equal(decodeTxnOffsetCommitResponse(0, await dispatch(28, 0, offsetCommit, topicIdDenied))
    .topics[0]?.partitions[0]?.errorCode, 29);
  const originalCommitTransactionalOffsets = groupCoordinator.commitTransactionalOffsets;
  groupCoordinator.commitTransactionalOffsets = async () => [{
    name: topicName,
    partitions: [{ partitionIndex: 0, errorCode: 90 }],
  }];
  try {
    assert.equal(decodeTxnOffsetCommitResponse(0, await dispatch(28, 0, offsetCommit))
      .topics[0]?.partitions[0]?.errorCode, 47);
  } finally {
    groupCoordinator.commitTransactionalOffsets = originalCommitTransactionalOffsets;
  }

  const unknownTopicOffsetCommit = encodeTxnOffsetCommitRequest(0, {
    transactionalId, groupId, producerId: 9n, producerEpoch: 0,
    generationIdOrMemberEpoch: -1, memberId: '', groupInstanceId: null,
    topics: [{ name: 'transaction-route-unindexed-topic', partitions: [{
      partitionIndex: 0, committedOffset: 5n, committedLeaderEpoch: -1, committedMetadata: null,
    }] }],
  });
  assert.equal(decodeTxnOffsetCommitResponse(0, await dispatch(28, 0, unknownTopicOffsetCommit))
    .topics[0]?.partitions[0]?.errorCode, 3);
  groupCoordinator.commitTransactionalOffsets = async () => [];
  try {
    assert.equal(decodeTxnOffsetCommitResponse(0, await dispatch(28, 0, offsetCommit))
      .topics[0]?.partitions[0]?.errorCode, 15);
  } finally {
    groupCoordinator.commitTransactionalOffsets = originalCommitTransactionalOffsets;
  }
});

test('single-node broker serves Streams group heartbeat and describe APIs', async (t) => {
  const { broker, client } = await startBroker(t, { aclAuthorizer: { allowEveryoneIfNoAclFound: true } });
  await client.connect();
  await client.createTopics({ topics: [{ name: 'orders', numPartitions: 2, replicationFactor: 1 }] });
  const heartbeat = {
    groupId: 'streams-wire-group',
    memberId: 'streams-wire-member',
    memberEpoch: 0,
    endpointInformationEpoch: -1,
    instanceId: null,
    rackId: null,
    rebalanceTimeoutMs: 10_000,
    topology: {
      epoch: 0,
      subtopologies: [{
        subtopologyId: 'source',
        sourceTopics: ['orders'],
        sourceTopicRegex: [],
        stateChangelogTopics: [],
        repartitionSinkTopics: [],
        repartitionSourceTopics: [],
        copartitionGroups: [],
      }],
    },
    activeTasks: null,
    standbyTasks: null,
    warmupTasks: null,
    processId: 'streams-process',
    userEndpoint: { host: '127.0.0.1', port: 9094 },
    clientTags: [{ key: 'zone', value: 'test' }],
    taskOffsets: [],
    taskEndOffsets: [],
    shutdownApplication: false,
  };
  const joined = await client.streamsGroupHeartbeat(heartbeat);
  assert.equal(joined.errorCode, 0);
  assert.equal(joined.memberEpoch, 1);
  assert.deepEqual(joined.activeTasks, [{ subtopologyId: 'source', partitions: [0, 1] }]);

  const described = await client.describeStreamsGroups({
    groupIds: ['streams-wire-group'],
    includeAuthorizedOperations: true,
  });
  assert.equal(described[0]?.topology?.epoch, 0);
  assert.equal(described[0]?.members[0]?.processId, 'streams-process');
  assert.equal(described[0]?.members[0]?.userEndpoint?.port, 9094);
  assert.ok((described[0]?.authorizedOperations ?? -0x8000_0000) > 0);
  assert.ok((await client.describeCluster({ includeClusterAuthorizedOperations: true })).clusterAuthorizedOperations > 0);
  const session = createKafkaSaslSession();
  const dispatchStreamsDescribe = () => broker.dispatch({
    apiKey: streamsGroupDescribeApiKey,
    apiVersion: 1,
    correlationId: 1,
    clientId: 'streams-describe-authz-test',
    body: encodeStreamsGroupDescribeRequest(1, {
      groupIds: ['streams-wire-group'],
      includeAuthorizedOperations: true,
      includeTopologyDescription: true,
    }),
  }, new AbortController().signal, 'broker', '127.0.0.1', 'streams-describe-authz-test', session,
  { throttleTimeMs: 0, awaitedWaitMs: 0 });
  const originalDescribeAuthorization = broker.isAuthorized;
  broker.isAuthorized = (_principal, _host, resourceType, resourceName, operation) =>
    !(resourceType === kafkaAclResourceTypes.group && resourceName === 'streams-wire-group' &&
      operation === kafkaAclOperations.describe);
  try {
    const denied = decodeStreamsGroupDescribeResponse(1, await dispatchStreamsDescribe());
    assert.equal(denied.groups[0]?.errorCode, 30);
    assert.equal(denied.groups[0]?.topology, null);
    assert.deepEqual(denied.groups[0]?.members, []);
  } finally {
    broker.isAuthorized = originalDescribeAuthorization;
  }
  broker.isAuthorized = (_principal, _host, resourceType, resourceName, operation) =>
    !(resourceType === kafkaAclResourceTypes.topic && resourceName === 'orders' &&
      operation === kafkaAclOperations.describe);
  try {
    const denied = decodeStreamsGroupDescribeResponse(1, await dispatchStreamsDescribe());
    assert.equal(denied.groups[0]?.errorCode, 29);
    assert.equal(denied.groups[0]?.topology, null);
    assert.deepEqual(denied.groups[0]?.members, []);
  } finally {
    broker.isAuthorized = originalDescribeAuthorization;
  }
  const dispatchStreamsHeartbeat = async (request) => {
    const response = await broker.dispatch({
      apiKey: streamsGroupHeartbeatApiKey,
      apiVersion: 1,
      correlationId: 1,
      clientId: 'streams-authz-test',
      body: encodeStreamsGroupHeartbeatRequest(1, request),
    }, new AbortController().signal, 'broker', '127.0.0.1', 'streams-authz-test', session, {
      throttleTimeMs: 0,
      awaitedWaitMs: 0,
    });
    assert.ok(response);
    return decodeStreamsGroupHeartbeatResponse(1, response);
  };

  const groupDenied = await client.createAcls({ creations: [{
    resourceType: 3,
    resourceName: 'streams-denied-group',
    patternType: 3,
    principal: 'User:ANONYMOUS',
    host: '*',
    operation: 3,
    permissionType: 2,
  }] });
  assert.equal(groupDenied.results[0]?.errorCode, 0);
  assert.equal((await dispatchStreamsHeartbeat({ ...heartbeat, groupId: 'streams-denied-group' })).errorCode, 30);

  const topicDenied = await client.createAcls({ creations: [{
    resourceType: 2,
    resourceName: 'streams-denied-topic',
    patternType: 3,
    principal: 'User:ANONYMOUS',
    host: '*',
    operation: 3,
    permissionType: 2,
  }] });
  assert.equal(topicDenied.results[0]?.errorCode, 0);
  assert.equal((await dispatchStreamsHeartbeat({
    ...heartbeat,
    groupId: 'streams-denied-topic-group',
    topology: {
      ...heartbeat.topology,
      subtopologies: [{ ...heartbeat.topology.subtopologies[0], sourceTopics: ['streams-denied-topic'] }],
    },
  })).errorCode, 29);
  const invalidPattern = await dispatchStreamsHeartbeat({
    ...heartbeat,
    groupId: 'streams-invalid-pattern-group',
    topology: {
      ...heartbeat.topology,
      subtopologies: [{ ...heartbeat.topology.subtopologies[0], sourceTopics: [], sourceTopicRegex: ['['] }],
    },
  });
  assert.equal(invalidPattern.errorCode, 42);
  const regexMatchedTopic = await dispatchStreamsHeartbeat({
    ...heartbeat,
    groupId: 'streams-regex-topic-group',
    topology: {
      ...heartbeat.topology,
      subtopologies: [{ ...heartbeat.topology.subtopologies[0], sourceTopics: [], sourceTopicRegex: ['^orders$'] }],
    },
  });
  assert.equal(regexMatchedTopic.errorCode, 0);
  const pluginDisabled = await client.streamsGroupTopologyDescriptionUpdate({
    groupId: 'streams-wire-group',
    memberId: 'streams-wire-member',
    topologyEpoch: 0,
    topologyDescription: { subtopologies: [], globalStores: [] },
  });
  assert.equal(pluginDisabled.errorCode, 35);

  const steady = await client.streamsGroupHeartbeat({
    ...heartbeat,
    memberEpoch: joined.memberEpoch,
    endpointInformationEpoch: 0,
    topology: null,
    rebalanceTimeoutMs: -1,
    taskOffsets: null,
    taskEndOffsets: null,
  });
  assert.equal(steady.errorCode, 0);
  const left = await client.streamsGroupHeartbeat({
    ...heartbeat,
    memberEpoch: -1,
    topology: null,
    rebalanceTimeoutMs: -1,
  });
  assert.equal(left.errorCode, 0);
});

test('single-node broker serves topic administration, descriptions, and configuration APIs', async (t) => {
  const { client, broker } = await startBroker(t);
  await client.connect();
  const created = await client.createTopics({ topics: [{
    name: 'admin-orders',
    numPartitions: 2,
    replicationFactor: 1,
    configs: [{ name: 'retention.ms', value: '60000' }],
  }] });
  assert.equal(created.topics[0]?.errorCode, 0);
  const expanded = await client.createPartitions({ topics: [{ name: 'admin-orders', count: 3 }] });
  assert.equal(expanded.topics[0]?.errorCode, 0);
  const elections = await client.electLeaders({
    timeoutMs: 1_000,
    topicPartitions: [{ topic: 'admin-orders', partitions: [0, 1] }],
  });
  assert.deepEqual(elections.results[0]?.partitions.map(({ errorCode }) => errorCode), [84, 84]);
  const reassigned = await client.alterPartitionReassignments({
    timeoutMs: 1_000,
    allowReplicationFactorChange: false,
    topics: [{ name: 'admin-orders', partitions: [{ partitionIndex: 0, replicas: [1] }] }],
  });
  assert.equal(reassigned.responses[0]?.partitions[0]?.errorCode, 0);
  assert.deepEqual((await client.listPartitionReassignments({ timeoutMs: 1_000, topics: null })).topics, []);
  const missingReplicaMove = await client.alterReplicaLogDirs({ assignments: [{
    brokerId: 1, topic: 'missing-topic', partition: 0, logDir: join(tmpdir(), 'kafka-platform-missing-directory'),
  }] });
  assert.equal(missingReplicaMove[0]?.response.results[0]?.partitions[0]?.errorCode, 56);
  const duplicateReplicaMove = decodeAlterReplicaLogDirsResponse(2, await broker.alterReplicaLogDirsResponse(2,
    encodeAlterReplicaLogDirsRequest(2, { dirs: [
      {
        path: join(tmpdir(), 'kafka-platform-missing-directory'),
        topics: [{ name: 'missing-topic', partitions: [0] }],
      },
      {
        path: join(tmpdir(), 'kafka-platform-other-directory'),
        topics: [{ name: 'missing-topic', partitions: [0] }],
      },
    ] }), 'User:ANONYMOUS', '127.0.0.1'));
  assert.equal(duplicateReplicaMove.results[0]?.partitions[0]?.errorCode, 42);
  const originalIsAuthorized = broker.isAuthorized;
  broker.isAuthorized = () => false;
  try {
    await assert.rejects(client.describeLogDirs({ brokerIds: [1] }),
      (error) => error instanceof KafkaBrokerError && error.errorCode === 31);
    const deniedReplicaMove = await client.alterReplicaLogDirs({ assignments: [{
      brokerId: 1, topic: 'missing-topic', partition: 0, logDir: join(tmpdir(), 'kafka-platform-missing-directory'),
    }] });
    assert.equal(deniedReplicaMove[0]?.response.results[0]?.partitions[0]?.errorCode, 31);
  } finally {
    broker.isAuthorized = originalIsAuthorized;
  }
  const topicPartitions = await client.describeTopicPartitions({ topics: ['admin-orders'] });
  assert.equal(topicPartitions.topics[0]?.partitions.length, 3);
  for (const partition of topicPartitions.topics[0]?.partitions ?? []) {
    assert.deepEqual(partition.eligibleLeaderReplicas, []);
    assert.deepEqual(partition.lastKnownElr, []);
  }
  assert.equal(topicPartitions.topics[0]?.topicAuthorizedOperations, -0x8000_0000);
  await client.createTopics({ topics: [{ name: 'admin-payments', numPartitions: 1, replicationFactor: 1 }] });
  const firstTopicPage = await client.describeTopicPartitions({
    topics: ['admin-orders'],
    responsePartitionLimit: 1,
  });
  assert.deepEqual(firstTopicPage.nextCursor, { topicName: 'admin-orders', partitionIndex: 1 });
  assert.deepEqual(firstTopicPage.topics[0]?.partitions.map(({ partitionIndex }) => partitionIndex), [0]);
  const secondTopicPage = await client.describeTopicPartitions({
    topics: ['admin-orders'],
    responsePartitionLimit: 5,
    cursor: firstTopicPage.nextCursor,
  });
  assert.deepEqual(secondTopicPage.topics[0]?.partitions.map(({ partitionIndex }) => partitionIndex), [1, 2]);
  assert.equal(secondTopicPage.nextCursor, null);

  const crossedTopicLimit = await client.describeTopicPartitions({
    topics: ['admin-orders', 'admin-payments'],
    responsePartitionLimit: 3,
  });
  assert.deepEqual(crossedTopicLimit.nextCursor, { topicName: 'admin-payments', partitionIndex: 0 });
  assert.deepEqual(crossedTopicLimit.topics.map(({ name, partitions }) => [name, partitions.length]), [
    ['admin-orders', 3],
  ]);
  const missingTopicPartitions = await client.describeTopicPartitions({
    topics: ['bad topic', 'missing-admin-topic'],
  });
  assert.deepEqual(missingTopicPartitions.topics.map(({ errorCode }) => errorCode), [17, 3]);
  assert.deepEqual((await client.describeTopicPartitions({
    topics: ['admin-orders'],
    cursor: { topicName: 'admin-orders', partitionIndex: -1 },
  })).topics.map(({ errorCode }) => errorCode), [42]);
  assert.deepEqual((await client.describeTopicPartitions({
    topics: ['admin-orders'],
    cursor: { topicName: 'missing-admin-topic', partitionIndex: 0 },
  })).topics.map(({ errorCode }) => errorCode), [42]);
  assert.equal((await client.describeTopicPartitions({
    responsePartitionLimit: 1,
  })).nextCursor?.partitionIndex, 1);

  const originalAuthorization = broker.isAuthorized;
  broker.isAuthorized = (_principal, _clientHost, _resourceType, name) => name !== 'admin-orders';
  try {
    const denied = await client.describeTopicPartitions({ topics: ['admin-orders'] });
    assert.equal(denied.topics[0]?.errorCode, 29);
    assert.deepEqual((await client.describeTopicPartitions({ responsePartitionLimit: 1 })).topics
      .map(({ name }) => name), ['__consumer_offsets']);
  } finally {
    broker.isAuthorized = originalAuthorization;
  }
  const producerDescription = await client.describeProducers({
    topics: [{ name: 'admin-orders', partitionIndexes: [0] }],
  });
  assert.equal(producerDescription.topics[0]?.partitions[0]?.errorCode, 0);
  assert.equal((await client.describeLogDirs({ brokerIds: [1] }))[0]?.response.errorCode, 0);
  assert.deepEqual(await client.describeLogDirs({ brokerIds: [] }), []);

  const described = await client.describeConfigs({
    resources: [
      { resourceType: 2, resourceName: 'admin-orders', configurationKeys: [
        'retention.ms', 'min.insync.replicas', 'unknown.config',
      ] },
      { resourceType: 4, resourceName: '1', configurationKeys: [
        'log.retention.ms', 'min.insync.replicas', 'log.append.sync.interval.ms', 'unknown.config',
      ] },
      { resourceType: 4, resourceName: 'invalid', configurationKeys: [] },
    ],
    includeSynonyms: true,
    includeDocumentation: true,
  });
  assert.deepEqual(described.results.map(({ errorCode }) => errorCode), [0, 0, 42]);
  assert.equal(described.results[0]?.configs[0]?.value, '60000');
  assert.equal(described.results[0]?.configs[1]?.value, '1');
  assert.equal(described.results[1]?.configs[1]?.value, '1');
  assert.equal(described.results[1]?.configs[2]?.value, '1');
  assert.deepEqual(described.results[0]?.configs.map(({ name }) => name), ['retention.ms', 'min.insync.replicas']);
  assert.deepEqual(described.results[1]?.configs.map(({ name }) => name),
    ['log.retention.ms', 'min.insync.replicas', 'log.append.sync.interval.ms']);

  const describeResource = (resourceType, resourceName, configurationKeys = []) =>
    broker.dispatch({
      apiKey: 32,
      apiVersion: 4,
      correlationId: 1,
      clientId: 'describe-configs-boundary-test',
      body: encodeDescribeConfigsRequest(4, {
        resources: [{ resourceType, resourceName, configurationKeys }],
        includeSynonyms: false,
        includeDocumentation: false,
      }),
    }, new AbortController().signal, 'broker', '127.0.0.1', 'describe-configs-boundary-test',
    createKafkaSaslSession(), { throttleTimeMs: 0, awaitedWaitMs: 0 });
  assert.equal(decodeDescribeConfigsResponse(4, await describeResource(4, 'broker-id')).results[0]?.errorCode, 42);
  assert.equal(decodeDescribeConfigsResponse(4, await describeResource(4, '2147483648')).results[0]?.errorCode, 42);
  assert.equal(decodeDescribeConfigsResponse(4, await describeResource(4, '2')).results[0]?.errorCode, 8);
  assert.deepEqual(decodeDescribeConfigsResponse(4, await describeResource(4, '1', [
    'log.retention.ms', 'unknown.config',
  ])).results[0]?.configs.map(({ name }) => name), ['log.retention.ms']);
  assert.deepEqual(decodeDescribeConfigsResponse(4, await describeResource(2, 'admin-orders', [
    'retention.ms', 'unknown.config',
  ])).results[0]?.configs.map(({ name }) => name), ['retention.ms']);

  const logManager = broker.logManager;
  assert.ok(logManager);
  await logManager.alterClientMetricsConfigs('describe-metrics', new Map([
    ['metrics', 'cpu.total'],
    ['interval.ms', '1000'],
  ]));
  const clientMetrics = await client.describeConfigs({
    resources: [{
      resourceType: 16,
      resourceName: 'describe-metrics',
      configurationKeys: ['metrics', 'interval.ms', 'match', 'unknown.config'],
    }],
    includeSynonyms: true,
    includeDocumentation: true,
  });
  assert.deepEqual(clientMetrics.results[0]?.configs.map(({ name, value }) => [name, value]), [
    ['metrics', 'cpu.total'],
    ['interval.ms', '1000'],
    ['match', ''],
  ]);
  assert.ok(clientMetrics.results[0]?.configs.every(({ synonyms, documentation }) =>
    synonyms.length === 1 && documentation !== null));

  const invalidBrokerIds = await client.describeConfigs({
    resources: [
      { resourceType: 4, resourceName: '2147483648', configurationKeys: [] },
      { resourceType: 4, resourceName: '2', configurationKeys: [] },
    ],
  });
  assert.deepEqual(invalidBrokerIds.results.map(({ errorCode }) => errorCode), [42, 8]);
  const duplicateBrokerResource = await client.describeConfigs({
    resources: [
      { resourceType: 4, resourceName: '1', configurationKeys: [] },
      { resourceType: 4, resourceName: '1', configurationKeys: [] },
    ],
  });
  assert.deepEqual(duplicateBrokerResource.results.map(({ errorCode }) => errorCode), [0, 0]);

  const originalDescribeAuthorization = broker.isAuthorized;
  broker.isAuthorized = () => false;
  try {
    const deniedResources = await client.describeConfigs({
      resources: [
        { resourceType: 16, resourceName: 'describe-metrics', configurationKeys: [] },
        { resourceType: 4, resourceName: '1', configurationKeys: [] },
      ],
    });
    assert.deepEqual(deniedResources.results.map(({ errorCode }) => errorCode), [31, 31]);
  } finally {
    broker.isAuthorized = originalDescribeAuthorization;
  }

  const legacyAlter = await client.alterConfigs({ resources: [{
    resourceType: 2,
    resourceName: 'admin-orders',
    configs: [{ name: 'retention.ms', value: '30000' }],
  }] });
  assert.equal(legacyAlter.responses[0]?.errorCode, 0);
  const duplicateLegacyConfig = await client.alterConfigs({ resources: [{
    resourceType: 2,
    resourceName: 'admin-orders',
    configs: [
      { name: 'retention.ms', value: '10000' },
      { name: 'retention.ms', value: '20000' },
    ],
  }] });
  assert.equal(duplicateLegacyConfig.responses[0]?.errorCode, 42);
  const incrementalAlter = await client.incrementalAlterConfigs({ resources: [{
    resourceType: 2,
    resourceName: 'admin-orders',
    configs: [{ name: 'retention.ms', operation: 0, value: '45000' }],
  }] });
  assert.equal(incrementalAlter.responses[0]?.errorCode, 0);
  const controller = broker.controller;
  assert.ok(controller);
  Object.defineProperty(controller, 'isLeader', { configurable: true, value: false });
  try {
    const followerConfig = await client.incrementalAlterConfigs({ resources: [{
      resourceType: 2,
      resourceName: 'admin-orders',
      configs: [{ name: 'retention.ms', operation: 0, value: '46000' }],
    }] });
    assert.equal(followerConfig.responses[0]?.errorCode, 41);
  } finally {
    delete controller.isLeader;
  }
  const originalTopicAuthorization = broker.isAuthorized;
  broker.isAuthorized = (_principal, _host, resourceType, resourceName, operation) =>
    resourceType === kafkaAclResourceTypes.topic && resourceName === 'admin-orders' &&
      operation === kafkaAclOperations.alterConfigs
      ? false
      : originalTopicAuthorization.call(broker, _principal, _host, resourceType, resourceName, operation);
  try {
    const deniedConfig = await client.incrementalAlterConfigs({ resources: [{
      resourceType: 2,
      resourceName: 'admin-orders',
      configs: [{ name: 'retention.ms', operation: 0, value: '47000' }],
    }] });
    assert.equal(deniedConfig.responses[0]?.errorCode, 29);
  } finally {
    broker.isAuthorized = originalTopicAuthorization;
  }
  assert.equal((await client.describeConfigs({
    resources: [{ resourceType: 2, resourceName: 'admin-orders', configurationKeys: ['retention.ms'] }],
  })).results[0]?.configs[0]?.value, '45000');

  await client.createTopics({ topics: [
    'null-set-config', 'unknown-op-config', 'append-config', 'unknown-key-config', 'duplicate-key-config',
    'invalid-value-config', 'duplicate-config-resource',
  ].map((name) => ({ name, numPartitions: 1, replicationFactor: 1 })) });
  const invalidConfigChanges = await client.incrementalAlterConfigs({ resources: [
    { resourceType: 7, resourceName: 'admin-orders', configs: [] },
    { resourceType: 2, resourceName: '.', configs: [] },
    { resourceType: 2, resourceName: 'missing-config-topic', configs: [] },
    { resourceType: 2, resourceName: 'null-set-config', configs: [{ name: 'retention.ms', operation: 0, value: null }] },
    { resourceType: 2, resourceName: 'unknown-op-config', configs: [{ name: 'retention.ms', operation: 99, value: '10' }] },
    { resourceType: 2, resourceName: 'append-config', configs: [{ name: 'retention.ms', operation: 2, value: '10' }] },
    { resourceType: 2, resourceName: 'unknown-key-config', configs: [{ name: 'unknown.config', operation: 0, value: '10' }] },
    { resourceType: 2, resourceName: 'duplicate-key-config', configs: [
      { name: 'retention.ms', operation: 0, value: '10' },
      { name: 'retention.ms', operation: 1, value: null },
    ] },
    { resourceType: 2, resourceName: 'invalid-value-config', configs: [{ name: 'retention.ms', operation: 0, value: 'invalid' }] },
    { resourceType: 2, resourceName: 'duplicate-config-resource', configs: [] },
    { resourceType: 2, resourceName: 'duplicate-config-resource', configs: [] },
  ] });
  assert.deepEqual(invalidConfigChanges.responses.map(({ errorCode }) => errorCode), [
    42, 17, 3, 42, 42, 40, 40, 42, 40, 42, 42,
  ]);

  const beforeValidation = broker.logManager?.getTopicConfigs('admin-orders').get('retention.ms');
  const validatedConfigChange = await client.incrementalAlterConfigs({
    validateOnly: true,
    resources: [{ resourceType: 2, resourceName: 'admin-orders', configs: [
      { name: 'retention.ms', operation: 0, value: '12000' },
    ] }],
  });
  assert.equal(validatedConfigChange.responses[0]?.errorCode, 0);
  assert.equal(broker.logManager?.getTopicConfigs('admin-orders').get('retention.ms'), beforeValidation);

  const originalAlterTopicConfigs = broker.logManager?.alterTopicConfigs;
  assert.ok(broker.logManager && originalAlterTopicConfigs);
  broker.logManager.alterTopicConfigs = async () => 'timeout';
  try {
    const timedOut = await client.incrementalAlterConfigs({ resources: [{
      resourceType: 2, resourceName: 'admin-orders', configs: [{ name: 'retention.ms', operation: 0, value: '14000' }],
    }] });
    assert.equal(timedOut.responses[0]?.errorCode, 7);
    broker.logManager.alterTopicConfigs = async () => { throw new Error('storage unavailable'); };
    const storageFailure = await client.incrementalAlterConfigs({ resources: [{
      resourceType: 2, resourceName: 'admin-orders', configs: [{ name: 'retention.ms', operation: 0, value: '15000' }],
    }] });
    assert.equal(storageFailure.responses[0]?.errorCode, 56);
  } finally {
    broker.logManager.alterTopicConfigs = originalAlterTopicConfigs;
  }

  const listedResources = await client.listConfigResources({ resourceTypes: [2] });
  assert.ok(listedResources.resources.some(({ resourceName }) => resourceName === 'admin-orders'));
  assert.equal((await client.describeCluster()).brokers.length, 1);
  await client.send({ topic: 'admin-orders', messages: [{ value: 'remove-me', partition: 0 }] });
  const deletedRecords = await client.deleteRecords({
    partitions: [{ topic: 'admin-orders', partition: 0, offset: -1n }],
  });
  assert.equal(deletedRecords[0]?.lowWatermark, 1n);

  const rawDeleteRecordsRequest = (topics) => new KafkaEncoder()
    .writeArray(topics, (topic, output) => output.writeString(topic.name)
      .writeArray(topic.partitions, (partition, partitionOutput) => partitionOutput
        .writeInt32(partition.partitionIndex).writeInt64(partition.offset)))
    .writeInt32(1_000)
    .toUint8Array();
  const invalidDeleteRecords = await broker.deleteRecordsResponse(1, rawDeleteRecordsRequest([
    { name: '.', partitions: [{ partitionIndex: 0, offset: -1n }] },
    { name: '__consumer_offsets', partitions: [{ partitionIndex: 0, offset: -1n }] },
    { name: 'missing-topic', partitions: [{ partitionIndex: 0, offset: -1n }] },
    { name: 'admin-orders', partitions: [
      { partitionIndex: 99, offset: -1n },
      { partitionIndex: 0, offset: 999n },
    ] },
  ]), new AbortController().signal, 'User:ANONYMOUS', '127.0.0.1');
  assert.ok(invalidDeleteRecords);
  assert.deepEqual(decodeDeleteRecordsResponseV1(invalidDeleteRecords).topics.flatMap(({ partitions }) =>
    partitions.map(({ errorCode }) => errorCode)), [17, 17, 3, 3, 1]);
  const abortedDeleteRecords = new AbortController();
  abortedDeleteRecords.abort();
  assert.equal(await broker.deleteRecordsResponse(1, encodeDeleteRecordsRequestV1([
    { name: 'missing-topic', partitions: [{ partitionIndex: 0, offset: -1n }] },
  ], 1_000), abortedDeleteRecords.signal, 'User:ANONYMOUS', '127.0.0.1'), null);

  await assert.rejects(client.send({
    topic: '__consumer_offsets',
    messages: [{ value: 'internal-topic-write' }],
  }), (error) => error?.errorCode === 17);

  const deleteTopicsBody = new KafkaEncoder()
    .writeArray(['missing-delete-topic', 'admin-orders', 'admin-orders'], (name, output) => output.writeString(name))
    .writeInt32(1_000)
    .toUint8Array();
  const deletedResponse = await broker.deleteTopicsResponse(
    1,
    deleteTopicsBody,
    'User:ANONYMOUS',
    '127.0.0.1',
    'coverage-test',
    { throttleTimeMs: 0, awaitedWaitMs: 0 },
  );
  assert.deepEqual(decodeDeleteTopicsResponseV1(deletedResponse).topics.map(({ errorCode }) => errorCode), [3, 0, 42]);
});

test('broker validates raw topic creation and partition expansion requests', async (t) => {
  const { broker, client } = await startBroker(t);
  const encodeCreateTopics = (topics, validateOnly = false) => new KafkaEncoder()
    .writeArray(topics, (topic, output) => {
      output.writeString(topic.name)
        .writeInt32(topic.numPartitions)
        .writeInt16(topic.replicationFactor)
        .writeArray(topic.assignments ?? [], (assignment, assignmentOutput) => {
          assignmentOutput.writeInt32(assignment.partitionIndex)
            .writeArray(assignment.brokerIds, (brokerId, brokerOutput) => brokerOutput.writeInt32(brokerId));
        })
        .writeArray(topic.configs ?? [], (config, configOutput) => {
          configOutput.writeString(config.name).writeNullableString(config.value);
        });
    })
    .writeInt32(1_000)
    .writeBoolean(validateOnly)
    .toUint8Array();
  const encodeCreatePartitions = (topics, validateOnly = false) => new KafkaEncoder()
    .writeArray(topics, (topic, output) => {
      output.writeString(topic.name)
        .writeInt32(topic.count)
        .writeNullableArray(topic.assignments ?? null, (assignment, assignmentOutput) => {
          assignmentOutput.writeArray(assignment.brokerIds,
            (brokerId, brokerOutput) => brokerOutput.writeInt32(brokerId));
        });
    })
    .writeInt32(1_000)
    .writeBoolean(validateOnly)
    .toUint8Array();
  const dispatch = async (apiKey, apiVersion, body) => {
    const response = await broker.dispatch({
      apiKey,
      apiVersion,
      correlationId: 1,
      clientId: 'raw-topic-admin-coverage',
      body,
    }, new AbortController().signal, 'broker', '127.0.0.1', 'raw-topic-admin-coverage',
    createKafkaSaslSession(), { throttleTimeMs: 0, awaitedWaitMs: 0 });
    assert.ok(response instanceof Uint8Array);
    return response;
  };

  const created = decodeCreateTopicsResponseV2(await dispatch(19, 2, encodeCreateTopics([
    { name: '.', numPartitions: 1, replicationFactor: 1 },
    { name: 'invalid-partitions', numPartitions: 0, replicationFactor: 1 },
    { name: 'invalid-replication', numPartitions: 1, replicationFactor: 2 },
    { name: 'invalid-config', numPartitions: 1, replicationFactor: 1,
      configs: [{ name: 'unsupported.config', value: 'x' }] },
    { name: 'empty-config-name', numPartitions: 1, replicationFactor: 1,
      configs: [{ name: '', value: 'x' }] },
    { name: 'duplicate-config-name', numPartitions: 1, replicationFactor: 1,
      configs: [{ name: 'retention.ms', value: '1000' }, { name: 'retention.ms', value: '2000' }] },
    { name: 'invalid-assignment', numPartitions: -1, replicationFactor: -1,
      assignments: [{ partitionIndex: 1, brokerIds: [1] }] },
    { name: 'assigned-orders', numPartitions: 2, replicationFactor: 1,
      assignments: [
        { partitionIndex: 0, brokerIds: [1] },
        { partitionIndex: 1, brokerIds: [1] },
      ] },
  ])));
  assert.deepEqual(created.topics.map(({ errorCode }) => errorCode), [17, 37, 38, 40, 40, 40, 39, 0]);

  const duplicate = decodeCreateTopicsResponseV2(await dispatch(19, 2, encodeCreateTopics([
    { name: 'assigned-orders', numPartitions: 1, replicationFactor: 1 },
    { name: 'assigned-orders', numPartitions: 1, replicationFactor: 1 },
  ])));
  assert.deepEqual(duplicate.topics.map(({ errorCode }) => errorCode), [36, 36]);

  const validated = decodeCreateTopicsResponseV2(await dispatch(19, 2, encodeCreateTopics([
    { name: 'validate-only-orders', numPartitions: 1, replicationFactor: 1 },
  ], true)));
  assert.equal(validated.topics[0]?.errorCode, 0);
  assert.equal(broker.logManager?.getTopic('validate-only-orders'), undefined);

  const oversized = decodeCreateTopicsResponseV2(await dispatch(19, 2, encodeCreateTopics([
    { name: 'oversized-topic-create', numPartitions: 2_000_000_000, replicationFactor: 1 },
  ])));
  assert.equal(oversized.topics[0]?.errorCode, 44);
  assert.equal(broker.logManager?.getTopic('oversized-topic-create'), undefined);

  const oversizedOverNetwork = await client.createTopics({ topics: [{
    name: 'oversized-topic-create',
    numPartitions: 2_000_000_000,
    replicationFactor: 1,
  }] });
  assert.equal(oversizedOverNetwork.topics[0]?.errorCode, 44);
  const createdAfterOversizedRequest = await client.createTopics({ topics: [{
    name: 'topic-after-oversized-create',
    numPartitions: 1,
    replicationFactor: 1,
  }] });
  assert.equal(createdAfterOversizedRequest.topics[0]?.errorCode, 0);

  const aggregateLimit = decodeCreateTopicsResponseV2(await dispatch(19, 2, encodeCreateTopics([
    { name: 'first-large-topic', numPartitions: 6_000, replicationFactor: 1 },
    { name: 'second-large-topic', numPartitions: 5_000, replicationFactor: 1 },
  ])));
  assert.deepEqual(aggregateLimit.topics.map(({ errorCode }) => errorCode), [44, 44]);
  assert.equal(broker.logManager?.getTopic('first-large-topic'), undefined);
  assert.equal(broker.logManager?.getTopic('second-large-topic'), undefined);

  const controller = broker.controller;
  const logManager = broker.logManager;
  assert.ok(controller && logManager);
  Object.defineProperty(controller, 'isLeader', { configurable: true, value: false });
  try {
    const notController = decodeCreateTopicsResponseV2(await dispatch(19, 2, encodeCreateTopics([
      { name: 'not-controller-orders', numPartitions: 1, replicationFactor: 1 },
    ])));
    assert.equal(notController.topics[0]?.errorCode, 41);
    const notControllerExpansion = decodeCreatePartitionsResponseV1(await dispatch(37, 1, encodeCreatePartitions([
      { name: 'expandable-orders', count: 2 },
    ])));
    assert.equal(notControllerExpansion.topics[0]?.errorCode, 41);
  } finally {
    delete controller.isLeader;
  }

  const originalAuthorization = broker.isAuthorized;
  broker.isAuthorized = () => false;
  try {
    const deniedCreate = decodeCreateTopicsResponseV2(await dispatch(19, 2, encodeCreateTopics([
      { name: 'denied-create-orders', numPartitions: 1, replicationFactor: 1 },
    ])));
    assert.equal(deniedCreate.topics[0]?.errorCode, 29);
    const deniedExpansion = decodeCreatePartitionsResponseV1(await dispatch(37, 1, encodeCreatePartitions([
      { name: 'expandable-orders', count: 2 },
    ])));
    assert.equal(deniedExpansion.topics[0]?.errorCode, 29);
  } finally {
    broker.isAuthorized = originalAuthorization;
  }

  const originalCreateTopic = logManager.createTopicIfAbsent;
  logManager.createTopicIfAbsent = async (name) => {
    if (name === 'create-metadata-timeout') {return { committed: false, created: false, partitions: [] };}
    if (name === 'create-existing-topic') {return { committed: true, created: false, partitions: [] };}
    if (name === 'create-commit-timeout') {throw new KafkaMetadataCommitTimeoutError(name);}
    if (name === 'create-invalid-name') {throw new KafkaProtocolError('topic name is invalid');}
    if (name === 'create-storage-failure') {throw new Error('storage unavailable');}
    return { committed: true, created: true, partitions: [] };
  };
  try {
    const failedCreations = decodeCreateTopicsResponseV2(await dispatch(19, 2, encodeCreateTopics([
      { name: 'create-metadata-timeout', numPartitions: 1, replicationFactor: 1 },
      { name: 'create-existing-topic', numPartitions: 1, replicationFactor: 1 },
      { name: 'create-commit-timeout', numPartitions: 1, replicationFactor: 1 },
      { name: 'create-invalid-name', numPartitions: 1, replicationFactor: 1 },
      { name: 'create-storage-failure', numPartitions: 1, replicationFactor: 1 },
    ])));
    assert.deepEqual(failedCreations.topics.map(({ errorCode }) => errorCode), [7, 36, 7, 17, 56]);
  } finally {
    logManager.createTopicIfAbsent = originalCreateTopic;
  }

  const brokerLogManager = broker.logManager;
  assert.ok(brokerLogManager);
  assert.equal((await brokerLogManager.createTopicIfAbsent('expandable-orders', 1, 1_000)).created, true);
  assert.equal((await brokerLogManager.createTopicIfAbsent('invalid-assignment-orders', 1, 1_000)).created, true);
  const expanded = decodeCreatePartitionsResponseV1(await dispatch(37, 1, encodeCreatePartitions([
    { name: '.', count: 2 },
    { name: 'missing-orders', count: 2 },
    { name: 'expandable-orders', count: 1 },
    { name: 'expandable-orders', count: 3, assignments: [{ brokerIds: [1] }] },
    { name: 'invalid-assignment-orders', count: 2, assignments: [{ brokerIds: [99] }] },
  ])));
  assert.deepEqual(expanded.topics.map(({ errorCode }) => errorCode), [17, 3, 37, 42, 39]);

  const assignmentMismatch = decodeCreatePartitionsResponseV1(await dispatch(37, 1, encodeCreatePartitions([
    { name: 'expandable-orders', count: 3, assignments: [{ brokerIds: [1] }] },
  ])));
  assert.equal(assignmentMismatch.topics[0]?.errorCode, 39);

  const duplicatePartitions = decodeCreatePartitionsResponseV1(await dispatch(37, 1, encodeCreatePartitions([
    { name: 'expandable-orders', count: 1 },
    { name: 'expandable-orders', count: 2 },
  ])));
  assert.deepEqual(duplicatePartitions.topics.map(({ errorCode }) => errorCode), [37, 42]);

  const validatedExpansion = decodeCreatePartitionsResponseV1(await dispatch(37, 1, encodeCreatePartitions([
    { name: 'expandable-orders', count: 2 },
  ], true)));
  assert.equal(validatedExpansion.topics[0]?.errorCode, 0);
  assert.equal(broker.logManager?.getTopicPartitionMetadata('expandable-orders').length, 1);

  const tooManyPartitions = decodeCreatePartitionsResponseV1(await dispatch(37, 1, encodeCreatePartitions([
    { name: 'expandable-orders', count: 10_002 },
  ])));
  assert.equal(tooManyPartitions.topics[0]?.errorCode, 44);

  const originalCreatePartitions = logManager.createPartitions;
  try {
    for (const [result, errorCode] of [
      [{ status: 'missing' }, 3],
      [{ status: 'invalid-count', currentCount: 1 }, 37],
      [{ status: 'invalid-assignment', message: 'replica assignment is invalid' }, 39],
      [{ status: 'too-many' }, 44],
      [{ status: 'timeout' }, 7],
      [{ status: 'expanded' }, 0],
      [{ status: 'validated' }, 0],
    ]) {
      logManager.createPartitions = async () => result;
      const response = decodeCreatePartitionsResponseV1(await dispatch(37, 1, encodeCreatePartitions([
        { name: 'expandable-orders', count: 2 },
      ])));
      assert.equal(response.topics[0]?.errorCode, errorCode, JSON.stringify(result));
    }

    logManager.createPartitions = async () => { throw new KafkaProtocolError('topic name is invalid'); };
    const invalidNameFailure = decodeCreatePartitionsResponseV1(await dispatch(37, 1, encodeCreatePartitions([
      { name: 'expandable-orders', count: 2 },
    ])));
    assert.equal(invalidNameFailure.topics[0]?.errorCode, 17);

    logManager.createPartitions = async () => { throw new Error('partition metadata storage failed'); };
    const storageFailure = decodeCreatePartitionsResponseV1(await dispatch(37, 1, encodeCreatePartitions([
      { name: 'expandable-orders', count: 2 },
    ])));
    assert.equal(storageFailure.topics[0]?.errorCode, 56);
  } finally {
    logManager.createPartitions = originalCreatePartitions;
  }

  const quotaManager = broker.clientQuotaManager;
  assert.ok(quotaManager);
  const originalRecordControllerMutation = quotaManager.recordControllerMutation;
  quotaManager.recordControllerMutation = () => ({ exceeded: true, throttleTimeMs: 0 });
  try {
    const quotaExceeded = decodeCreatePartitionsResponseV1(await dispatch(37, 1, encodeCreatePartitions([
      { name: 'expandable-orders', count: 2 },
    ])));
    assert.equal(quotaExceeded.topics[0]?.errorCode, 89);
  } finally {
    quotaManager.recordControllerMutation = originalRecordControllerMutation;
  }
});

test('DescribeLogDirs reports future replica lag and directory stat failures', async (t) => {
  const { broker, client } = await startBroker(t);
  await client.connect();
  const logManager = broker.logManager;
  assert.ok(logManager);
  const originalGetLogDirectoryViews = logManager.getLogDirectoryViews;
  const originalDirectory = originalGetLogDirectoryViews.call(logManager)[0];
  assert.ok(originalDirectory);
  logManager.getLogDirectoryViews = () => [{
    path: originalDirectory.path,
    partitions: [
      { topic: 'orders', partition: 0, isFuture: false, log: { sizeBytes: 8n, highWatermark: 5n, logEndOffset: 3n } },
      { topic: 'orders', partition: 1, isFuture: false, log: { sizeBytes: 16n, highWatermark: 9n, logEndOffset: 10n } },
      { topic: 'orders', partition: 1, isFuture: true, log: { sizeBytes: 4n, logEndOffset: 2n } },
      { topic: 'future-only', partition: 0, isFuture: true, log: { sizeBytes: 2n, logEndOffset: 1n } },
    ],
  }];
  try {
    const directoryReport = (await client.describeLogDirs({ brokerIds: [1] }))[0]?.response.results[0];
    assert.equal(directoryReport?.errorCode, 0);
    assert.deepEqual(directoryReport?.topics.map(({ name, partitions }) => [
      name,
      partitions.map(({ partitionIndex, offsetLag, isFuture }) => [partitionIndex, offsetLag, isFuture]),
    ]), [
      ['future-only', [[0, -1n, true]]],
      ['orders', [[0, 2n, false], [1, 8n, true]]],
    ]);

    logManager.getLogDirectoryViews = () => [{
      path: join(tmpdir(), `kafka-missing-log-directory-${process.pid}`),
      partitions: [],
    }];
    const unavailableDirectory = (await client.describeLogDirs({ brokerIds: [1] }))[0]?.response.results[0];
    assert.equal(unavailableDirectory?.errorCode, 56);
    assert.equal(unavailableDirectory?.totalBytes, -1n);
    assert.equal(unavailableDirectory?.usableBytes, -1n);
  } finally {
    logManager.getLogDirectoryViews = originalGetLogDirectoryViews;
  }
});

test('broker maps legacy topic and client-metrics configuration outcomes', async (t) => {
  const { broker, client } = await startBroker(t);
  await client.connect();
  await client.createTopics({ topics: [{
    name: 'legacy-config-orders', numPartitions: 1, replicationFactor: 1,
    configs: [{ name: 'retention.ms', value: '10000' }],
  }] });
  await client.createTopics({ topics: [
    'legacy-duplicate-configs', 'legacy-null-config', 'legacy-invalid-config',
  ].map((name) => ({ name, numPartitions: 1, replicationFactor: 1 })) });

  const invalidResources = await client.alterConfigs({ resources: [
    { resourceType: 16, resourceName: '', configs: [] },
    { resourceType: 7, resourceName: 'legacy-config-orders', configs: [] },
    { resourceType: 2, resourceName: '.', configs: [] },
    { resourceType: 2, resourceName: 'missing-legacy-config', configs: [] },
  ] });
  assert.deepEqual(invalidResources.responses.map(({ errorCode }) => errorCode), [42, 42, 17, 3]);

  const originalAuthorization = broker.isAuthorized;
  broker.isAuthorized = () => false;
  try {
    const denied = await client.alterConfigs({ resources: [
      { resourceType: 2, resourceName: 'legacy-config-orders', configs: [] },
      { resourceType: 16, resourceName: 'legacy-metrics', configs: [] },
    ] });
    assert.deepEqual(denied.responses.map(({ errorCode }) => errorCode), [29, 31]);
  } finally {
    broker.isAuthorized = originalAuthorization;
  }

  const controller = broker.controller;
  const logManager = broker.logManager;
  assert.ok(controller && logManager);
  Object.defineProperty(controller, 'isLeader', { configurable: true, value: false });
  try {
    const notController = await client.alterConfigs({ resources: [
      { resourceType: 2, resourceName: 'legacy-config-orders', configs: [] },
      { resourceType: 16, resourceName: 'legacy-metrics', configs: [] },
    ] });
    assert.deepEqual(notController.responses.map(({ errorCode }) => errorCode), [41, 41]);
  } finally {
    delete controller.isLeader;
  }

  const duplicateMetricsResource = await client.alterConfigs({ resources: [
    { resourceType: 16, resourceName: 'legacy-metrics', configs: [] },
    { resourceType: 16, resourceName: 'legacy-metrics', configs: [] },
  ] });
  assert.deepEqual(duplicateMetricsResource.responses.map(({ errorCode }) => errorCode), [42, 42]);
  const invalidMetricsConfigs = await client.alterConfigs({ resources: [
    { resourceType: 16, resourceName: 'legacy-metrics', configs: [
      { name: 'metrics', value: 'cpu.total' }, { name: 'metrics', value: 'disk.write' },
    ] },
    { resourceType: 16, resourceName: 'null-metrics', configs: [{ name: 'metrics', value: null }] },
    { resourceType: 16, resourceName: 'invalid-metrics', configs: [
      { name: 'metrics', value: 'cpu.total' },
      { name: 'match', value: 'client_id=legacy.*' },
      { name: 'interval.ms', value: '1' },
    ] },
  ] });
  assert.deepEqual(invalidMetricsConfigs.responses.map(({ errorCode }) => errorCode), [42, 42, 40]);

  const originalAlterMetrics = logManager.alterClientMetricsConfigs;
  logManager.alterClientMetricsConfigs = async () => 'timeout';
  try {
    const timedOut = await client.alterConfigs({ resources: [{
      resourceType: 16, resourceName: 'legacy-metrics',
      configs: [{ name: 'metrics', value: 'cpu.total' }, { name: 'match', value: 'client_id=legacy.*' }],
    }] });
    assert.equal(timedOut.responses[0]?.errorCode, 7);
    logManager.alterClientMetricsConfigs = async () => { throw new Error('metrics storage unavailable'); };
    const failed = await client.alterConfigs({ resources: [{
      resourceType: 16, resourceName: 'legacy-metrics',
      configs: [{ name: 'metrics', value: 'cpu.total' }, { name: 'match', value: 'client_id=legacy.*' }],
    }] });
    assert.deepEqual(failed.responses.map(({ errorCode }) => errorCode), [56]);
  } finally {
    logManager.alterClientMetricsConfigs = originalAlterMetrics;
  }

  const originalAlterTopic = logManager.alterTopicConfigs;
  logManager.alterTopicConfigs = async () => 'timeout';
  try {
    const timedOut = await client.alterConfigs({ resources: [{
      resourceType: 2, resourceName: 'legacy-config-orders',
      configs: [{ name: 'retention.ms', value: '10000' }],
    }] });
    assert.equal(timedOut.responses[0]?.errorCode, 7);
    logManager.alterTopicConfigs = async () => 'missing';
    const missing = await client.alterConfigs({ resources: [{
      resourceType: 2, resourceName: 'legacy-config-orders',
      configs: [{ name: 'retention.ms', value: '10000' }],
    }] });
    assert.equal(missing.responses[0]?.errorCode, 3);
    logManager.alterTopicConfigs = async () => { throw new Error('topic config storage unavailable'); };
    const failed = await client.alterConfigs({ resources: [{
      resourceType: 2, resourceName: 'legacy-config-orders',
      configs: [{ name: 'retention.ms', value: '10000' }],
    }] });
    assert.deepEqual(failed.responses.map(({ errorCode }) => errorCode), [56]);
  } finally {
    logManager.alterTopicConfigs = originalAlterTopic;
  }

  const invalidTopicConfigs = await client.alterConfigs({ resources: [
    { resourceType: 2, resourceName: 'legacy-duplicate-configs', configs: [
      { name: 'retention.ms', value: '10000' }, { name: 'retention.ms', value: '20000' },
    ] },
    { resourceType: 2, resourceName: 'legacy-duplicate-configs', configs: [{ name: '', value: '10000' }] },
    { resourceType: 2, resourceName: 'legacy-null-config', configs: [{ name: 'retention.ms', value: null }] },
    { resourceType: 2, resourceName: 'legacy-invalid-config', configs: [{ name: 'segment.bytes', value: '1' }] },
  ] });
  assert.deepEqual(invalidTopicConfigs.responses.map(({ errorCode }) => errorCode), [42, 42, 42, 40],
    JSON.stringify(invalidTopicConfigs.responses));

  const cleared = await client.alterConfigs({ resources: [{
    resourceType: 2, resourceName: 'legacy-config-orders', configs: [],
  }] });
  assert.equal(cleared.responses[0]?.errorCode, 0);
});

test('DeleteTopics v6 validates topic IDs, authorization, and storage outcomes', async (t) => {
  const { broker } = await startBroker(t);
  const logManager = broker.logManager;
  assert.ok(logManager);
  const zeroTopicId = Buffer.alloc(16).toString('base64url');
  const encodeRequest = (topics) => new KafkaEncoder()
    .writeCompactArray(topics, (topic, output) => output
      .writeCompactNullableString(topic.name)
      .writeRawBytes(Buffer.from(topic.topicId ?? zeroTopicId, 'base64url'))
      .writeTaggedFields())
    .writeInt32(1_000)
    .writeTaggedFields()
    .toUint8Array();
  const decodeResponse = (body) => {
    const decoder = new KafkaDecoder(body);
    const throttleTimeMs = decoder.readInt32();
    const topics = decoder.readCompactArray((input) => {
      const name = input.readCompactNullableString();
      const topicId = Buffer.from(input.readRawBytes(16)).toString('base64url');
      const errorCode = input.readInt16();
      const errorMessage = input.readCompactNullableString();
      input.readTaggedFields();
      return { name, topicId, errorCode, errorMessage };
    });
    decoder.readTaggedFields();
    decoder.expectEnd('DeleteTopics v6 response');
    return { throttleTimeMs, topics };
  };
  const invoke = async (topics) => decodeResponse(await broker.deleteTopicsResponse(
    6,
    encodeRequest(topics),
    'User:delete-topics-coverage',
    '127.0.0.1',
    'delete-topics-coverage-client',
    { throttleTimeMs: 0, awaitedWaitMs: 0 },
  ));

  assert.equal((await invoke([{ name: null, topicId: zeroTopicId }])).topics[0]?.errorCode, 42);
  assert.equal((await invoke([{ name: '.', topicId: zeroTopicId }])).topics[0]?.errorCode, 17);
  assert.equal((await invoke([{ name: null, topicId: 'AwMDAwMDAwMDAwMDAwMDAw' }])).topics[0]?.errorCode, 100);

  await logManager.createTopicIfAbsent('delete-by-id', 1, 1);
  const topicId = logManager.getTopicId('delete-by-id');
  assert.ok(topicId);
  assert.equal((await invoke([{ name: 'delete-by-id', topicId: 'BAQEBAQEBAQEBAQEBAQEBA' }])).topics[0]?.errorCode, 100);

  await logManager.createTopicIfAbsent('delete-duplicate-id', 1, 1);
  const duplicateId = logManager.getTopicId('delete-duplicate-id');
  assert.ok(duplicateId);
  const duplicate = await invoke([
    { name: null, topicId: duplicateId },
    { name: null, topicId: duplicateId },
  ]);
  assert.deepEqual(duplicate.topics.map(({ errorCode }) => errorCode), [0, 42]);

  await logManager.createTopicIfAbsent('delete-denied', 1, 1);
  const originalIsAuthorized = broker.isAuthorized;
  broker.isAuthorized = (principal, clientHost, resourceType, resourceName, operation) =>
    resourceType === 2 && resourceName === 'delete-denied'
      ? false
      : originalIsAuthorized.call(broker, principal, clientHost, resourceType, resourceName, operation);
  try {
    assert.equal((await invoke([{ name: 'delete-denied', topicId: zeroTopicId }])).topics[0]?.errorCode, 29);
  } finally {
    broker.isAuthorized = originalIsAuthorized;
  }

  const controller = broker.controller;
  assert.ok(controller);
  Object.defineProperty(controller, 'isLeader', { configurable: true, value: false });
  Object.defineProperty(controller, 'hasCurrentMetadataLeader', { configurable: true, value: false });
  try {
    const inactive = await invoke([{ name: null, topicId: duplicateId }]);
    assert.equal(inactive.topics[0]?.errorCode, 41);
  } finally {
    delete controller.isLeader;
    delete controller.hasCurrentMetadataLeader;
  }

  await logManager.createTopicIfAbsent('delete-quota', 1, 1);
  const quotaManager = broker.clientQuotaManager;
  const originalRecordControllerMutation = quotaManager.recordControllerMutation;
  quotaManager.recordControllerMutation = () => ({ throttleTimeMs: 9, exceeded: true });
  try {
    const throttled = await invoke([{ name: 'delete-quota', topicId: zeroTopicId }]);
    assert.equal(throttled.topics[0]?.errorCode, 89);
    assert.equal(throttled.throttleTimeMs, 9);
  } finally {
    quotaManager.recordControllerMutation = originalRecordControllerMutation;
  }

  await logManager.createTopicIfAbsent('delete-timeout', 1, 1);
  const originalDeleteTopic = logManager.deleteTopic;
  try {
    logManager.deleteTopic = async () => ({ status: 'timeout' });
    assert.equal((await invoke([{ name: 'delete-timeout', topicId: zeroTopicId }])).topics[0]?.errorCode, 7);
    logManager.deleteTopic = async () => { throw new Error('delete storage unavailable'); };
    const storageFailure = await invoke([{ name: 'delete-timeout', topicId: zeroTopicId }]);
    assert.equal(storageFailure.topics[0]?.errorCode, 56);
    assert.equal(storageFailure.topics[0]?.errorMessage, 'delete storage unavailable');
  } finally {
    logManager.deleteTopic = originalDeleteTopic;
  }
});

test('controller envelope validates and dispatches forwarded quota requests', async (t) => {
  const { broker } = await startBroker(t, {
    aclAuthorizer: { allowEveryoneIfNoAclFound: true },
  });
  const quotaRequest = encodeAlterClientQuotasRequest(0, { entries: [], validateOnly: false });
  const forwardedRequest = encodeEnvelopeEmbeddedRequest(49, 0, 51, 'forwarded-client', quotaRequest);
  const envelopeBody = (requestData, requestPrincipal = null, clientHostAddress =
    encodeEnvelopeClientHostAddress('127.0.0.2')) => encodeEnvelopeRequest({
    requestData,
    requestPrincipal,
    clientHostAddress,
  });
  const dispatchEnvelope = async (apiVersion, body, listener = 'controller') => {
    const response = await broker.dispatch({
      apiKey: 58,
      apiVersion,
      correlationId: 1,
      clientId: 'controller-envelope-test',
      body,
    }, new AbortController().signal, listener, '127.0.0.1', 'controller-envelope-test',
    createKafkaSaslSession(), { throttleTimeMs: 0, awaitedWaitMs: 0 });
    assert.ok(response instanceof Uint8Array);
    return decodeEnvelopeResponse(response);
  };

  const forwarded = await dispatchEnvelope(0, envelopeBody(forwardedRequest,
    encodeEnvelopePrincipal('User:forwarded', true)));
  assert.equal(forwarded.errorCode, 0);
  assert.ok(forwarded.responseData);
  const forwardedBody = decodeEnvelopeEmbeddedResponse(49, 0, 51, forwarded.responseData);
  assert.deepEqual(decodeAlterClientQuotasResponse(0, forwardedBody).entries, []);
  const controllerAddress = broker.controllerAddress;
  assert.ok(controllerAddress);
  const forwardContext = {
    clientId: 'forwarded-client',
    clientHost: '127.0.0.2',
    principal: 'User:forwarded',
    tokenAuthenticated: true,
  };
  const forwardedDirectly = await broker.forwardControllerRequest(49, 0, quotaRequest, {
    host: controllerAddress.host,
    port: controllerAddress.port,
  }, forwardContext);
  assert.deepEqual(decodeAlterClientQuotasResponse(0, forwardedDirectly).entries, []);
  const brokerAddress = broker.address;
  assert.ok(brokerAddress);
  const brokerForwarded = await broker.forwardBrokerRequest(18, 0, new Uint8Array(), {
    ...brokerAddress,
    nodeId: 1,
  });
  assert.ok(brokerForwarded instanceof Uint8Array && brokerForwarded.byteLength > 0);
  await assert.rejects(broker.forwardControllerRequest(49, 99, new Uint8Array(), {
    host: controllerAddress.host,
    port: controllerAddress.port,
  }, forwardContext), /rejected the forwarded request/u);

  assert.equal((await dispatchEnvelope(1, new Uint8Array())).errorCode, 35);
  assert.equal((await dispatchEnvelope(0, new Uint8Array())).errorCode, 42);
  assert.equal((await dispatchEnvelope(0, envelopeBody(new Uint8Array()))).errorCode, 42);
  assert.equal((await dispatchEnvelope(0, envelopeBody(forwardedRequest,
    Uint8Array.of(0, 0, 0, 0)))).errorCode, 42);
  assert.equal((await dispatchEnvelope(0, envelopeBody(forwardedRequest, null, Uint8Array.of(127)))).errorCode, 42);
  assert.equal((await dispatchEnvelope(0, envelopeBody(
    encodeEnvelopeEmbeddedRequest(3, 0, 52, 'invalid-forward', new Uint8Array())))).errorCode, 42);
  assert.equal((await dispatchEnvelope(0, envelopeBody(
    encodeEnvelopeEmbeddedRequest(49, 99, 53, 'unsupported-forward', new Uint8Array())))).errorCode, 35);

  await broker.logManager?.alterAclRecords([{
    type: 'access-control-entry',
    id: 'AQEBAQEBAQEBAQEBAQEBAQ',
    resourceType: 4,
    resourceName: 'kafka-cluster',
    patternType: 3,
    principal: 'User:ANONYMOUS',
    host: '*',
    operation: 9,
    permissionType: 2,
  }]);
  assert.equal((await dispatchEnvelope(0, envelopeBody(forwardedRequest))).errorCode, 31);
  await assert.rejects(broker.forwardControllerRequest(49, 0, quotaRequest, {
    host: controllerAddress.host,
    port: controllerAddress.port,
  }, forwardContext), /rejected the forwarded request/u);
});

test('broker lists, describes, filters, and deletes modern consumer groups', async (t) => {
  const { broker, client } = await startBroker(t);
  await client.connect();

  const groupId = 'group-admin-consumer';
  const joined = await client.consumerGroupHeartbeat({
    groupId,
    memberId: 'member-group-admin',
    memberEpoch: 0,
    instanceId: null,
    rackId: null,
    rebalanceTimeoutMs: 30_000,
    subscribedTopicNames: ['unmatched-group-admin-topic'],
    subscribedTopicRegex: null,
    serverAssignor: null,
    topicPartitions: [],
  });
  assert.equal(joined.errorCode, 0);
  assert.ok(joined.memberId);

  const listed = await client.listGroups();
  assert.ok(listed.some(({ groupId: listedId, type }) => listedId === groupId && type === 'consumer'));
  assert.ok((await client.listGroups({ typesFilter: ['consumer'], statesFilter: ['Stable'] }))
    .some(({ groupId: listedId }) => listedId === groupId));
  assert.ok(!(await client.listGroups({ typesFilter: ['share'] })).some(({ groupId: listedId }) => listedId === groupId));
  assert.deepEqual(await client.describeGroups({ groupIds: [] }), []);
  assert.deepEqual(await client.describeConsumerGroups({ groupIds: [] }), []);

  const described = await client.describeGroups({ groupIds: [groupId], includeAuthorizedOperations: true });
  assert.equal(described[0]?.groupId, groupId);
  assert.equal(described[0]?.errorCode, 69);
  const modernDescription = await client.describeConsumerGroups({ groupIds: [groupId] });
  assert.equal(modernDescription[0]?.groupId, groupId);
  assert.equal(modernDescription[0]?.members.length, 1);

  const groupCoordinator = broker.requireGroupCoordinator();
  const originalDescribeConsumerGroups = groupCoordinator.describeConsumerGroups;
  groupCoordinator.describeConsumerGroups = () => [{
    errorCode: 0,
    errorMessage: null,
    groupId,
    groupState: 'Stable',
    groupEpoch: 1,
    assignmentEpoch: 1,
    assignorName: 'range',
    members: [{
      memberId: 'member-group-admin',
      instanceId: null,
      rackId: null,
      memberEpoch: 1,
      clientId: 'group-admin-test',
      clientHost: '127.0.0.1',
      subscribedTopicNames: ['group-admin-topic'],
      subscribedTopicRegex: null,
      assignment: { topicPartitions: [{
        topicId: 'AAAAAAAAAAAAAAAAAAAAAA',
        topicName: 'group-admin-topic',
        partitions: [0],
      }] },
      targetAssignment: { topicPartitions: [] },
      memberType: 1,
    }],
    authorizedOperations: -0x8000_0000,
  }];
  const dispatchConsumerGroupDescribe = async () => {
    const response = await broker.dispatch({
      apiKey: consumerGroupDescribeApiKey,
      apiVersion: 1,
      correlationId: 1,
      clientId: 'group-admin-authz-test',
      body: encodeConsumerGroupDescribeRequest(1, { groupIds: [groupId] }),
    }, new AbortController().signal, 'broker', '127.0.0.1', 'group-admin-authz-test', createKafkaSaslSession(), {
      throttleTimeMs: 0,
      awaitedWaitMs: 0,
    });
    assert.ok(response);
    return decodeConsumerGroupDescribeResponse(1, response).groups[0];
  };
  const originalAuthorization = broker.isAuthorized;
  try {
    broker.isAuthorized = (_principal, _host, resourceType, resourceName, operation) =>
      !(resourceType === kafkaAclResourceTypes.group && resourceName === groupId &&
        operation === kafkaAclOperations.describe);
    assert.equal((await dispatchConsumerGroupDescribe())?.errorCode, 30);
    broker.isAuthorized = (_principal, _host, resourceType, resourceName, operation) =>
      !(resourceType === kafkaAclResourceTypes.topic && resourceName === 'group-admin-topic' &&
        operation === kafkaAclOperations.describe);
    assert.equal((await dispatchConsumerGroupDescribe())?.errorCode, 29);
  } finally {
    broker.isAuthorized = originalAuthorization;
    groupCoordinator.describeConsumerGroups = originalDescribeConsumerGroups;
  }

  const left = await client.consumerGroupHeartbeat({
    groupId,
    memberId: joined.memberId,
    memberEpoch: -1,
    instanceId: null,
    rackId: null,
    rebalanceTimeoutMs: -1,
    subscribedTopicNames: null,
    subscribedTopicRegex: null,
    serverAssignor: null,
    topicPartitions: null,
  });
  assert.equal(left.errorCode, 0);
  const deleted = await client.deleteGroups({ groupIds: [groupId, 'missing-group-admin-group', groupId] });
  assert.deepEqual(deleted.map(({ groupId: deletedId }) => deletedId), [groupId, 'missing-group-admin-group']);
  assert.equal(deleted[0]?.errorCode, 0);
  assert.notEqual(deleted[1]?.errorCode, 0);
});

test('single-node broker stores ACLs and client quotas through admin requests', async (t) => {
  const { broker, client } = await startBroker(t);
  await client.connect();
  const binding = {
    resourceType: 2,
    resourceName: 'orders',
    patternType: 3,
    principal: 'User:user03',
    host: '*',
    operation: 3,
    permissionType: 3,
  };
  const createdAcl = await client.createAcls({ creations: [binding, binding] });
  assert.deepEqual(createdAcl.results.map(({ errorCode }) => errorCode), [0, 0]);
  assert.equal((await client.createAcls({
    creations: [{ ...binding, resourceType: 99 }],
  })).results[0]?.errorCode, 42);
  const originalAlterAclRecords = broker.logManager?.alterAclRecords;
  assert.ok(broker.logManager && originalAlterAclRecords);
  try {
    broker.logManager.alterAclRecords = async () => 'timeout';
    assert.equal((await client.createAcls({
      creations: [{ ...binding, principal: 'User:user06' }],
    })).results[0]?.errorCode, 7);
    broker.logManager.alterAclRecords = async () => { throw new Error('ACL storage unavailable'); };
    const aclStorageFailure = await client.createAcls({
      creations: [{ ...binding, principal: 'User:carol' }],
    });
    assert.equal(aclStorageFailure.results[0]?.errorCode, 56);
    assert.equal(aclStorageFailure.results[0]?.errorMessage, 'ACL storage unavailable');
  } finally {
    broker.logManager.alterAclRecords = originalAlterAclRecords;
  }
  const describedAcls = await client.describeAcls({
    resourceType: 1,
    resourceName: null,
    patternType: 1,
    principal: null,
    host: null,
    operation: 1,
    permissionType: 1,
  });
  assert.equal(describedAcls.resources[0]?.acls[0]?.principal, 'User:user03');
  const deletedAcls = await client.deleteAcls({ filters: [{
    resourceType: 2,
    resourceName: 'orders',
    patternType: 3,
    principal: 'User:user03',
    host: null,
    operation: 3,
    permissionType: 3,
  }] });
  assert.equal(deletedAcls.filterResults[0]?.matchingAcls.length, 1);

  const entity = [{ entityType: 'client-id', entityName: 'coverage-client' }];
  const changedQuota = await client.alterClientQuotas({
    entries: [{ entity, ops: [{ key: 'request_percentage', value: 250, remove: false }] }],
    validateOnly: false,
  });
  assert.equal(changedQuota.entries[0]?.errorCode, 0);
  const quotaValidation = await client.alterClientQuotas({
    entries: [
      { entity: [], ops: [] },
      { entity: [{ entityType: 'unsupported', entityName: 'value' }], ops: [] },
      { entity: [{ entityType: 'user', entityName: 'user03' }, { entityType: 'user', entityName: 'user06' }], ops: [] },
      { entity: [{ entityType: 'user', entityName: '' }], ops: [] },
      { entity: [
        { entityType: 'ip', entityName: '127.0.0.1' },
        { entityType: 'client-id', entityName: 'coverage-client' },
      ], ops: [] },
      { entity: [{ entityType: 'user', entityName: 'user03' }],
        ops: [{ key: 'producer_byte_rate', value: 1.5, remove: false }] },
      { entity, ops: [{ key: 'request_percentage', value: 0, remove: false }] },
      { entity, ops: [{ key: 'unknown_quota', value: 1, remove: false }] },
      { entity, ops: [
        { key: 'request_percentage', value: 5, remove: false },
        { key: 'request_percentage', value: 6, remove: false },
      ] },
      { entity, ops: [{ key: 'request_percentage', value: 5, remove: false }] },
      { entity, ops: [{ key: 'request_percentage', value: 6, remove: false }] },
    ],
    validateOnly: false,
  });
  assert.deepEqual(quotaValidation.entries.map(({ errorCode }) => errorCode),
    [42, 42, 42, 42, 42, 42, 42, 42, 42, 42, 42]);
  const validatedIpQuota = await client.alterClientQuotas({
    entries: [{
      entity: [{ entityType: 'ip', entityName: '127.0.0.1' }],
      ops: [{ key: 'connection_creation_rate', value: 1, remove: false }],
    }],
    validateOnly: true,
  });
  assert.equal(validatedIpQuota.entries[0]?.errorCode, 0);
  const quotas = await client.describeClientQuotas({
    components: [{ entityType: 'client-id', matchType: 0, match: 'coverage-client' }],
    strict: true,
  });
  assert.equal(quotas.entries?.[0]?.values[0]?.value, 250);
  const unchangedQuota = await client.alterClientQuotas({
    entries: [{ entity, ops: [{ key: 'request_percentage', value: 250, remove: false }] }],
    validateOnly: false,
  });
  assert.equal(unchangedQuota.entries[0]?.errorCode, 0);
  const originalAlterClientQuotaRecords = broker.logManager?.alterClientQuotaRecords;
  assert.ok(broker.logManager && originalAlterClientQuotaRecords);
  try {
    broker.logManager.alterClientQuotaRecords = async () => 'timeout';
    const quotaTimeout = await client.alterClientQuotas({
      entries: [{ entity, ops: [{ key: 'request_percentage', value: 275, remove: false }] }],
      validateOnly: false,
    });
    assert.equal(quotaTimeout.entries[0]?.errorCode, 7);
    broker.logManager.alterClientQuotaRecords = async () => { throw new Error('quota storage unavailable'); };
    const quotaStorageFailure = await client.alterClientQuotas({
      entries: [{ entity, ops: [{ key: 'request_percentage', value: 300, remove: false }] }],
      validateOnly: false,
    });
    assert.equal(quotaStorageFailure.entries[0]?.errorCode, 56);
    assert.equal(quotaStorageFailure.entries[0]?.errorMessage, 'quota storage unavailable');
  } finally {
    broker.logManager.alterClientQuotaRecords = originalAlterClientQuotaRecords;
  }
  const quotaContext = {
    clientId: 'quota-handler-coverage',
    clientHost: '127.0.0.1',
    principal: 'User:quota-handler-coverage',
    tokenAuthenticated: false,
  };
  const quotaBody = encodeAlterClientQuotasRequest(0, {
    entries: [{ entity, ops: [{ key: 'request_percentage', value: 400, remove: false }] }],
    validateOnly: false,
  });
  assert.equal(decodeAlterClientQuotasResponse(0, await broker.securityApiHandler.performAlterClientQuotasResponse(
    0, quotaBody, 'controller', false, quotaContext,
  )).entries[0]?.errorCode, 31);
  const controller = broker.controller;
  assert.ok(controller);
  Object.defineProperty(controller, 'isLeader', { configurable: true, value: false });
  Object.defineProperty(controller, 'leaderId', { configurable: true, value: -1 });
  Object.defineProperty(controller, 'hasCurrentMetadataLeader', { configurable: true, value: false });
  try {
    assert.equal(decodeAlterClientQuotasResponse(0, await broker.securityApiHandler.performAlterClientQuotasResponse(
      0, quotaBody, 'controller', true, quotaContext,
    )).entries[0]?.errorCode, 41);
  } finally {
    delete controller.isLeader;
    delete controller.leaderId;
    delete controller.hasCurrentMetadataLeader;
  }
  assert.equal((await client.describeClientQuotas({
    components: [{ entityType: 'client-id', matchType: 2, match: null }],
    strict: false,
  })).entries?.length, 1);
  const removedQuota = await client.alterClientQuotas({
    entries: [{ entity, ops: [{ key: 'request_percentage', value: 0, remove: true }] }],
    validateOnly: false,
  });
  assert.equal(removedQuota.entries[0]?.errorCode, 0);
  assert.deepEqual((await client.describeClientQuotas({
    components: [{ entityType: 'client-id', matchType: 0, match: 'coverage-client' }],
    strict: true,
  })).entries, []);
});

test('DescribeAcls validates filters and returns deterministically grouped ACLs', async (t) => {
  const { broker } = await startBroker(t);
  const logManager = broker.logManager;
  assert.ok(logManager);
  const invoke = (filter, authorized = true) => decodeDescribeAclsResponse(2,
    broker.securityApiHandler.describeAclsResponse(2, encodeDescribeAclsRequest(2, { filter }), authorized));
  const anyFilter = {
    resourceType: 1,
    resourceName: null,
    patternType: 1,
    principal: null,
    host: null,
    operation: 1,
    permissionType: 1,
  };

  const malformed = decodeDescribeAclsResponse(2, broker.securityApiHandler.describeAclsResponse(2, new Uint8Array(), true));
  assert.equal(malformed.errorCode, 42);
  assert.deepEqual(malformed.resources, []);
  assert.equal(invoke(anyFilter, false).errorCode, 31);
  for (const filter of [
    { ...anyFilter, resourceType: 99 },
    { ...anyFilter, patternType: 99 },
    { ...anyFilter, operation: 99 },
    { ...anyFilter, permissionType: 99 },
  ]) {
    assert.equal(invoke(filter).errorCode, 42);
  }

  const records = [
    { resourceType: 2, resourceName: 'alpha', patternType: 3, principal: 'User:user03', host: '*', operation: 3, permissionType: 3 },
    { resourceType: 2, resourceName: 'alpha', patternType: 3, principal: 'User:user06', host: '*', operation: 3, permissionType: 3 },
    { resourceType: 2, resourceName: 'alpha', patternType: 3, principal: 'User:user03', host: '127.0.0.1', operation: 3, permissionType: 3 },
    { resourceType: 2, resourceName: 'alpha', patternType: 3, principal: 'User:user03', host: '*', operation: 4, permissionType: 3 },
    { resourceType: 2, resourceName: 'alpha', patternType: 3, principal: 'User:user03', host: '*', operation: 3, permissionType: 2 },
    { resourceType: 2, resourceName: 'alpha', patternType: 4, principal: 'User:user03', host: '*', operation: 3, permissionType: 3 },
    { resourceType: 2, resourceName: 'zeta', patternType: 3, principal: 'User:user03', host: '*', operation: 3, permissionType: 3 },
    { resourceType: 3, resourceName: 'transactions', patternType: 3, principal: 'User:user03', host: '*', operation: 3, permissionType: 3 },
  ].map((binding, index) => ({
    type: 'access-control-entry',
    id: Buffer.alloc(16, index + 1).toString('base64url'),
    ...binding,
  }));
  await logManager.alterAclRecords(records);

  const described = invoke(anyFilter);
  assert.equal(described.errorCode, 0);
  assert.deepEqual(described.resources.map(({ resourceType, resourceName, patternType }) =>
    [resourceType, resourceName, patternType]), [
    [2, 'alpha', 3],
    [2, 'alpha', 4],
    [2, 'zeta', 3],
    [3, 'transactions', 3],
  ]);
  assert.deepEqual(described.resources[0]?.acls.map(({ principal, host, operation, permissionType }) =>
    [principal, host, operation, permissionType]), [
    ['User:user03', '*', 3, 2],
    ['User:user03', '*', 3, 3],
    ['User:user03', '*', 4, 3],
    ['User:user03', '127.0.0.1', 3, 3],
    ['User:user06', '*', 3, 3],
  ]);
  assert.equal(invoke({ ...anyFilter, resourceType: 2, resourceName: 'alpha', patternType: 3 }).resources[0]?.acls.length, 5);
  assert.equal(invoke({ ...anyFilter, resourceType: 2, resourceName: 'alpha', patternType: 4 }).resources.length, 1);
  assert.equal(invoke({ ...anyFilter, resourceType: 2, resourceName: 'alpha', patternType: 4,
    principal: 'User:user03', host: '*', operation: 3, permissionType: 3 }).resources[0]?.acls.length, 1);
});

test('ListConfigResources returns resources by version, filter, and authorization', async (t) => {
  const { broker, client } = await startBroker(t);
  await client.connect();
  await client.createTopics({ topics: [{ name: 'listed-config-topic', numPartitions: 1, replicationFactor: 1 }] });
  await client.incrementalAlterConfigs({ resources: [{
    resourceType: kafkaConfigResourceTypes.clientMetrics,
    resourceName: 'listed-config-metrics',
    configs: [{ name: 'metrics', operation: 0, value: 'cpu.usage' }],
  }] });

  const response = (version, resourceTypes, principal = 'User:ANONYMOUS') =>
    decodeListConfigResourcesResponse(version, broker.listConfigResourcesResponse(
      version,
      encodeListConfigResourcesRequest(version, { resourceTypes }),
      principal,
      '127.0.0.1',
    ));
  const all = response(1, [2, 4, 8, 16, 32]);
  assert.equal(all.errorCode, 0);
  assert.ok(all.resources.some(({ resourceType, resourceName }) =>
    resourceType === kafkaConfigResourceTypes.topic && resourceName === 'listed-config-topic'));
  assert.ok(all.resources.some(({ resourceType, resourceName }) =>
    resourceType === kafkaConfigResourceTypes.broker && resourceName === '1'));
  assert.ok(all.resources.some(({ resourceType, resourceName }) =>
    resourceType === kafkaConfigResourceTypes.brokerLogger && resourceName === '1'));
  assert.ok(all.resources.some(({ resourceType, resourceName }) =>
    resourceType === kafkaConfigResourceTypes.clientMetrics && resourceName === 'listed-config-metrics'));
  assert.equal(response(1, [99]).errorCode, 35);

  const legacy = response(0, []);
  assert.equal(legacy.errorCode, 0);
  assert.deepEqual(legacy.resources.map(({ resourceType }) => resourceType), [kafkaConfigResourceTypes.clientMetrics]);

  const originalAuthorization = broker.isAuthorized;
  broker.isAuthorized = () => false;
  try {
    assert.equal(response(1, []).errorCode, 31);
  } finally {
    broker.isAuthorized = originalAuthorization;
  }
});

test('DescribeCluster lists controller voters and maps endpoint and authorization errors', async (t) => {
  const { broker } = await startBroker(t);
  const response = (endpointType, authorized = true) => {
    const originalAuthorization = broker.isAuthorized;
    if (!authorized) {
      broker.isAuthorized = () => false;
    }
    try {
      return decodeDescribeClusterResponse(2, broker.describeClusterResponse(
        2,
        encodeDescribeClusterRequest(2, { endpointType }),
        'controller',
        'User:cluster-description-test',
        '127.0.0.1',
      ));
    } finally {
      broker.isAuthorized = originalAuthorization;
    }
  };

  const described = response(describeClusterControllerEndpoint);
  assert.equal(described.errorCode, 0);
  assert.equal(described.endpointType, describeClusterControllerEndpoint);
  assert.ok(described.brokers.some(({ brokerId, host, port }) =>
    brokerId === 1 && host.length > 0 && port > 0));
  assert.equal(response(1).errorCode, 114);
  assert.equal(response(99).errorCode, 115);
  assert.equal(response(describeClusterControllerEndpoint, false).errorCode, 31);
});

test('DescribeClientQuotas validates filters, authorization, and sorted matches', async (t) => {
  const { broker, client } = await startBroker(t);
  await client.connect();
  await client.alterClientQuotas({
    entries: [
      {
        entity: [{ entityType: 'client-id', entityName: 'quota-zeta' }],
        ops: [
          { key: 'request_percentage', value: 150, remove: false },
          { key: 'producer_byte_rate', value: 500, remove: false },
        ],
      },
      {
        entity: [{ entityType: 'user', entityName: 'user03' }],
        ops: [{ key: 'request_percentage', value: 125, remove: false }],
      },
    ],
    validateOnly: false,
  });

  const invoke = (request, authorized = true) => decodeDescribeClientQuotasResponse(0,
    broker.securityApiHandler.describeClientQuotasResponse(
      0,
      encodeDescribeClientQuotasRequest(0, request),
      authorized,
    ));
  assert.equal(decodeDescribeClientQuotasResponse(0,
    broker.securityApiHandler.describeClientQuotasResponse(0, new Uint8Array(), true)).errorCode, 42);
  assert.equal(invoke({ components: [], strict: false }, false).errorCode, 31);
  for (const components of [
    [{ entityType: 'unsupported', matchType: 0, match: 'value' }],
    [
      { entityType: 'user', matchType: 1, match: null },
      { entityType: 'user', matchType: 2, match: null },
    ],
    [{ entityType: 'client-id', matchType: 0, match: null }],
    [{ entityType: 'user', matchType: 7, match: null }],
    [{ entityType: 'user', matchType: 1, match: 'user03' }],
  ]) {
    assert.equal(invoke({ components, strict: false }).errorCode, 42);
  }

  const exact = invoke({
    components: [{ entityType: 'client-id', matchType: 0, match: 'quota-zeta' }],
    strict: true,
  });
  assert.equal(exact.errorCode, 0);
  assert.deepEqual(exact.entries?.[0]?.values.map(({ key }) => key), ['producer_byte_rate', 'request_percentage']);
  assert.equal(invoke({
    components: [{ entityType: 'client-id', matchType: 1, match: null }],
    strict: false,
  }).entries?.length, 0);
  assert.equal(invoke({ components: [], strict: false }).entries?.length, 2);
});

test('DeleteAcls handler validates filters and maps authorization and metadata failures', async (t) => {
  const { broker } = await startBroker(t);
  const logManager = broker.logManager;
  assert.ok(logManager);
  const forwardContext = {
    clientId: 'delete-acls-coverage',
    clientHost: '127.0.0.1',
    principal: 'User:delete-acls-coverage',
    tokenAuthenticated: false,
  };
  const invoke = async (filters, authorized = true) => decodeDeleteAclsResponse(2,
    await broker.securityApiHandler.performDeleteAclsResponse(
      2,
      encodeDeleteAclsRequest(2, { filters }),
      'controller',
      authorized,
      forwardContext,
    ));
  const filter = {
    resourceType: 2,
    resourceName: 'acl-delete-coverage',
    patternType: 3,
    principal: 'User:user03',
    host: '*',
    operation: 3,
    permissionType: 3,
  };
  const acl = {
    type: 'access-control-entry',
    id: 'AQEBAQEBAQEBAQEBAQEBAQ',
    ...filter,
  };
  const decodedMalformed = decodeDeleteAclsResponse(2,
    await broker.securityApiHandler.performDeleteAclsResponse(2, new Uint8Array(), 'controller', true, forwardContext));
  assert.deepEqual(decodedMalformed.filterResults, []);
  assert.deepEqual((await invoke([filter], false)).filterResults.map(({ errorCode }) => errorCode), [31]);
  assert.deepEqual((await invoke([])).filterResults, []);
  assert.deepEqual((await invoke([
    { ...filter, resourceType: 99 },
    { ...filter, resourceType: 7 },
    { ...filter, operation: 99 },
    { ...filter, permissionType: 99 },
  ])).filterResults.map(({ errorCode }) => errorCode), [42, 42, 42, 42]);

  const controller = broker.controller;
  assert.ok(controller);
  Object.defineProperty(controller, 'isLeader', { configurable: true, value: false });
  Object.defineProperty(controller, 'leaderId', { configurable: true, value: -1 });
  Object.defineProperty(controller, 'hasCurrentMetadataLeader', { configurable: true, value: false });
  try {
    assert.deepEqual((await invoke([filter])).filterResults.map(({ errorCode }) => errorCode), [41]);
  } finally {
    delete controller.isLeader;
    delete controller.leaderId;
    delete controller.hasCurrentMetadataLeader;
  }

  await logManager.alterAclRecords([acl]);
  const originalAlter = logManager.alterAclRecords;
  try {
    let writtenRecords = 0;
    logManager.alterAclRecords = async (records) => {
      writtenRecords = records.length;
      return 'timeout';
    };
    const timeout = await invoke([filter, filter]);
    assert.equal(writtenRecords, 1);
    assert.deepEqual(timeout.filterResults.map(({ errorCode, matchingAcls }) => [
      errorCode, matchingAcls[0]?.errorCode,
    ]), [[7, 7], [7, 7]]);

    logManager.alterAclRecords = async () => { throw new Error('ACL metadata unavailable'); };
    const storageFailure = await invoke([filter]);
    assert.equal(storageFailure.filterResults[0]?.errorCode, 56);
    assert.equal(storageFailure.filterResults[0]?.matchingAcls[0]?.errorMessage, 'ACL metadata unavailable');
  } finally {
    logManager.alterAclRecords = originalAlter;
  }
});

test('broker applies request quota throttle time at the OffsetDelete response field', async (t) => {
  const { broker, client } = await startBroker(t);
  await client.connect();
  const quotaManager = broker.clientQuotaManager;
  const originalRecordRequestTime = quotaManager.recordRequestTime;
  quotaManager.recordRequestTime = () => 17;
  try {
    const response = await client.connection.request({
      apiKey: 47,
      apiVersion: 0,
      body: encodeOffsetDeleteRequestV0({ groupId: 'quota-throttle-group', topics: [] }),
      requestHeaderVersion: requestHeaderVersionForApi(47, 0),
      responseHeaderVersion: responseHeaderVersionForApi(47, 0),
    });
    const decoded = decodeOffsetDeleteResponseV0(response.body);
    assert.equal(decoded.errorCode, 69);
    assert.equal(decoded.throttleTimeMs, 17);
    assert.deepEqual(decoded.topics, []);
  } finally {
    quotaManager.recordRequestTime = originalRecordRequestTime;
  }
});

test('broker includes request quota throttle time in Produce responses', async (t) => {
  const { broker, client } = await startBroker(t);
  await client.connect();
  await client.createTopics({ topics: [{ name: 'throttled-produce', numPartitions: 1, replicationFactor: 1 }] });
  const quotaManager = broker.clientQuotaManager;
  const originalRecordRequestTime = quotaManager.recordRequestTime;
  quotaManager.recordRequestTime = () => 2;
  try {
    for (const apiVersion of [3, 9]) {
      const response = await client.connection.request({
        apiKey: 0,
        apiVersion,
        body: encodeProduceRequest(apiVersion, {
          acks: 1,
          timeoutMs: 1_000,
          topics: [{ name: 'throttled-produce', partitions: [{
            partitionIndex: 0,
            records: [{ value: `version-${apiVersion}` }],
          }] }],
        }),
        requestHeaderVersion: requestHeaderVersionForApi(0, apiVersion),
        responseHeaderVersion: responseHeaderVersionForApi(0, apiVersion),
      });
      const decoded = decodeProduceResponse(apiVersion, response.body);
      assert.equal(decoded.throttleTimeMs, 2);
      assert.equal(decoded.topics[0]?.partitions[0]?.errorCode, 0);
      assert.equal(decoded.topics[0]?.partitions[0]?.baseOffset, apiVersion === 3 ? 0n : 1n);
    }
  } finally {
    quotaManager.recordRequestTime = originalRecordRequestTime;
  }
});

test('broker applies ACL denials to produce, metadata, and configuration requests', async (t) => {
  const { client } = await startBroker(t, {
    aclAuthorizer: { allowEveryoneIfNoAclFound: true },
  });
  await client.connect();
  await client.createTopics({ topics: [{ name: 'protected-orders', numPartitions: 1, replicationFactor: 1 }] });
  const denyWrite = {
    resourceType: 2,
    resourceName: 'protected-orders',
    patternType: 3,
    principal: 'User:ANONYMOUS',
    host: '*',
    operation: 4,
    permissionType: 2,
  };
  assert.equal((await client.createAcls({ creations: [denyWrite] })).results[0]?.errorCode, 0);

  await assert.rejects(client.send({
    topic: 'protected-orders',
    messages: [{ value: 'denied', partition: 0 }],
  }), (error) => error instanceof KafkaBrokerError && error.errorCode === 29);
  const metadata = await client.fetchMetadata(['protected-orders']);
  assert.equal(metadata.topics.find(({ name }) => name === 'protected-orders')?.errorCode, 29);
  const configs = await client.describeConfigs({ resources: [{
    resourceType: 2,
    resourceName: 'protected-orders',
    configurationKeys: ['retention.ms'],
  }] });
  assert.equal(configs.results[0]?.errorCode, 29);

  const removed = await client.deleteAcls({ filters: [{
    resourceType: 2,
    resourceName: 'protected-orders',
    patternType: 3,
    principal: 'User:ANONYMOUS',
    host: '*',
    operation: 4,
    permissionType: 2,
  }] });
  assert.equal(removed.filterResults[0]?.matchingAcls.length, 1);
  const produced = await client.send({
    topic: 'protected-orders',
    messages: [{ value: 'allowed-again', partition: 0 }],
  });
  assert.equal(produced[0]?.baseOffset, 0n);
});

test('InitProducerId falls back to topic write authorization when cluster access is denied', async (t) => {
  const { broker, client } = await startBroker(t);
  await client.connect();
  broker.aclAuthorizer = new KafkaAclAuthorizer({ superUsers: ['User:ANONYMOUS'] });
  const createdAcls = await client.createAcls({ creations: [
    {
      resourceType: 2,
      resourceName: 'producer-id-access',
      patternType: 3,
      principal: 'User:USER06',
      host: '*',
      operation: 4,
      permissionType: 2,
    },
  ] });
  assert.deepEqual(createdAcls.results.map(({ errorCode }) => errorCode), [0]);

  const session = createKafkaSaslSession();
  const originalAllocateProducerIdRange = broker.allocateProducerIdRange;
  broker.allocateProducerIdRange = async () => ({ producerIdStart: 0n, producerIdLen: 1_000 });
  const dispatchInitProducerId = () => broker.dispatch({
    apiKey: initProducerIdApiKey,
    apiVersion: 0,
    correlationId: 1,
    clientId: 'producer-id-authorization-test',
    body: encodeInitProducerIdRequestV0(),
  }, new AbortController().signal, 'broker', '127.0.0.1', 'producer-id-authorization-test', session, {
    throttleTimeMs: 0,
    awaitedWaitMs: 0,
  });

  try {
    const allowed = decodeInitProducerIdResponseV0(await dispatchInitProducerId());
    assert.equal(allowed.errorCode, 0);
    assert.ok(allowed.producerId >= 0n);

    session.principal = 'User:USER06';
    const denied = decodeInitProducerIdResponseV0(await dispatchInitProducerId());
    assert.equal(denied.errorCode, 31);
    assert.equal(denied.producerId, -1n);
  } finally {
    broker.allocateProducerIdRange = originalAllocateProducerIdRange;
  }
});

test('transactional InitProducerId checks write and two-phase commit permissions separately', async (t) => {
  const { broker } = await startBroker(t);
  const session = createKafkaSaslSession();
  const originalAuthorization = broker.isAuthorized;
  const body = encodeInitProducerIdRequest(6, {
    transactionalId: 'transactional-auth-check',
    transactionTimeoutMs: 10_000,
    enable2Pc: true,
  });
  const dispatch = () => broker.dispatch({
    apiKey: initProducerIdApiKey,
    apiVersion: 6,
    correlationId: 1,
    clientId: 'transactional-auth-check',
    body,
  }, new AbortController().signal, 'broker', '127.0.0.1', 'transactional-auth-check', session, {
    throttleTimeMs: 0,
    awaitedWaitMs: 0,
  });

  try {
    broker.isAuthorized = (_principal, _host, resourceType, _resourceName, operation) =>
      resourceType !== kafkaAclResourceTypes.transactionalId || operation !== kafkaAclOperations.write;
    const writeDenied = decodeInitProducerIdResponse(6, await dispatch());
    assert.equal(writeDenied.errorCode, 53);
    assert.equal(writeDenied.producerId, -1n);

    broker.isAuthorized = (_principal, _host, resourceType, _resourceName, operation) =>
      resourceType !== kafkaAclResourceTypes.transactionalId || operation !== kafkaAclOperations.twoPhaseCommit;
    const twoPhaseCommitDenied = decodeInitProducerIdResponse(6, await dispatch());
    assert.equal(twoPhaseCommitDenied.errorCode, 53);
    assert.equal(twoPhaseCommitDenied.producerId, -1n);
  } finally {
    broker.isAuthorized = originalAuthorization;
  }
});

test('InitProducerId maps producer fencing, manager failures, and legacy transaction errors', async (t) => {
  const { broker } = await startBroker(t);
  const session = createKafkaSaslSession();
  const transactionManager = broker.transactionManager;
  const producerIdManager = broker.producerIdManager;
  assert.ok(transactionManager);
  assert.ok(producerIdManager);
  const originalInitProducerId = transactionManager.initProducerId;
  const originalAllocate = producerIdManager.allocate;
  const dispatch = (apiVersion, body) => broker.dispatch({
    apiKey: initProducerIdApiKey,
    apiVersion,
    correlationId: 1,
    clientId: 'producer-id-failure-test',
    body,
  }, new AbortController().signal, 'broker', '127.0.0.1', 'producer-id-failure-test', session, {
    throttleTimeMs: 0,
    awaitedWaitMs: 0,
  });

  try {
    const receivedOptions = [];
    transactionManager.initProducerId = async (_id, _timeout, options) => {
      receivedOptions.push(options);
      return { errorCode: 47, producerId: -1n, producerEpoch: -1 };
    };
    const fenced = decodeInitProducerIdResponse(6, await dispatch(6, encodeInitProducerIdRequest(6, {
      transactionalId: 'fenced-producer',
      transactionTimeoutMs: 10_000,
      producerId: 19n,
      producerEpoch: 2,
      enable2Pc: false,
    })));
    assert.equal(fenced.errorCode, 47);
    assert.deepEqual(receivedOptions, [{
      enable2Pc: false, keepPreparedTxn: false, expectedProducerId: 19n, expectedProducerEpoch: 2,
    }]);

    transactionManager.initProducerId = async () => { throw new Error('producer metadata unavailable'); };
    const timedOut = decodeInitProducerIdResponse(6, await dispatch(6, encodeInitProducerIdRequest(6, {
      transactionalId: 'failed-producer', transactionTimeoutMs: 10_000,
    })));
    assert.equal(timedOut.errorCode, 7);

    transactionManager.initProducerId = async () => ({ errorCode: 90, producerId: -1n, producerEpoch: -1 });
    const legacyError = decodeInitProducerIdResponseV0(await dispatch(0, encodeInitProducerIdRequestV0({
      transactionalId: 'legacy-producer', transactionTimeoutMs: 10_000,
    })));
    assert.equal(legacyError.errorCode, 47);

    producerIdManager.allocate = async () => { throw new Error('producer ID range unavailable'); };
    const allocationFailed = decodeInitProducerIdResponseV0(await dispatch(0, encodeInitProducerIdRequestV0()));
    assert.equal(allocationFailed.errorCode, -1);
  } finally {
    transactionManager.initProducerId = originalInitProducerId;
    producerIdManager.allocate = originalAllocate;
  }
});

test('broker dispatch authenticates SCRAM clients through handshake and proof requests', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-server-scram-dispatch-'));
  const logDirectory = join(root, 'store');
  await formatKafkaStorage({ logDirectory, clusterId, nodeId: 1 });
  const logManager = await KafkaLogManager.open({
    logDirectory,
    nodeId: 1,
    maxBatchBytes: 1_000_000,
    defaultPartitions: 1,
    logRetentionCheckIntervalMs: 60_000,
  });
  const server = createTestBrokerServer({
    logDirectory,
    saslMechanisms: ['SCRAM-SHA-256'],
    connectionsMaxReauthMs: 1_000,
    controllerTls: { key: 'private-key', cert: 'certificate', ca: 'ca', requestCert: true },
  });
  server.logManager = logManager;
  t.after(async () => {
    await server.close();
    await rm(root, { recursive: true, force: true });
  });
  const salt = Buffer.from('broker SCRAM integration salt');
  const saltedPassword = pbkdf2Sync('broker-scram-secret', salt, 4096, 32, 'sha256');
  const clientKey = createHmac('sha256', saltedPassword).update('Client Key').digest();
  const storedKey = createHash('sha256').update(clientKey).digest();
  const serverKey = createHmac('sha256', saltedPassword).update('Server Key').digest();
  await logManager.alterScramCredentialRecords([{
    type: 'user-scram-credential',
    name: 'broker-scram-user',
    mechanism: 1,
    salt,
    storedKey,
    serverKey,
    iterations: 4096,
  }]);

  const authenticate = async (password) => {
    const session = createKafkaSaslSession(['SCRAM-SHA-256']);
    const requests = [];
    let reauthenticationHandler;
    let sessionLifetimeMs = 0;
    const connection = {
      async request(request) {
        requests.push(request.apiKey);
        const body = await server.dispatch({
          ...request,
          correlationId: 1,
          clientId: 'scram-dispatch-test',
        }, new AbortController().signal, 'broker', '127.0.0.1', 'scram-dispatch-test', session, {
          throttleTimeMs: 0,
          awaitedWaitMs: 0,
        });
        assert.ok(body instanceof Uint8Array);
        return { body };
      },
      setSaslReauthenticationHandler(handler, lifetimeMs) {
        reauthenticationHandler = handler;
        sessionLifetimeMs = lifetimeMs;
      },
      close() {},
    };
    await authenticateKafkaConnection(connection, server.apiVersionsForListener('broker'), {
      mechanism: 'scram-sha-256',
      username: 'broker-scram-user',
      password,
    });
    return { session, requests, reauthenticationHandler, sessionLifetimeMs };
  };

  const authenticated = await authenticate('broker-scram-secret');
  assert.equal(authenticated.session.authenticated, true);
  assert.equal(authenticated.session.principal, 'User:broker-scram-user');
  assert.equal(authenticated.sessionLifetimeMs, 1_000);
  assert.ok(authenticated.reauthenticationHandler);
  assert.equal(await authenticated.reauthenticationHandler(), 1_000);
  assert.equal(authenticated.session.authenticated, true);
  assert.deepEqual(authenticated.requests, [17, 36, 36, 17, 36, 36]);
  await assert.rejects(authenticate('incorrect-password'), /authentication failed with error code 58/u);
});

test('broker and client re-authenticate a live SCRAM connection before its session expires', async (t) => {
  const { broker, createClient } = await startBroker(t, {
    saslMechanisms: ['SCRAM-SHA-256'],
    connectionsMaxReauthMs: 250,
  });
  const password = 'live-scram-reauth-secret';
  const salt = Buffer.from('live SCRAM re-authentication integration salt');
  const saltedPassword = pbkdf2Sync(password, salt, 4_096, 32, 'sha256');
  const clientKey = createHmac('sha256', saltedPassword).update('Client Key').digest();
  await broker.logManager.alterScramCredentialRecords([{
    type: 'user-scram-credential',
    name: 'live-scram-reauth-user',
    mechanism: 1,
    salt,
    storedKey: createHash('sha256').update(clientKey).digest(),
    serverKey: createHmac('sha256', saltedPassword).update('Server Key').digest(),
    iterations: 4_096,
  }]);

  const client = createClient({
    metadataRefreshIntervalMs: 0,
    sasl: {
      mechanism: 'scram-sha-256',
      username: 'live-scram-reauth-user',
      password,
    },
  });
  await client.connect();
  const firstTopic = await client.createTopics({ topics: [{
    name: 'live-scram-reauth-before',
    numPartitions: 1,
    replicationFactor: 1,
  }] });
  assert.equal(firstTopic.topics[0]?.errorCode, 0);

  await new Promise((resolve) => setTimeout(resolve, 300));
  const secondTopic = await client.createTopics({ topics: [{
    name: 'live-scram-reauth-after',
    numPartitions: 1,
    replicationFactor: 1,
  }] });
  assert.equal(secondTopic.topics[0]?.errorCode, 0);
});

test('broker creates, filters, renews, and expires delegation tokens for authenticated SCRAM sessions', async (t) => {
  const { broker } = await startBroker(t, {
    delegationTokenSecretKey: 'coverage-token-secret',
    delegationTokenMaxLifetimeMs: 60_000,
    delegationTokenExpiryTimeMs: 1_000,
    delegationTokenExpiryCheckIntervalMs: 60_000,
  });
  const session = createKafkaSaslSession(['SCRAM-SHA-256']);
  session.authenticated = true;
  session.tlsEncrypted = true;
  session.selectedMechanism = 'SCRAM-SHA-256';
  session.principal = 'User:user03';
  const dispatch = (apiKey, apiVersion, body) => broker.dispatch({
    apiKey,
    apiVersion,
    correlationId: 1,
    clientId: 'delegation-token-test',
    body,
  }, new AbortController().signal, 'broker', '127.0.0.1', 'delegation-token-test', session, {
    throttleTimeMs: 0,
    awaitedWaitMs: 0,
  });
  const createRequestBody = encodeCreateDelegationTokenRequest(3, {
    renewers: [{ principalType: 'User', principalName: 'user03' }],
    maxLifetimeMs: 60_000n,
  });
  const renewRequestBody = (hmac) => encodeRenewDelegationTokenRequest(2, { hmac, renewPeriodMs: 1_000n });
  const expireRequestBody = (hmac, expiryTimePeriodMs = 1_000n) =>
    encodeExpireDelegationTokenRequest(2, { hmac, expiryTimePeriodMs });

  assert.equal(decodeCreateDelegationTokenResponse(3, await dispatch(38, 3, new Uint8Array())).errorCode, 42);
  assert.equal(decodeRenewDelegationTokenResponse(2, await dispatch(39, 2, new Uint8Array())).errorCode, 42);
  assert.equal(decodeExpireDelegationTokenResponse(2, await dispatch(40, 2, new Uint8Array())).errorCode, 42);
  assert.equal(decodeDescribeDelegationTokenResponse(3, await dispatch(41, 3, new Uint8Array())).errorCode, 42);

  const created = decodeCreateDelegationTokenResponse(3, await dispatch(38, 3,
    encodeCreateDelegationTokenRequest(3, {
      renewers: [{ principalType: 'User', principalName: 'user03' }],
      maxLifetimeMs: 60_000n,
    })));
  assert.equal(created.principalName, 'user03');
  assert.equal(created.errorCode, 0);
  assert.equal(created.hmac.byteLength, 64);

  session.tokenAuthenticated = true;
  assert.equal(decodeCreateDelegationTokenResponse(3, await dispatch(38, 3, createRequestBody)).errorCode, 64);
  assert.equal(decodeRenewDelegationTokenResponse(2, await dispatch(39, 2, renewRequestBody(created.hmac))).errorCode, 64);
  assert.equal(decodeExpireDelegationTokenResponse(2, await dispatch(40, 2, expireRequestBody(created.hmac))).errorCode, 64);
  assert.equal(decodeDescribeDelegationTokenResponse(3, await dispatch(41, 3,
    encodeDescribeDelegationTokenRequest(3, { owners: null }))).errorCode, 64);
  session.tokenAuthenticated = false;

  const originalSecret = broker.delegationTokenSecretKey;
  Object.defineProperty(broker, 'delegationTokenSecretKey', { configurable: true, value: undefined });
  try {
    assert.equal(decodeCreateDelegationTokenResponse(3, await dispatch(38, 3, createRequestBody)).errorCode, 61);
    assert.equal(decodeRenewDelegationTokenResponse(2, await dispatch(39, 2, renewRequestBody(created.hmac))).errorCode, 61);
    assert.equal(decodeExpireDelegationTokenResponse(2, await dispatch(40, 2, expireRequestBody(created.hmac))).errorCode, 61);
    assert.equal(decodeDescribeDelegationTokenResponse(3, await dispatch(41, 3,
      encodeDescribeDelegationTokenRequest(3, { owners: null }))).errorCode, 61);
  } finally {
    Object.defineProperty(broker, 'delegationTokenSecretKey', { configurable: true, value: originalSecret });
  }

  const originalAuthorization = broker.isAuthorized;
  broker.isAuthorized = () => false;
  try {
    assert.equal(decodeCreateDelegationTokenResponse(3, await dispatch(38, 3, createRequestBody)).errorCode, 65);
    assert.equal(decodeDescribeDelegationTokenResponse(3, await dispatch(41, 3,
      encodeDescribeDelegationTokenRequest(3, { owners: null }))).errorCode, 65);
  } finally {
    broker.isAuthorized = originalAuthorization;
  }

  const controller = broker.controller;
  assert.ok(controller);
  const originalQuorumState = controller.quorumState;
  controller.quorumState = { ...originalQuorumState, leaderId: originalQuorumState.leaderId + 1 };
  try {
    assert.equal(decodeCreateDelegationTokenResponse(3, await dispatch(38, 3, createRequestBody)).errorCode, 41);
    assert.equal(decodeRenewDelegationTokenResponse(2, await dispatch(39, 2, renewRequestBody(created.hmac))).errorCode, 41);
    assert.equal(decodeExpireDelegationTokenResponse(2, await dispatch(40, 2, expireRequestBody(created.hmac))).errorCode, 41);
    assert.equal(decodeDescribeDelegationTokenResponse(3, await dispatch(41, 3,
      encodeDescribeDelegationTokenRequest(3, { owners: null }))).errorCode, 41);
  } finally {
    controller.quorumState = originalQuorumState;
  }

  const logManager = broker.logManager;
  assert.ok(logManager);
  const originalAlterTokenRecords = logManager.alterDelegationTokenRecords;
  try {
    logManager.alterDelegationTokenRecords = async () => 'timeout';
    assert.equal(decodeCreateDelegationTokenResponse(3, await dispatch(38, 3, createRequestBody)).errorCode, 7);
    assert.equal(decodeRenewDelegationTokenResponse(2, await dispatch(39, 2, renewRequestBody(created.hmac))).errorCode, 7);
    assert.equal(decodeExpireDelegationTokenResponse(2, await dispatch(40, 2, expireRequestBody(created.hmac))).errorCode, 7);

    logManager.alterDelegationTokenRecords = async () => { throw new Error('token storage unavailable'); };
    assert.equal(decodeCreateDelegationTokenResponse(3, await dispatch(38, 3, createRequestBody)).errorCode, 56);
    assert.equal(decodeRenewDelegationTokenResponse(2, await dispatch(39, 2, renewRequestBody(created.hmac))).errorCode, 56);
    assert.equal(decodeExpireDelegationTokenResponse(2, await dispatch(40, 2, expireRequestBody(created.hmac))).errorCode, 56);
  } finally {
    logManager.alterDelegationTokenRecords = originalAlterTokenRecords;
  }

  const invalidRenewer = decodeCreateDelegationTokenResponse(3, await dispatch(38, 3,
    encodeCreateDelegationTokenRequest(3, {
      renewers: [{ principalType: 'Service', principalName: 'worker' }],
      maxLifetimeMs: 60_000n,
    })));
  assert.equal(invalidRenewer.errorCode, 67);

  const describe = async (owners) => decodeDescribeDelegationTokenResponse(3, await dispatch(41, 3,
    encodeDescribeDelegationTokenRequest(3, { owners })));
  assert.equal((await describe([{ principalType: 'User', principalName: 'user03' }])).tokens.length, 1);
  assert.deepEqual((await describe([{ principalType: 'User', principalName: 'other' }])).tokens, []);
  assert.equal((await describe([{ principalType: '', principalName: 'invalid' }])).errorCode, 67);

  const invalidHmac = new Uint8Array(64).fill(1);
  const unknownToken = decodeRenewDelegationTokenResponse(2, await dispatch(39, 2,
    encodeRenewDelegationTokenRequest(2, { hmac: invalidHmac, renewPeriodMs: 1_000n })));
  assert.equal(unknownToken.errorCode, 62);
  assert.equal(decodeExpireDelegationTokenResponse(2, await dispatch(40, 2,
    encodeExpireDelegationTokenRequest(2, { hmac: invalidHmac, expiryTimePeriodMs: -1n }))).errorCode, 62);
  session.principal = 'User:user06';
  const wrongOwner = decodeRenewDelegationTokenResponse(2, await dispatch(39, 2,
    encodeRenewDelegationTokenRequest(2, { hmac: created.hmac, renewPeriodMs: 1_000n })));
  assert.equal(wrongOwner.errorCode, 63);
  assert.equal(decodeExpireDelegationTokenResponse(2, await dispatch(40, 2,
    encodeExpireDelegationTokenRequest(2, { hmac: created.hmac, expiryTimePeriodMs: -1n }))).errorCode, 63);
  session.principal = 'User:user03';

  const renewed = decodeRenewDelegationTokenResponse(2, await dispatch(39, 2,
    encodeRenewDelegationTokenRequest(2, { hmac: created.hmac, renewPeriodMs: 60_000n })));
  assert.equal(renewed.errorCode, 0);
  assert.ok(renewed.expiryTimestampMs > created.expiryTimestampMs);

  const expired = decodeExpireDelegationTokenResponse(2, await dispatch(40, 2,
    encodeExpireDelegationTokenRequest(2, { hmac: created.hmac, expiryTimePeriodMs: -1n })));
  assert.equal(expired.errorCode, 0);
  assert.deepEqual((await describe(null)).tokens, []);

  await broker.stopDelegationTokenExpirySweep();
  const originalGetDelegationTokens = logManager.getDelegationTokens;
  logManager.getDelegationTokens = () => [{ tokenId: 'expired-token', maxTimestamp: 0n, expirationTimestamp: 0n }];
  logManager.alterDelegationTokenRecords = async () => 'timeout';
  try {
    await assert.rejects(broker.sweepExpiredDelegationTokens(logManager, broker.controller),
      /Timed out committing expired delegation token records/u);
  } finally {
    logManager.getDelegationTokens = originalGetDelegationTokens;
    logManager.alterDelegationTokenRecords = originalAlterTokenRecords;
  }

  const shortLived = decodeCreateDelegationTokenResponse(3, await dispatch(38, 3,
    encodeCreateDelegationTokenRequest(3, { renewers: [], maxLifetimeMs: 1n })));
  assert.equal(shortLived.errorCode, 0);
  await new Promise((resolve) => setTimeout(resolve, 5));
  assert.equal(decodeRenewDelegationTokenResponse(2, await dispatch(39, 2,
    renewRequestBody(shortLived.hmac))).errorCode, 66);
  assert.equal(decodeExpireDelegationTokenResponse(2, await dispatch(40, 2,
    expireRequestBody(shortLived.hmac, 1_000n))).errorCode, 66);
  await broker.sweepExpiredDelegationTokens(broker.logManager, broker.controller);
  assert.deepEqual((await describe(null)).tokens, []);
});

test('broker serves configured client telemetry subscriptions and exports pushed metrics', async (t) => {
  const exported = [];
  const { broker, client } = await startBroker(t, {
    clientTelemetryExporter: (push) => exported.push(push),
  });
  await client.connect();

  const validateOnly = await client.incrementalAlterConfigs({
    validateOnly: true,
    resources: [{
      resourceType: 16,
      resourceName: 'preview-metrics',
      configs: [{ name: 'metrics', operation: 0, value: 'preview.metric' }],
    }],
  });
  assert.equal(validateOnly.responses[0]?.errorCode, 0);

  const configured = await client.incrementalAlterConfigs({ resources: [{
    resourceType: 16,
    resourceName: 'coverage-metrics',
    configs: [
      { name: 'metrics', operation: 0, value: 'cpu.usage,memory.used' },
      { name: 'interval.ms', operation: 0, value: '100' },
      { name: 'match', operation: 0, value: 'client_id=coverage.*' },
    ],
  }] });
  assert.equal(configured.responses[0]?.errorCode, 0);

  const duplicateResource = await client.incrementalAlterConfigs({ resources: [
    { resourceType: 16, resourceName: 'duplicate-resource', configs: [] },
    { resourceType: 16, resourceName: 'duplicate-resource', configs: [] },
  ] });
  assert.deepEqual(duplicateResource.responses.map(({ errorCode }) => errorCode), [42, 42]);
  const emptyResourceName = await client.incrementalAlterConfigs({ resources: [
    { resourceType: 16, resourceName: '', configs: [] },
  ] });
  assert.equal(emptyResourceName.responses[0]?.errorCode, 42);

  const controller = broker.controller;
  assert.ok(controller);
  Object.defineProperty(controller, 'isLeader', { configurable: true, value: false });
  try {
    const followerController = await client.incrementalAlterConfigs({ resources: [
      { resourceType: 16, resourceName: 'follower-metrics', configs: [] },
    ] });
    assert.equal(followerController.responses[0]?.errorCode, 41);
  } finally {
    delete controller.isLeader;
  }
  const originalAuthorization = broker.isAuthorized;
  broker.isAuthorized = () => false;
  try {
    const deniedMetrics = await client.incrementalAlterConfigs({ resources: [
      { resourceType: 16, resourceName: 'denied-metrics', configs: [] },
    ] });
    assert.equal(deniedMetrics.responses[0]?.errorCode, 31);
  } finally {
    broker.isAuthorized = originalAuthorization;
  }

  const invalidMetricChanges = await client.incrementalAlterConfigs({ resources: [
    { resourceType: 16, resourceName: 'duplicate-configs', configs: [
      { name: 'metrics', operation: 0, value: 'cpu.total' },
      { name: 'metrics', operation: 0, value: 'disk.write' },
    ] },
    { resourceType: 16, resourceName: 'null-set', configs: [
      { name: 'metrics', operation: 0, value: null },
    ] },
    { resourceType: 16, resourceName: 'null-append', configs: [
      { name: 'metrics', operation: 2, value: null },
    ] },
    { resourceType: 16, resourceName: 'unsupported-append', configs: [
      { name: 'interval.ms', operation: 2, value: '100' },
    ] },
  ] });
  assert.deepEqual(invalidMetricChanges.responses.map(({ errorCode }) => errorCode), [42, 42, 42, 40]);

  const listed = await client.listConfigResources({ resourceTypes: [16] });
  assert.ok(listed.resources.some(({ resourceType, resourceName }) =>
    resourceType === 16 && resourceName === 'coverage-metrics'));
  const described = await client.describeConfigs({
    resources: [{ resourceType: 16, resourceName: 'coverage-metrics' }],
    includeSynonyms: true,
    includeDocumentation: true,
  });
  assert.equal(described.results[0]?.errorCode, 0);
  assert.equal(described.results[0]?.configs.find(({ name }) => name === 'interval.ms')?.documentation,
    'The interval in milliseconds between client telemetry pushes.');
  assert.equal(described.results[0]?.configs.find(({ name }) => name === 'metrics')?.synonyms[0]?.value,
    'cpu.usage,memory.used');
  const descriptionErrors = await client.describeConfigs({ resources: [
    { resourceType: 16, resourceName: '' },
    { resourceType: 16, resourceName: 'missing-metrics' },
    { resourceType: 16, resourceName: 'missing-metrics' },
    { resourceType: 2, resourceName: '.' },
    { resourceType: 2, resourceName: 'missing-topic' },
    { resourceType: 7, resourceName: 'unsupported-resource' },
  ] });
  assert.deepEqual(descriptionErrors.results.map(({ errorCode }) => errorCode), [42, 91, 91, 17, 3, 42]);
  const selectedMetrics = await client.describeConfigs({ resources: [{
    resourceType: 16,
    resourceName: 'coverage-metrics',
    configurationKeys: ['metrics', 'unknown.config'],
  }] });
  assert.deepEqual(selectedMetrics.results[0]?.configs.map(({ name }) => name), ['metrics']);

  const replaced = await client.alterConfigs({ resources: [{
    resourceType: 16,
    resourceName: 'coverage-metrics',
    configs: [
      { name: 'metrics', value: 'cpu.total,memory.used,disk.write' },
      { name: 'interval.ms', value: '100' },
    ],
  }] });
  assert.equal(replaced.responses[0]?.errorCode, 0);

  const invalidConfig = await client.incrementalAlterConfigs({ resources: [{
    resourceType: 16,
    resourceName: 'coverage-metrics',
    configs: [{ name: 'interval.ms', operation: 0, value: '1' }],
  }] });
  assert.equal(invalidConfig.responses[0]?.errorCode, 40);
  const appended = await client.incrementalAlterConfigs({ resources: [{
    resourceType: 16,
    resourceName: 'coverage-metrics',
    configs: [
      { name: 'metrics', operation: 2, value: 'network.rx,cpu.total' },
      { name: 'match', operation: 2, value: 'client_id=coverage.*' },
    ],
  }] });
  assert.equal(appended.responses[0]?.errorCode, 0);
  const subtracted = await client.incrementalAlterConfigs({ resources: [{
    resourceType: 16,
    resourceName: 'coverage-metrics',
    configs: [
      { name: 'metrics', operation: 3, value: 'memory.used' },
      { name: 'match', operation: 3, value: 'client_id=coverage.*' },
    ],
  }] });
  assert.equal(subtracted.responses[0]?.errorCode, 0);
  const deletedConfig = await client.incrementalAlterConfigs({ resources: [{
    resourceType: 16,
    resourceName: 'coverage-metrics',
    configs: [{ name: 'unused', operation: 1, value: null }],
  }] });
  assert.equal(deletedConfig.responses[0]?.errorCode, 0);
  const emptiedMetrics = await client.incrementalAlterConfigs({ resources: [{
    resourceType: 16,
    resourceName: 'coverage-metrics',
    configs: [{ name: 'metrics', operation: 3, value: 'cpu.total,disk.write,network.rx' }],
  }] });
  assert.equal(emptiedMetrics.responses[0]?.errorCode, 0);
  const restoredMetrics = await client.incrementalAlterConfigs({ resources: [{
    resourceType: 16,
    resourceName: 'coverage-metrics',
    configs: [{ name: 'metrics', operation: 0, value: 'cpu.total,disk.write,network.rx' }],
  }] });
  assert.equal(restoredMetrics.responses[0]?.errorCode, 0);

  const logManager = broker.logManager;
  assert.ok(logManager);
  const originalAlterMetrics = logManager.alterClientMetricsConfigs;
  try {
    logManager.alterClientMetricsConfigs = async () => 'timeout';
    const timedOut = await client.incrementalAlterConfigs({ resources: [{
      resourceType: 16,
      resourceName: 'coverage-metrics',
      configs: [{ name: 'metrics', operation: 0, value: 'cpu.total,disk.write' }],
    }] });
    assert.equal(timedOut.responses[0]?.errorCode, 7);
    logManager.alterClientMetricsConfigs = async () => { throw new Error('metrics metadata write failed'); };
    const storageFailure = await client.incrementalAlterConfigs({ resources: [{
      resourceType: 16,
      resourceName: 'coverage-metrics',
      configs: [{ name: 'metrics', operation: 0, value: 'cpu.total,disk.write' }],
    }] });
    assert.equal(storageFailure.responses[0]?.errorCode, 56);
  } finally {
    logManager.alterClientMetricsConfigs = originalAlterMetrics;
  }
  const updatedDescription = await client.describeConfigs({ resources: [{
    resourceType: 16,
    resourceName: 'coverage-metrics',
    configurationKeys: ['metrics', 'match'],
  }] });
  assert.deepEqual(updatedDescription.results[0]?.configs.map(({ name, value }) => [name, value]), [
    ['metrics', 'cpu.total,disk.write,network.rx'],
    ['match', ''],
  ]);
  const invalidOperation = await client.incrementalAlterConfigs({ resources: [{
    resourceType: 16,
    resourceName: 'coverage-metrics',
    configs: [{ name: 'metrics', operation: 99, value: 'ignored' }],
  }] });
  assert.equal(invalidOperation.responses[0]?.errorCode, 42);
  const duplicateConfig = await client.alterConfigs({ resources: [
    { resourceType: 16, resourceName: 'duplicate-metrics', configs: [] },
    { resourceType: 16, resourceName: 'duplicate-metrics', configs: [] },
  ] });
  assert.deepEqual(duplicateConfig.responses.map(({ errorCode }) => errorCode), [42, 42]);
  const missingDescription = await client.describeConfigs({
    resources: [{ resourceType: 16, resourceName: 'missing-metrics' }],
  });
  assert.equal(missingDescription.results[0]?.errorCode, 91);
  const clientInstanceId = 'AQEBAQEBAQEBAQEBAQEBAQ';
  const subscription = await client.getTelemetrySubscriptions({ clientInstanceId });
  assert.equal(subscription.errorCode, 0);
  assert.deepEqual(subscription.requestedMetrics, ['cpu.total', 'disk.write', 'network.rx']);
  assert.equal(subscription.pushIntervalMs, 100);

  const metrics = Uint8Array.of(1, 2, 3);
  const pushed = await client.pushTelemetry({
    clientInstanceId,
    subscriptionId: subscription.subscriptionId,
    terminating: false,
    compressionType: 4,
    metrics,
  });
  assert.equal(pushed.errorCode, 0);
  assert.equal(exported.length, 1);
  assert.deepEqual(exported[0]?.metrics, metrics);
  assert.equal(exported[0]?.client.clientId, 'coverage-test');
  assert.equal(exported[0]?.client.clientAddress, '127.0.0.1');
  assert.ok(exported[0]?.client.clientPort);
});

test('single-node broker serves transaction, credential, token, telemetry, and share offset APIs', async (t) => {
  const { broker, client } = await startBroker(t, { transaction2PcEnabled: true });
  await client.connect();

  const quorum = await client.describeMetadataQuorum();
  assert.equal(quorum.errorCode, 0);
  assert.equal(quorum.topics[0]?.partitions[0]?.leaderId, 1);
  assert.equal((await client.updateFeatures({ featureUpdates: [], validateOnly: true })).errorCode, 0);

  const transactionDescription = await client.describeTransactions({ transactionalIds: ['missing-transaction'] });
  assert.equal(transactionDescription.transactionStates.length, 1);
  assert.equal((await client.listTransactions({ stateFilters: [] })).errorCode, 0);

  const scramChanges = await client.alterUserScramCredentials({
    upsertions: [{ name: 'coverage-user', mechanism: 'SCRAM-SHA-256', password: 'coverage-secret' }],
  });
  assert.equal(scramChanges.results[0]?.errorCode, 0);
  const scramCredentials = await client.describeUserScramCredentials(['coverage-user']);
  assert.equal(scramCredentials.results[0]?.credentialInfos[0]?.mechanism, 1);
  assert.equal((await client.alterUserScramCredentials({
    deletions: [{ name: 'coverage-user', mechanism: 'SCRAM-SHA-256' }],
  })).results[0]?.errorCode, 0);

  await assert.rejects(client.createDelegationToken({ renewers: [], maxLifetimeMs: 60_000n }), /CreateDelegationToken failed/u);
  await assert.rejects(client.describeDelegationTokens({ owners: null }), /DescribeDelegationToken failed/u);
  await assert.rejects(client.renewDelegationToken({ hmac: new Uint8Array(32), renewPeriodMs: 5_000n }), /RenewDelegationToken failed/u);
  await assert.rejects(client.expireDelegationToken({ hmac: new Uint8Array(32), expiryTimePeriodMs: -1n }), /ExpireDelegationToken failed/u);

  const clientInstanceId = 'AQEBAQEBAQEBAQEBAQEBAQ';
  await assert.rejects(client.getTelemetrySubscriptions({ clientInstanceId }), /API key 71/u);
  await assert.rejects(client.pushTelemetry({
    clientInstanceId,
    subscriptionId: 0,
    terminating: false,
    compressionType: 0,
    metrics: new Uint8Array(),
  }), /API key 72/u);
  const telemetryResponse = await client.connection.request({
    apiKey: 71,
    apiVersion: 0,
    body: encodeGetTelemetrySubscriptionsRequest(0, { clientInstanceId }),
    requestHeaderVersion: requestHeaderVersionForApi(71, 0),
    responseHeaderVersion: responseHeaderVersionForApi(71, 0),
  });
  const telemetry = decodeGetTelemetrySubscriptionsResponse(0, telemetryResponse.body);
  assert.equal(telemetry.errorCode, 35);
  const pushResponse = await client.connection.request({
    apiKey: 72,
    apiVersion: 0,
    body: encodePushTelemetryRequest(0, {
    clientInstanceId,
    subscriptionId: telemetry.subscriptionId,
    terminating: false,
    compressionType: 0,
    metrics: new Uint8Array(),
    }),
    requestHeaderVersion: requestHeaderVersionForApi(72, 0),
    responseHeaderVersion: responseHeaderVersionForApi(72, 0),
  });
  assert.equal(decodePushTelemetryResponse(0, pushResponse.body).errorCode, 35);

  await client.createTopics({ topics: [{ name: 'share-offset-orders', numPartitions: 1, replicationFactor: 1 }] });
  const offsets = {
    groupId: 'share-offset-group',
    topics: [{ topicName: 'share-offset-orders', partitions: [{ partitionIndex: 0, startOffset: 4n }] }],
  };
  assert.equal((await client.alterShareGroupOffsets(offsets)).errorCode, 0);
  const describedOffsets = await client.connection.request({
    apiKey: 90,
    apiVersion: 0,
    body: encodeDescribeShareGroupOffsetsRequest(0, { groups: [{
      groupId: 'share-offset-group',
      topics: [{ topicName: 'share-offset-orders', partitions: [{ partitionIndex: 0 }] }],
    }] }),
    requestHeaderVersion: requestHeaderVersionForApi(90, 0),
    responseHeaderVersion: responseHeaderVersionForApi(90, 0),
  });
  assert.equal(decodeDescribeShareGroupOffsetsResponse(0, describedOffsets.body)
    .groups[0]?.topics[0]?.partitions[0]?.startOffset, 4n);
  const describedOffsetsV1 = await client.connection.request({
    apiKey: 90,
    apiVersion: 1,
    body: encodeDescribeShareGroupOffsetsRequest(1, { groups: [
      { groupId: '', topics: null },
      { groupId: 'share-offset-group', topics: null },
      { groupId: 'share-offset-group', topics: [{ topicName: 'share-offset-orders', partitions: [
        { partitionIndex: 0 }, { partitionIndex: 99 },
      ] }] },
      { groupId: 'share-offset-group', topics: [{ topicName: 'missing-share-topic', partitions: [
        { partitionIndex: 0 },
      ] }] },
    ] }),
    requestHeaderVersion: requestHeaderVersionForApi(90, 1),
    responseHeaderVersion: responseHeaderVersionForApi(90, 1),
  });
  const shareOffsetGroups = decodeDescribeShareGroupOffsetsResponse(1, describedOffsetsV1.body).groups;
  assert.equal(shareOffsetGroups[0]?.errorCode, 24);
  assert.equal(shareOffsetGroups[1]?.topics[0]?.topicName, 'share-offset-orders');
  assert.equal(shareOffsetGroups[1]?.topics[0]?.partitions[0]?.startOffset, 4n);
  assert.deepEqual(shareOffsetGroups[2]?.topics[0]?.partitions.map(({ errorCode }) => errorCode), [0, 3]);
  assert.deepEqual(shareOffsetGroups[3]?.topics[0]?.partitions.map(({ errorCode, lag }) => [errorCode, lag]), [[0, -1n]]);

  const branchTopicNames = [
    'share-offset-state-error',
    'share-offset-state-missing',
    'share-offset-no-start',
    'share-offset-no-delivery-count',
    'share-offset-latest-error',
  ];
  await client.createTopics({ topics: branchTopicNames.map((name) => ({
    name,
    numPartitions: 1,
    replicationFactor: 1,
  })) });

  const logManager = broker.logManager;
  assert.ok(logManager);
  const branchStates = new Map([
    ['share-offset-orders', { errorCode: 0, startOffset: 4n, deliveryCompleteCount: 2 }],
    ['share-offset-state-error', { errorCode: 43, startOffset: -1n, deliveryCompleteCount: -1 }],
    ['share-offset-no-start', { errorCode: 0, startOffset: -1n, deliveryCompleteCount: 2 }],
    ['share-offset-no-delivery-count', { errorCode: 0, startOffset: 8n, deliveryCompleteCount: -1 }],
    ['share-offset-latest-error', { errorCode: 0, startOffset: 2n, deliveryCompleteCount: 1 }],
  ]);
  const originalAuthorization = broker.isAuthorized;
  const originalShareStateClient = broker.createShareStateClient;
  const originalLatestOffsets = broker.latestShareGroupPartitionOffsets;
  const coordinator = broker.groupCoordinator;
  assert.ok(coordinator);
  const originalInitializedPartitions = coordinator.shareGroupInitializedPartitions.bind(coordinator);
  broker.isAuthorized = (_principal, _clientHost, _resourceType, resourceName) =>
    resourceName !== 'share-offset-denied-group' && resourceName !== 'share-offset-denied-topic';
  coordinator.shareGroupInitializedPartitions = (groupId) => groupId === 'share-offset-unmapped-topic'
    ? [{ topicId: 'unknown-topic-id', partitions: [0] }]
    : originalInitializedPartitions(groupId);
  broker.createShareStateClient = () => ({
    readStateSummary: async (_groupId, requestedTopics) => ({
      results: requestedTopics.map((topic) => ({
        topicId: topic.topicId,
        partitions: topic.partitions.flatMap(({ partition, leaderEpoch }) => {
          const topicName = logManager.getTopicName(topic.topicId);
          const state = topicName === undefined ? undefined : branchStates.get(topicName);
          return state === undefined ? [] : [{
            partition,
            errorCode: state.errorCode,
            errorMessage: state.errorCode === 0 ? null : 'share state unavailable',
            stateEpoch: 1,
            leaderEpoch,
            startOffset: state.startOffset,
            deliveryCompleteCount: state.deliveryCompleteCount,
          }];
        }),
      })),
    }),
  });
  broker.latestShareGroupPartitionOffsets = async (requests) => new Map(requests.map((request) => {
    const topicId = logManager.getTopicId(request.topicName);
    assert.ok(topicId);
    return [`${topicId}\u0000${request.partitionIndex}`, {
      errorCode: request.topicName === 'share-offset-latest-error' ? 15 : 0,
      offset: 20n,
    }];
  }));
  try {
    const branchedResponse = await client.connection.request({
      apiKey: 90,
      apiVersion: 1,
      body: encodeDescribeShareGroupOffsetsRequest(1, { groups: [
        { groupId: 'share-offset-denied-group', topics: null },
        { groupId: 'share-offset-branches', topics: [
          { topicName: 'share-offset-denied-topic', partitions: [{ partitionIndex: 0 }] },
          ...branchTopicNames.map((topicName) => ({ topicName, partitions: [{ partitionIndex: 0 }] })),
          { topicName: 'share-offset-orders', partitions: [{ partitionIndex: 0 }] },
        ] },
        { groupId: 'share-offset-empty-group', topics: null },
        { groupId: 'share-offset-unmapped-topic', topics: null },
      ] }),
      requestHeaderVersion: requestHeaderVersionForApi(90, 1),
      responseHeaderVersion: responseHeaderVersionForApi(90, 1),
    });
    const branchedGroups = decodeDescribeShareGroupOffsetsResponse(1, branchedResponse.body).groups;
    assert.equal(branchedGroups[0]?.errorCode, 30);
    assert.equal(branchedGroups[1]?.errorCode, 0);
    const branchedTopics = branchedGroups[1]?.topics ?? [];
    assert.deepEqual(branchedTopics.map(({ topicName, partitions }) => [topicName, partitions[0]?.errorCode]), [
      ['share-offset-denied-topic', 29],
      ['share-offset-state-error', 43],
      ['share-offset-state-missing', 15],
      ['share-offset-no-start', 0],
      ['share-offset-no-delivery-count', 0],
      ['share-offset-latest-error', 15],
      ['share-offset-orders', 0],
    ]);
    assert.deepEqual(branchedTopics.map(({ partitions }) => partitions[0]?.lag), [
      -1n, -1n, -1n, -1n, -1n, -1n, 14n,
    ]);
    assert.deepEqual(branchedGroups[2]?.topics, []);
    assert.deepEqual(branchedGroups[3]?.topics, []);
  } finally {
    broker.isAuthorized = originalAuthorization;
    broker.createShareStateClient = originalShareStateClient;
    broker.latestShareGroupPartitionOffsets = originalLatestOffsets;
    coordinator.shareGroupInitializedPartitions = originalInitializedPartitions;
  }

  assert.equal((await client.deleteShareGroupOffsets({
    groupId: 'share-offset-group', topics: [{ topicName: 'share-offset-orders' }],
  })).errorCode, 0);
});

test('broker share offset mutations map authorization and coordinator outcomes', async (t) => {
  const { broker, client } = await startBroker(t);
  await client.connect();
  await client.createTopics({ topics: [{ name: 'share-offset-mutation-topic', numPartitions: 1, replicationFactor: 1 }] });
  const groupId = 'share-offset-mutation-group';
  const topicName = 'share-offset-mutation-topic';
  const offsetRequest = {
    groupId,
    topics: [{ topicName, partitions: [{ partitionIndex: 0, startOffset: 3n }] }],
  };
  const coordinator = broker.groupCoordinator;
  assert.ok(coordinator);
  const invokeOffsetAdmin = (apiKey, body) => client.connection.request({
    apiKey,
    apiVersion: 0,
    body,
    requestHeaderVersion: requestHeaderVersionForApi(apiKey, 0),
    responseHeaderVersion: responseHeaderVersionForApi(apiKey, 0),
  });
  const originalAuthorization = broker.isAuthorized;
  broker.isAuthorized = (_principal, _clientHost, _resourceType, resourceName) =>
    resourceName !== 'share-offset-denied-group' && resourceName !== 'share-offset-denied-topic';
  try {
    const deniedAlter = decodeAlterShareGroupOffsetsResponse(0, (await invokeOffsetAdmin(91,
      encodeAlterShareGroupOffsetsRequest(0, { groupId: 'share-offset-denied-group', topics: [] }))).body);
    assert.equal(deniedAlter.errorCode, 30);
    const altered = decodeAlterShareGroupOffsetsResponse(0, (await invokeOffsetAdmin(91,
      encodeAlterShareGroupOffsetsRequest(0, {
      groupId,
      topics: [
        { topicName: 'share-offset-denied-topic', partitions: [{ partitionIndex: 0, startOffset: 4n }] },
        { topicName: 'share-offset-unknown-topic', partitions: [{ partitionIndex: 0, startOffset: 5n }] },
        ...offsetRequest.topics,
      ],
      }))).body);
    assert.deepEqual(altered.responses.map(({ partitions }) => partitions[0]?.errorCode), [29, 3, 0]);

    const deniedDelete = decodeDeleteShareGroupOffsetsResponse(0, (await invokeOffsetAdmin(92,
      encodeDeleteShareGroupOffsetsRequest(0, { groupId: 'share-offset-denied-group', topics: [] }))).body);
    assert.equal(deniedDelete.errorCode, 30);
    const deleted = decodeDeleteShareGroupOffsetsResponse(0, (await invokeOffsetAdmin(92,
      encodeDeleteShareGroupOffsetsRequest(0, {
      groupId,
      topics: [
        { topicName: 'share-offset-denied-topic' },
        { topicName },
      ],
      }))).body);
    assert.deepEqual(deleted.responses.map(({ errorCode }) => errorCode), [29, 0]);
  } finally {
    broker.isAuthorized = originalAuthorization;
  }

  const originalAlter = coordinator.alterShareGroupOffsets;
  const originalDelete = coordinator.deleteShareGroupOffsets;
  try {
    coordinator.alterShareGroupOffsets = async () => ({
      throttleTimeMs: 0, errorCode: 15, errorMessage: null, responses: [],
    });
    assert.equal((await client.alterShareGroupOffsets(offsetRequest)).errorCode, 15);
    coordinator.alterShareGroupOffsets = async () => ({
      throttleTimeMs: 0, errorCode: 0, errorMessage: null, responses: [],
    });
    assert.equal((await client.alterShareGroupOffsets(offsetRequest)).responses[0]?.partitions[0]?.errorCode, 15);

    coordinator.deleteShareGroupOffsets = async () => ({
      throttleTimeMs: 0, errorCode: 15, errorMessage: null, responses: [],
    });
    assert.equal((await client.deleteShareGroupOffsets({ groupId, topics: [{ topicName }] })).errorCode, 15);
    coordinator.deleteShareGroupOffsets = async () => ({
      throttleTimeMs: 0, errorCode: 0, errorMessage: null, responses: [],
    });
    assert.equal((await client.deleteShareGroupOffsets({ groupId, topics: [{ topicName }] })).responses[0]?.errorCode, 15);
  } finally {
    coordinator.alterShareGroupOffsets = originalAlter;
    coordinator.deleteShareGroupOffsets = originalDelete;
  }
});

test('SCRAM credential handler reports authorization, validation, duplicate, timeout, and storage failures', async (t) => {
  const { broker } = await startBroker(t);
  const invoke = async (request, authorized = true) => decodeAlterUserScramCredentialsResponse(0,
    await broker.securityApiHandler.performAlterUserScramCredentialsResponse(
      encodeAlterUserScramCredentialsRequest(0, request),
      authorized,
    ));
  const upsertion = (name, overrides = {}) => ({
    name,
    mechanism: 1,
    iterations: 4_096,
    salt: Uint8Array.of(1),
    saltedPassword: Uint8Array.of(2),
    ...overrides,
  });
  const deletion = (name, mechanism = 1) => ({ name, mechanism });

  assert.equal((await invoke({
    deletions: [deletion('denied-user')],
    upsertions: [upsertion('denied-upsert')],
  }, false)).results.every(({ errorCode }) => errorCode === 31), true);
  const validation = await invoke({
    deletions: [deletion(''), deletion('nul\u0000user'), deletion('missing-user'), deletion('bad-mechanism', 9)],
    upsertions: [
      upsertion('nul\u0000upsert'),
      upsertion('bad-iterations', { iterations: 4_095 }),
      upsertion('empty-salt', { salt: new Uint8Array() }),
      upsertion('bad-upsert-mechanism', { mechanism: 9 }),
    ],
  });
  assert.deepEqual(validation.results.map(({ errorCode }) => errorCode), [
    93, 93, 91, 33, 93, 93, 93, 33,
  ]);
  assert.equal((await invoke({
    deletions: [deletion('nul\u0000duplicate'), deletion('nul\u0000duplicate')],
    upsertions: [],
  })).results[0]?.errorCode, 93);
  assert.equal((await invoke({
    deletions: [deletion('nul\u0000collision')],
    upsertions: [upsertion('nul\u0000collision')],
  })).results[0]?.errorCode, 93);

  const created = await invoke({ deletions: [], upsertions: [upsertion('duplicate-user')] });
  assert.equal(created.results[0]?.errorCode, 0);
  const duplicate = await invoke({
    deletions: [deletion('duplicate-user'), deletion('duplicate-user')],
    upsertions: [],
  });
  assert.equal(duplicate.results[0]?.errorCode, 92);
  const collidingUpsertion = upsertion('duplicate-user');
  const collision = await invoke({
    deletions: [deletion('duplicate-user')],
    upsertions: [collidingUpsertion],
  });
  assert.equal(collision.results[0]?.errorCode, 92);
  const deleted = await invoke({ deletions: [deletion('duplicate-user')], upsertions: [] });
  assert.equal(deleted.results[0]?.errorCode, 0);

  const logManager = broker.logManager;
  assert.ok(logManager);
  const originalAlter = logManager.alterScramCredentialRecords;
  try {
    logManager.alterScramCredentialRecords = async () => 'timeout';
    assert.equal((await invoke({ deletions: [], upsertions: [upsertion('timeout-user')] }))
      .results[0]?.errorCode, 7);
    logManager.alterScramCredentialRecords = async () => { throw new Error('credential store unavailable'); };
    const storageFailure = await invoke({ deletions: [], upsertions: [upsertion('storage-user')] });
    assert.equal(storageFailure.results[0]?.errorCode, 56);
    assert.equal(storageFailure.results[0]?.errorMessage, 'credential store unavailable');
  } finally {
    logManager.alterScramCredentialRecords = originalAlter;
  }

  const controller = broker.controller;
  assert.ok(controller);
  const originalBrokerAddresses = broker.brokerAddresses;
  const originalForward = broker.forwardScramAlterRequest;
  broker.brokerAddresses = () => [{ nodeId: 2, host: '127.0.0.1', port: 9093 }];
  broker.forwardScramAlterRequest = async (_body, target) => {
    assert.deepEqual(target, { nodeId: 2, host: '127.0.0.1', port: 9093 });
    return encodeAlterUserScramCredentialsResponse(0, {
      throttleTimeMs: 0,
      results: [{ user: 'forwarded-user', errorCode: 0, errorMessage: null }],
    });
  };
  Object.defineProperty(controller, 'isLeader', { configurable: true, value: false });
  Object.defineProperty(controller, 'leaderId', { configurable: true, value: 2 });
  try {
    assert.equal((await invoke({ deletions: [deletion('forwarded-user')], upsertions: [] }))
      .results[0]?.errorCode, 0);
  } finally {
    broker.brokerAddresses = originalBrokerAddresses;
    broker.forwardScramAlterRequest = originalForward;
    delete controller.isLeader;
    delete controller.leaderId;
  }
  Object.defineProperty(controller, 'isLeader', { configurable: true, value: true });
  Object.defineProperty(controller, 'hasCurrentMetadataLeader', { configurable: true, value: false });
  try {
    assert.equal((await invoke({ deletions: [deletion('inactive-controller-user')], upsertions: [] }))
      .results[0]?.errorCode, 41);
  } finally {
    delete controller.isLeader;
    delete controller.hasCurrentMetadataLeader;
  }
});

test('broker group and share dispatch maps group and topic authorization failures', async (t) => {
  const { broker, client } = await startBroker(t);
  await client.connect();
  await client.createTopics({ topics: [{ name: 'auth-topic', numPartitions: 1, replicationFactor: 1 }] });
  const topicId = broker.logManager?.getTopicId('auth-topic');
  assert.ok(topicId);

  const originalAuthorization = broker.isAuthorized;
  const groupCoordinator = broker.groupCoordinator;
  assert.ok(groupCoordinator);
  const originalDeleteGroups = groupCoordinator.deleteGroups;
  const groupJoinRequest = {
    groupId: 'auth-group',
    apiVersion: 4,
    memberId: '',
    sessionTimeoutMs: 10_000,
    rebalanceTimeoutMs: 10_000,
    protocolType: 'consumer',
    protocols: [{ name: 'range', metadata: encodeConsumerSubscriptionV0(['auth-topic']) }],
  };
  const groupReservation = await groupCoordinator.joinGroup(groupJoinRequest);
  const joinedGroup = groupReservation.errorCode === 79
    ? await groupCoordinator.joinGroup({ ...groupJoinRequest, memberId: groupReservation.memberId })
    : groupReservation;
  assert.equal(joinedGroup.errorCode, 0);
  await groupCoordinator.leaveGroup({ groupId: 'auth-group', members: [{ memberId: joinedGroup.memberId }] });
  const session = createKafkaSaslSession();
  const dispatch = async (apiKey, apiVersion, body, authorization) => {
    broker.isAuthorized = authorization;
    const response = await broker.dispatch({
      apiKey,
      apiVersion,
      correlationId: 1,
      clientId: 'group-authz-test',
      body,
    }, new AbortController().signal, 'broker', '127.0.0.1', 'group-authz-test:1', session, {
      throttleTimeMs: 0,
      awaitedWaitMs: 0,
    });
    assert.ok(response);
    return response;
  };
  const denied = () => false;
  const groupOnly = (_principal, _host, _resourceType, resourceName) => resourceName !== 'auth-topic';
  const heartbeat = {
    groupId: 'auth-group',
    memberId: 'auth-member',
    memberEpoch: 0,
    endpointInformationEpoch: -1,
    instanceId: null,
    rackId: null,
    rebalanceTimeoutMs: 10_000,
    topology: { epoch: 0, subtopologies: [{
      subtopologyId: 'source',
      sourceTopics: ['auth-topic'],
      sourceTopicRegex: [],
      stateChangelogTopics: [],
      repartitionSinkTopics: [],
      repartitionSourceTopics: [],
      copartitionGroups: [],
    }] },
    activeTasks: null,
    standbyTasks: null,
    warmupTasks: null,
    processId: 'auth-process',
    userEndpoint: null,
    clientTags: null,
    taskOffsets: null,
    taskEndOffsets: null,
    shutdownApplication: false,
  };
  const shareFetch = {
    groupId: 'auth-group',
    memberId: 'auth-member',
    shareSessionEpoch: 0,
    maxWaitMs: 0,
    minBytes: 0,
    maxBytes: 1_000_000,
    maxRecords: 1,
    batchSize: 1,
    shareAcquireMode: 1,
    isRenewAck: false,
    topics: [{ topicId, partitions: [{ partitionIndex: 0, acknowledgementBatches: [] }] }],
    forgottenTopicsData: [],
  };

  try {
    const consumerHeartbeat = {
      groupId: 'auth-group', memberId: 'auth-member', memberEpoch: 0, instanceId: null, rackId: null,
      rebalanceTimeoutMs: 10_000, subscribedTopicNames: ['auth-topic'], subscribedTopicRegex: null,
      serverAssignor: null, topicPartitions: null,
    };
    assert.equal(decodeConsumerGroupHeartbeatResponse(1, await dispatch(
      consumerGroupHeartbeatApiKey, 1, encodeConsumerGroupHeartbeatRequest(1, consumerHeartbeat), denied,
    )).errorCode, 30);
    assert.equal(decodeShareGroupHeartbeatResponse(1, await dispatch(
      shareGroupHeartbeatApiKey, 1, encodeShareGroupHeartbeatRequest(1, {
        groupId: 'auth-group', memberId: 'auth-member', memberEpoch: 0, rackId: null,
        subscribedTopicNames: ['auth-topic'],
      }), denied,
    )).errorCode, 30);
    assert.equal(decodeStreamsGroupHeartbeatResponse(1, await dispatch(
      streamsGroupHeartbeatApiKey, 1, encodeStreamsGroupHeartbeatRequest(1, heartbeat), denied,
    )).errorCode, 30);
    assert.equal(decodeShareFetchResponse(2, await dispatch(
      shareFetchApiKey, 2, encodeShareFetchRequest(2, shareFetch), denied,
    )).errorCode, 30);
    assert.equal(decodeShareAcknowledgeResponse(2, await dispatch(
      shareAcknowledgeApiKey, 2, encodeShareAcknowledgeRequest(2, {
        groupId: 'auth-group', memberId: 'auth-member', shareSessionEpoch: 0,
        topics: [{ topicId, partitions: [{ partitionIndex: 0, acknowledgementBatches: [] }] }],
      }), denied,
    )).errorCode, 30);

    assert.equal(decodeConsumerGroupHeartbeatResponse(1, await dispatch(
      consumerGroupHeartbeatApiKey, 1, encodeConsumerGroupHeartbeatRequest(1, consumerHeartbeat), groupOnly,
    )).errorCode, 29);
    assert.equal(decodeShareGroupHeartbeatResponse(1, await dispatch(
      shareGroupHeartbeatApiKey, 1, encodeShareGroupHeartbeatRequest(1, {
        groupId: 'auth-group', memberId: 'auth-member', memberEpoch: 0, rackId: null,
        subscribedTopicNames: ['auth-topic'],
      }), groupOnly,
    )).errorCode, 29);
    assert.equal(decodeStreamsGroupHeartbeatResponse(1, await dispatch(
      streamsGroupHeartbeatApiKey, 1, encodeStreamsGroupHeartbeatRequest(1, heartbeat), groupOnly,
    )).errorCode, 29);
    const deniedFetch = decodeShareFetchResponse(2, await dispatch(
      shareFetchApiKey, 2, encodeShareFetchRequest(2, shareFetch), groupOnly,
    ));
    assert.equal(deniedFetch.responses[0]?.partitions[0]?.errorCode, 29);

    await dispatch(shareFetchApiKey, 2, encodeShareFetchRequest(2, shareFetch), () => true);
    const deniedAcknowledgement = decodeShareAcknowledgeResponse(2, await dispatch(
      shareAcknowledgeApiKey, 2, encodeShareAcknowledgeRequest(2, {
        groupId: 'auth-group', memberId: 'auth-member', shareSessionEpoch: 1,
        topics: [{ topicId, partitions: [{ partitionIndex: 0, acknowledgementBatches: [] }] }],
      }), groupOnly,
    ));
    assert.equal(deniedAcknowledgement.responses[0]?.partitions[0]?.errorCode, 29);

    const offsetFetch = (topicIds = [topicId]) => encodeOffsetFetchRequest(10, {
      groups: [{
        groupId: 'auth-group',
        memberId: null,
        memberEpoch: -1,
        topics: topicIds.map((id) => ({ name: null, topicId: id, partitions: [0] })),
      }],
      requireStable: true,
    });
    const deniedGroupOffsets = decodeOffsetFetchResponse(10, await dispatch(9, 10, offsetFetch(), denied));
    assert.equal(deniedGroupOffsets.groups[0]?.errorCode, 30);
    const deniedTopicOffsets = decodeOffsetFetchResponse(10, await dispatch(9, 10, offsetFetch(), groupOnly));
    assert.equal(deniedTopicOffsets.groups[0]?.topics[0]?.partitions[0]?.errorCode, 29);
    const offsetResults = decodeOffsetFetchResponse(10, await dispatch(9, 10,
      offsetFetch([topicId, 'AgICAgICAgICAgICAgICAg']), () => true));
    assert.deepEqual(offsetResults.groups[0]?.topics.map(({ partitions }) =>
      partitions[0]?.errorCode), [0, 100]);

    const originalFetchOffsetsResult = groupCoordinator.fetchOffsetsResult;
    groupCoordinator.fetchOffsetsResult = async () => ({
      errorCode: 0,
      errorMessage: null,
      topics: [
        { name: 'auth-topic', partitions: [{
          partitionIndex: 0, committedOffset: 1n, committedLeaderEpoch: 0, metadata: '', errorCode: 0,
        }] },
        { name: 'unindexed-offset-topic', partitions: [{
          partitionIndex: 0, committedOffset: 2n, committedLeaderEpoch: 0, metadata: '', errorCode: 0,
        }] },
      ],
    });
    const fetchAllGroupOffsets = encodeOffsetFetchRequest(10, {
      groups: [{ groupId: 'auth-group', memberId: null, memberEpoch: -1, topics: null }],
      requireStable: true,
    });
    try {
      const visibleAllGroupOffsets = decodeOffsetFetchResponse(10, await dispatch(
        9, 10, fetchAllGroupOffsets, (_principal, _host, resourceType) =>
          resourceType === kafkaAclResourceTypes.group || resourceType === kafkaAclResourceTypes.topic,
      ));
      assert.deepEqual(visibleAllGroupOffsets.groups[0]?.topics.map(({ name, topicId }) => [name, topicId]), [
        [null, topicId],
      ]);
      const filteredAllGroupOffsets = decodeOffsetFetchResponse(10, await dispatch(
        9, 10, fetchAllGroupOffsets, (_principal, _host, resourceType, resourceName) =>
          resourceType === kafkaAclResourceTypes.group || resourceName === 'unindexed-offset-topic',
      ));
      assert.deepEqual(filteredAllGroupOffsets.groups[0]?.topics, []);
    } finally {
      groupCoordinator.fetchOffsetsResult = originalFetchOffsetsResult;
    }

    const flatOffsetFetch = encodeOffsetFetchRequest(2, {
      groupId: 'auth-group',
      topics: [{ name: 'auth-topic', partitions: [0] }],
    });
    assert.equal(decodeOffsetFetchResponse(2, await dispatch(9, 2, flatOffsetFetch, denied)).errorCode, 30);
    const flatDeniedTopic = decodeOffsetFetchResponse(2, await dispatch(9, 2, flatOffsetFetch, groupOnly));
    assert.equal(flatDeniedTopic.topics[0]?.partitions[0]?.errorCode, 29);
    const flatAllowedOffsets = decodeOffsetFetchResponse(2, await dispatch(9, 2, flatOffsetFetch, () => true));
    assert.equal(flatAllowedOffsets.topics[0]?.partitions[0]?.partitionIndex, 0);

    const findCoordinator = (keyType, key) => encodeFindCoordinatorRequest(6, { keys: [key], keyType });
    const deniedGroupCoordinator = decodeFindCoordinatorResponse(6, await dispatch(
      10, 6, findCoordinator(0, 'auth-group'), denied,
    ));
    assert.equal(deniedGroupCoordinator.coordinators[0]?.errorCode, 30);
    const deniedTransactionCoordinator = decodeFindCoordinatorResponse(6, await dispatch(
      10, 6, findCoordinator(1, 'auth-transaction'), denied,
    ));
    assert.equal(deniedTransactionCoordinator.coordinators[0]?.errorCode, 53);
    const deniedShareCoordinator = decodeFindCoordinatorResponse(6, await dispatch(
      10, 6, findCoordinator(2, 'auth-share'), denied,
    ));
    assert.equal(deniedShareCoordinator.coordinators[0]?.errorCode, 31);

    const legacyCoordinator = decodeFindCoordinatorResponse(0, await dispatch(
      10, 0, encodeFindCoordinatorRequest(0, { keys: ['auth-group'], keyType: 0 }), () => true,
    ));
    assert.equal(legacyCoordinator.apiVersion, 0);
    assert.equal(legacyCoordinator.errorCode, 0);
    const invalidKeyTypeRequest = Buffer.from(findCoordinator(0, 'auth-group'));
    invalidKeyTypeRequest.writeInt8(9, 0);
    const invalidKeyTypeResponse = decodeFindCoordinatorResponse(6,
      await dispatch(10, 6, invalidKeyTypeRequest, () => true));
    assert.equal(invalidKeyTypeResponse.coordinators[0]?.errorCode, 42);

    const deniedDescriptions = decodeDescribeGroupsResponse(6, await dispatch(
      15, 6, encodeDescribeGroupsRequest(6, { groupIds: ['auth-group'] }), denied,
    ));
    assert.equal(deniedDescriptions.groups[0]?.errorCode, 30);
    assert.equal(deniedDescriptions.groups[0]?.errorMessage, 'The authenticated principal is not authorized to describe this group.');

    const incompleteSync = encodeSyncGroupRequest(5, {
      groupId: 'auth-group', generationId: 0, memberId: 'auth-member',
      protocolType: null, protocolName: null, assignments: [],
    });
    assert.equal(decodeSyncGroupResponse(5, await dispatch(14, 5, incompleteSync, denied)).errorCode, 23);
    const deniedSync = encodeSyncGroupRequest(5, {
      groupId: 'auth-group', generationId: 0, memberId: 'auth-member',
      protocolType: 'consumer', protocolName: 'range', assignments: [],
    });
    assert.equal(decodeSyncGroupResponse(5, await dispatch(14, 5, deniedSync, denied)).errorCode, 30);

    groupCoordinator.deleteGroups = async () => [];
    const deleteGroups = encodeDeleteGroupsRequest(3, { groupIds: ['allowed-group', 'denied-group'] });
    const deleteResults = decodeDeleteGroupsResponse(3, await dispatch(
      42, 3, deleteGroups, (_principal, _host, _type, name) => name === 'allowed-group',
    ));
    assert.deepEqual(deleteResults.results.map(({ errorCode }) => errorCode), [15, 30]);

    const offsetDelete = encodeOffsetDeleteRequestV0({
      groupId: 'auth-group',
      topics: [{ name: 'auth-topic', partitions: [0] }],
    });
    assert.equal(decodeOffsetDeleteResponseV0(await dispatch(47, 0, offsetDelete, denied)).errorCode, 30);
    const deniedOffsetDelete = decodeOffsetDeleteResponseV0(await dispatch(47, 0, offsetDelete, groupOnly));
    assert.equal(deniedOffsetDelete.topics[0]?.partitions[0]?.errorCode, 29);
    const allowedOffsetDelete = decodeOffsetDeleteResponseV0(await dispatch(47, 0, offsetDelete, () => true));
    assert.equal(allowedOffsetDelete.topics[0]?.name, 'auth-topic');
    assert.equal(allowedOffsetDelete.topics[0]?.partitions[0]?.partitionIndex, 0);

    const transactionOffsetCommit = (id = topicId) => encodeTxnOffsetCommitRequest(6, {
      transactionalId: 'auth-transaction',
      groupId: 'auth-group',
      producerId: 1n,
      producerEpoch: 0,
      generationIdOrMemberEpoch: 0,
      memberId: 'auth-member',
      groupInstanceId: null,
      topics: [{ topicId: id, partitions: [{
        partitionIndex: 0,
        committedOffset: 1n,
        committedLeaderEpoch: 0,
        committedMetadata: null,
      }] }],
    });
    assert.equal(decodeTxnOffsetCommitResponse(6, await dispatch(28, 6,
      transactionOffsetCommit(), (_principal, _host, _type, name) => name !== 'auth-transaction'))
      .topics[0]?.partitions[0]?.errorCode, 53);
    assert.equal(decodeTxnOffsetCommitResponse(6, await dispatch(28, 6,
      transactionOffsetCommit(), (_principal, _host, _type, name) => name !== 'auth-group'))
      .topics[0]?.partitions[0]?.errorCode, 30);
    assert.equal(decodeTxnOffsetCommitResponse(6, await dispatch(28, 6,
      transactionOffsetCommit(), groupOnly)).topics[0]?.partitions[0]?.errorCode, 29);
    assert.equal(decodeTxnOffsetCommitResponse(6, await dispatch(28, 6,
      transactionOffsetCommit('AgICAgICAgICAgICAgICAg'), () => true))
      .topics[0]?.partitions[0]?.errorCode, 100);
  } finally {
    broker.isAuthorized = originalAuthorization;
    groupCoordinator.deleteGroups = originalDeleteGroups;
  }
});

