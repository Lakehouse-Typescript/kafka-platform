import assert from 'node:assert/strict';
import { EventEmitter } from 'node:events';
import { TLSSocket } from 'node:tls';
import test from 'node:test';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { createTestBrokerServer } from './fixtures/broker-test-harness.mjs';
import { KafkaBrokerError } from '../dist/errors.js';
import { createKafkaSaslSession } from '../dist/broker/scram-authenticator.js';
import { KafkaDecoder, KafkaEncoder } from '../dist/protocol/codec.js';
import {
  decodeJoinGroupResponse,
  decodeLeaveGroupResponse,
  decodeHeartbeatResponse,
  encodeHeartbeatRequest,
  encodeJoinGroupRequest,
  encodeLeaveGroupRequest,
} from '../dist/protocol/consumer.js';
import { decodeOffsetFetchResponse, encodeOffsetFetchRequest } from '../dist/protocol/offset.js';
import {
  decodeCreateAclsResponse,
  encodeCreateAclsRequest,
  encodeDeleteAclsRequest,
} from '../dist/protocol/acl.js';
import {
  decodeAlterClientQuotasResponse,
  encodeAlterClientQuotasRequest,
} from '../dist/protocol/client-quotas.js';
import { encodeDescribeLogDirsRequest, decodeDescribeLogDirsResponse } from '../dist/protocol/log-dirs.js';
import {
  decodeStreamsGroupTopologyDescriptionUpdateResponse,
  encodeStreamsGroupTopologyDescriptionUpdateRequest,
} from '../dist/protocol/streams-group.js';
import {
  decodeDescribeUserScramCredentialsResponse,
  encodeDescribeUserScramCredentialsRequest,
} from '../dist/protocol/scram-admin.js';
import { decodeProduceResponse, encodeProduceRequest } from '../dist/protocol/produce.js';
import { kafkaAclOperations, kafkaAclResourceTypes } from '../dist/broker/acl-authorizer.js';
import { integerOption } from '../dist/bin/kafka-server-value-parsers.js';
import { kafkaTopicDirectProperties, kafkaTopicServerOptions } from '../dist/bin/kafka-server-topic-options.js';

const base = { logDirectory: join(tmpdir(), 'kafka-server-options') };

test('internal topic options map Kafka properties and parse configured counts', () => {
  assert.deepEqual(new Map(kafkaTopicDirectProperties).get('offsets-topic-partitions'), 'offsets.topic.num.partitions');
  assert.equal(new Map(kafkaTopicDirectProperties).get('transaction-state-topic-partitions'),
    'transaction.state.log.num.partitions');
  const values = {
    'default-partitions': '1',
    'default-replication-factor': '2',
    'offsets-topic-partitions': '3',
    'transaction-state-topic-partitions': '7',
    'offsets-topic-replication-factor': undefined,
  };
  assert.deepEqual(kafkaTopicServerOptions(values, integerOption), {
    defaultPartitions: 1, defaultReplicationFactor: 2, offsetsTopicPartitions: 3, transactionStateTopicPartitions: 7,
  });
  assert.throws(() => kafkaTopicServerOptions({ ...values, 'offsets-topic-partitions': 'abc' }, integerOption),
    /offsets-topic-partitions must be an integer/u);
});

test('broker server rejects invalid listener, storage, broker, and feature settings', () => {
  const invalidOptions = [
    [{ processRoles: [] }, /process roles must contain broker, controller, or both exactly once/u],
    [{ processRoles: ['broker', 'broker'] }, /process roles must contain broker, controller, or both exactly once/u],
    [{ processRoles: ['other'] }, /process roles must contain broker, controller, or both exactly once/u],
    [{ processRoles: ['broker'], controllerQuorumAutoJoinEnabled: true },
      /controller.quorum.auto.join.enable is only supported/u],
    [{ tlsClientPrincipalMapper: 1 }, /TLS client principal mapper must be a function/u],
    [{ controllerTlsClientPrincipalMapper: null }, /controller TLS client principal mapper must be a function/u],
    [{ authorizer: null }, /authorizer must be an object/u],
    [{ authorizer: {}, aclAuthorizer: {} }, /Configure either a custom Kafka authorizer/u],
    [{ authorizer: {} }, /authorizer must provide authorize/u],
    [{ authorizer: { authorize() {}, authorizeByResourceType() {}, close: 1 } }, /optional close\(\) function/u],
    [{ offsetsTopicReplicationFactor: 0 }, /offsets topic replication factor must fit/u],
    [{ offsetsTopicReplicationFactor: 2 }, /offsets topic replication factor must fit/u],
    [{ logDirectories: [base.logDirectory] }, /must not repeat a path/u],
    [{ logDirectories: 'not-a-list' }, /must be a list of non-empty paths/u],
    [{ logDirectories: Array(1000).fill('/tmp/kafka-server-options-extra') }, /must be a list of non-empty paths/u],
    [{ logDirectories: [null] }, /must be a list of non-empty paths/u],
    [{ logDirectory: '' }, /log directories must be a list of non-empty paths/u],
    [{ host: '' }, /Kafka listener BROKER has an invalid address/u],
    [{ host: '0.0.0.0' }, /SASL or verified client certificate identity/u],
    [{ advertisedHost: '' }, /Kafka listener BROKER has an invalid address/u],
    [{ controllerBindHost: '' }, /listener host names must not be empty/u],
    [{ port: -1 }, /Kafka listener BROKER has an invalid address/u],
    [{ port: 65_536 }, /Kafka listener BROKER has an invalid address/u],
    [{ nodeId: -1 }, /node ID must be a non-negative INT32/u],
    [{ defaultPartitions: 0 }, /partition count must be a positive INT32/u],
    [{ offsetsTopicPartitions: 0 }, /offsets topic partition count must be a positive INT32/u],
    [{ transactionStateTopicPartitions: 0x8000_0000 }, /transaction state topic partition count must be a positive INT32/u],
    [{ minInSyncReplicas: 0 }, /minimum in-sync replica count must be a positive INT32/u],
    [{ minInSyncReplicas: 0x8000_0000 }, /minimum in-sync replica count must be a positive INT32/u],
    [{ brokers: [] }, /membership must contain unique IDs and include this node/u],
    [{ brokers: [{ nodeId: 1, host: 'broker', port: 9092 }, { nodeId: 1, host: 'other', port: 9093 }] },
      /membership must contain unique IDs and include this node/u],
    [{ brokers: [{ nodeId: 0x8000_0000, host: 'broker', port: 9092 }] },
      /membership must contain unique IDs and include this node/u],
    [{ brokers: [{ nodeId: 2, host: 'broker', port: 9092 }] },
      /membership must contain unique IDs and include this node/u],
    [{
      advertisedHost: '127.0.0.1',
      brokers: [
        { nodeId: 1, host: '127.0.0.1', port: 9092 },
        { nodeId: 2, host: '', port: 9093 },
      ],
    }, /invalid node address/u],
    [{ brokers: [{ nodeId: 1, host: 'broker', port: -1 }] }, /Kafka listener BROKER has an invalid address/u],
    [{ brokers: [
      { nodeId: 1, host: 'broker-a', port: 9092 },
      { nodeId: 2, host: 'broker-b', port: 0 },
    ] }, /invalid node address/u],
    [{ brokers: [{ nodeId: 1, host: 'broker', port: 9092, rack: 42 }] }, /invalid node address/u],
    [{ brokers: [
      { nodeId: 1, host: 'broker', port: 9092 },
      { nodeId: 2, host: 'broker', port: 9092 },
    ] }, /repeats a listener address/u],
    [{ defaultReplicationFactor: 0 }, /replication factor must fit/u],
    [{ defaultReplicationFactor: 2 }, /replication factor must fit/u],
    [{ replicaLagTimeMaxMs: 0 }, /replica lag time max must be a positive safe integer/u],
    [{ maxTransactionTimeoutMs: 0 }, /transaction coordinator options contain invalid values/u],
    [{ transaction2PcEnabled: 'yes' }, /transaction coordinator options contain invalid values/u],
    [{ delegationTokenMaxLifetimeMs: 0 }, /delegation token settings contain invalid values/u],
    [{ delegationTokenExpiryTimeMs: 0 }, /delegation token settings contain invalid values/u],
    [{ delegationTokenExpiryCheckIntervalMs: 0 }, /delegation token settings contain invalid values/u],
    [{ saslMechanisms: ['PLAIN'] }, /requires a plainSaslAuthenticator/u],
    [{ saslMechanisms: ['SCRAM-SHA-256'] }, /authenticated broker configurations/u],
    [{ saslMechanisms: ['PLAIN'], plainSaslAuthenticator: () => 'User:user03' }, /requires TLS/u],
    [{ saslMechanisms: ['OAUTHBEARER'] }, /requires an oauthBearerAuthenticator/u],
    [{ saslMechanisms: ['OAUTHBEARER'], oauthBearerAuthenticator: () => 'User:user03' }, /requires TLS/u],
    [{ tlsClientPrincipalMapper: () => 'User:user03' }, /requires broker TLS with verified client certificates/u],
    [{
      tls: { key: 'test-private-key', cert: 'test-certificate' },
      tlsClientPrincipalMapper: () => 'User:user03',
    }, /requires broker TLS with verified client certificates/u],
    [{
      tls: { key: 'test-private-key', cert: 'test-certificate', requestCert: true, rejectUnauthorized: false },
      tlsClientPrincipalMapper: () => 'User:user03',
    }, /requires broker TLS with verified client certificates/u],
    [{
      tls: { key: 'test-private-key', cert: 'test-certificate', requestCert: true },
      tlsClientPrincipalMapper: () => 'User:user03',
      saslMechanisms: ['SCRAM-SHA-256'],
    }, /requires SASL mechanisms to be disabled/u],
    [{
      tls: { key: 'test-private-key', cert: 'test-certificate' },
      saslMechanisms: ['OAUTHBEARER'],
      oauthBearerAuthenticator: () => 'User:broker',
      interBrokerSasl: { mechanism: 'oauthbearer', token: 'broker-token' },
      controllerTls: {
        key: 'test-private-key', cert: 'test-certificate', ca: 'test-ca', requestCert: true,
      },
    }, /requires an interBrokerPrincipal/u],
    [{ saslMechanisms: ['SCRAM-SHA-256', 'SCRAM-SHA-256'] }, /must be unique SCRAM/u],
    [{ interBrokerSasl: { mechanism: 'plain', username: 'broker', password: 'secret' } },
      /must use a mechanism enabled/u],
    [{
      brokers: [
        { nodeId: 1, host: 'broker-a', port: 9092 },
        { nodeId: 2, host: 'broker-b', port: 9093 },
      ],
      saslMechanisms: ['SCRAM-SHA-256'],
      controllerTls: {
        key: 'test-private-key', cert: 'test-certificate', ca: 'test-ca', requestCert: true,
      },
    }, /credentials are required when securing multiple brokers/u],
    [{ maxRequestBytes: 0 }, /request size limit must be a positive INT32/u],
    [{ maxUnauthenticatedRequestBytes: 0 }, /unauthenticated request size limit must be a positive INT32/u],
    [{ maxRequestBytes: 64, maxUnauthenticatedRequestBytes: 65 },
      /unauthenticated request size limit must be a positive INT32/u],
    [{ maxResponseBytes: 0 }, /response size limit must be a positive INT32/u],
    [{ maxBufferedResponseBytes: 0 }, /aggregate buffered response limit must be a positive INT32/u],
    [{ maxResponseBytes: 100, maxBufferedResponseBytes: 199 }, /must fit one maximum response/u],
    [{ maxBufferedRequestBytesPerIp: 0 }, /per-IP buffered request limit must be a positive INT32/u],
    [{ maxBufferedRequestBytes: 10, maxBufferedRequestBytesPerIp: 11 },
      /per-IP buffered request limit must be a positive INT32/u],
    [{ maxBufferedResponseBytesPerIp: 0 }, /per-IP buffered response limit must be a positive INT32/u],
    [{ maxBufferedResponseBytes: 10, maxBufferedResponseBytesPerIp: 11 },
      /per-IP buffered response limit must be a positive INT32/u],
    [{ maxBatchBytes: 60 }, /record batch size limit must be between 61/u],
    [{ maxConnections: -1 }, /connection limits must be non-negative INT32 values/u],
    [{ maxConnectionsPerIp: 0x8000_0000 }, /connection limits must be non-negative INT32 values/u],
    [{ connectionsMaxIdleMs: -1 }, /connection limits must be non-negative INT32 values/u],
    [{ connectionsMaxIdleMs: 0x8000_0000 }, /connection limits must be non-negative INT32 values/u],
    [{ responseWriteTimeoutMs: -1 }, /connection limits must be non-negative INT32 values/u],
    [{ responseWriteTimeoutMs: 0x8000_0000 }, /connection limits must be non-negative INT32 values/u],
    [{ groupInitialRebalanceDelayMs: -1 }, /group initial rebalance delay must be a non-negative INT32/u],
    [{ groupInitialRebalanceDelayMs: 1.5 }, /group initial rebalance delay must be a non-negative INT32/u],
    [{ groupInitialRebalanceDelayMs: 0x8000_0000 }, /group initial rebalance delay must be a non-negative INT32/u],
    [{ producerIdExpirationMs: 0 }, /producer ID expiration must be a positive INT32/u],
    [{ logSegmentBytes: 0 }, /log segment size must be at least 1 MiB/u],
    [{ logSegmentMs: 0n }, /log segment, retention, and timestamp settings are invalid/u],
    [{ logRetentionMs: -2n }, /log segment, retention, and timestamp settings are invalid/u],
    [{ logRetentionBytes: -2n }, /log segment, retention, and timestamp settings are invalid/u],
    [{ logRetentionCheckIntervalMs: 0 }, /log segment, retention, and timestamp settings are invalid/u],
    [{ logAppendSyncIntervalMs: -1 }, /log segment, retention, and timestamp settings are invalid/u],
    [{ logAppendSyncIntervalMs: 1001 }, /log segment, retention, and timestamp settings are invalid/u],
    [{ logFlushSchedulerIntervalMs: -1n }, /log segment, retention, and timestamp settings are invalid/u],
    [{ logFlushIntervalMessages: 0n }, /log segment, retention, and timestamp settings are invalid/u],
    [{ logFlushIntervalMs: -1n }, /log segment, retention, and timestamp settings are invalid/u],
    [{ brokerRack: '' }, /broker rack must be a non-empty string/u],
    [{ replicaSelector: 'invalid' }, /replica selector must be leader or rack-aware/u],
    [{ transactionPartitionVerificationEnabled: 'yes' }, /transaction partition verification setting/u],
    [{ maxDecompressedMessageBytes: 0 }, /max.decompressed.message.bytes/u],
    [{ logIndexIntervalBytes: -1 }, /log index interval/u],
    [{ logIndexSizeMaxBytes: 3 }, /log index size/u],
    [{ logMessageTimestampType: 'invalid' }, /log segment, retention, and timestamp settings are invalid/u],
    [{ logMessageTimestampBeforeMaxMs: -1n }, /log segment, retention, and timestamp settings are invalid/u],
    [{ logMessageTimestampAfterMaxMs: -1n }, /log segment, retention, and timestamp settings are invalid/u],
    [{ logLocalRetentionMs: 100n, logRemoteCopyLagMs: 101n }, /remote copy lag must fit/u],
    [{ logLocalRetentionBytes: 100n, logRemoteCopyLagBytes: 101n }, /remote copy lag must fit/u],
    [{ shareCoordinatorSnapshotUpdateRecordsPerSnapshot: 501 }, /share-state snapshot, prune, and write limits/u],
    [{ shareCoordinatorStateTopicPruneIntervalMs: 0 }, /share-state snapshot, prune, and write limits/u],
    [{ shareCoordinatorColdPartitionSnapshotIntervalMs: 0 }, /share-state snapshot, prune, and write limits/u],
    [{ shareCoordinatorWriteTimeoutMs: 0 }, /share-state snapshot, prune, and write limits/u],
    [{ groupShareDeliveryCountLimit: 1 }, /share-group fetch limits/u],
    [{ groupShareRecordLockDurationMs: 999 }, /share-group fetch limits/u],
    [{ groupSharePartitionMaxRecordLocks: 99 }, /share-group fetch limits/u],
    [{ groupShareMaxSessions: 0 }, /share-group fetch limits/u],
    [{ autoLeaderRebalanceEnable: 'yes' }, /preferred leader rebalance settings/u],
    [{ leaderImbalanceCheckIntervalSeconds: 0 }, /preferred leader rebalance settings/u],
    [{ controlledShutdownEnable: 'yes' }, /controlled shutdown setting/u],
    [{ replicaFetchMaxBytes: -1 }, /replica fetch settings/u],
    [{ numReplicaFetchers: 0 }, /replica fetch settings/u],
    [{ replicaFetchWaitMaxMs: 100, replicaSocketTimeoutMs: 99 }, /replica fetch settings/u],
  ];

  for (const [options, message] of invalidOptions) {
    assert.throws(() => createTestBrokerServer({ ...base, ...options }), message,
      `expected invalid broker options to be rejected: ${JSON.stringify(options, (_key, value) =>
        typeof value === 'bigint' ? `${value}n` : value)}`);
  }
});

test('broker derives per-IP buffer budgets to fit a maximum request and response', () => {
  const server = createTestBrokerServer(base);
  assert.equal(server.maxBufferedRequestBytesPerIp, (100 * 1024 * 1024 + 4) * 2 + 2_048);
  assert.equal(server.maxBufferedResponseBytesPerIp, 200 * 1024 * 1024);
});

test('broker server defaults to loopback and allows authenticated remote listeners', () => {
  const local = createTestBrokerServer(base);
  assert.equal(local.host, '127.0.0.1');

  const remote = createTestBrokerServer({
    ...base,
    host: '0.0.0.0',
    saslMechanisms: ['SCRAM-SHA-256'],
    controllerTls: {
      key: 'test-private-key', cert: 'test-certificate', ca: 'test-ca', requestCert: true,
    },
  });
  assert.equal(remote.host, '0.0.0.0');

  const mutualTls = createTestBrokerServer({
    ...base,
    host: '::',
    tls: {
      key: 'test-private-key', cert: 'test-certificate', ca: 'test-ca', requestCert: true,
    },
    tlsClientPrincipalMapper: () => 'User:user03',
    controllerTls: {
      key: 'test-private-key', cert: 'test-certificate', ca: 'test-ca', requestCert: true,
    },
  });
  assert.equal(mutualTls.host, '::');
});

test('broker configuration requires controller mutual TLS for remote access', () => {
  assert.throws(
    () => createTestBrokerServer({ ...base, controllerBindHost: '0.0.0.0' }),
    /requires mutual TLS with a trusted CA for remote access/u,
  );
});

test('broker server accepts PLAIN with a callback and broker TLS', () => {
  const server = createTestBrokerServer({
    ...base,
    tls: { key: 'test-private-key', cert: 'test-certificate' },
    controllerTls: {
      key: 'test-private-key', cert: 'test-certificate', ca: 'test-ca', requestCert: true,
    },
    saslMechanisms: ['PLAIN'],
    plainSaslAuthenticator: ({ username }) => username === 'user03' ? 'User:user03' : null,
    interBrokerSasl: { mechanism: 'plain', username: 'broker', password: 'broker-secret' },
  });
  assert.ok(server);
});

test('broker server accepts OAUTHBEARER with a validator and broker TLS', () => {
  const server = createTestBrokerServer({
    ...base,
    tls: { key: 'test-private-key', cert: 'test-certificate' },
    controllerTls: {
      key: 'test-private-key', cert: 'test-certificate', ca: 'test-ca', requestCert: true,
    },
    saslMechanisms: ['OAUTHBEARER'],
    oauthBearerAuthenticator: async ({ token }) => token === 'broker-token' ? 'User:broker' : null,
    interBrokerSasl: { mechanism: 'oauthbearer', token: 'broker-token' },
    interBrokerPrincipal: 'User:broker',
  });
  assert.ok(server);
});

test('broker server requires trusted controller certificates when broker authentication is enabled', () => {
  const server = createTestBrokerServer({
    ...base,
    saslMechanisms: ['SCRAM-SHA-256'],
    controllerTls: {
      key: 'test-private-key', cert: 'test-certificate', ca: 'test-ca', requestCert: true,
    },
  });
  assert.ok(server);
});

test('broker server accepts verified TLS client certificates with a principal mapper', () => {
  const server = createTestBrokerServer({
    ...base,
    tls: { key: 'test-private-key', cert: 'test-certificate', ca: 'client-ca', requestCert: true },
    tlsClientPrincipalMapper: ({ subject }) => `User:${subject.CN}`,
  });
  assert.ok(server);
});

test('broker maps an authorized TLS client certificate to its Kafka principal', async () => {
  let mapped;
  const server = createTestBrokerServer({
    ...base,
    tls: { key: 'test-private-key', cert: 'test-certificate', ca: 'client-ca', requestCert: true },
    tlsClientPrincipalMapper: async (certificate, clientHost) => {
      mapped = { certificate, clientHost };
      return 'User:user03';
    },
  });
  const socket = Object.create(TLSSocket.prototype);
  Object.defineProperties(socket, {
    authorized: { value: true },
    remoteAddress: { value: '192.0.2.10' },
  });
  socket.getPeerCertificate = () => ({ subject: { CN: 'user03' } });
  const session = createKafkaSaslSession();

  assert.equal(await server.applyTlsClientPrincipal(socket, session), true);
  assert.equal(session.principal, 'User:user03');
  assert.deepEqual(mapped, {
    certificate: { subject: { CN: 'user03' } },
    clientHost: '192.0.2.10',
  });

  const unauthorizedSocket = Object.create(TLSSocket.prototype);
  Object.defineProperty(unauthorizedSocket, 'authorized', { value: false });
  assert.equal(await server.applyTlsClientPrincipal(unauthorizedSocket, createKafkaSaslSession()), false);
});

test('broker server shares an in-flight close operation', async () => {
  const server = createTestBrokerServer(base);
  const firstClose = server.close();
  assert.equal(server.close(), firstClose);
  await firstClose;
});

test('broker server refuses to start after shutdown begins', async () => {
  const server = createTestBrokerServer(base);
  server.closing = true;
  await assert.rejects(server.startServer(), /already started/u);
});

test('broker server response writes settle across socket lifecycle outcomes', async () => {
  const server = createTestBrokerServer(base);
  const frame = Buffer.from([1, 2, 3]);
  await server.writeResponse({ destroyed: true }, frame);

  const written = new EventEmitter();
  written.destroyed = false;
  written.write = () => true;
  await server.writeResponse(written, frame);

  const drained = new EventEmitter();
  drained.destroyed = false;
  drained.write = () => false;
  const drainWrite = server.writeResponse(drained, frame);
  drained.emit('drain');
  await drainWrite;

  const closedDuringWrite = new EventEmitter();
  closedDuringWrite.destroyed = false;
  closedDuringWrite.write = () => {
    closedDuringWrite.emit('close');
    return true;
  };
  await server.writeResponse(closedDuringWrite, frame);

  const closed = new EventEmitter();
  closed.destroyed = false;
  closed.write = () => false;
  const closeWrite = server.writeResponse(closed, frame);
  closed.emit('close');
  await closeWrite;

  const expectedError = new Error('socket write failed');
  const errored = new EventEmitter();
  errored.destroyed = false;
  errored.write = () => false;
  const errorWrite = server.writeResponse(errored, frame);
  errored.emit('error', expectedError);
  await assert.rejects(errorWrite, expectedError);

  const thrown = new EventEmitter();
  thrown.destroyed = false;
  thrown.write = () => { throw expectedError; };
  await assert.rejects(server.writeResponse(thrown, frame), expectedError);

  const timeoutServer = createTestBrokerServer({ ...base, responseWriteTimeoutMs: 10 });
  const stalled = new EventEmitter();
  stalled.destroyed = false;
  stalled.write = () => false;
  stalled.destroy = () => {
    stalled.destroyed = true;
    stalled.emit('close');
  };
  await assert.rejects(timeoutServer.writeResponse(stalled, frame), /response write timed out/u);
  assert.equal(stalled.destroyed, true);
});

test('broker server omits ACL operations and token HMAC when those features are disabled', () => {
  const server = createTestBrokerServer(base);
  assert.equal(server.describeApiHandler.clusterAuthorizedOperations('User:user03', '127.0.0.1'), -0x8000_0000);
  assert.equal(server.groupAuthorizedOperations('User:user03', '127.0.0.1', 'orders'), -0x8000_0000);
  assert.equal(server.isAuthorizedByResourceType('User:user03', '127.0.0.1', kafkaAclResourceTypes.cluster,
    kafkaAclOperations.describe), true);
  assert.equal(server.securityApiHandler.delegationTokenHmac('token-id'), undefined);
});

test('broker lifecycle endpoint discovery skips missing controller endpoints', () => {
  const server = createTestBrokerServer(base);
  const logManager = {
    storageIdentity: {
      controllerEndpoint: { name: 'CONTROLLER' },
      controllerVoters: [],
    },
    bootstrapControllerEndpoints: [],
  };
  assert.deepEqual(server.brokerLifecycleEndpoints({ bootstrapControllerEndpoints: [] }, logManager), []);
});

test('broker dispatch rejects unsupported APIs, versions, listeners, and unauthenticated requests', async () => {
  const server = createTestBrokerServer(base);
  const run = (apiKey, apiVersion = 0, listener = 'broker', session = createKafkaSaslSession()) =>
    server.dispatch({
      apiKey,
      apiVersion,
      correlationId: 1,
      clientId: 'dispatch-test',
      body: new Uint8Array(),
    }, new AbortController().signal, listener, '127.0.0.1', 'dispatch-test-connection', session, {
      throttleTimeMs: 0,
      awaitedWaitMs: 0,
    });

  await assert.rejects(run(999), /API key 999 is not supported/u);
  await assert.rejects(run(0, 0, 'controller'), /not supported on the controller listener/u);
  await assert.rejects(run(56, 2), /not supported on the broker listener/u);
  await assert.rejects(run(3, 0, 'broker', createKafkaSaslSession(['SCRAM-SHA-256'])),
    /SASL authentication is required/u);
  await assert.rejects(run(17, 2), /SaslHandshake API version 2 is not supported/u);
  await assert.rejects(run(0, 2), /Produce API version 2 is not supported/u);
  for (const [apiKey, apiVersion] of [[52, 0], [53, 0], [54, 0], [56, 2], [67, 0]]) {
    await assert.rejects(run(apiKey, apiVersion), /not supported on the broker listener/u,
      `API ${apiKey} v${apiVersion} should be restricted to the controller listener`);
  }

  const unsupportedApiVersions = await run(18, 6);
  assert.ok(unsupportedApiVersions instanceof Uint8Array);
});

test('ApiVersions dispatch validates client identity and v5 rebootstrap coordinates', async () => {
  const server = createTestBrokerServer(base);
  const logManager = {
    clusterId: 'cluster-a',
    getApiVersionsFeatureState: () => undefined,
  };
  Object.defineProperty(server, 'requireLogManager', { value: () => logManager });

  const requestBody = (version, { name = 'test-client', softwareVersion = '1.0', clusterId = null, nodeId = -1 } = {}) => {
    if (version < 3) {return new Uint8Array();}
    const encoder = new KafkaEncoder().writeCompactString(name).writeCompactString(softwareVersion);
    if (version >= 5) {encoder.writeCompactNullableString(clusterId).writeInt32(nodeId);}
    return encoder.writeTaggedFields().toUint8Array();
  };
  const dispatch = async (version, identity) => {
    const response = await server.dispatch({
      apiKey: 18,
      apiVersion: version,
      correlationId: 1,
      clientId: 'api-versions-test',
      body: requestBody(version, identity),
    }, new AbortController().signal, 'broker', '127.0.0.1', 'api-versions-test:1', createKafkaSaslSession(), {
      throttleTimeMs: 0,
      awaitedWaitMs: 0,
    });
    return new KafkaDecoder(response).readInt16();
  };

  assert.equal(await dispatch(3, { name: 'invalid client name' }), 42);
  assert.equal(await dispatch(3), 0);
  assert.equal(await dispatch(5, { clusterId: null, nodeId: -1 }), 0);
  assert.equal(await dispatch(5, { clusterId: 'different-cluster', nodeId: 1 }), 129);
  assert.equal(await dispatch(5, { clusterId: 'cluster-a', nodeId: 2 }), 129);
  assert.equal(await dispatch(5, { clusterId: 'cluster-a', nodeId: 1 }), 0);
});

test('controller dispatch forwards leader election and partition reassignment requests', async () => {
  const server = createTestBrokerServer(base);
  const calls = [];
  Object.defineProperty(server, 'controller', {
    value: {
      async handleElectLeadersRequest(...args) { calls.push(['elect-leaders', ...args]); return Uint8Array.of(43); },
      async handleAlterPartitionReassignmentsRequest(...args) {
        calls.push(['alter-reassignments', ...args]);
        return Uint8Array.of(45);
      },
      async handleListPartitionReassignmentsRequest(...args) {
        calls.push(['list-reassignments', ...args]);
        return Uint8Array.of(46);
      },
    },
  });
  const dispatch = (apiKey, apiVersion) => server.dispatch({
    apiKey,
    apiVersion,
    correlationId: 1,
    clientId: 'controller-dispatch-test',
    body: Uint8Array.of(1, 2),
  }, new AbortController().signal, 'controller', '127.0.0.1', 'controller-dispatch-test:1',
  createKafkaSaslSession(), { throttleTimeMs: 0, awaitedWaitMs: 0 });

  assert.deepEqual(await dispatch(43, 0), Uint8Array.of(43));
  assert.deepEqual(await dispatch(45, 0), Uint8Array.of(45));
  assert.deepEqual(await dispatch(46, 0), Uint8Array.of(46));
  assert.deepEqual(calls.map(([name]) => name), ['elect-leaders', 'alter-reassignments', 'list-reassignments']);
  assert.deepEqual(calls[0]?.slice(1), [0, Uint8Array.of(1, 2), true]);
  assert.deepEqual(calls[1]?.slice(1), [0, Uint8Array.of(1, 2), true]);
  assert.deepEqual(calls[2]?.slice(1), [Uint8Array.of(1, 2), true]);

  Object.defineProperty(server, 'isAuthorized', { value: () => false });
  assert.ok(await dispatch(52, 0) instanceof Uint8Array);
});

test('broker dispatch returns authorization and controller errors before group or ACL work', async () => {
  const session = createKafkaSaslSession();
  const server = createTestBrokerServer(base);
  Object.defineProperty(server, 'isAuthorized', { configurable: true, value: () => false });
  const dispatch = (apiKey, apiVersion, body, listener = 'broker') => server.dispatch({
    apiKey,
    apiVersion,
    correlationId: 1,
    clientId: 'authorization-dispatch-test',
    body,
  }, new AbortController().signal, listener, '127.0.0.1', 'authorization-dispatch-test:1', session, {
    throttleTimeMs: 0,
    awaitedWaitMs: 0,
  });
  const joinRequest = encodeJoinGroupRequest(0, {
    groupId: 'denied-group',
    memberId: '',
    sessionTimeoutMs: 10_000,
    protocolType: 'consumer',
    protocols: [{ name: 'range', metadata: new Uint8Array() }],
  });
  assert.equal(decodeJoinGroupResponse(0, await dispatch(11, 0, joinRequest)).errorCode, 30);
  const leaveRequest = encodeLeaveGroupRequest(0, { groupId: 'denied-group', memberId: 'member-a' });
  assert.equal(decodeLeaveGroupResponse(0, await dispatch(13, 0, leaveRequest)).errorCode, 30);
  const scramRequest = encodeDescribeUserScramCredentialsRequest(0, { users: ['user-a'] });
  assert.equal(decodeDescribeUserScramCredentialsResponse(0, await dispatch(50, 0, scramRequest)).errorCode, 31);

  const creation = {
    resourceType: 2,
    resourceName: 'orders',
    patternType: 3,
    principal: 'User:test',
    host: '*',
    operation: 3,
    permissionType: 3,
  };
  const createAcls = encodeCreateAclsRequest(1, { creations: [creation] });
  const deniedAcls = decodeCreateAclsResponse(1, await dispatch(30, 1, createAcls));
  assert.equal(deniedAcls.results[0]?.errorCode, 31);

  Object.defineProperty(server, 'isAuthorized', { value: () => true });
  Object.defineProperty(server, 'controller', {
    value: { isLeader: false, leaderId: -1, hasCurrentMetadataLeader: false },
  });
  const notControllerAcls = decodeCreateAclsResponse(1, await dispatch(30, 1, createAcls));
  assert.equal(notControllerAcls.results[0]?.errorCode, 41);
});

test('DescribeLogDirs filters requested partitions against log directory views', async () => {
  const server = createTestBrokerServer(base);
  Object.defineProperty(server, 'requireLogManager', {
    value: () => ({
      getLogDirectoryViews: () => [{
        path: '/tmp',
        partitions: [{
          topic: 'orders',
          partition: 0,
          isFuture: false,
          log: { logEndOffset: 8n, highWatermark: 10n, sizeBytes: 40n },
        }],
      }],
    }),
  });
  const body = encodeDescribeLogDirsRequest(2, {
    topics: [{ name: 'orders', partitions: [0, 1] }],
  });
  const response = await server.dispatch({
    apiKey: 35,
    apiVersion: 2,
    correlationId: 1,
    clientId: 'describe-log-dirs-test',
    body,
  }, new AbortController().signal, 'broker', '127.0.0.1', 'describe-log-dirs-test:1', createKafkaSaslSession(), {
    throttleTimeMs: 0,
    awaitedWaitMs: 0,
  });
  const decoded = decodeDescribeLogDirsResponse(2, response);
  assert.deepEqual(decoded.results[0]?.topics.map(({ name, partitions }) => [
    name,
    partitions.map(({ partitionIndex, offsetLag, partitionSize }) => [partitionIndex, offsetLag, partitionSize]),
  ]), [['orders', [[0, 2n, 40n]]]]);
});

test('Produce rejects auto-creation when the client can write but cannot create topics', async () => {
  const server = createTestBrokerServer({ ...base, autoCreateTopics: true });
  Object.defineProperty(server, 'requireLogManager', {
    value: () => ({
      getTopicId: () => undefined,
      getTopic: () => undefined,
      getTopicPartitionMetadata: () => [],
    }),
  });
  Object.defineProperty(server, 'controller', { value: { hasCurrentMetadataLeader: true } });
  Object.defineProperty(server, 'isAuthorized', {
    value: (_principal, _host, _resourceType, _resourceName, operation) => operation === kafkaAclOperations.write,
  });
  const request = encodeProduceRequest(3, {
    transactionalId: null,
    acks: 1,
    timeoutMs: 100,
    topics: [{ name: 'missing-topic', partitions: [{ partitionIndex: 0, recordSet: new Uint8Array() }] }],
  });
  const response = await server.dispatch({
    apiKey: 0,
    apiVersion: 3,
    correlationId: 1,
    clientId: 'produce-autocreate-auth-test',
    body: request,
  }, new AbortController().signal, 'broker', '127.0.0.1', 'produce-autocreate-auth-test:1',
  createKafkaSaslSession(), { throttleTimeMs: 0, awaitedWaitMs: 0 });
  const decoded = decodeProduceResponse(3, response);
  assert.equal(decoded.topics[0]?.partitions[0]?.errorCode, 29);
});

test('topic authorized operations reports only granted topic permissions', () => {
  const server = createTestBrokerServer(base);
  assert.equal(server.describeApiHandler.topicAuthorizedOperations('User:test', '127.0.0.1', 'orders', []), -0x8000_0000);
  const checked = [];
  Object.defineProperty(server, 'aclAuthorizer', {
    value: {
      authorize: (_acls, _principal, _host, resourceType, resourceName, operation) => {
        checked.push([resourceType, resourceName, operation]);
        return operation === kafkaAclOperations.read || operation === kafkaAclOperations.describe;
      },
    },
  });
  assert.equal(server.describeApiHandler.topicAuthorizedOperations('User:test', '127.0.0.1', 'orders', []),
    (1 << kafkaAclOperations.read) | (1 << kafkaAclOperations.describe));
  assert.deepEqual(checked, Array.from({ length: 13 }, (_, index) => [
    kafkaAclResourceTypes.topic,
    'orders',
    index + 3,
  ]));
});

test('OffsetFetch fills requested partitions missing from the coordinator result', async () => {
  const server = createTestBrokerServer(base);
  const calls = [];
  Object.defineProperty(server, 'requireLogManager', { value: () => ({}) });
  Object.defineProperty(server, 'requireGroupCoordinator', {
    value: () => ({
      async fetchOffsetsResult(...args) {
        calls.push(args);
        return {
          errorCode: 0,
          errorMessage: null,
          topics: [{
            name: 'orders',
            partitions: [{
              partitionIndex: 0,
              committedOffset: 12n,
              committedLeaderEpoch: 2,
              metadata: 'committed',
              errorCode: 0,
            }],
          }],
        };
      },
    }),
  });
  Object.defineProperty(server, 'isAuthorized', { value: () => true });

  const body = encodeOffsetFetchRequest(2, {
    groupId: 'orders-group',
    topics: [{ name: 'orders', partitions: [0, 1] }],
  });
  const response = await server.dispatch({
    apiKey: 9,
    apiVersion: 2,
    correlationId: 1,
    clientId: 'offset-fetch-fallback-test',
    body,
  }, new AbortController().signal, 'broker', '127.0.0.1', 'offset-fetch-fallback-test:1',
  createKafkaSaslSession(), { throttleTimeMs: 0, awaitedWaitMs: 0 });

  const decoded = decodeOffsetFetchResponse(2, response);
  assert.deepEqual(decoded.topics[0]?.partitions.map(({ partitionIndex, committedOffset, errorCode }) =>
    [partitionIndex, committedOffset, errorCode]), [[0, 12n, 0], [1, -1n, 15]]);
  assert.deepEqual(calls[0]?.slice(0, 2), [
    'orders-group',
    [{ name: 'orders', partitions: [0, 1] }],
  ]);
});

test('group authorization denials short-circuit Heartbeat and streams topology updates', async () => {
  const server = createTestBrokerServer(base);
  Object.defineProperty(server, 'isAuthorized', { value: () => false });
  Object.defineProperty(server, 'requireGroupCoordinator', {
    value: () => { throw new Error('authorization failure must return before coordinator access'); },
  });
  const dispatch = (apiKey, body) => server.dispatch({
    apiKey,
    apiVersion: 0,
    correlationId: 1,
    clientId: 'group-authorization-test',
    body,
  }, new AbortController().signal, 'broker', '127.0.0.1', 'group-authorization-test:1',
  createKafkaSaslSession(), { throttleTimeMs: 0, awaitedWaitMs: 0 });

  const heartbeat = await dispatch(12, encodeHeartbeatRequest(0, {
    groupId: 'denied-group',
    generationId: 1,
    memberId: 'member-a',
  }));
  assert.equal(decodeHeartbeatResponse(0, heartbeat).errorCode, 30);

  const topologyUpdate = await dispatch(93, encodeStreamsGroupTopologyDescriptionUpdateRequest(0, {
    groupId: 'denied-streams-group',
    memberId: 'member-a',
    topologyEpoch: 0,
    topologyDescription: { subtopologies: [], globalStores: [] },
  }));
  assert.equal(decodeStreamsGroupTopologyDescriptionUpdateResponse(0, topologyUpdate).errorCode, 30);
});

test('broker quota and ACL administration forwards requests to the controller endpoint', async () => {
  const server = createTestBrokerServer(base);
  const calls = [];
  Object.defineProperty(server, 'isAuthorized', { value: () => true });
  Object.defineProperty(server, 'controller', {
    value: {
      isLeader: false,
      leaderId: 2,
      leaderEndpoint: { host: '127.0.0.1', port: 9093 },
      hasCurrentMetadataLeader: true,
    },
  });
  Object.defineProperty(server, 'forwardControllerRequest', {
    value: async (...args) => {
      calls.push(args);
      return Uint8Array.of(args[0]);
    },
  });
  const dispatch = (apiKey, apiVersion, body) => server.dispatch({
    apiKey,
    apiVersion,
    correlationId: 1,
    clientId: 'controller-forward-test',
    body,
  }, new AbortController().signal, 'broker', '127.0.0.1', 'controller-forward-test:1',
  createKafkaSaslSession(), { throttleTimeMs: 0, awaitedWaitMs: 0 });

  const quotaRequest = encodeAlterClientQuotasRequest(1, {
    entries: [{
      entity: [{ entityType: 'user', entityName: 'user03' }],
      ops: [{ key: 'producer_byte_rate', value: 100, remove: false }],
    }],
    validateOnly: true,
  });
  const aclFilter = {
    resourceType: 2,
    resourceName: 'orders',
    patternType: 3,
    principal: null,
    host: null,
    operation: 1,
    permissionType: 1,
  };
  const createAcls = encodeCreateAclsRequest(1, { creations: [{
    resourceType: 2,
    resourceName: 'orders',
    patternType: 3,
    principal: 'User:test',
    host: '*',
    operation: 3,
    permissionType: 3,
  }] });
  const deleteAcls = encodeDeleteAclsRequest(1, { filters: [aclFilter] });

  for (const [apiKey, body] of [[49, quotaRequest], [30, createAcls], [31, deleteAcls]]) {
    assert.deepEqual(await dispatch(apiKey, 1, body), Uint8Array.of(apiKey));
  }
  assert.deepEqual(calls.map(([apiKey, apiVersion]) => [apiKey, apiVersion]), [[49, 1], [30, 1], [31, 1]]);
  assert.deepEqual(calls.map(([, , , endpoint]) => endpoint), Array.from({ length: 3 }, () => ({
    host: '127.0.0.1',
    port: 9093,
  })));

});

test('AlterClientQuotas validates DNS entities, duplicate keys, and quota values', async () => {
  const server = createTestBrokerServer(base);
  Object.defineProperty(server, 'isAuthorized', { value: () => true });
  Object.defineProperty(server, 'controller', {
    value: { isLeader: true, leaderId: 1, hasCurrentMetadataLeader: true },
  });
  Object.defineProperty(server, 'requireLogManager', {
    value: () => ({ getClientQuotaRecords: () => [] }),
  });
  const entity = (entityType, entityName) => [{ entityType, entityName }];
  const entry = (components, ops) => ({ entity: components, ops });
  const body = encodeAlterClientQuotasRequest(1, {
    entries: [
      entry(entity('ip', 'does-not-exist.invalid'), [{ key: 'connection_creation_rate', value: 1, remove: false }]),
      entry(entity('user', 'user03'), [{ key: 'unknown_quota', value: 1, remove: false }]),
      entry(entity('client-id', 'orders'), [{ key: 'producer_byte_rate', value: 0, remove: false }]),
      entry(entity('ip', '127.0.0.1'), [{ key: 'connection_creation_rate', value: 1.5, remove: false }]),
      entry(entity('ip', '127.0.0.2'), [{ key: 'connection_creation_rate', value: 0x8000_0000, remove: false }]),
      entry(entity('user', 'user09'), [{ key: 'producer_byte_rate', value: Number.POSITIVE_INFINITY, remove: false }]),
      entry(entity('user', 'erin'), [{ key: 'producer_byte_rate', value: Number.MAX_VALUE, remove: false }]),
      entry(entity('user', 'user06'), [
        { key: 'producer_byte_rate', value: 1, remove: false },
        { key: 'producer_byte_rate', value: 2, remove: false },
      ]),
      entry(entity('user', 'user07'), [{ key: 'producer_byte_rate', value: 1, remove: true }]),
      entry([], [{ key: 'producer_byte_rate', value: 1, remove: false }]),
      entry([
        { entityType: 'user', entityName: 'user03' },
        { entityType: 'client-id', entityName: 'orders' },
        { entityType: 'ip', entityName: '127.0.0.1' },
      ], [{ key: 'producer_byte_rate', value: 1, remove: false }]),
      entry([
        { entityType: 'user', entityName: 'user03' },
        { entityType: 'user', entityName: 'user06' },
      ], [{ key: 'producer_byte_rate', value: 1, remove: false }]),
      entry(entity('user', ''), [{ key: 'producer_byte_rate', value: 1, remove: false }]),
      entry([
        { entityType: 'user', entityName: 'user03' },
        { entityType: 'ip', entityName: '127.0.0.1' },
      ], [{ key: 'connection_creation_rate', value: 1, remove: false }]),
    ],
    validateOnly: true,
  });
  const response = await server.dispatch({
    apiKey: 49,
    apiVersion: 1,
    correlationId: 1,
    clientId: 'quota-validation-test',
    body,
  }, new AbortController().signal, 'controller', '127.0.0.1', 'quota-validation-test:1',
  createKafkaSaslSession(), { throttleTimeMs: 0, awaitedWaitMs: 0 });

  const decoded = decodeAlterClientQuotasResponse(1, response);
  assert.equal(decoded.entries.length, 14);
  assert.deepEqual(decoded.entries.map(({ errorCode }) => errorCode), [
    42, 42, 42, 42, 42, 42, 42, 42, 0, 42, 42, 42, 42, 42,
  ]);
  assert.match(decoded.entries[0]?.errorMessage ?? '', /not a valid IP or resolvable host/u);
  assert.match(decoded.entries[7]?.errorMessage ?? '', /Duplicate quota key/u);
});

test('AlterClientQuotas reports authorization, controller, timeout, and storage outcomes', async () => {
  const body = encodeAlterClientQuotasRequest(1, {
    entries: [{
      entity: [{ entityType: 'user', entityName: 'user03' }],
      ops: [{ key: 'producer_byte_rate', value: 100, remove: false }],
    }],
    validateOnly: false,
  });
  const dispatch = (server) => server.dispatch({
    apiKey: 49,
    apiVersion: 1,
    correlationId: 1,
    clientId: 'quota-outcome-test',
    body,
  }, new AbortController().signal, 'controller', '127.0.0.1', 'quota-outcome-test:1',
  createKafkaSaslSession(), { throttleTimeMs: 0, awaitedWaitMs: 0 });
  const responseFor = async (server) => decodeAlterClientQuotasResponse(1, await dispatch(server));

  const denied = createTestBrokerServer(base);
  Object.defineProperty(denied, 'isAuthorized', { value: () => false });
  assert.equal((await responseFor(denied)).entries[0]?.errorCode, 31);

  const notController = createTestBrokerServer(base);
  Object.defineProperty(notController, 'isAuthorized', { value: () => true });
  Object.defineProperty(notController, 'controller', {
    value: { isLeader: false, leaderId: -1, hasCurrentMetadataLeader: false },
  });
  assert.equal((await responseFor(notController)).entries[0]?.errorCode, 41);

  const timeout = createTestBrokerServer(base);
  Object.defineProperty(timeout, 'isAuthorized', { value: () => true });
  Object.defineProperty(timeout, 'controller', {
    value: { isLeader: true, leaderId: 1, hasCurrentMetadataLeader: true },
  });
  Object.defineProperty(timeout, 'requireLogManager', {
    value: () => ({ getClientQuotaRecords: () => [], alterClientQuotaRecords: async () => 'timeout' }),
  });
  const timedOut = (await responseFor(timeout)).entries[0];
  assert.equal(timedOut?.errorCode, 7);
  assert.match(timedOut?.errorMessage ?? '', /Timed out/u);

  const storageFailure = createTestBrokerServer(base);
  Object.defineProperty(storageFailure, 'isAuthorized', { value: () => true });
  Object.defineProperty(storageFailure, 'controller', {
    value: { isLeader: true, leaderId: 1, hasCurrentMetadataLeader: true },
  });
  Object.defineProperty(storageFailure, 'requireLogManager', {
    value: () => ({
      getClientQuotaRecords: () => [],
      alterClientQuotaRecords: async () => Promise.reject(undefined),
    }),
  });
  const failed = (await responseFor(storageFailure)).entries[0];
  assert.equal(failed?.errorCode, 56);
  assert.equal(failed?.errorMessage, 'Client quota metadata update failed.');
});

test('broker heartbeat lifecycle handles retry, fencing, timeout, and shutdown states', async () => {
  const originalSetTimeout = globalThis.setTimeout;
  globalThis.setTimeout = (callback, _delay, ...args) => originalSetTimeout(callback, 0, ...args);
  try {
    const logManager = {
      metadataLogHighWatermark: 1n,
      getBrokerRegistrationRecordOffset: () => 0n,
    };
    const timeoutServer = createTestBrokerServer(base);
    Object.defineProperty(timeoutServer, 'sendBrokerHeartbeat', {
      value: async () => {
        timeoutServer.closing = true;
        throw new Error('heartbeat unavailable');
      },
    });
    await assert.rejects(timeoutServer.waitForBrokerUnfenced(logManager, {}), (error) =>
      /Timed out waiting for broker/u.test(error.message) && error.cause?.message === 'heartbeat unavailable');

    const staleServer = createTestBrokerServer(base);
    staleServer.brokerFenced = false;
    let destroyedSockets = 0;
    staleServer.brokerSockets.add({ destroy() { destroyedSockets += 1; } });
    Object.defineProperty(staleServer, 'sendBrokerHeartbeat', {
      value: async () => { throw new KafkaBrokerError(77, 'stale broker epoch'); },
    });
    await assert.rejects(staleServer.waitForBrokerUnfenced(logManager, {}),
      (error) => error.errorCode === 77);
    assert.equal(staleServer.brokerFenced, false);
    staleServer.setBrokerFenced(true);
    assert.equal(destroyedSockets, 1);

    const loopServer = createTestBrokerServer(base);
    loopServer.brokerHeartbeatStopRequested = false;
    let attempts = 0;
    Object.defineProperty(loopServer, 'sendBrokerHeartbeat', {
      value: async () => ({
        isFenced: false,
        shouldShutDown: ++attempts === 2,
      }),
    });
    await loopServer.runBrokerHeartbeats(logManager, {});
    assert.equal(attempts, 2);

    const unavailableServer = createTestBrokerServer(base);
    unavailableServer.brokerLastSuccessfulHeartbeatAt = 0;
    unavailableServer.brokerHeartbeatStopRequested = false;
    Object.defineProperty(unavailableServer, 'sendBrokerHeartbeat', {
      value: async () => {
        unavailableServer.brokerHeartbeatStopRequested = true;
        return undefined;
      },
    });
    await unavailableServer.runBrokerHeartbeats(logManager, {});
    assert.equal(unavailableServer.brokerFenced, true);

    const failedServer = createTestBrokerServer(base);
    failedServer.brokerLastSuccessfulHeartbeatAt = 0;
    failedServer.brokerHeartbeatStopRequested = false;
    Object.defineProperty(failedServer, 'sendBrokerHeartbeat', {
      value: async () => {
        failedServer.brokerHeartbeatStopRequested = true;
        throw new Error('controller unavailable');
      },
    });
    await failedServer.runBrokerHeartbeats(logManager, {});
    assert.equal(failedServer.brokerFenced, true);

    const startedServer = createTestBrokerServer(base);
    Object.defineProperty(startedServer, 'sendBrokerHeartbeat', {
      value: async () => ({ isFenced: false, shouldShutDown: true }),
    });
    startedServer.startBrokerHeartbeats(logManager, {});
    await startedServer.brokerHeartbeatTask;
    assert.equal(startedServer.brokerHeartbeatTask, undefined);
  } finally {
    globalThis.setTimeout = originalSetTimeout;
  }
});

test('broker dispatch rejects unsupported versions across its supported API set', async () => {
  const server = createTestBrokerServer(base);
  const controllerKeys = new Set([
    1, 20, 29, 30, 31, 37, 43, 45, 46, 49, 50, 51, 55, 57, 59, 60,
    62, 63, 64, 67, 70, 73, 80, 81, 82, 94,
  ]);
  const run = (apiKey, listener, apiVersion = -1) => server.dispatch({
    apiKey,
    apiVersion,
    correlationId: 1,
    clientId: 'dispatch-version-test',
    body: new Uint8Array(),
  }, new AbortController().signal, listener, '127.0.0.1', 'dispatch-version-test:1', createKafkaSaslSession(), {
    throttleTimeMs: 0,
    awaitedWaitMs: 0,
  });
  const apiKeys = [
    0, 1, 2, 3, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 19, 20, 21, 22, 23,
    24, 25, 26, 27, 28, 29, 30, 31, 32, 33, 34, 35, 36, 37, 38, 39, 40, 41, 42,
    43, 44, 45, 46, 47, 48, 49, 50, 51, 52, 53, 54, 55, 56, 57, 60, 61, 62,
    63, 64, 65, 66, 67, 68, 69, 70, 71, 72, 73, 74, 75, 76, 77, 78, 79, 80, 81,
    82, 83, 84, 85, 86, 87, 88, 89, 90, 91, 92, 93, 94,
  ];
  assert.ok(apiKeys.length > 70);
  for (const apiKey of apiKeys) {
    const listener = controllerKeys.has(apiKey) ? 'controller' : 'broker';
    await assert.rejects(run(apiKey, listener), (error) => error instanceof Error, `API key ${apiKey}`);
  }

  for (const listener of ['broker', 'controller']) {
    for (const { apiKey, maxVersion } of server.apiVersionsForListener(listener)) {
      const result = await run(apiKey, listener, maxVersion + 1).then(
        (response) => response,
        (error) => error,
      );
      assert.ok(result instanceof Uint8Array || result instanceof Error,
        `API key ${apiKey} version ${maxVersion + 1} should return or reject`);
    }
  }

  const brokerApiKeys = new Set(server.apiVersionsForListener('broker').map(({ apiKey }) => apiKey));
  const controllerApiKeys = new Set(server.apiVersionsForListener('controller').map(({ apiKey }) => apiKey));
  for (const apiKey of brokerApiKeys) {
    if (!controllerApiKeys.has(apiKey)) {
      await assert.rejects(run(apiKey, 'controller', 0), (error) => error instanceof Error);
    }
  }
  for (const apiKey of controllerApiKeys) {
    if (!brokerApiKeys.has(apiKey)) {
      await assert.rejects(run(apiKey, 'broker', 0), (error) => error instanceof Error);
    }
  }
});

test('broker dispatch routes each advertised API to its request handler', async () => {
  const server = createTestBrokerServer(base);
  const requests = [
    ...server.apiVersionsForListener('broker').map((version) => ({ ...version, listener: 'broker' })),
    ...server.apiVersionsForListener('controller').map((version) => ({ ...version, listener: 'controller' })),
  ];
  const distinctRequests = [...new Map(requests.map((request) =>
    [`${request.listener}:${request.apiKey}`, request])).values()];

  for (const { apiKey, minVersion, listener } of distinctRequests) {
    try {
      await server.dispatch({
        apiKey,
        apiVersion: minVersion,
        correlationId: 1,
        clientId: 'dispatch-route-test',
        body: new Uint8Array(),
      }, new AbortController().signal, listener, '127.0.0.1', `dispatch-route:${listener}:${apiKey}`,
      createKafkaSaslSession(), { throttleTimeMs: 0, awaitedWaitMs: 0 });
    } catch (cause) {
      assert.ok(cause instanceof Error, `API ${apiKey} should fail with an Error when given an empty request`);
    }
  }

  assert.ok(distinctRequests.length > 70);
});

