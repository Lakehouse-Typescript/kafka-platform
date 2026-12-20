import assert from 'node:assert/strict';
import test from 'node:test';
import { KafkaProtocolError } from '../dist/errors.js';
import {
  createKafkaBrokerServerSettings, validateKafkaBrokerAddress, validateKafkaRequestBudgets,
  validateKafkaResponseBudgets, validateKafkaStorageAndConnectionSettings,
  kafkaControllerRequiresMutualTls, validateKafkaBrokerHostAndDefaults, validateKafkaConnectionSettings,
  validateKafkaInterBrokerSettings, validateKafkaListenerSecurity,
} from '../dist/broker/server-settings.js';

const options = { logDirectory: '/tmp/kafka-settings-test', port: 0 };
const settings = createKafkaBrokerServerSettings(options);

test('broker listener configuration resolves addresses and rejects overlapping bindings', () => {
  const configured = createKafkaBrokerServerSettings({ ...options, host: '0.0.0.0',
    listeners: [{ name: ' internal ', port: 9092 }, { name: 'external', host: '127.0.0.2', port: 9094 }],
    controllerListeners: [{ name: 'controller', host: '::', port: 9093 }],
    interBrokerListenerName: 'INTERNAL',
  });
  assert.deepEqual(configured.brokerListeners.map(({ name, bindHost, advertisedHost, advertisedPort }) =>
    [name, bindHost, advertisedHost, advertisedPort]), [
    ['INTERNAL', '0.0.0.0', '127.0.0.1', 9092], ['EXTERNAL', '127.0.0.2', '127.0.0.2', 9094],
  ]);
  assert.equal(configured.controllerListeners[0].advertisedHost, '127.0.0.1');
  assert.equal(configured.brokers[0].port, 9092);
  const invalid = [
    [{ listeners: [] }, /between 1 and 64/u],
    [{ listeners: [{ name: 'bad name' }] }, /listener name.*invalid/u],
    [{ listeners: [{ name: 'one' }, { name: 'ONE' }] }, /listener names must be unique/u],
    [{ listeners: [{ name: 'one', advertisedHost: '0.0.0.0' }] }, /cannot advertise a wildcard host/u],
    [{ controllerListeners: [{ name: 'controller', advertisedHost: '::' }] }, /controller listener.*wildcard host/u],
    [{ controllerListeners: [{ name: 'broker' }] }, /broker and controller listener names must be unique/u],
    [{ interBrokerListenerName: 'missing' }, /not present in the broker listener list/u],
    [{ listeners: [{ name: 'one', port: -1 }] }, /invalid address/u],
    [{ listeners: [{ name: 'one', advertisedPort: 0 }] }, /invalid address/u],
    [{ listeners: [{ name: 'one', host: '0.0.0.0', port: 9092 },
      { name: 'two', host: '127.0.0.1', port: 9092 }] }, /cannot share the same bound port/u],
    [{ listeners: [{ name: 'one', port: 9092 }],
      controllerListeners: [{ name: 'controller', port: 9092 }] }, /cannot share the same bound port/u],
    [{ logDirectories: ['/tmp/kafka-settings-test/../kafka-settings-test'] }, /must not repeat a path/u],
    [{ logDirectories: [''] }, /non-empty paths/u],
  ];
  for (const [override, message] of invalid) {
    assert.throws(() => createKafkaBrokerServerSettings({ ...options, ...override }),
      (error) => error instanceof KafkaProtocolError && message.test(error.message), JSON.stringify(override));
  }
  const distinct = createKafkaBrokerServerSettings({ ...options, listeners: [
    { name: 'one', host: '127.0.0.1', port: 9092 }, { name: 'two', host: '127.0.0.2', port: 9092 },
  ] });
  assert.equal(distinct.brokerListeners.length, 2);
});

test('broker limits validate membership, budgets, retention and recovery settings', () => {
  const validators = [validateKafkaBrokerAddress, validateKafkaRequestBudgets,
    validateKafkaResponseBudgets, validateKafkaStorageAndConnectionSettings];
  for (const validate of validators) {assert.doesNotThrow(() => validate(options, settings));}
  const cases = [
    [validateKafkaBrokerAddress, { port: 65536 }, /broker port/u],
    [validateKafkaBrokerAddress, { nodeId: -1 }, /node ID/u],
    [validateKafkaBrokerAddress, { brokerRack: '' }, /broker rack/u],
    [validateKafkaBrokerAddress, { replicaSelector: 'other' }, /replica selector/u],
    [validateKafkaBrokerAddress, { defaultPartitions: 0 }, /default partition count/u],
    [validateKafkaBrokerAddress, { minInSyncReplicas: 0 }, /minimum in-sync/u],
    [validateKafkaBrokerAddress, { brokers: [] }, /membership must contain/u],
    [validateKafkaBrokerAddress, { brokers: [settings.brokers[0], settings.brokers[0]] }, /membership must contain/u],
    [validateKafkaBrokerAddress, { brokers: [{ nodeId: 1, host: '', port: 9092 }] }, /invalid node address/u],
    [validateKafkaBrokerAddress, { defaultReplicationFactor: 2 }, /default replication factor/u],
    [validateKafkaBrokerAddress, { offsetsTopicPartitions: 0 }, /offsets topic partition count/u],
    [validateKafkaBrokerAddress, { transactionStateTopicPartitions: 0 }, /transaction state topic partition count/u],
    [validateKafkaBrokerAddress, { offsetsTopicReplicationFactor: 2 }, /offsets topic replication factor/u],
    [validateKafkaRequestBudgets, { maxRequestBytes: 0 }, /request size limit/u],
    [validateKafkaRequestBudgets, { maxUnauthenticatedRequestBytes: settings.maxRequestBytes + 1 }, /unauthenticated request size limit/u],
    [validateKafkaRequestBudgets, { maxBufferedRequestBytes: 0 }, /aggregate buffered request limit/u],
    [validateKafkaRequestBudgets, { maxBufferedRequestBytesPerIp: settings.maxBufferedRequestBytes + 1 }, /per-IP buffered request limit/u],
    [validateKafkaResponseBudgets, { maxBufferedResponseBytes: 0 }, /aggregate buffered response limit/u],
    [validateKafkaResponseBudgets, { maxBufferedResponseBytesPerIp: settings.maxBufferedResponseBytes + 1 }, /per-IP buffered response limit/u],
    [validateKafkaResponseBudgets, { maxResponseBytes: 0 }, /response size limit/u],
    [validateKafkaResponseBudgets, { maxBatchBytes: 60 }, /record batch size limit/u],
    [validateKafkaResponseBudgets, { messageMaxBytes: -1 }, /message.max.bytes/u],
    [validateKafkaResponseBudgets, { maxDecompressedMessageBytes: 0 }, /max.decompressed.message.bytes/u],
    [validateKafkaStorageAndConnectionSettings, { maxConnections: -1 }, /connection limits/u],
    [validateKafkaStorageAndConnectionSettings, { logSegmentBytes: 1024 }, /log segment size/u],
    [validateKafkaStorageAndConnectionSettings, { logIndexIntervalBytes: -1 }, /log index interval/u],
    [validateKafkaStorageAndConnectionSettings, { logIndexSizeMaxBytes: 3 }, /log index size/u],
    [validateKafkaStorageAndConnectionSettings, { logRetentionMs: -2n }, /retention, and timestamp/u],
    [validateKafkaStorageAndConnectionSettings, { logMessageTimestampType: 'other' }, /retention, and timestamp/u],
    [validateKafkaStorageAndConnectionSettings, { logLocalRetentionMs: 10n, logRemoteCopyLagMs: 11n }, /remote copy lag/u],
    [validateKafkaStorageAndConnectionSettings, { shareCoordinatorWriteTimeoutMs: 0 }, /share-state snapshot/u],
    [validateKafkaStorageAndConnectionSettings, { groupShareDeliveryCountLimit: 1 }, /share-group fetch limits/u],
    [validateKafkaStorageAndConnectionSettings, { leaderImbalanceCheckIntervalSeconds: 0 }, /leader rebalance settings/u],
    [validateKafkaStorageAndConnectionSettings, { controlledShutdownEnable: null }, /controlled shutdown/u],
    [validateKafkaStorageAndConnectionSettings, { replicaSocketTimeoutMs: 1, replicaFetchWaitMaxMs: 2 }, /replica fetch settings/u],
  ];
  for (const [validate, override, message] of cases) {
    assert.throws(() => validate(options, { ...settings, ...override }),
      (error) => error instanceof KafkaProtocolError && message.test(error.message), JSON.stringify(override, (_, value) =>
        typeof value === 'bigint' ? String(value) : value));
  }
});

test('broker roles and listener protocols reject inconsistent settings', () => {
  for (const processRoles of [[], ['broker', 'broker'], ['unknown']]) {
    assert.throws(() => createKafkaBrokerServerSettings({ ...options, processRoles }), /process roles/u);
  }
  assert.deepEqual(createKafkaBrokerServerSettings({ ...options, processRoles: ['broker'] }).processRoles, ['broker']);
  assert.throws(() => createKafkaBrokerServerSettings({ ...options,
    controllerListeners: Array.from({ length: 65 }, (_, index) => ({ name: 'controller' + index })),
  }), /at most 64/u);
  assert.throws(() => createKafkaBrokerServerSettings({ ...options,
    listeners: [{ name: 'broker', securityProtocol: 'SSL' }],
  }), /does not match its TLS and SASL settings/u);
  assert.throws(() => createKafkaBrokerServerSettings({ ...options,
    listeners: [{ name: 'broker', securityProtocol: 'PLAINTEXT', saslMechanisms: ['PLAIN'] }],
  }), /does not match its TLS and SASL settings/u);
  assert.throws(() => validateKafkaBrokerHostAndDefaults({ ...options, logDirectory: '' }, settings),
    /log directory must not be empty/u);
  assert.throws(() => validateKafkaConnectionSettings({ ...options, groupInitialRebalanceDelayMs: -1 }, settings),
    /initial rebalance delay/u);
  assert.throws(() => validateKafkaConnectionSettings(options, { ...settings, connectionsMaxReauthMs: -1 }),
    /re-authentication lifetime/u);
  assert.throws(() => validateKafkaConnectionSettings(options, { ...settings, producerIdExpirationMs: 0 }),
    /producer ID expiration/u);
});

test('listener identity settings validate certificate requirements and controller roles', () => {
  const mapper = () => 'User:example';
  const brokerOnly = createKafkaBrokerServerSettings({ ...options, processRoles: ['broker'] });
  assert.equal(kafkaControllerRequiresMutualTls(options, brokerOnly), false);
  assert.equal(kafkaControllerRequiresMutualTls(options, settings), false);
  const remoteController = createKafkaBrokerServerSettings({ ...options,
    controllerListeners: [{ name: 'controller', host: '0.0.0.0' }],
  });
  assert.equal(kafkaControllerRequiresMutualTls(options, remoteController), true);
  assert.throws(() => validateKafkaListenerSecurity(options, remoteController), /requires mutual TLS/u);
  assert.throws(() => validateKafkaListenerSecurity({ ...options, tlsClientPrincipalMapper: mapper }, settings),
    /requires broker TLS with verified client certificates/u);
  assert.throws(() => validateKafkaListenerSecurity({ ...options, controllerTlsClientPrincipalMapper: mapper }, settings),
    /requires a trusted CA and verified client certificates/u);
  const tls = { requestCert: true, ca: 'test-ca', cert: 'test-cert', key: 'test-key' };
  const secure = createKafkaBrokerServerSettings({ ...options, tls, controllerTls: tls,
    tlsClientPrincipalMapper: mapper, controllerTlsClientPrincipalMapper: mapper,
  });
  assert.equal(kafkaControllerRequiresMutualTls(options, secure), true);
  assert.doesNotThrow(() => validateKafkaListenerSecurity({ ...options, tls, controllerTls: tls,
    tlsClientPrincipalMapper: mapper, controllerTlsClientPrincipalMapper: mapper }, secure));
  assert.throws(() => validateKafkaInterBrokerSettings({ ...options, interBrokerPrincipal: '' }, settings),
    /inter-broker principal/u);
  assert.throws(() => validateKafkaInterBrokerSettings({ ...options, controllerSasl: { mechanism: 'plain' } }, settings),
    /controller SASL must use a mechanism/u);
});
