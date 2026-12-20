import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import {
  alterConfigsApiResponse, describeConfigsApiResponse, incrementalAlterConfigsApiResponse,
} from '../dist/broker/config-api-handler.js';
import { KafkaBrokerLoggerManager } from '../dist/broker/runtime-logger-manager.js';
import {
  decodeAlterConfigsResponse, decodeDescribeConfigsResponse, decodeIncrementalAlterConfigsResponse,
  encodeAlterConfigsRequest, encodeDescribeConfigsRequest, encodeIncrementalAlterConfigsRequest,
} from '../dist/protocol/configs.js';
import { KafkaLogManager } from '../dist/storage/log-manager.js';
import { KafkaFileSystemRemoteLogStorage } from '../dist/storage/remote-log-storage.js';
import { formatKafkaStorage } from '../dist/storage/storage-format.js';

async function fixture(t, remoteStorage = false) {
  const root = await mkdtemp(join(tmpdir(), 'kafka-dynamic-config-'));
  const logDirectory = join(root, 'store');
  await formatKafkaStorage({ logDirectory, clusterId: 'AQEBAQEBAQEBAQEBAQEBAQ', nodeId: 1 });
  const storage = remoteStorage ? await KafkaFileSystemRemoteLogStorage.open({ rootDirectory: join(root, 'remote') }) : undefined;
  const logs = await KafkaLogManager.open({
    logDirectory, nodeId: 1, maxBatchBytes: 1_000_000, defaultPartitions: 1, logRetentionCheckIntervalMs: 60_000,
    ...(storage ? { remoteLogStorageProvider: storage } : {}),
  });
  t.after(async () => {await logs.close(); await storage?.close(); await rm(root, { recursive: true, force: true });});
  const context = {
    clusterResourceName: 'cluster', brokerNodeId: 1, streamsGroupAssignorNames: ['sticky', 'custom'],
    streamsGroupMaxStandbyReplicas: 2, brokerLoggerManager: new KafkaBrokerLoggerManager(),
    errors: { invalidRequest: 42, invalidTopic: 17, unknownTopicOrPartition: 3, notController: 41,
      brokerNotAvailable: 8, invalidConfig: 40, kafkaStorageError: 56, requestTimedOut: 7,
      clusterAuthorizationFailed: 31, topicAuthorizationFailed: 29, groupAuthorizationFailed: 30 },
    broker: { nodeId: 1, groupStreamsAssignorNames: ['sticky'], groupStreamsNumStandbyReplicas: 0,
      groupStreamsRackAwareAssignmentTags: [] },
    logManager: logs, requireLogManager: () => logs, requireControllerIsLeader: () => true,
    isAuthorized: () => true, isValidTopicName: (name) => /^[a-zA-Z0-9._-]+$/u.test(name) && name !== '.' && name !== '..',
  };
  const alter = async (resources, validateOnly = false) => decodeAlterConfigsResponse(2,
    await alterConfigsApiResponse(context, 2, encodeAlterConfigsRequest(2, { resources, validateOnly }), 'User:test', 'localhost'));
  const incremental = async (resources, validateOnly = false) => decodeIncrementalAlterConfigsResponse(1,
    await incrementalAlterConfigsApiResponse(context, 1,
      encodeIncrementalAlterConfigsRequest(1, { resources, validateOnly }), 'User:test', 'localhost'));
  const describe = (resources) => decodeDescribeConfigsResponse(4, describeConfigsApiResponse(context, 4,
    encodeDescribeConfigsRequest(4, { resources, includeSynonyms: true, includeDocumentation: true }), 'User:test', 'localhost'));
  return { context, logs, alter, incremental, describe };
}

const resource = (resourceType, resourceName, configs) => ({ resourceType, resourceName, configs });
const set = (name, value) => ({ name, value, operation: 0 });
const remove = (name) => ({ name, value: null, operation: 1 });

test('broker logger updates validate each resource before applying changes', async (t) => {
  const { context, incremental } = await fixture(t);
  const logger = resource(8, '1', [set('kafka.server', 'DEBUG')]);
  const result = await incremental([
    logger, logger,
    resource(8, '1', [set('kafka.server', 'DEBUG'), set('kafka.server', 'INFO')]),
    resource(8, '1', [set('kafka.server', null)]),
    resource(8, 'invalid', []), resource(8, '2', []),
  ]);
  assert.deepEqual(result.responses.map(({ errorCode }) => errorCode), [42, 42, 42, 42, 42, 42]);
  const duplicate = await incremental([resource(8, '1', [set('kafka.server', 'DEBUG'), set('kafka.server', 'INFO')])]);
  assert.match(duplicate.responses[0].errorMessage, /appears more than once/u);
  const missingValue = await incremental([resource(8, '1', [set('kafka.server', null)])]);
  assert.match(missingValue.responses[0].errorMessage, /requires a value/u);
  context.isAuthorized = () => false;
  assert.equal((await incremental([logger])).responses[0].errorCode, 31);
  assert.equal(context.brokerLoggerManager.isLevelEnabled('kafka.server', 'debug'), false);
});

test('broker and group configurations replace, validate and persist changes', async (t) => {
  const { logs, alter, incremental, describe } = await fixture(t);
  const initial = await alter([
    resource(4, '', [{ name: 'log.retention.ms', value: '60000' }, { name: 'message.max.bytes', value: '1000000' }]),
    resource(32, 'workers', [{ name: 'streams.assignor.name', value: 'custom' },
      { name: 'streams.num.standby.replicas', value: '2' }, { name: 'streams.rack.aware.assignment.tags', value: 'zone,rack' }]),
  ]);
  assert.deepEqual(initial.responses.map(({ errorCode }) => errorCode), [0, 0]);
  assert.equal(logs.getDynamicConfigs(4, '').get('log.retention.ms'), '60000');
  const described = describe([{ resourceType: 32, resourceName: 'workers', configurationKeys: null }]).results[0];
  assert.equal(described.configs.find(({ name }) => name === 'streams.assignor.name').value, 'custom');
  assert.ok(described.configs.find(({ name }) => name === 'streams.num.standby.replicas').documentation);
  const preview = await incremental([resource(32, 'workers', [set('streams.num.standby.replicas', '1')])], true);
  assert.equal(preview.responses[0].errorCode, 0);
  assert.equal(logs.getDynamicConfigs(32, 'workers').get('streams.num.standby.replicas'), '2');
  const updated = await incremental([
    resource(4, '', [remove('message.max.bytes'), set('log.retention.ms', '120000')]),
    resource(32, 'workers', [remove('streams.rack.aware.assignment.tags'), set('errors.deadletterqueue.topic.name', 'dlq.orders')]),
  ]);
  assert.deepEqual(updated.responses.map(({ errorCode }) => errorCode), [0, 0]);
  assert.equal(logs.getDynamicConfigs(4, '').has('message.max.bytes'), false);
  assert.equal(logs.getDynamicConfigs(32, 'workers').get('errors.deadletterqueue.topic.name'), 'dlq.orders');
  assert.equal((await alter([resource(32, 'workers', [])])).responses[0].errorCode, 0);
  assert.equal(logs.getDynamicConfigs(32, 'workers').size, 0);
});

test('broker defaults validate effective remote topic configurations and overrides', async (t) => {
  const { logs, incremental } = await fixture(t, true);
  await logs.createTopicIfAbsent('__consumer_offsets', 1, 1000);
  await logs.createTopicIfAbsent('archive', 1, 1000, 1, undefined, new Map([
    ['remote.storage.enable', 'true'], ['local.retention.ms', '50'],
  ]));
  const change = (name, value, broker = '', validateOnly = false) =>
    incremental([resource(4, broker, [set(name, value)])], validateOnly).then(({ responses }) => responses[0]);
  const invalid = await change('log.retention.ms', '40', '', true);
  assert.equal(invalid.errorCode, 40);
  assert.match(invalid.errorMessage, /archive.*local.retention.ms/u);
  assert.equal(logs.getDynamicConfigs(4, '').has('log.retention.ms'), false);
  const compact = await change('log.cleanup.policy', 'compact', '', true);
  assert.equal(compact.errorCode, 40);
  assert.match(compact.errorMessage, /archive.*compacted/u);
  assert.equal((await change('log.retention.ms', '60', '1')).errorCode, 0);
  assert.equal((await change('log.retention.ms', '40')).errorCode, 0);
  assert.equal(logs.getTopicDefaultConfigValues('archive').get('retention.ms'), '60');
  assert.equal((await incremental([resource(4, '1', [remove('log.retention.ms')])], true)).responses[0].errorCode, 40);
});

test('dynamic config validation reports resource and value errors', async (t) => {
  const { context, logs, alter, incremental, describe } = await fixture(t);
  const cases = [
    [resource(32, '', []), 42], [resource(4, 'missing', []), 8], [resource(4, '2', []), 8],
    [resource(32, 'assignor', [set('streams.assignor.name', 'unknown')]), 40],
    [resource(32, 'standby', [set('streams.num.standby.replicas', '3')]), 40],
    [resource(32, 'tags', [set('streams.rack.aware.assignment.tags', 'zone,zone')]), 40],
    [resource(32, 'dlq', [set('errors.deadletterqueue.topic.name', 'orders')]), 40],
    [resource(32, 'boolean', [set('errors.deadletterqueue.copy.record.enable', 'yes')]), 40],
    [resource(4, '1', [set('compression.gzip.level', '1')]), 40],
    [resource(4, '', [set('log.retention.ms', 'invalid')]), 40],
    [resource(32, 'operation', [{ name: 'streams.assignor.name', operation: 2, value: 'sticky' }]), 40],
    [resource(32, 'null', [set('streams.assignor.name', null)]), 42],
    [resource(32, 'duplicate', [set('streams.assignor.name', 'sticky'), remove('streams.assignor.name')]), 42],
  ];
  for (const [entry, code] of cases) {
    assert.equal((await incremental([entry])).responses[0].errorCode, code, entry.resourceName);
  }
  assert.equal((await alter([resource(32, 'null', [{ name: 'streams.assignor.name', value: null }])])).responses[0].errorCode, 42);
  assert.deepEqual(describe([{ resourceType: 32, resourceName: '', configurationKeys: null }]).results.map(({ errorCode }) => errorCode), [42]);
  context.requireControllerIsLeader = () => false;
  assert.equal((await incremental([resource(32, 'workers', [])])).responses[0].errorCode, 41);
  context.requireControllerIsLeader = () => true;
  context.isAuthorized = () => false;
  assert.equal((await incremental([resource(32, 'workers', [])])).responses[0].errorCode, 30);
  context.isAuthorized = () => true;
  const original = logs.alterDynamicConfigs;
  try {
    logs.alterDynamicConfigs = async () => 'timeout';
    assert.equal((await incremental([resource(32, 'workers', [])])).responses[0].errorCode, 7);
    logs.alterDynamicConfigs = async () => {throw new Error('storage unavailable');};
    assert.equal((await alter([resource(32, 'workers', [])])).responses[0].errorCode, 56);
  } finally {logs.alterDynamicConfigs = original;}
});

test('broker config changes preserve unrelated topic defaults and reject unknown names', async (t) => {
  const { logs, incremental, alter } = await fixture(t);
  await logs.createTopicIfAbsent('orders', 1, 100);
  const retention = resource(4, '', [set('log.retention.ms', '60000')]);
  assert.equal((await incremental([retention])).responses[0].errorCode, 0);
  const unrelated = resource(4, '', [set('message.max.bytes', '900000')]);
  assert.equal((await incremental([unrelated])).responses[0].errorCode, 0);
  assert.equal(logs.getDynamicConfigs(4, '').get('log.retention.ms'), '60000');
  assert.equal(logs.getDynamicConfigs(4, '').get('message.max.bytes'), '900000');
  for (const update of [incremental, alter]) {
    const config = update === incremental ? set('unknown.config', 'value') : { name: 'unknown.config', value: 'value' };
    const result = (await update([resource(32, 'workers', [config])])).responses[0];
    assert.equal(result.errorCode, 40);
    assert.match(result.errorMessage, /unknown\.config.*not supported/u);
  }
  assert.equal(logs.getDynamicConfigs(32, 'workers').size, 0);
});

test('share reset policies and remote storage settings are validated before changes', async (t) => {
  const { logs, alter, incremental } = await fixture(t);
  const group = (value) => resource(32, 'share-workers', [set('share.auto.offset.reset', value)]);
  for (const value of ['none', 'by_duration:invalid', 'unknown']) {
    const response = (await incremental([group(value)])).responses[0];
    assert.equal(response.errorCode, 40);
    assert.match(response.errorMessage, /earliest, latest, or by_duration/u);
    assert.equal(logs.getDynamicConfigs(32, 'share-workers').has('share.auto.offset.reset'), false);
  }
  for (const value of ['earliest', 'latest', 'by_duration:PT5M']) {
    assert.equal((await incremental([group(value)])).responses[0].errorCode, 0);
    assert.equal(logs.getDynamicConfigs(32, 'share-workers').get('share.auto.offset.reset'), value);
  }

  await logs.createTopicIfAbsent('orders', 1, 100);
  const remote = resource(2, 'orders', [set('remote.storage.enable', 'true')]);
  for (const update of [alter, incremental]) {
    const response = (await update([remote])).responses[0];
    assert.equal(response.errorCode, 40);
    assert.match(response.errorMessage, /configured remote log storage provider/u);
    assert.equal(logs.getTopicConfigs('orders').has('remote.storage.enable'), false);
  }
});

test('full group config updates report timeouts and non-error storage failures', async (t) => {
  const { logs, alter, incremental } = await fixture(t);
  const group = resource(32, 'workers', [set('streams.assignor.name', 'sticky')]);
  const original = logs.alterDynamicConfigs;
  try {
    logs.alterDynamicConfigs = async () => 'timeout';
    assert.equal((await alter([group])).responses[0].errorCode, 7);
    logs.alterDynamicConfigs = async () => {throw 'unavailable';};
    for (const update of [alter, incremental]) {
      const response = (await update([group])).responses[0];
      assert.equal(response.errorCode, 56);
      assert.match(response.errorMessage, /dynamic configuration update failed/u);
    }
  } finally {logs.alterDynamicConfigs = original;}
  assert.equal(logs.getDynamicConfigs(32, 'workers').size, 0);
});

test('broker logger levels can be previewed, changed and reset', async (t) => {
  const { context, alter, incremental, describe } = await fixture(t);
  const logger = resource(8, '1', [set('kafka.server', 'DEBUG')]);
  assert.equal((await alter([logger])).responses[0].errorCode, 42);
  assert.equal((await incremental([logger], true)).responses[0].errorCode, 0);
  assert.equal(context.brokerLoggerManager.isLevelEnabled('kafka.server', 'debug'), false);
  assert.equal((await incremental([logger])).responses[0].errorCode, 0);
  assert.equal(context.brokerLoggerManager.isLevelEnabled('kafka.server.ReplicaManager', 'debug'), true);
  const result = describe([{ resourceType: 8, resourceName: '1', configurationKeys: ['kafka.server'] }]);
  assert.equal(result.results[0].configs[0].value, 'DEBUG');
  const descriptions = describe([
    { resourceType: 8, resourceName: 'bad', configurationKeys: null },
    { resourceType: 8, resourceName: '2', configurationKeys: null },
    { resourceType: 8, resourceName: '99999999999999999999', configurationKeys: null },
    { resourceType: 8, resourceName: '1', configurationKeys: ['missing', 'kafka.server'] },
  ]).results;
  assert.deepEqual(descriptions.map(({ errorCode }) => errorCode), [42, 42, 42, 0]);
  assert.deepEqual(descriptions[3].configs.map(({ name }) => name), ['kafka.server']);
  assert.equal((await incremental([resource(8, '1', [remove('kafka.server')])])).responses[0].errorCode, 0);
  assert.equal(context.brokerLoggerManager.isLevelEnabled('kafka.server', 'debug'), false);
  for (const [entry, code] of [
    [resource(8, 'bad', []), 42], [resource(8, '2', []), 42],
    [resource(8, '1', [remove('root')]), 42], [resource(8, '1', [set('root', 'INVALID')]), 40],
    [resource(8, '1', [set('missing', 'INFO')]), 40], [resource(8, '1', [set('root', null)]), 42],
  ]) {
    assert.equal((await incremental([entry])).responses[0].errorCode, code);
  }
});

test('full config replacement reports duplicate, invalid and failed resources independently', async (t) => {
  const { logs, alter, describe } = await fixture(t);
  await logs.createTopicIfAbsent('orders', 1, 100);
  const configs = [{ name: 'retention.ms', value: '60000' }, { name: 'cleanup.policy', value: 'compact' }];
  assert.equal((await alter([resource(2, 'orders', configs)])).responses[0].errorCode, 0);
  const preview = await alter([resource(2, 'orders', [{ name: 'retention.ms', value: '120000' }])], true);
  assert.equal(preview.responses[0].errorCode, 0);
  assert.equal(logs.getTopicConfigs('orders').get('cleanup.policy'), 'compact');
  const results = await alter([
    resource(2, 'orders', [configs[0], configs[0]]),
    resource(2, 'missing', []), resource(99, 'unsupported', []),
    resource(4, '1', [{ name: 'compression.gzip.level', value: '5' }]),
    resource(32, 'duplicate', [{ name: 'streams.assignor.name', value: 'sticky' },
      { name: 'streams.assignor.name', value: 'custom' }]),
    resource(32, 'invalid', [{ name: 'streams.num.standby.replicas', value: '3' }]),
  ]);
  assert.deepEqual(results.responses.map(({ errorCode }) => errorCode), [42, 3, 42, 40, 42, 40]);
  assert.equal(describe([{ resourceType: 99, resourceName: 'unsupported', configurationKeys: null }])
    .results[0].errorCode, 42);
  const duplicate = await alter([resource(2, 'orders', []), resource(2, 'orders', [])]);
  assert.deepEqual(duplicate.responses.map(({ errorCode }) => errorCode), [42, 42]);
  const original = logs.alterTopicConfigs;
  try {
    logs.alterTopicConfigs = async () => 'timeout';
    assert.equal((await alter([resource(2, 'orders', [])])).responses[0].errorCode, 7);
    logs.alterTopicConfigs = async () => 'missing';
    assert.equal((await alter([resource(2, 'orders', [])])).responses[0].errorCode, 3);
    logs.alterTopicConfigs = async () => {throw new Error('storage unavailable');};
    assert.equal((await alter([resource(2, 'orders', [])])).responses[0].errorCode, 56);
  } finally {logs.alterTopicConfigs = original;}
});

test('incremental topic updates report storage races and preserve other resources', async (t) => {
  const {logs, incremental} = await fixture(t);
  const invalid = await incremental([
    resource(99, 'unsupported', []), resource(32, 'duplicate', []), resource(32, 'duplicate', []),
    resource(32, 'workers', [set('errors.deadletterqueue.topic.name', '__internal')]),
  ]);
  assert.deepEqual(invalid.responses.map(({errorCode}) => errorCode), [42, 42, 42, 40]);
  assert.match(invalid.responses[3].errorMessage, /valid non-internal topic/u);
  for (const name of ['missing', 'timeout', 'failed', 'healthy']) {
    await logs.createTopicIfAbsent(name, 1, 100);
  }
  const original = logs.alterTopicConfigs;
  logs.alterTopicConfigs = async function (name, ...args) {
    if (name === 'missing' || name === 'timeout') {return name;}
    if (name === 'failed') {throw 'storage unavailable';}
    return original.call(this, name, ...args);
  };
  try {
    const result = await incremental(['missing', 'timeout', 'failed', 'healthy'].map((name) =>
      resource(2, name, [set('retention.ms', '60000')])));
    assert.deepEqual(result.responses.map(({errorCode}) => errorCode), [3, 7, 56, 0]);
    assert.match(result.responses[2].errorMessage, /topic configuration update failed/u);
    assert.equal(logs.getTopicConfigs('healthy').get('retention.ms'), '60000');
    assert.equal(logs.getTopicConfigs('failed').has('retention.ms'), false);
  } finally {logs.alterTopicConfigs = original;}
});

test('default broker descriptions preserve static and dynamic configuration sources', async (t) => {
  const { context, alter, describe } = await fixture(t);
  context.broker.options = {
    autoLeaderRebalanceEnable: false,
    numReplicaFetchers: 3,
    replicaFetchMaxBytes: 8_000_000,
    uncleanLeaderElectionEnable: true,
  };
  const describeDefaults = () => describe([{ resourceType: 4, resourceName: '', configurationKeys: null }]).results[0];
  const initial = describeDefaults();
  assert.equal(initial.errorCode, 0);
  const get = (result, name) => result.configs.find((config) => config.name === name);
  for (const [name, value] of [
    ['auto.leader.rebalance.enable', 'false'], ['num.replica.fetchers', '3'],
    ['replica.fetch.max.bytes', '8000000'], ['unclean.leader.election.enable', 'true'],
  ]) {
    const config = get(initial, name);
    assert.equal(config.value, value);
    assert.equal(config.configSource, 4);
    assert.ok(config.documentation);
    assert.equal(config.synonyms[0].value, value);
  }
  assert.equal(get(initial, 'replica.fetch.min.bytes').configSource, 5);
  assert.equal(get(initial, 'num.replica.fetchers').readOnly, true);
  assert.equal((await alter([resource(4, '', [
    {name: 'log.retention.ms', value: '60000'},
    {name: 'unclean.leader.election.enable', value: 'false'},
  ])])).responses[0].errorCode, 0);
  const updated = describeDefaults();
  assert.equal(get(updated, 'log.retention.ms').configSource, 3);
  assert.equal(get(updated, 'log.retention.ms').value, '60000');
  assert.equal(get(updated, 'unclean.leader.election.enable').configSource, 3);
  assert.equal(get(updated, 'unclean.leader.election.enable').value, 'false');
  context.isAuthorized = () => false;
  assert.equal(describeDefaults().errorCode, 31);
});
