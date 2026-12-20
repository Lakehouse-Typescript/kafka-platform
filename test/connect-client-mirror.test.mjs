import assert from 'node:assert/strict';
import test from 'node:test';
import { KafkaConnectRestClient, KafkaConnectRestError } from '../dist/connect/rest-client.js';
import {
  buildKafkaMirrorMaker2ConnectorRequests, createKafkaMirrorMaker2Flow, deleteKafkaMirrorMaker2Flow,
  getKafkaMirrorMaker2FlowStatus, pauseKafkaMirrorMaker2Flow, restartKafkaMirrorMaker2Flow,
  resumeKafkaMirrorMaker2Flow, stopKafkaMirrorMaker2Flow,
} from '../dist/connect/mirror-maker.js';

const clusters = {
  source: { alias: 'east', bootstrapServers: ['east-a:9092', 'east-b:9092'],
    clientConfig: { 'security.protocol': 'SSL' }, adminConfig: { 'request.timeout.ms': '1000' },
    consumerConfig: { 'auto.offset.reset': 'earliest' } },
  target: { alias: 'west', bootstrapServers: ['west:9092'], producerConfig: { acks: 'all' } },
};

test('Connect REST requests encode paths, options, bodies and responses', async () => {
  const calls = [];
  const client = new KafkaConnectRestClient({ baseUrl: 'https://connect.example/api///', headers: { 'x-request': 'value' },
    async fetch(url, init) {
      calls.push({ url, ...init });
      if (url.endsWith('/topics')) {return Response.json({ orders: { topics: ['a', 'b'] } });}
      if (url.endsWith('/offsets') && init.method === 'GET') {return Response.json({ offsets: [{ partition: {}, offset: null }] });}
      return init.method === 'DELETE' ? new Response(null, { status: 204 }) : Response.json({ ok: true });
    } });
  const signal = new AbortController().signal;
  await client.getWorkerInfo({ signal });
  await client.listConnectors();
  await client.listConnectorsExpanded({ expand: ['info', 'status'] });
  await client.createConnector({ name: 'orders', config: { 'connector.class': 'Example' }, initial_state: 'PAUSED' });
  await client.getConnector('a/b');
  await client.getConnectorConfig('orders');
  await client.replaceConnectorConfig('orders', { key: 'value' });
  await client.patchConnectorConfig('orders', { key: null });
  await client.getConnectorStatus('orders');
  await client.listConnectorTasks('orders');
  await client.getConnectorTaskStatus('orders', 2);
  assert.deepEqual(await client.getConnectorTopics('orders'), ['a', 'b']);
  await client.resetConnectorTopics('orders');
  assert.deepEqual(await client.getConnectorOffsets('orders'), [{ partition: {}, offset: null }]);
  await client.alterConnectorOffsets('orders', [{ partition: { id: 1 }, offset: { pos: 2 } }]);
  await client.resetConnectorOffsets('orders');
  await client.pauseConnector('orders');
  await client.resumeConnector('orders');
  await client.stopConnector('orders');
  await client.restartConnector('orders', { includeTasks: true, onlyFailed: false });
  await client.restartTask('orders', 2);
  await client.listConnectorPlugins({ connectorsOnly: false });
  await client.getLoggerLevels();
  await client.getLoggerLevel('org.example');
  await client.setLoggerLevel('org.example', 'DEBUG', { scope: 'cluster' });
  await client.getConnectorPluginConfig('Example');
  await client.validateConnectorConfig('Example', { a: 'b' });
  await client.deleteConnector('orders');
  assert.equal(calls[0].url, 'https://connect.example/api/');
  assert.equal(calls[0].signal, signal);
  assert.equal(calls[0].headers.get('accept'), 'application/json');
  assert.equal(calls[0].headers.get('x-request'), 'value');
  assert.match(calls[2].url, /expand=info&expand=status/u);
  assert.equal(calls[3].headers.get('content-type'), 'application/json');
  assert.equal(JSON.parse(calls[3].body).initial_state, 'PAUSED');
  assert.match(calls[4].url, /a%2Fb$/u);
  assert.equal(calls[7].method, 'PATCH');
  assert.match(calls[19].url, /includeTasks=true&onlyFailed=false/u);
  assert.match(calls[21].url, /connectorsOnly=false/u);
  assert.match(calls[24].url, /scope=cluster/u);
  assert.equal(calls.at(-1).method, 'DELETE');
});

test('Connect handles health states, errors and invalid requests', async () => {
  for (const baseUrl of ['file:///tmp/connect', 'https://user:pass@example.test', 'https://example.test/?q=1', 'https://example.test/#x']) {
    assert.throws(() => new KafkaConnectRestClient({ baseUrl }));
  }
  const responses = [
    Response.json({ status: 'healthy', message: 'ready' }),
    Response.json({ status: 'starting', message: 'starting' }, { status: 503 }),
    Response.json({ status: 'unhealthy', message: 'failed' }, { status: 500 }),
    Response.json({ status: 'healthy', message: 'wrong' }, { status: 503 }),
    Response.json({ status: 'unknown', message: 'wrong' }),
    Response.json({ error_code: 404, message: 'missing' }, { status: 404 }),
    new Response('plain failure', { status: 500 }),
    Response.json({ orders: { topics: [1] } }),
  ];
  const client = new KafkaConnectRestClient({ baseUrl: 'http://connect.example', fetch: async () => responses.shift() });
  for (const status of ['healthy', 'starting', 'unhealthy']) {assert.equal((await client.getWorkerHealth()).status, status);}
  await assert.rejects(client.getWorkerHealth(), (error) => error instanceof KafkaConnectRestError && error.status === 503);
  await assert.rejects(client.getWorkerHealth(), /invalid worker health/u);
  await assert.rejects(client.getConnector('missing'), (error) => error.errorCode === 404 && error.message === 'missing');
  await assert.rejects(client.getWorkerInfo(), /plain failure/u);
  await assert.rejects(client.getConnectorTopics('orders'), /invalid active topics/u);
  for (const invalid of [() => client.getConnector(' '), () => client.getConnector('..'),
    () => client.getConnectorTaskStatus('orders', -1), () => client.listConnectorsExpanded({ expand: [] }),
    () => client.getConnectorPluginConfig(''), () => client.setLoggerLevel('', 'INFO'),
    () => client.setLoggerLevel('logger', '')]) {
    await assert.rejects(Promise.resolve().then(invalid));
  }
});

test('Connect preserves unexpected health failures and rejects unserializable bodies', async () => {
  const responses = [
    Response.json({ status: 'starting', message: 'starting' }),
    Response.json({ status: 'invalid', message: 'bad response' }, { status: 503 }),
    Response.json({ status: 'unhealthy', message: 'wrong status' }, { status: 503 }),
    new Response(null, { status: 500, statusText: 'Internal Server Error' }),
  ];
  let requests = 0;
  const client = new KafkaConnectRestClient({ baseUrl: 'http://connect.example', fetch: async () => {
    requests += 1;
    return responses.shift();
  } });
  await assert.rejects(client.getWorkerHealth(), /unexpected worker health status/u);
  await assert.rejects(client.getWorkerHealth(), (error) => error instanceof KafkaConnectRestError && error.status === 503);
  await assert.rejects(client.getWorkerHealth(), (error) => error instanceof KafkaConnectRestError && error.status === 503);
  await assert.rejects(client.getWorkerHealth(), (error) =>
    error instanceof KafkaConnectRestError && error.message.includes('HTTP 500 Internal Server Error'));
  await assert.rejects(client.replaceConnectorConfig('orders', Symbol('invalid')), /serialize to JSON/u);
  assert.equal(requests, 4);
});

test('MirrorMaker builds complete connector configurations and validates options', () => {
  const requests = buildKafkaMirrorMaker2ConnectorRequests({ ...clusters, tasksMax: 4, initialState: 'PAUSED',
    topics: 'orders.*', groups: 'billing.*', offsetSyncsTopicLocation: 'target', replicationPolicySeparator: '_',
    replicationPolicyInternalTopicSeparatorEnabled: true, syncGroupOffsets: true,
    connectorConfigOverrides: { source: { 'custom.key': 'value' }, checkpoint: { 'custom.checkpoint': 'yes' } },
  });
  assert.equal(requests.names.source, 'east-to-west.mirror-source');
  assert.equal(requests.source.initial_state, 'PAUSED');
  assert.equal(requests.source.config['source.cluster.bootstrap.servers'], 'east-a:9092,east-b:9092');
  assert.equal(requests.source.config['source.cluster.security.protocol'], 'SSL');
  assert.equal(requests.source.config['source.consumer.auto.offset.reset'], 'earliest');
  assert.equal(requests.source.config['target.producer.acks'], 'all');
  assert.equal(requests.source.config['custom.key'], 'value');
  assert.equal(requests.checkpoint.config['sync.group.offsets.enabled'], 'true');
  assert.equal(requests.heartbeat.config['tasks.max'], '4');
  for (const options of [null, { ...clusters, source: { ...clusters.source, alias: 'west' } },
    { ...clusters, source: { ...clusters.source, bootstrapServers: ['a,b'] } },
    { ...clusters, source: { ...clusters.source, producerConfig: {} } },
    { ...clusters, target: { ...clusters.target, consumerConfig: {} } },
    { ...clusters, tasksMax: 0 }, { ...clusters, initialState: 'FAILED' },
    { ...clusters, offsetSyncsTopicLocation: 'elsewhere' }, { ...clusters, emitOffsetSyncs: false },
    { ...clusters, replicationFactor: -1 }, { ...clusters, offsetLagMax: -1 },
    { ...clusters, connectorConfigOverrides: { source: { 'connector.class': 'Other' } } },
    { ...clusters, source: { ...clusters.source, clientConfig: { 'bootstrap.servers': 'other' } } },
  ]) {assert.throws(() => buildKafkaMirrorMaker2ConnectorRequests(options));}
});

test('MirrorMaker creates, controls and cleans up flows across partial failures', async () => {
  const calls = [];
  const missing = new KafkaConnectRestError({ status: 404, statusText: 'Not Found', method: 'GET', url: 'http://example', responseBody: {} });
  const client = new Proxy({}, { get(_target, method) {
    return async (arg, options) => {
      calls.push([method, typeof arg === 'string' ? arg : arg.name, options]);
      if (method === 'getConnectorStatus' && arg.endsWith('checkpoint')) {throw missing;}
      return { name: typeof arg === 'string' ? arg : arg.name };
    };
  } });
  const flow = await createKafkaMirrorMaker2Flow(client, clusters);
  assert.deepEqual(calls.map(([method]) => method), ['createConnector', 'createConnector', 'createConnector']);
  const status = await getKafkaMirrorMaker2FlowStatus(client, flow);
  assert.ok(status.connectors.source);
  assert.equal(status.connectors.checkpoint, undefined);
  for (const operation of [pauseKafkaMirrorMaker2Flow, resumeKafkaMirrorMaker2Flow,
    stopKafkaMirrorMaker2Flow, restartKafkaMirrorMaker2Flow]) {await operation(client, flow);}
  assert.equal(calls.find(([method]) => method === 'restartConnector')[2].includeTasks, true);
  await deleteKafkaMirrorMaker2Flow(client, flow);
  assert.deepEqual(calls.slice(-3).map(([, name]) => name),
    [flow.connectorNames.heartbeat, flow.connectorNames.checkpoint, flow.connectorNames.source]);
  const failure = new Error('worker unavailable');
  const removed = [];
  await assert.rejects(createKafkaMirrorMaker2Flow({
    async createConnector(request) {if (request.name.endsWith('heartbeat')) {throw failure;}},
    async deleteConnector(name) {removed.push(name);},
  }, clusters), (error) => error === failure);
  assert.deepEqual(removed, [flow.connectorNames.checkpoint, flow.connectorNames.source]);
  await assert.rejects(createKafkaMirrorMaker2Flow({
    async createConnector(request) {if (request.name.endsWith('checkpoint')) {throw failure;}},
    async deleteConnector() {throw new Error('cleanup failed');},
  }, clusters), (error) => error instanceof AggregateError && error.errors.length === 2);
  await assert.rejects(pauseKafkaMirrorMaker2Flow({ async pauseConnector() {throw failure;} }, flow), AggregateError);
  await assert.rejects(deleteKafkaMirrorMaker2Flow({ async deleteConnector() {throw failure;} }, flow), AggregateError);
  await deleteKafkaMirrorMaker2Flow({ async deleteConnector() {throw missing;} }, flow);
});
