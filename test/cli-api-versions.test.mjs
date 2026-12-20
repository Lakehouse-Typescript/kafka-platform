import assert from 'node:assert/strict';
import test from 'node:test';
import { runKafkaApiVersions } from '../dist/bin/kafka-api-versions.js';
import { KafkaClient } from '../dist/client/kafka-client.js';
import { describeClusterControllerEndpoint } from '../dist/protocol/describe-cluster.js';

test('API versions reports each node in order and closes failed connections', async (t) => {
  const nodes = [
    { brokerId: 3, host: 'empty', port: 9093 },
    { brokerId: 1, host: 'good', port: 9092, rack: 'west', isFenced: true },
    { brokerId: 2, host: '::1', port: 9094 },
  ];
  const closed = [];
  const queries = [];
  const address = (client) => client.brokers[0] ?? client.controllers[0];
  const connectNode = (client) => {
    const { host } = address(client);
    if (host === '::1') {throw 'connection unavailable';}
    client.apiVersionList = host === 'empty' ? [] : [
      { apiKey: 18, minVersion: 0, maxVersion: 4 },
      { apiKey: 0, minVersion: 100, maxVersion: 101 },
    ];
  };
  t.mock.method(KafkaClient.prototype, 'describeCluster', async function (request) {
    const { host } = address(this);
    queries.push([host, request?.endpointType]);
    if (host === 'bootstrap') {return { brokers: nodes };}
    connectNode(this);
    return { brokers: nodes };
  });
  t.mock.method(KafkaClient.prototype, 'connect', async function () {connectNode(this);});
  t.mock.method(KafkaClient.prototype, 'disconnect', function () {closed.push(address(this).host);});
  for (const controllers of [false, true]) {
    let stdout = '';
    let stderr = '';
    const previousExitCode = process.exitCode;
    const out = t.mock.method(process.stdout, 'write', (chunk) => {stdout += chunk; return true;});
    const err = t.mock.method(process.stderr, 'write', (chunk) => {stderr += chunk; return true;});
    try {
      await runKafkaApiVersions({ bootstrapAddresses: ['bootstrap:9092'], controllers, commandConfig: undefined });
      assert.equal(process.exitCode, 1);
    } finally {
      process.exitCode = previousExitCode;
      out.mock.restore();
      err.mock.restore();
    }
    assert.match(stdout, /good:9092 \(id: 1 rack: west isFenced: true\)/u);
    assert.match(stdout, /ApiVersions\(18\): 0 to 4 \[usable: 4\]/u);
    assert.match(stdout, /Metadata\(3\): UNSUPPORTED/u);
    assert.match(stderr, /\[::1\]:9094 \(id: 2\).*connection unavailable/u);
    assert.match(stderr, /empty:9093 \(id: 3\).*empty ApiVersions/u);
  }
  assert.equal(closed.length, 8);
  assert.ok(queries.some(([host, endpoint]) => host === 'good' && endpoint === describeClusterControllerEndpoint));
});

test('API versions closes discovery when no endpoints are returned', async (t) => {
  let closed = 0;
  t.mock.method(KafkaClient.prototype, 'describeCluster', async () => ({ brokers: [] }));
  t.mock.method(KafkaClient.prototype, 'disconnect', () => {closed += 1;});
  await assert.rejects(runKafkaApiVersions({ bootstrapAddresses: ['bootstrap:9092'],
    controllers: false, commandConfig: undefined }), /no broker or controller endpoints/u);
  assert.equal(closed, 1);
});
