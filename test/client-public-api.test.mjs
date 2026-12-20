import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import { readdirSync } from 'node:fs';
import { createRequire } from 'node:module';
import { join } from 'node:path';
import test from 'node:test';
import { fileURLToPath } from 'node:url';
import { KafkaClient } from '../dist/client/index.js';
import { encodeDescribeProducersResponse } from '../dist/protocol/describe-producers.js';

const require = createRequire(import.meta.url);
const fixture = fileURLToPath(new URL('./fixtures/client-public-api.ts', import.meta.url));
const dist = fileURLToPath(new URL('../dist/', import.meta.url));

test('published declarations and client entry points typecheck', () => {
  const declarations = readdirSync(dist, { recursive: true })
    .filter((file) => file.endsWith('.d.ts'))
    .map((file) => join(dist, file));
  assert.ok(declarations.length > 0, 'Build the package before checking its declarations');
  const result = spawnSync(process.execPath, [
    require.resolve('typescript/bin/tsc'),
    '--noEmit',
    '--strict',
    '--exactOptionalPropertyTypes',
    '--noUncheckedIndexedAccess',
    '--target', 'ES2022',
    '--module', 'NodeNext',
    '--moduleResolution', 'NodeNext',
    '--types', 'node',
    fixture,
    ...declarations,
  ], { encoding: 'utf8' });
  if (result.error) {throw result.error;}
  assert.equal(result.status, 0, result.stdout + result.stderr);
});

test('describeProducers routes to the selected broker through the admin API', async (t) => {
  const client = new KafkaClient({ brokers: ['broker-a:9092'] });
  t.after(() => client.disconnect());
  const brokers = [
    { nodeId: 1, host: 'broker-a', port: 9092 },
    { nodeId: 2, host: 'broker-b', port: 9092 },
  ];
  client.fetchMetadata = async () => ({
    brokers,
    topics: [{ name: 'orders', errorCode: 0, partitions: [{ partitionIndex: 0, errorCode: 0, leaderId: 1 }] }],
  });
  const response = {
    throttleTimeMs: 0,
    topics: [{ name: 'orders', partitions: [{ partitionIndex: 0, errorCode: 0, errorMessage: null, activeProducers: [] }] }],
  };
  const destinations = [];
  client.requestToBrokerWithVersion = async (broker, apiKey, versions, encode) => {
    destinations.push(broker.nodeId);
    assert.equal(apiKey, 61);
    assert.ok(encode(0).byteLength > 0);
    return { apiVersion: 0, response: { body: encodeDescribeProducersResponse(0, response) } };
  };
  const options = { topics: [{ name: 'orders', partitionIndexes: [0] }], brokerId: 2 };
  assert.deepEqual(await client.admin.topics.describeProducers(options), response);
  assert.deepEqual(destinations, [2]);
  await assert.rejects(client.admin.topics.describeProducers({ ...options, brokerId: 99 }), /no address for broker 99/u);
});
