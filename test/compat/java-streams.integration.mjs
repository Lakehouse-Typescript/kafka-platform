import assert from 'node:assert/strict';
import { execFile, spawn } from 'node:child_process';
import { randomUUID } from 'node:crypto';
import { mkdtemp, rm, stat } from 'node:fs/promises';
import { createServer } from 'node:net';
import { tmpdir } from 'node:os';
import { delimiter, join, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';
import { promisify } from 'node:util';
import test from 'node:test';
import { KafkaBrokerServer } from '../../dist/broker/server.js';
import { KafkaClient } from '../../dist/client/index.js';
import { formatKafkaStorage, generateKafkaUuid } from '../../dist/storage/storage-format.js';
import { controllerTestTls } from '../fixtures/controller-tls.mjs';

const run = promisify(execFile);
const fixture = fileURLToPath(new URL('../fixtures/StreamsInterop.java', import.meta.url));

async function availablePort() {
  const server = createServer();
  await new Promise((resolvePort, reject) => server.once('error', reject).listen(0, '127.0.0.1', resolvePort));
  const address = server.address();
  assert.ok(address && typeof address !== 'string');
  await new Promise((resolveClose, reject) => server.close((error) => error ? reject(error) : resolveClose()));
  return address.port;
}

function startStreams(classPath, args) {
  const child = spawn('java', ['-cp', classPath, 'StreamsInterop', ...args], { stdio: ['pipe', 'pipe', 'pipe'] });
  let logs = '';
  let closed = false;
  let stopping;
  const record = (chunk) => { logs = (logs + chunk.toString()).slice(-40_000); };
  child.stdout.on('data', record);
  child.stderr.on('data', record);
  child.stdin.on('error', record);
  const completion = new Promise((resolveExit, reject) => {
    child.once('error', (error) => { closed = true; reject(error); });
    child.once('close', (code, signal) => { closed = true; resolveExit({ code, signal }); });
  });
  void completion.catch(() => undefined);
  return {
    get logs() { return logs; },
    get closed() { return closed; },
    stop() {
      stopping ??= (async () => {
        if (!closed) {
          child.stdin.end('\n');
        }
        const timer = setTimeout(() => child.kill('SIGTERM'), 20_000);
        try {
          const result = await completion;
          assert.deepEqual(result, { code: 0, signal: null }, logs);
        } finally {
          clearTimeout(timer);
        }
      })();
      return stopping;
    },
  };
}

async function expectValues(consumer, streams, expected) {
  const values = [];
  const deadline = Date.now() + 60_000;
  while (values.length < expected.length && Date.now() < deadline && !streams.closed) {
    const records = await consumer.poll({ timeoutMs: 1_000 });
    for (const record of records) {
      values.push(Buffer.from(record.value ?? []).toString());
    }
  }
  assert.deepEqual(values, expected, streams.logs);
}

test('Apache Kafka Streams restores state across group protocols and processing guarantees', { timeout: 600_000 }, async (t) => {
  const libraryDirectory = process.env.KAFKA_JAVA_CLIENT_LIB_DIR;
  assert.ok(libraryDirectory, 'Set KAFKA_JAVA_CLIENT_LIB_DIR to the Apache Kafka 4.4 libs directory');
  assert.ok((await stat(libraryDirectory)).isDirectory());
  const root = await mkdtemp(join(tmpdir(), 'kafka-java-streams-'));
  let broker;
  let client;
  let consumer;
  let streams;
  t.after(async () => {
    await streams?.stop().catch(() => undefined);
    await consumer?.close().catch(() => undefined);
    await client?.disconnect();
    await broker?.close();
    await rm(root, { recursive: true, force: true });
  });
  const libraries = join(resolve(libraryDirectory), '*');
  await run('javac', ['-cp', libraries, '-d', root, fixture], { timeout: 45_000 });
  const classPath = root + delimiter + libraries;
  const logDirectory = join(root, 'broker');
  await formatKafkaStorage({
    logDirectory, clusterId: generateKafkaUuid(), nodeId: 1,
    controllerEndpoint: { name: 'CONTROLLER', host: '127.0.0.1', port: await availablePort() },
  });
  broker = new KafkaBrokerServer({
    host: '127.0.0.1', controllerBindHost: '127.0.0.1', port: 0, logDirectory,
    controllerTls: controllerTestTls, offsetsTopicPartitions: 1, transactionStateTopicPartitions: 1,
  });
  const address = await broker.start();
  const bootstrap = address.host + ':' + address.port;
  client = new KafkaClient({ brokers: [bootstrap], requestTimeoutMs: 5_000 });

  for (const [protocol, guarantee] of [
    ['classic', 'at_least_once'], ['classic', 'exactly_once_v2'],
    ['streams', 'at_least_once'], ['streams', 'exactly_once_v2'],
  ]) {
    const caseId = protocol + '-' + guarantee;
    const applicationId = 'java-streams-' + caseId + '-' + randomUUID().replaceAll('-', '');
    const input = applicationId + '-input';
    const output = applicationId + '-output';
    const created = await client.createTopics({
      topics: [input, output].map((name) => ({ name, numPartitions: 1, replicationFactor: 1 })),
    });
    assert.deepEqual(created.topics.map(({ errorCode }) => errorCode), [0, 0]);
    await client.send({ topic: input, messages: ['a', 'b', 'c'].map((value) => ({ key: 'counter', value })) });
    consumer = client.consumer({
      groupId: applicationId + '-verify', autoOffsetReset: 'earliest', enableAutoCommit: false, isolationLevel: 'read_committed',
    });
    await consumer.subscribe([output]);
    const args = [bootstrap, input, output, applicationId, protocol];
    streams = startStreams(classPath, [...args, join(root, caseId + '-first'), guarantee]);
    await expectValues(consumer, streams, ['1', '2', '3']);
    await streams.stop();

    await client.send({ topic: input, messages: [{ key: 'counter', value: 'd' }] });
    streams = startStreams(classPath, [...args, join(root, caseId + '-restored'), guarantee]);
    await expectValues(consumer, streams, ['4']);
    await streams.stop();
    await consumer.close();
    consumer = undefined;
    streams = undefined;
  }
});
