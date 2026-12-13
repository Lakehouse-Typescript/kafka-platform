import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { spawn } from 'node:child_process';
import { chmod, mkdir, mkdtemp, readFile, readdir, rm, writeFile } from 'node:fs/promises';
import { createServer } from 'node:net';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { KafkaBrokerServer } from '../../dist/broker/server.js';
import { KafkaClient } from '../../dist/client/kafka-client.js';
import { KafkaConnectRestClient } from '../../dist/connect/rest-client.js';
import { formatKafkaStorage, generateKafkaUuid } from '../../dist/storage/storage-format.js';
import { controllerTestTls } from '../fixtures/controller-tls.mjs';

const kafkaImage = process.env.KAFKA_CONNECT_IMAGE ?? process.env.KAFKA_JAVA_CLIENT_IMAGE ?? 'apache/kafka:4.4.0';

async function fileConnectorPluginPath() {
  if (process.env.KAFKA_CONNECT_HOME !== undefined) {
    const libraries = join(process.env.KAFKA_CONNECT_HOME, 'libs');
    const plugin = (await readdir(libraries)).find((file) => /^connect-file-.+\.jar$/u.test(file));
    assert.ok(plugin, `Kafka Connect FileStream plugin not found in ${libraries}`);
    return join(libraries, plugin);
  }
  const version = kafkaImage.match(/:(\d+\.\d+\.\d+)$/u)?.[1];
  return version === undefined ? '/opt/kafka/libs' : `/opt/kafka/libs/connect-file-${version}.jar`;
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

function startKafkaConnectWorker({ containerName, configPath, dataDirectory }) {
  const kafkaConnectHome = process.env.KAFKA_CONNECT_HOME;
  const child = kafkaConnectHome === undefined
    ? spawn('docker', [
      'run', '--rm', '--network', 'host',
      '--name', containerName,
      '--volume', `${configPath}:/tmp/connect-distributed.properties:ro`,
      '--volume', `${dataDirectory}:/tmp/connect-data`,
      '--env', 'KAFKA_HEAP_OPTS=-Xms128m -Xmx512m',
      '--entrypoint', '/opt/kafka/bin/connect-distributed.sh',
      kafkaImage,
      '/tmp/connect-distributed.properties',
    ], { stdio: ['ignore', 'pipe', 'pipe'] })
    : spawn(join(kafkaConnectHome, 'bin', 'connect-distributed.sh'), [configPath], {
      stdio: ['ignore', 'pipe', 'pipe'],
      env: { ...process.env, KAFKA_HEAP_OPTS: '-Xms128m -Xmx512m' },
    });
  let stdout = '';
  let stderr = '';
  let exited = false;
  child.stdout.setEncoding('utf8');
  child.stderr.setEncoding('utf8');
  child.stdout.on('data', (chunk) => { stdout += chunk; });
  child.stderr.on('data', (chunk) => { stderr += chunk; });
  const completion = new Promise((resolve) => {
    child.once('error', (error) => {
      exited = true;
      resolve({ error, code: null, signal: null });
    });
    child.once('close', (code, signal) => {
      exited = true;
      resolve({ error: undefined, code, signal });
    });
  });
  return {
    completion,
    get stdout() { return stdout; },
    get stderr() { return stderr; },
    get logs() {
      const output = [stdout.trim(), stderr.trim()].filter(Boolean).join('\n');
      return output.length > 20_000 ? output.slice(-20_000) : output;
    },
    isRunning: () => !exited,
    async stop() {
      if (!this.isRunning()) {
        await completion;
        return;
      }
      child.kill('SIGTERM');
      let timeout;
      const stopped = await Promise.race([
        completion.then(() => true),
        new Promise((resolve) => {
          timeout = setTimeout(() => resolve(false), 15_000);
        }),
      ]);
      clearTimeout(timeout);
      if (!stopped) {
        child.kill('SIGKILL');
        await completion;
      }
    },
  };
}

async function waitForWorker(worker, connect, timeoutMs = 90_000, restUrl) {
  const deadline = Date.now() + timeoutMs;
  let lastError;
  while (Date.now() < deadline) {
    if (!worker.isRunning()) {
      const result = await worker.completion;
      throw new Error(`Apache Kafka Connect exited with ${result.code ?? result.signal ?? result.error}\n${worker.logs}`);
    }
    try {
      const info = await connect.getWorkerInfo({ signal: AbortSignal.timeout(3_000) });
      if (typeof info.version === 'string' && info.version.length > 0) {
        return info;
      }
    } catch (cause) {
      lastError = cause;
    }
    await new Promise((resolve) => setTimeout(resolve, 250));
  }
  const lastCause = lastError instanceof Error && lastError.cause instanceof Error
    ? ` (${lastError.cause.message})`
    : '';
  throw new Error(`Apache Kafka Connect at ${restUrl} did not become ready: ${String(lastError)}${lastCause}\n${worker.logs}`);
}

async function waitForConnectorRunning(worker, connect, name, timeoutMs = 60_000) {
  const deadline = Date.now() + timeoutMs;
  let lastStatus;
  let lastError;
  while (Date.now() < deadline) {
    try {
      lastStatus = await connect.getConnectorStatus(name, { signal: AbortSignal.timeout(3_000) });
      const taskFailed = lastStatus.tasks.some((task) => task.state === 'FAILED');
      if (lastStatus.connector.state === 'FAILED' || taskFailed) {
        throw new Error(`Connector ${name} failed: ${JSON.stringify(lastStatus)}`);
      }
      if (lastStatus.connector.state === 'RUNNING' && lastStatus.tasks.some((task) => task.state === 'RUNNING')) {
        return lastStatus;
      }
    } catch (cause) {
      if (cause instanceof Error && cause.message.startsWith(`Connector ${name} failed:`)) {
        throw cause;
      }
      lastError = cause;
    }
    if (!worker.isRunning()) {
      const result = await worker.completion;
      throw new Error(`Apache Kafka Connect exited with ${result.code ?? result.signal ?? result.error}\n${worker.logs}`);
    }
    await new Promise((resolve) => setTimeout(resolve, 250));
  }
  throw new Error(`Connector ${name} did not reach RUNNING: ${JSON.stringify(lastStatus)}; ${String(lastError)}\n${worker.logs}`);
}

async function waitForRecords(consumer, expected, timeoutMs = 30_000) {
  const deadline = Date.now() + timeoutMs;
  const received = [];
  while (Date.now() < deadline && received.length < expected.length) {
    const records = await consumer.poll();
    for (const record of records) {
      received.push(Buffer.from(record.value ?? []).toString('utf8'));
    }
    if (received.length < expected.length) {
      await new Promise((resolve) => setTimeout(resolve, 100));
    }
  }
  assert.deepEqual(received, expected);
}

async function waitForFile(path, expected, timeoutMs = 30_000) {
  const deadline = Date.now() + timeoutMs;
  let contents = '';
  while (Date.now() < deadline) {
    contents = await readFile(path, 'utf8').catch(() => '');
    const lines = contents.split(/\r?\n/u);
    if (expected.every((value) => lines.includes(value))) {
      return contents;
    }
    await new Promise((resolve) => setTimeout(resolve, 100));
  }
  throw new Error(`FileStreamSink did not write every record; contents=${JSON.stringify(contents)}`);
}

async function waitForSourceOffsets(connect, name, timeoutMs = 30_000) {
  const deadline = Date.now() + timeoutMs;
  let offsets = [];
  while (Date.now() < deadline) {
    offsets = await connect.getConnectorOffsets(name, { signal: AbortSignal.timeout(3_000) });
    if (offsets.length > 0) {
      return offsets;
    }
    await new Promise((resolve) => setTimeout(resolve, 100));
  }
  return offsets;
}

test('Apache Kafka Connect source and sink workers use the TypeScript broker', {
  timeout: 300_000,
}, async (t) => {
  const id = randomUUID().replaceAll('-', '');
  const root = await mkdtemp(join(tmpdir(), 'kafka-connect-compat-'));
  const logDirectory = join(root, 'broker-store');
  const dataDirectory = join(root, 'connect-data');
  const configPath = join(root, 'connect-distributed.properties');
  const inputPath = join(dataDirectory, 'source.txt');
  const outputPath = join(dataDirectory, 'sink.txt');
  const restPort = await reservePort();
  const pluginPath = await fileConnectorPluginPath();
  const topic = `connect-interop-${id}`;
  const workerGroup = `connect-interop-${id}`;
  const configTopic = `connect-config-${id}`;
  const offsetTopic = `connect-offsets-${id}`;
  const statusTopic = `connect-status-${id}`;
  const sourceName = `file-source-${id}`;
  const sinkName = `file-sink-${id}`;
  const expected = [`connect-source-${id}-1`, `connect-source-${id}-2`];
  const containerName = `kafka-connect-${id}`;
  let client;
  let consumer;
  let broker;
  let worker;
  t.after(async () => {
    await worker?.stop().catch(() => undefined);
    if (consumer !== undefined) {
      await consumer.close().catch(() => undefined);
    }
    client?.disconnect();
    await broker?.close().catch(() => undefined);
    await rm(root, { recursive: true, force: true });
  });

  await chmod(root, 0o755);
  await mkdir(dataDirectory, { recursive: true });
  await chmod(dataDirectory, 0o777);
  await writeFile(inputPath, `${expected.join('\n')}\n`);
  await chmod(inputPath, 0o666);

  await formatKafkaStorage({
    logDirectory,
    clusterId: generateKafkaUuid(),
    nodeId: 1,
    controllerEndpoint: {
      name: 'CONTROLLER',
      host: '127.0.0.1',
      port: await reservePort(),
    },
  });
  broker = new KafkaBrokerServer({
    host: '127.0.0.1',
    controllerBindHost: '127.0.0.1',
    port: 0,
    logDirectory,
    controllerTls: controllerTestTls,
  });
  const address = await broker.start();
  const bootstrap = `${address.host}:${address.port}`;
  client = new KafkaClient({
    brokers: [bootstrap],
    clientId: `kafka-connect-compat-${id}`,
    connectionTimeoutMs: 1_000,
    requestTimeoutMs: 10_000,
  });
  await client.connect();
  const created = await client.createTopics({
    topics: [{ name: topic, numPartitions: 1, replicationFactor: 1 }],
  });
  assert.equal(created.topics[0]?.errorCode, 0);
  consumer = client.consumer({
    groupId: `connect-sink-reader-${id}`,
    autoOffsetReset: 'earliest',
    fetchMaxWaitMs: 100,
    isolationLevel: 'read_committed',
  });
  consumer.subscribe([topic]);

  const properties = [
    `bootstrap.servers=${bootstrap}`,
    `group.id=${workerGroup}`,
    `listeners=http://127.0.0.1:${restPort}`,
    'rest.advertised.host.name=127.0.0.1',
    `rest.advertised.port=${restPort}`,
    `config.storage.topic=${configTopic}`,
    'config.storage.replication.factor=1',
    `offset.storage.topic=${offsetTopic}`,
    'offset.storage.partitions=1',
    'offset.storage.replication.factor=1',
    `status.storage.topic=${statusTopic}`,
    'status.storage.partitions=1',
    'status.storage.replication.factor=1',
    'key.converter=org.apache.kafka.connect.storage.StringConverter',
    'value.converter=org.apache.kafka.connect.storage.StringConverter',
    'consumer.auto.offset.reset=earliest',
    'offset.flush.interval.ms=250',
    `plugin.path=${pluginPath}`,
  ].join('\n');
  await writeFile(configPath, `${properties}\n`);
  await chmod(configPath, 0o644);
  worker = startKafkaConnectWorker({ containerName, configPath, dataDirectory });
  const restUrl = `http://127.0.0.1:${restPort}`;
  const connect = new KafkaConnectRestClient({ baseUrl: restUrl });
  const readyTimeout = Number(process.env.KAFKA_CONNECT_READY_TIMEOUT_MS ?? 90_000);
  await waitForWorker(worker, connect, readyTimeout, restUrl);

  const sourceClass = 'org.apache.kafka.connect.file.FileStreamSourceConnector';
  const plugins = await connect.listConnectorPlugins();
  assert.ok(plugins.some(({ class: pluginClass }) => pluginClass === sourceClass));
  const sourceConfig = {
    'connector.class': sourceClass,
    'tasks.max': '1',
    file: process.env.KAFKA_CONNECT_HOME === undefined ? '/tmp/connect-data/source.txt' : inputPath,
    topic,
  };
  const sourceValidation = await connect.validateConnectorConfig(sourceClass, {
    ...sourceConfig,
    name: sourceName,
  });
  if ('error_count' in sourceValidation) {
    assert.equal(sourceValidation.error_count, 0, JSON.stringify(sourceValidation));
  } else {
    assert.equal(sourceValidation.valid, true);
  }
  await connect.createConnector({ name: sourceName, config: sourceConfig });
  const sourceStatus = await waitForConnectorRunning(worker, connect, sourceName);
  assert.equal(sourceStatus.type, 'source');
  assert.equal(sourceStatus.tasks[0]?.state, 'RUNNING');
  await waitForRecords(consumer, expected);

  const sinkClass = 'org.apache.kafka.connect.file.FileStreamSinkConnector';
  const sinkConfig = {
    'connector.class': sinkClass,
    'tasks.max': '1',
    file: process.env.KAFKA_CONNECT_HOME === undefined ? '/tmp/connect-data/sink.txt' : outputPath,
    topics: topic,
  };
  const sinkValidation = await connect.validateConnectorConfig(sinkClass, {
    ...sinkConfig,
    name: sinkName,
  });
  if ('error_count' in sinkValidation) {
    assert.equal(sinkValidation.error_count, 0, JSON.stringify(sinkValidation));
  } else {
    assert.equal(sinkValidation.valid, true);
  }
  await connect.createConnector({ name: sinkName, config: sinkConfig });
  const sinkStatus = await waitForConnectorRunning(worker, connect, sinkName);
  assert.equal(sinkStatus.type, 'sink');
  await waitForFile(outputPath, expected);

  const taskStatus = await connect.getConnectorTaskStatus(sourceName, 0);
  assert.equal(taskStatus.state, 'RUNNING');
  const activeTopics = await connect.getConnectorTopics(sourceName);
  assert.ok(activeTopics.includes(topic));
  await connect.resetConnectorTopics(sourceName);
  const offsets = await waitForSourceOffsets(connect, sourceName);
  assert.ok(offsets.length > 0);

  await connect.stopConnector(sourceName);
  const stopped = await waitUntilConnectorStopped(worker, connect, sourceName);
  assert.equal(stopped.connector.state, 'STOPPED');
  assert.equal(
    (await connect.resetConnectorOffsets(sourceName)).message,
    'The offsets for this connector have been reset successfully',
  );

  const metadata = await client.fetchMetadata();
  const topicNames = new Set(metadata.topics.map(({ name }) => name));
  assert.ok(topicNames.has(configTopic));
  assert.ok(topicNames.has(offsetTopic));
  assert.ok(topicNames.has(statusTopic));
});

async function waitUntilConnectorStopped(worker, connect, name, timeoutMs = 60_000) {
  const deadline = Date.now() + timeoutMs;
  let lastStatus;
  while (Date.now() < deadline) {
    if (!worker.isRunning()) {
      const result = await worker.completion;
      throw new Error(`Apache Kafka Connect exited with ${result.code ?? result.signal ?? result.error}\n${worker.logs}`);
    }
    try {
      lastStatus = await connect.getConnectorStatus(name, { signal: AbortSignal.timeout(3_000) });
      if (lastStatus.connector.state === 'STOPPED') {
        return lastStatus;
      }
    } catch {
      // The worker can briefly report the connector as unavailable while it applies the stop.
    }
    await new Promise((resolve) => setTimeout(resolve, 250));
  }
  throw new Error(`Connector ${name} did not stop: ${JSON.stringify(lastStatus)}\n${worker.logs}`);
}
