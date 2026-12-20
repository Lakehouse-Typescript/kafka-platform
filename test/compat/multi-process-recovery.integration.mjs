import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { mkdtemp, rm } from 'node:fs/promises';
import { createServer } from 'node:net';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { fileURLToPath } from 'node:url';
import test from 'node:test';
import { KafkaClient } from '../../dist/client/kafka-client.js';
import { formatKafkaStorage, generateKafkaUuid } from '../../dist/storage/storage-format.js';

const worker = fileURLToPath(new URL('../fixtures/broker-process.mjs', import.meta.url));
const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

async function reservePorts(count) {
  const listeners = Array.from({ length: count }, () => createServer());
  try {
    return await Promise.all(listeners.map(async (listener) => {
      await new Promise((resolve, reject) => listener.once('error', reject).listen(0, '127.0.0.1', resolve));
      const address = listener.address();
      assert.ok(address && typeof address !== 'string');
      return address.port;
    }));
  } finally {
    await Promise.all(listeners.filter((listener) => listener.listening).map((listener) =>
      new Promise((resolve, reject) => listener.close((error) => error ? reject(error) : resolve()))));
  }
}

function startWorker(options) {
  const child = spawn(process.execPath, [worker], {
    env: { ...process.env, KAFKA_TEST_SERVER_OPTIONS: JSON.stringify(options) },
    stdio: ['ignore', 'pipe', 'pipe', 'ipc'],
  });
  let logs = '';
  let nextId = 0;
  const record = (chunk) => { logs = (logs + chunk.toString()).slice(-20_000); };
  child.stdout.on('data', record);
  child.stderr.on('data', record);
  const exited = new Promise((resolve) => child.once('close', (code, signal) => resolve({ code, signal })));
  const ready = new Promise((resolve, reject) => {
    const timer = setTimeout(() => reject(new Error('Broker startup timed out\n' + logs)), 90_000);
    child.on('message', (message) => {
      if (message.ready || message.error) {
        clearTimeout(timer);
        if (message.error) {
          reject(new Error(message.error));
        } else {
          resolve();
        }
      }
    });
    child.once('error', (error) => { clearTimeout(timer); reject(error); });
    child.once('close', (code, signal) => {
      clearTimeout(timer);
      reject(new Error(`Broker exited during startup (${code ?? signal})\n${logs}`));
    });
  });
  return {
    child, ready, exited,
    async state(topic) {
      if (!child.connected) {
        return undefined;
      }
      const id = ++nextId;
      return new Promise((resolve) => {
        const finish = (value) => {
          clearTimeout(timer);
          child.off('message', onMessage);
          child.off('close', onClose);
          resolve(value);
        };
        const onMessage = (message) => {
          if (message.id === id) {
            finish(message);
          }
        };
        const onClose = () => finish(undefined);
        const timer = setTimeout(() => finish(undefined), 2_000);
        child.on('message', onMessage);
        child.once('close', onClose);
        child.send({ id, topic }, (error) => {
          if (error) {
            finish(undefined);
          }
        });
      });
    },
    async stop() {
      if (child.exitCode === null && child.signalCode === null) {
        child.kill('SIGTERM');
        const timer = setTimeout(() => child.kill('SIGKILL'), 60_000);
        try { await exited; } finally { clearTimeout(timer); }
      }
      return exited;
    },
  };
}

async function waitFor(read, description, timeoutMs = 90_000) {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    const value = await read();
    if (value !== undefined) {
      return value;
    }
    await sleep(200);
  }
  assert.fail('Timed out waiting for ' + description);
}

test('three processes recover from a controller crash and a rolling restart', { timeout: 480_000 }, async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-process-recovery-'));
  const ports = await reservePorts(6);
  const nodes = [1, 2, 3].map((nodeId, index) => ({
    nodeId, directory: join(root, String(nodeId)), brokerPort: ports[index * 2],
    controllerPort: ports[index * 2 + 1], directoryId: generateKafkaUuid(),
  }));
  const voters = nodes.map(({ nodeId, controllerPort, directoryId }) => ({
    nodeId, directoryId, endpoints: [{ name: 'CONTROLLER', host: '127.0.0.1', port: controllerPort }],
    minSupportedKRaftVersion: 0, maxSupportedKRaftVersion: 1,
  }));
  const brokers = nodes.map(({ nodeId, brokerPort }) => ({ nodeId, host: '127.0.0.1', port: brokerPort }));
  const options = nodes.map(({ nodeId, directory, brokerPort }) => ({
    nodeId, host: '127.0.0.1', controllerBindHost: '127.0.0.1', port: brokerPort,
    logDirectory: directory, brokers, minInSyncReplicas: 2,
  }));
  const workers = [];
  const client = new KafkaClient({ brokers: brokers.map(({ host, port }) => `${host}:${port}`),
    requestTimeoutMs: 30_000, deliveryTimeoutMs: 90_000 });
  let consumer;
  t.after(async () => {
    await consumer?.close().catch(() => undefined);
    client.disconnect();
    await Promise.all(workers.map((entry) => entry?.stop()));
    await rm(root, { recursive: true, force: true });
  });
  const clusterId = generateKafkaUuid();
  for (const node of nodes) {
    await formatKafkaStorage({ logDirectory: node.directory, clusterId, nodeId: node.nodeId,
      controllerEndpoint: { name: 'CONTROLLER', host: '127.0.0.1', port: node.controllerPort }, controllerVoters: voters });
  }
  workers[0] = startWorker(options[0]);
  workers[1] = startWorker(options[1]);
  await Promise.all([workers[0].ready, workers[1].ready]);
  workers[2] = startWorker(options[2]);
  await workers[2].ready;
  const topic = 'process-recovery';
  const created = await client.createTopics({ topics: [{ name: topic, numPartitions: 1, replicationFactor: 3 }] });
  assert.equal(created.topics[0]?.errorCode, 0);
  const state = async () => Promise.all(workers.map((entry) => entry.state(topic)));
  const initial = await waitFor(async () => {
    const states = await state();
    return states.every((value) => value?.metadata?.isr.length === 3 &&
      value.controllerLeader > 0 && value.controllerLeader === states[0]?.controllerLeader) ? states : undefined;
  }, 'three synchronized replicas');
  const leader = initial[0].controllerLeader;
  const leaderIndex = nodes.findIndex(({ nodeId }) => nodeId === leader);
  assert.ok(leaderIndex >= 0);
  const send = (value) => client.send({ topic, acks: -1, messages: [{ key: value, value }] });
  await send('before');
  assert.equal(workers[leaderIndex].child.kill('SIGKILL'), true);
  assert.equal((await workers[leaderIndex].exited).signal, 'SIGKILL');
  const survivors = workers.filter((_, index) => index !== leaderIndex);
  await waitFor(async () => {
    const states = await Promise.all(survivors.map((entry) => entry.state(topic)));
    const next = states[0]?.controllerLeader;
    return next && next !== leader && states.every((value) => value?.controllerLeader === next &&
      value.metadata?.leaderId !== leader && value.metadata?.isr.length === 2) ? true : undefined;
  }, 'a new controller and two in-sync replicas');
  await send('during');
  workers[leaderIndex] = startWorker(options[leaderIndex]);
  await workers[leaderIndex].ready;
  await waitFor(async () => (await state()).every((value) => value?.metadata?.isr.length === 3) ? true : undefined,
    'the crashed broker to rejoin');
  const rollingIndex = (leaderIndex + 1) % nodes.length;
  assert.deepEqual(await workers[rollingIndex].stop(), { code: 0, signal: null });
  await waitFor(async () => {
    const states = await Promise.all(workers.filter((_, index) => index !== rollingIndex).map((entry) => entry.state(topic)));
    return states.every((value) => value?.metadata?.isr.length === 2) ? true : undefined;
  }, 'the rolling restart to reduce the ISR');
  await send('rolling');
  workers[rollingIndex] = startWorker(options[rollingIndex]);
  await workers[rollingIndex].ready;
  await waitFor(async () => (await state()).every((value) => value?.metadata?.isr.length === 3) ? true : undefined,
    'the restarted broker to rejoin');
  consumer = client.consumer({ groupId: 'process-recovery-reader', autoOffsetReset: 'earliest', fetchMaxWaitMs: 25 });
  consumer.subscribe([topic]);
  const values = [];
  await waitFor(async () => {
    for (const record of await consumer.poll()) {
      values.push(Buffer.from(record.value).toString());
    }
    return values.length >= 3 ? true : undefined;
  }, 'the acknowledged records');
  assert.deepEqual(values, ['before', 'during', 'rolling']);
});
