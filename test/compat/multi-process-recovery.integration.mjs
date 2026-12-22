import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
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
    get logs() { return logs.slice(-4000); },
    async state(topic, diagnostics = false) {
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
        child.send({ id, topic, diagnostics }, (error) => {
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

async function waitFor(read, description, timeoutMs = 90_000, pollIntervalMs = 200) {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    const value = await read();
    if (value !== undefined) {
      return value;
    }
    await sleep(pollIntervalMs);
  }
  assert.fail('Timed out waiting for ' + description);
}

test('three processes recover during idempotent production, leader failover, and rolling restart', { timeout: 480_000 }, async (t) => {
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
  const producers = [];
  const client = new KafkaClient({ brokers: brokers.map(({ host, port }) => `${host}:${port}`),
    requestTimeoutMs: 30_000, deliveryTimeoutMs: 90_000, idempotent: true });
  let consumer;
  t.after(async () => {
    await consumer?.close().catch(() => undefined);
    client.disconnect();
    for (const producer of producers) {producer.disconnect();}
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
  const created = await client.createTopics({ topics: [{ name: topic, numPartitions: 16, replicationFactor: 3 }] });
  assert.equal(created.topics[0]?.errorCode, 0);
  const state = async () => Promise.all(workers.map((entry) => entry.state(topic)));
  const waitForCluster = async (read, description) => {
    try {
      return await waitFor(read, description);
    } catch (cause) {
      const states = await Promise.all(workers.map((entry) => entry.state(topic, true)));
      const details = workers.map((entry, index) =>
        `Broker ${nodes[index].nodeId}: ${JSON.stringify(states[index]) ?? 'unavailable'}\n${entry.logs}`,
      ).join('\n');
      throw new Error(`${cause.message}\n${details}`, { cause });
    }
  };
  const initial = await waitForCluster(async () => {
    const states = await state();
    return states.every((value) => value?.metadata?.isr.length === 3 &&
      value.controllerLeader > 0 && value.controllerLeader === states[0]?.controllerLeader) ? states : undefined;
  }, 'three synchronized replicas');
  const leader = initial[0].controllerLeader;
  const leaderIndex = nodes.findIndex(({ nodeId }) => nodeId === leader);
  assert.ok(leaderIndex >= 0);
  const acknowledgedOffsets = new Map();
  const send = async (value) => {
    const metadata = await client.send({
      topic,
      acks: -1,
      messages: [{ key: value, value, partition: 0 }],
    });
    const partition = metadata.find(({ partition: partitionIndex }) => partitionIndex === 0);
    assert.ok(partition?.baseOffset !== null && partition?.baseOffset !== undefined);
    acknowledgedOffsets.set(value, partition.baseOffset);
  };
  await send('before');
  assert.equal(workers[leaderIndex].child.kill('SIGKILL'), true);
  assert.equal((await workers[leaderIndex].exited).signal, 'SIGKILL');
  const survivors = workers.filter((_, index) => index !== leaderIndex);
  await waitForCluster(async () => {
    const states = await Promise.all(survivors.map((entry) => entry.state(topic)));
    const next = states[0]?.controllerLeader;
    return next && next !== leader && states.every((value) => value?.controllerLeader === next &&
      value.metadata?.leaderId !== leader && value.metadata?.isr.length === 2) ? true : undefined;
  }, 'a new controller and two in-sync replicas');
  await send('during');
  workers[leaderIndex] = startWorker(options[leaderIndex]);
  await workers[leaderIndex].ready;
  await waitForCluster(async () => (await state()).every((value) => value?.metadata?.isr.length === 3) ? true : undefined,
    'the crashed broker to rejoin');
  const rollingIndex = (leaderIndex + 1) % nodes.length;
  assert.deepEqual(await workers[rollingIndex].stop(), { code: 0, signal: null });
  await waitForCluster(async () => {
    const states = await Promise.all(workers.filter((_, index) => index !== rollingIndex).map((entry) => entry.state(topic)));
    return states.every((value) => value?.metadata?.isr.length === 2) ? true : undefined;
  }, 'the rolling restart to reduce the ISR');
  await send('rolling');
  workers[rollingIndex] = startWorker(options[rollingIndex]);
  await workers[rollingIndex].ready;
  await waitForCluster(async () => (await state()).every((value) => value?.metadata?.isr.length === 3) ? true : undefined,
    'the restarted broker to rejoin');

  const current = await state();
  const partitionLeader = current[0]?.metadata?.leaderId;
  assert.ok(partitionLeader !== undefined && partitionLeader > 0);
  const partitionLeaderIndex = nodes.findIndex(({ nodeId }) => nodeId === partitionLeader);
  assert.ok(partitionLeaderIndex >= 0);

  let produceResponses = 0;
  const producerCount = 8;
  const messagesPerProducer = 1_000;
  const stressProducers = Array.from({ length: producerCount }, (_, producerIndex) => {
    const producer = new KafkaClient({
      brokers: brokers.map(({ host, port }) => `${host}:${port}`),
      clientId: `process-recovery-producer-${producerIndex}-${randomUUID()}`,
      requestTimeoutMs: 30_000,
      deliveryTimeoutMs: 120_000,
      lingerMs: 1,
      idempotent: true,
      onRequest(event) {
        if (event.apiKey === 0) {produceResponses++;}
      },
    });
    producers.push(producer);
    return producer;
  });
  await Promise.all(stressProducers.map((producer) => producer.connect()));
  const messageBatches = stressProducers.map((_, producerIndex) =>
    Array.from({ length: messagesPerProducer }, (_, sequence) => {
      const key = `failover-${producerIndex}-${sequence}`;
      const value = `${key}-${'x'.repeat(512)}`;
      return { key, value, partition: 0 };
    }));
  let completedProducerSends = 0;
  let producerResults;
  let producerFailure;
  const producerSends = stressProducers.map((producer, index) =>
    producer.send({ topic, acks: -1, messages: messageBatches[index] }).then((metadata) => {
      completedProducerSends++;
      return { messages: messageBatches[index], metadata };
    }));
  const producerCompletion = Promise.all(producerSends).then(
    (results) => {producerResults = results;},
    (error) => {producerFailure = error;},
  );
  await waitFor(() => {
    if (producerFailure) {throw producerFailure;}
    return produceResponses > 0 && completedProducerSends < producerCount ? true : undefined;
  }, 'an active Produce response with other producer batches in flight', 30_000, 1);

  assert.equal(workers[partitionLeaderIndex].child.kill('SIGKILL'), true);
  assert.equal((await workers[partitionLeaderIndex].exited).signal, 'SIGKILL');
  const partitionSurvivors = workers.filter((_, index) => index !== partitionLeaderIndex);
  await waitForCluster(async () => {
    const states = await Promise.all(partitionSurvivors.map((entry) => entry.state(topic)));
    const nextLeader = states[0]?.metadata?.leaderId;
    return nextLeader !== undefined && nextLeader !== partitionLeader && states.every((value) =>
      value?.metadata?.leaderId === nextLeader && value.metadata.isr.length === 2) ? true : undefined;
  }, 'partition leader failover with idempotent sends in flight');
  await producerCompletion;
  if (producerFailure) {throw producerFailure;}
  assert.equal(producerResults?.length, producerCount);
  for (const { messages, metadata } of producerResults) {
    const partition = metadata.find(({ partition: partitionIndex }) => partitionIndex === 0);
    if (partition?.baseOffset !== null && partition?.baseOffset !== undefined) {
      messages.forEach((message, index) => {
        acknowledgedOffsets.set(message.value, partition.baseOffset + BigInt(index));
      });
    }
  }
  const stressValues = new Set(messageBatches.flatMap((messages) => messages.map(({ value }) => value)));
  const expectedValues = new Set([...acknowledgedOffsets.keys(), ...stressValues]);

  workers[partitionLeaderIndex] = startWorker(options[partitionLeaderIndex]);
  await workers[partitionLeaderIndex].ready;
  await waitForCluster(async () => (await state()).every((value) => value?.metadata?.isr.length === 3) ? true : undefined,
    'the partition leader to rejoin');

  consumer = client.consumer({ groupId: 'process-recovery-reader', autoOffsetReset: 'earliest', fetchMaxWaitMs: 25 });
  consumer.subscribe([topic]);
  const recoveredRecords = [];
  const recoveredValues = new Set();
  await waitFor(async () => {
    const records = await consumer.poll();
    recoveredRecords.push(...records);
    for (const record of records) {
      const value = Buffer.from(record.value).toString();
      if (expectedValues.has(value)) {recoveredValues.add(value);}
    }
    return recoveredValues.size === expectedValues.size ? true : undefined;
  }, 'every acknowledged and retried record');
  for (let idlePolls = 0; idlePolls < 2;) {
    const records = await consumer.poll();
    recoveredRecords.push(...records);
    if (records.length === 0) {idlePolls++;}
    else {idlePolls = 0;}
    await sleep(25);
  }
  const offsetsByValue = new Map();
  for (const record of recoveredRecords) {
    const value = Buffer.from(record.value).toString();
    if (!expectedValues.has(value)) {continue;}
    const offsets = offsetsByValue.get(value) ?? [];
    offsets.push(BigInt(record.offset));
    offsetsByValue.set(value, offsets);
  }
  assert.equal(new Set(acknowledgedOffsets.values()).size, acknowledgedOffsets.size);
  for (const [value, offset] of acknowledgedOffsets) {
    assert.deepEqual(offsetsByValue.get(value), [offset], `record ${value} must be recovered once at its acknowledged offset`);
  }
  for (const value of stressValues) {
    assert.equal(offsetsByValue.get(value)?.length, 1, `record ${value} must be recovered exactly once`);
  }
});
