import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { createServer } from 'node:net';
import { fileURLToPath } from 'node:url';
import test from 'node:test';
import { encodeMetadataResponse } from '../dist/broker/protocol.js';
import { KafkaDecoder, KafkaEncoder } from '../dist/protocol/codec.js';
import { encodeFetchResponse } from '../dist/protocol/fetch.js';
import { decodeListOffsetsRequest, encodeListOffsetsResponse } from '../dist/protocol/list-offsets.js';
import { encodeRecordBatch } from '../dist/protocol/produce.js';
import { encodeFrame, KafkaFrameDecoder, requestHeaderVersionForApi } from '../dist/protocol/frame.js';

const apiVersions = [
  { key: 1, min: 4, max: 4 }, { key: 2, min: 1, max: 1 },
  { key: 3, min: 0, max: 0 }, { key: 18, min: 0, max: 3 },
];
const topicId = Buffer.alloc(16, 1).toString('base64url');
const replacementTopicId = Buffer.alloc(16, 2).toString('base64url');

function versionsResponse(correlationId, version, mode) {
  const versions = apiVersions.map((entry) => {
    if (mode === 'topic-id-change' && entry.key === 1) {return { ...entry, max: 13 };}
    if (mode === 'topic-id-change' && entry.key === 3) {return { ...entry, max: 12 };}
    return entry.key === 1 && mode === 'fetch-error' ? { ...entry, max: 7 } : entry;
  });
  const body = new KafkaEncoder().writeInt16(0);
  if (version === 0) {
    body.writeArray(versions, ({ key, min, max }, output) => output.writeInt16(key).writeInt16(min).writeInt16(max));
    return new KafkaEncoder().writeInt32(correlationId).writeRawBytes(body.toUint8Array()).toUint8Array();
  }
  body.writeCompactArray(versions, ({ key, min, max }, output) =>
    output.writeInt16(key).writeInt16(min).writeInt16(max).writeTaggedFields()).writeInt32(0).writeTaggedFields();
  return new KafkaEncoder().writeInt32(correlationId).writeTaggedFields().writeRawBytes(body.toUint8Array()).toUint8Array();
}

function metadataResponse(correlationId, brokers, mode, version) {
  if (mode === 'topic-id-change') {
    assert.equal(version, 12);
    const body = encodeMetadataResponse(version, brokers.map((broker) => ({ ...broker, host: '127.0.0.1' })), [{
      name: 'orders', topicId, errorCode: 0, partitions: [{ partition: 0, leaderId: 1, leaderEpoch: 0,
        replicas: [1, 2], isr: [1, 2] }],
    }], 1, 'cluster');
    return new KafkaEncoder().writeInt32(correlationId).writeTaggedFields().writeRawBytes(body).toUint8Array();
  }
  const topicError = mode === 'topic-error' ? 3 : 0;
  const partitionError = mode === 'partition-error' ? 6 : 0;
  let replicas = [1, 2];
  if (mode === 'no-replicas') {replicas = [];}
  if (mode === 'unknown-broker') {replicas = [1, 9];}
  return new KafkaEncoder().writeInt32(correlationId)
    .writeArray(brokers, ({ nodeId, port }, output) => output.writeInt32(nodeId).writeString('127.0.0.1').writeInt32(port))
    .writeArray(['orders'], (name, output) => output.writeInt16(topicError).writeString(name)
      .writeArray([0], (_partition, partition) => partition.writeInt16(partitionError).writeInt32(0).writeInt32(1)
        .writeArray(replicas, (id, ids) => ids.writeInt32(id))
        .writeArray([1, 2], (id, ids) => ids.writeInt32(id))))
    .toUint8Array();
}

async function replicaBrokers(t, mode) {
  const brokers = [];
  const servers = [];
  const sockets = new Set();
  const fetchedOffsets = new Map();
  t.after(async () => {
    for (const socket of sockets) {socket.destroy();}
    await Promise.all(servers.map((server) => new Promise((resolve) => server.close(resolve))));
  });
  for (const nodeId of [1, 2]) {
    const server = createServer((socket) => {
      sockets.add(socket);
      socket.once('close', () => sockets.delete(socket));
      socket.on('error', () => undefined);
      const frames = new KafkaFrameDecoder();
      socket.on('data', (chunk) => {
        for (const frame of frames.push(chunk)) {
          const request = new KafkaDecoder(frame);
          const key = request.readInt16();
          const version = request.readInt16();
          const correlationId = request.readInt32();
          request.readNullableString();
          if (requestHeaderVersionForApi(key, version) > 1) {request.readTaggedFields();}
          let response;
          if (key === 18) {
            response = versionsResponse(correlationId, version, mode);
          } else if (key === 3) {
            response = metadataResponse(correlationId, brokers, mode, version);
          } else if (key === 2) {
            const offsets = decodeListOffsetsRequest(version, request.readRawBytes(request.remaining));
            const topics = mode === 'offset-missing' ? [] : offsets.topics.map(({ name, partitions }) => ({
              name, partitions: partitions.map(({ partitionIndex }) => ({
                partitionIndex, errorCode: mode === 'offset-error' ? 6 : 0, timestamp: -1n,
                offset: mode === 'offset-unmatched' ? -1n : 0n,
              })),
            }));
            response = new KafkaEncoder().writeInt32(correlationId)
              .writeRawBytes(encodeListOffsetsResponse(version, { throttleTimeMs: 0, topics })).toUint8Array();
          } else if (key === 1 && mode === 'topic-id-change') {
            assert.equal(version, 13);
            assert.equal(request.readInt32(), -2);
            request.readInt32(); request.readInt32(); request.readInt32(); request.readInt8();
            request.readInt32(); request.readInt32();
            const firstFetch = !fetchedOffsets.has(nodeId);
            const topics = request.readCompactArray((topic) => {
              const id = Buffer.from(topic.readRawBytes(16)).toString('base64url');
              const partitions = topic.readCompactArray((partition) => {
                const partitionIndex = partition.readInt32();
                partition.readInt32();
                const fetchOffset = partition.readInt64();
                partition.readInt32(); partition.readInt64(); partition.readInt32(); partition.readTaggedFields();
                fetchedOffsets.set(nodeId, [...(fetchedOffsets.get(nodeId) ?? []), fetchOffset]);
                return { partitionIndex, errorCode: 0, highWatermark: 3n, lastStableOffset: 3n,
                  abortedTransactions: null, records: fetchOffset === 0n
                    ? encodeRecordBatch([{ value: 'record' }], 10_000, { baseOffset: 0n, baseTimestamp: 1n }) : null };
              });
              topic.readTaggedFields();
              return { name: null, topicId: nodeId === 2 && firstFetch
                ? replacementTopicId : id, partitions };
            });
            response = new KafkaEncoder().writeInt32(correlationId).writeTaggedFields()
              .writeRawBytes(encodeFetchResponse(version, topics)).toUint8Array();
          } else if (key === 1) {
            assert.equal(version, mode === 'fetch-error' ? 7 : 4);
            assert.equal(request.readInt32(), -2);
            request.readInt32();
            request.readInt32();
            request.readInt32();
            request.readInt8();
            if (version >= 7) {
              request.readInt32();
              request.readInt32();
            }
            const topics = request.readArray((input) => ({
              name: input.readString(),
              partitions: input.readArray((partition) => {
                const partitionIndex = partition.readInt32();
                const offset = partition.readInt64();
                if (version >= 5) {partition.readInt64();}
                partition.readInt32();
                fetchedOffsets.set(nodeId, [...(fetchedOffsets.get(nodeId) ?? []), offset]);
                const firstFetch = fetchedOffsets.get(nodeId).length === 1;
                if (nodeId === 2 && firstFetch && mode === 'retry') {
                  return { partitionIndex, errorCode: 6, highWatermark: 0n, lastStableOffset: 0n,
                    abortedTransactions: null, records: null };
                }
                const records = offset === 0n ? encodeRecordBatch(
                  [{ value: mode === 'checksum' && nodeId === 2 ? 'different' : 'record' }],
                  10_000, { baseOffset: mode === 'offset' && nodeId === 2 ? 1n : 0n, baseTimestamp: 1n },
                ) : null;
                return { partitionIndex, errorCode: 0, highWatermark: 3n, lastStableOffset: 3n,
                  abortedTransactions: null, records };
              }),
            }));
            const firstFetch = fetchedOffsets.get(nodeId)?.length === 1;
            const omit = firstFetch && (mode === 'all-omitted' || (mode === 'omitted' && nodeId === 2));
            const resultTopics = omit ? [] : topics;
            const fetchError = mode === 'fetch-error' && nodeId === 2 && firstFetch ? 70 : 0;
            if (mode === 'duplicate' && nodeId === 2) {
              for (const topic of resultTopics) {
                const partition = topic.partitions[0];
                topic.partitions.push(firstFetch ? partition : { ...partition, partitionIndex: 9 });
              }
            }
            response = new KafkaEncoder().writeInt32(correlationId)
              .writeRawBytes(encodeFetchResponse(version, resultTopics, { errorCode: fetchError })).toUint8Array();
          } else {
            throw new Error(`Unexpected Kafka API ${key}`);
          }
          if (key === 1) {
            setTimeout(() => {if (!socket.destroyed) {socket.write(encodeFrame(response));}}, 10);
          } else {
            socket.write(encodeFrame(response));
          }
        }
      });
    });
    servers.push(server);
    await new Promise((resolve, reject) => server.once('error', reject).listen(0, '127.0.0.1', resolve));
    brokers.push({ nodeId, port: server.address().port });
  }
  return { address: `127.0.0.1:${brokers[0].port}`, fetchedOffsets };
}

test('replica verifier compares batches from multiple brokers', { timeout: 90_000 }, async (t) => {
  for (const mode of ['aligned', 'interrupt', 'checksum', 'offset', 'retry', 'fetch-error', 'omitted', 'all-omitted', 'duplicate', 'topic-id-change']) {
    await t.test(mode, async (t) => {
      const { address, fetchedOffsets } = await replicaBrokers(t, mode);
      const path = fileURLToPath(new URL('../dist/bin/kafka-replica-verification.js', import.meta.url));
      const child = spawn(process.execPath, [path, '--broker-list', address, '--time', 'earliest',
        '--max-wait-ms', '10', '--report-interval-ms', '50'], { stdio: ['ignore', 'pipe', 'pipe'] });
      let stdout = '';
      let stderr = '';
      child.stdout.setEncoding('utf8').on('data', (chunk) => {stdout += chunk;});
      child.stderr.setEncoding('utf8').on('data', (chunk) => {stderr += chunk;});
      const closed = new Promise((resolve, reject) => {
        child.once('error', reject);
        child.once('close', (code, signal) => resolve({ code, signal }));
      });
      const deadline = Date.now() + 15_000;
      try {
        const expected = { aligned: 'max lag is', interrupt: 'max lag is', checksum: 'unmatched checksum', offset: "doesn't match replica",
          retry: 'max lag is', 'fetch-error': 'max lag is', omitted: 'max lag is', 'all-omitted': 'max lag is', duplicate: 'max lag is',
          'topic-id-change': 'max lag is' }[mode];
        const recovered = () => {
          if (mode === 'aligned' || mode === 'interrupt') {
            return [1, 2].every((broker) => fetchedOffsets.get(broker)?.includes(0n) && fetchedOffsets.get(broker)?.includes(1n));
          }
          return !['retry', 'fetch-error', 'omitted', 'all-omitted', 'duplicate', 'topic-id-change'].includes(mode) ||
            fetchedOffsets.get(2)?.includes(1n);
        };
        while ((!stdout.includes(expected) || !recovered()) && child.exitCode === null && Date.now() < deadline) {
          await new Promise((resolve) => setTimeout(resolve, 20));
        }
        assert.ok(stdout.includes(expected), `${stdout}\n${stderr}`);
        if (mode === 'aligned' || mode === 'interrupt') {
          for (const offsets of fetchedOffsets.values()) {assert.ok(offsets.includes(0n) && offsets.includes(1n));}
          assert.equal(fetchedOffsets.size, 2);
        }
        if (['retry', 'fetch-error', 'omitted', 'all-omitted', 'duplicate', 'topic-id-change'].includes(mode)) {
          const offsets = fetchedOffsets.get(2);
          assert.ok(offsets.filter((offset) => offset === 0n).length >= 2);
          assert.ok(offsets.includes(1n));
          const message = { retry: /for orders partition 0 failed/u, 'fetch-error': /Fetch from broker 2 failed/u,
            omitted: /omitted orders partition 0/u, 'all-omitted': /omitted orders partition 0/u,
            duplicate: /returned orders partition 0 twice/u, 'topic-id-change': /returned an unknown topic ID/u }[mode];
          assert.match(stderr, message);
        }
      } finally {
        if (mode !== 'offset' && child.exitCode === null) {child.kill(mode === 'interrupt' ? 'SIGINT' : 'SIGTERM');}
        const forceStop = setTimeout(() => child.kill('SIGKILL'), 5_000);
        const result = await closed;
        clearTimeout(forceStop);
        assert.equal(result.signal, null, stderr);
        assert.equal(result.code, { offset: 1, interrupt: 130 }[mode] ?? 143, stderr);
      }
    });
  }
});

test('replica verifier reports incomplete metadata and offset responses', { timeout: 120_000 }, async (t) => {
  const cases = [
    ['topic-error', /Could not describe topic orders/u],
    ['partition-error', /Could not describe orders partition 0/u],
    ['no-replicas', /orders partition 0 has no replica brokers/u],
    ['unknown-broker', /no address for replica broker 9/u],
    ['offset-missing', /ListOffsets response omitted orders partition 0/u],
    ['offset-error', /Could not find the initial offset for orders partition 0/u],
    ['offset-unmatched', /No offset matched --time for orders partition 0/u],
  ];
  const path = fileURLToPath(new URL('../dist/bin/kafka-replica-verification.js', import.meta.url));
  for (const [mode, message] of cases) {
    await t.test(mode, async (t) => {
      const { address } = await replicaBrokers(t, mode);
      const time = mode === 'offset-unmatched' ? ['--time', 'latest'] : [];
      const child = spawn(process.execPath, [path, '--broker-list', address, ...time], { stdio: ['ignore', 'pipe', 'pipe'] });
      let stderr = '';
      child.stderr.setEncoding('utf8').on('data', (chunk) => {stderr += chunk;});
      child.stdout.resume();
      const timeout = setTimeout(() => child.kill('SIGKILL'), 15_000);
      try {
        const code = await new Promise((resolve, reject) => {
          child.once('error', reject);
          child.once('close', resolve);
        });
        assert.equal(code, 1, stderr);
        assert.match(stderr, message);
      } finally {
        clearTimeout(timeout);
        if (child.exitCode === null) {child.kill('SIGKILL');}
      }
    });
  }
});
