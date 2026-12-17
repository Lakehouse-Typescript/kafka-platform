import assert from 'node:assert/strict';
import test from 'node:test';
import { produceApiResponse } from '../dist/broker/produce-api-handler.js';
import { KafkaProduceError } from '../dist/errors.js';
import {
  corruptMessage, duplicateSequenceNumber, invalidRecord, invalidTimestamp, notEnoughReplicas,
  requestTimedOut,
} from '../dist/protocol/error-codes.js';
import { decodeProduceResponse, encodeProduceRequest, encodeRecordBatch } from '../dist/protocol/produce.js';
import { decodeRecordSetWithPosition, rewriteRecordSetToLogAppendTime } from '../dist/protocol/record-batch.js';

function fixture() {
  const configs = new Map();
  const appends = [];
  const calls = [];
  const metadata = { leaderId: 1, leaderEpoch: 3, replicas: [1, 2], isr: [1, 2] };
  const log = { logStartOffset: 0n, logEndOffset: 1n,
    async append(bytes, epoch) {appends.push({ bytes, epoch }); return 0n;},
    async advanceHighWatermark(offset) {calls.push(['advance', offset]);},
  };
  const manager = {
    getTopic: (name) => name === 'orders' ? [log] : undefined,
    getTopicId: () => undefined,
    getTopicPartitionMetadata: () => [metadata],
    getTopicConfigValues: () => configs,
    notifyRecordsAppended: () => calls.push(['notify']),
  };
  const context = {
    nodeId: () => 1, autoCreateTopics: () => false, minInSyncReplicas: () => 1,
    clusterResourceName: 'cluster', hasCurrentMetadataLeader: () => true, isAuthorized: () => true,
    brokerMetadata: () => [], requireLogManager: () => manager,
    refreshInSyncReplicas: async () => {}, waitForHighWatermark: async () => true,
    transactionPartitionVerificationEnabled: () => false,
    clientQuotaManager: { recordProducerBytes: (_principal, _client, bytes) => {calls.push(['bytes', bytes]); return 0;} },
  };
  const produce = async (recordSet, acks = 1) => {
    const body = encodeProduceRequest(9, { transactionalId: null, acks, timeoutMs: 100,
      topics: [{ name: 'orders', partitions: [{ partitionIndex: 0, recordSet }] }] });
    const response = await produceApiResponse(context, 9, body, new AbortController().signal,
      'User:test', 'localhost', 'client', { throttleTimeMs: 0, awaitedWaitMs: 0 });
    return response === null ? null : decodeProduceResponse(9, response).topics[0].partitions[0];
  };
  return { configs, appends, calls, metadata, log, context, produce };
}

test('produce applies timestamp policy and reports invalid record times', async () => {
  const f = fixture();
  const now = Date.now();
  const batch = (timestamp) => encodeRecordBatch([{ key: 'k', value: 'v', timestamp }], 1_000_000);
  f.configs.set('message.timestamp.before.max.ms', '10000');
  f.configs.set('message.timestamp.after.max.ms', '10000');
  assert.equal((await f.produce(batch(now))).errorCode, 0);
  assert.equal((await f.produce(batch(now - 100000))).errorCode, invalidTimestamp);
  assert.equal((await f.produce(batch(now + 100000))).errorCode, invalidTimestamp);
  assert.equal((await f.produce(rewriteRecordSetToLogAppendTime(batch(now), BigInt(now)))).errorCode, invalidTimestamp);
  f.configs.set('message.timestamp.type', 'LogAppendTime');
  const result = await f.produce(batch(1));
  assert.equal(result.errorCode, 0);
  assert.ok(result.logAppendTimeMs >= BigInt(now));
  const decoded = decodeRecordSetWithPosition(f.appends.at(-1).bytes);
  assert.equal(decoded.batches[0].usesLogAppendTime, true);
  assert.equal(decoded.records[0].timestamp, result.logAppendTimeMs);
  assert.equal((await f.produce(rewriteRecordSetToLogAppendTime(batch(now), BigInt(now)))).errorCode, invalidTimestamp);
  f.configs.set('message.timestamp.type', 'unknown');
  assert.equal((await f.produce(batch(now))).errorCode, invalidRecord);
  f.configs.set('message.timestamp.type', 'CreateTime');
  f.configs.set('message.timestamp.before.max.ms', 'invalid');
  assert.equal((await f.produce(batch(now))).errorCode, invalidRecord);
  f.configs.set('message.timestamp.before.max.ms', '9223372036854775808');
  assert.equal((await f.produce(batch(now))).errorCode, invalidRecord);
  f.configs.set('max.decompressed.message.bytes', '0');
  assert.equal((await f.produce(batch(now))).errorCode, invalidRecord);
});

test('produce handles corrupt batches, replication outcomes and duplicate sequences', async () => {
  const f = fixture();
  const batch = encodeRecordBatch([{ key: 'k', value: 'v' }], 1_000_000);
  const corrupted = Uint8Array.from(batch);
  corrupted[17] ^= 1;
  assert.equal((await f.produce(corrupted)).errorCode, corruptMessage);
  f.configs.set('min.insync.replicas', '2');
  f.metadata.isr = [1];
  assert.equal((await f.produce(batch, -1)).errorCode, notEnoughReplicas);
  f.metadata.isr = [1, 2];
  f.context.waitForHighWatermark = async () => false;
  assert.equal((await f.produce(batch, -1)).errorCode, requestTimedOut);
  f.log.append = async () => {throw new KafkaProduceError(duplicateSequenceNumber, 'duplicate', 4n, 5n);};
  assert.equal((await f.produce(batch, -1)).errorCode, requestTimedOut);
  f.context.waitForHighWatermark = async () => true;
  const duplicate = await f.produce(batch, -1);
  assert.equal(duplicate.errorCode, duplicateSequenceNumber);
  assert.equal(duplicate.baseOffset, 4n);
});
