import assert from 'node:assert/strict';
import test from 'node:test';
import { produceApiResponse } from '../dist/broker/produce-api-handler.js';
import { KafkaProduceError } from '../dist/errors.js';
import {
  concurrentTransactions, coordinatorLoadInProgress, coordinatorNotAvailable, corruptMessage, duplicateSequenceNumber,
  invalidRecord, invalidTimestamp, invalidTransactionState, networkException, notCoordinator, notEnoughReplicas,
  notEnoughReplicasAfterAppend, notLeaderOrFollower,
  producerFenced, requestTimedOut, transactionAbortable,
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
    getTopicPartitionMetadataForPartition: (_name, partition) => partition === 0 ? metadata : undefined,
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
  const produce = async (recordSet, acks = 1, transactionalId = null, apiVersion = 9, topic = 'orders') => {
    const body = encodeProduceRequest(apiVersion, { transactionalId, acks, timeoutMs: 100,
      topics: [{ name: topic, partitions: [{ partitionIndex: 0, recordSet }] }] });
    const response = await produceApiResponse(context, apiVersion, body, new AbortController().signal,
      'User:test', 'localhost', 'client', { throttleTimeMs: 0, awaitedWaitMs: 0 });
    return response === null ? null : decodeProduceResponse(apiVersion, response).topics[0].partitions[0];
  };
  return { configs, appends, calls, metadata, log, context, produce };
}

test('produce rejects broker-managed internal topics', async () => {
  const f = fixture();
  const batch = encodeRecordBatch([{ key: 'key', value: 'value' }], 1_000_000);
  for (const topic of ['__consumer_offsets', '__transaction_state', '__share_group_state']) {
    assert.notEqual((await f.produce(batch, 1, null, 9, topic)).errorCode, 0);
  }
  assert.equal(f.appends.length, 0);
  assert.equal((await f.produce(batch)).errorCode, 0);
});

test('multi-partition produce refreshes only the requested partition metadata', async () => {
  const f = fixture();
  const manager = f.context.requireLogManager();
  const count = 128;
  const metadata = Array.from({ length: count }, (_, partition) => ({ ...f.metadata, partition }));
  let bulkReads = 0;
  let partitionReads = 0;
  manager.getTopic = () => Array(count).fill(f.log);
  manager.getTopicPartitionMetadata = () => {bulkReads += 1; return metadata.slice();};
  manager.getTopicPartitionMetadataForPartition = (_name, partition) => {
    partitionReads += 1;
    return metadata[partition];
  };
  f.context.refreshInSyncReplicas = async (_name, partition) => {
    if (partition === 17) {metadata[partition] = { ...metadata[partition], leaderId: 2 };}
  };
  const recordSet = encodeRecordBatch([{ key: 'k', value: 'v' }], 1_000_000);
  const body = encodeProduceRequest(9, { transactionalId: null, acks: 1, timeoutMs: 100,
    topics: [{ name: 'orders', partitions: metadata.map((_, partitionIndex) => ({ partitionIndex, recordSet })) }] });
  const response = await produceApiResponse(f.context, 9, body, new AbortController().signal,
    'User:test', 'localhost', 'client', { throttleTimeMs: 0, awaitedWaitMs: 0 });
  const partitions = decodeProduceResponse(9, response).topics[0].partitions;
  assert.equal(partitions.find((partition) => partition.partitionIndex === 17).errorCode, notLeaderOrFollower);
  assert.equal(partitions.filter((partition) => partition.errorCode === 0).length, count - 1);
  assert.equal(f.appends.length, count - 1);
  assert.equal(bulkReads, 1);
  assert.equal(partitionReads, count * 2 - 1);
});

test('produce checks the current ISR after appending', async () => {
  const f = fixture();
  const manager = f.context.requireLogManager();
  let current = f.metadata;
  manager.getTopicPartitionMetadataForPartition = () => current;
  f.configs.set('min.insync.replicas', '2');
  f.log.append = async () => {current = { ...current, isr: [1] }; return 0n;};
  const batch = encodeRecordBatch([{ key: 'k', value: 'v' }], 1_000_000);
  assert.equal((await f.produce(batch, -1)).errorCode, notEnoughReplicasAfterAppend);
});

test('acks=all waits for its own batch when appends overlap', async () => {
  const f = fixture();
  const waits = [];
  let releaseFirst;
  const firstAppended = new Promise((resolve) => { releaseFirst = resolve; });
  f.log.logEndOffset = 0n;
  f.log.append = async () => {
    const base = f.log.logEndOffset;
    f.log.logEndOffset += base === 0n ? 2n : 1n;
    if (base === 0n) {
      await firstAppended;
    } else {
      releaseFirst();
    }
    return base;
  };
  f.context.waitForHighWatermark = async (_manager, _log, offset) => { waits.push(offset); return true; };
  const first = encodeRecordBatch([{ value: 'a' }, { value: 'b' }], 1_000_000);
  const second = encodeRecordBatch([{ value: 'c' }], 1_000_000);
  const responses = await Promise.all([f.produce(first, -1), f.produce(second, -1)]);
  assert.deepEqual(responses.map(({ errorCode }) => errorCode), [0, 0]);
  assert.deepEqual(waits.sort(compareBigInt), [2n, 3n]);
});

function compareBigInt(left, right) {
  if (left < right) {
    return -1;
  }
  if (left > right) {
    return 1;
  }
  return 0;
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

test('CreateTime checks the full range across compressed batches and ignores missing timestamps', async () => {
  const f = fixture();
  const now = Date.now();
  f.configs.set('message.timestamp.before.max.ms', '60000');
  f.configs.set('message.timestamp.after.max.ms', '60000');
  const batch = (times) => encodeRecordBatch(times.map((timestamp) => ({ value: 'v', timestamp })),
    10_000, { compression: 'gzip' });
  const good = batch([now, -1, now]);
  assert.equal((await f.produce(good)).errorCode, 0);
  for (const outlier of [now - 600_000, now + 600_000]) {
    const mixed = Buffer.concat([good, batch([now, outlier, now]), good]);
    assert.equal((await f.produce(mixed)).errorCode, invalidTimestamp);
    mixed[mixed.length - 1] ^= 1;
    assert.equal((await f.produce(mixed)).errorCode, corruptMessage);
  }
  assert.equal(f.appends.length, 1);
});

test('legacy transactional produce maps verification failures to its supported errors', async () => {
  const f = fixture();
  const batch = encodeRecordBatch([{ key: 'k', value: 'v' }], 1_000_000, {
    producerId: 7n, producerEpoch: 2, baseSequence: 0, isTransactional: true,
  });
  let verification;
  let result;
  const manager = {
    async appendTransactional(_id, _topic, _partition, _bytes, _epoch, register) {
      await register(7n, 2);
      return 0n;
    },
    async verifyPartitions(...args) {verification = args; return result;},
  };
  f.context.transactionPartitionVerificationEnabled = () => true;
  f.context.requireTransactionManager = () => manager;
  for (const [errorCode, expected] of [[0, 0], [transactionAbortable, invalidTransactionState],
    ...[networkException, coordinatorLoadInProgress, coordinatorNotAvailable, notCoordinator, concurrentTransactions]
      .map((code) => [code, notEnoughReplicas]), [producerFenced, producerFenced]]) {
    result = [errorCode];
    assert.equal((await f.produce(batch, 1, 'orders-txn')).errorCode, expected);
    assert.deepEqual(verification.slice(0, 4), ['orders-txn', 7n, 2, [{ topic: 'orders', partition: 0 }]]);
  }
  result = [];
  assert.equal((await f.produce(batch, 1, 'orders-txn')).errorCode, notEnoughReplicas);
  let forwarded;
  f.context.ensureTransactionPartition = async (...args) => {forwarded = args; return transactionAbortable;};
  assert.equal((await f.produce(batch, 1, 'orders-txn')).errorCode, invalidTransactionState);
  assert.deepEqual(forwarded, ['orders-txn', 7n, 2, 'orders', 0, true]);
});

test('transaction v2 produce registers partitions and reports registration failures', async () => {
  const f = fixture();
  const batch = encodeRecordBatch([{ key: 'k', value: 'v' }], 1_000_000, {
    producerId: 7n, producerEpoch: 2, baseSequence: 0, isTransactional: true,
  });
  const plain = encodeRecordBatch([{ key: 'k', value: 'v' }], 1_000_000);
  let featureLevel = 2;
  let registrationResult = 0;
  const registrations = [];
  const callbacks = [];
  f.context.requireLogManager().getFeatureLevel = (name) => {
    assert.equal(name, 'transaction.version');
    return featureLevel;
  };
  f.context.requireTransactionManager = () => ({
    async appendTransactional(_id, _topic, _partition, _bytes, _epoch, register) {
      callbacks.push(Boolean(register));
      await register?.(7n, 2);
      return 0n;
    },
    async addPartitions(...args) {registrations.push(args); return registrationResult;},
  });
  assert.equal((await f.produce(batch, 1, 'orders-txn', 12)).errorCode, 0);
  assert.deepEqual(registrations, [['orders-txn', 7n, 2, [{ topic: 'orders', partition: 0 }]]]);
  registrationResult = producerFenced;
  assert.equal((await f.produce(batch, 1, 'orders-txn', 12)).errorCode, producerFenced);
  assert.equal((await f.produce(plain, 1, 'orders-txn', 12)).errorCode, invalidRecord);
  featureLevel = 1;
  assert.equal((await f.produce(batch, 1, 'orders-txn', 12)).errorCode, 0);
  assert.deepEqual(callbacks, [true, true, false]);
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
  assert.equal(duplicate.errorCode, 0);
  assert.equal(duplicate.baseOffset, 4n);
  assert.equal((await f.produce(Buffer.concat([batch, batch]), -1)).errorCode, duplicateSequenceNumber);
  f.context.waitForHighWatermark = async () => {f.metadata.leaderId = 2; return true;};
  assert.equal((await f.produce(batch, -1)).errorCode, notLeaderOrFollower);
  f.metadata.leaderId = 1;
  assert.equal((await f.produce(batch, 1)).errorCode, 0);
  f.context.waitForHighWatermark = async () => {f.metadata.isr = [1]; return true;};
  assert.equal((await f.produce(batch, -1)).errorCode, notEnoughReplicasAfterAppend);
  f.metadata.isr = [1, 2];
  f.log.append = async () => {throw new KafkaProduceError(duplicateSequenceNumber, 'unknown offset');};
  assert.equal((await f.produce(batch, -1)).errorCode, duplicateSequenceNumber);
});
