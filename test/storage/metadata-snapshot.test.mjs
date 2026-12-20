import assert from 'node:assert/strict';
import { mkdtemp, open, readFile, rm, truncate, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { encodeKafkaMetadataRecord } from '../../dist/protocol/metadata-record.js';
import { encodeRecordBatch } from '../../dist/protocol/produce.js';
import { crc32c } from '../../dist/protocol/crc32c.js';
import {
  decodeKafkaMetadataSnapshot,
  decodeKafkaMetadataSnapshotFile,
  encodeKafkaMetadataSnapshot,
  encodeKafkaMetadataSnapshotBatches,
  KafkaMetadataSnapshotDecoder,
} from '../../dist/storage/metadata-snapshot.js';
import { encodeKafkaControlRecordKey } from '../../dist/storage/bootstrap-snapshot.js';
import { KafkaEncoder } from '../../dist/protocol/codec.js';

const directoryId = 'AQEBAQEBAQEBAQEBAQEBAQ';
const topicId = 'AAAAAAAAAAAAAAAAAAAAAA';
const voters = [{
  nodeId: 1,
  directoryId,
  endpoints: [{ name: 'CONTROLLER', host: 'localhost', port: 9093 }],
  minSupportedKRaftVersion: 0,
  maxSupportedKRaftVersion: 1,
}];
const topicRecord = { type: 'topic', name: 'orders', topicId };
const features = new Map([
  ['metadata.version', 33],
  ['kraft.version', 1],
  ['disabled.feature', 0],
  ['sample.feature', 2],
]);

function snapshotOptions(overrides = {}) {
  return {
    controllerVoters: voters,
    records: [topicRecord],
    featureLevels: features,
    leaderEpoch: 2,
    lastContainedLogTimestamp: 1234,
    maxBatchBytes: 1024 * 1024,
    ...overrides,
  };
}

test('metadata snapshots encode, stream, decode, and decode from disk', async (t) => {
  const options = snapshotOptions();
  const encoded = encodeKafkaMetadataSnapshot(options);
  const batches = [...encodeKafkaMetadataSnapshotBatches(options)];
  assert.ok(batches.length >= 4);
  assert.equal(batches.reduce((size, batch) => size + batch.byteLength, 0), encoded.byteLength);

  const snapshot = decodeKafkaMetadataSnapshot(encoded);
  assert.equal(snapshot.lastContainedLogTimestamp, 1234n);
  assert.equal(snapshot.leaderEpoch, 2);
  assert.equal(snapshot.kraftVersion, 1);
  assert.deepEqual(snapshot.controllerVoters, voters);
  assert.deepEqual(snapshot.records, [topicRecord]);
  assert.equal(snapshot.featureLevels.get('metadata.version'), 33);
  assert.equal(snapshot.featureLevels.get('sample.feature'), 2);
  assert.equal(snapshot.featureLevels.has('kraft.version'), false);
  assert.equal(snapshot.featureLevels.has('disabled.feature'), false);

  const streamingDecoder = new KafkaMetadataSnapshotDecoder();
  for (const batch of batches) {streamingDecoder.appendBatch(batch);}
  assert.deepEqual(streamingDecoder.finish(), snapshot);

  const directory = await mkdtemp(join(tmpdir(), 'kafka-metadata-snapshot-'));
  t.after(() => rm(directory, { recursive: true, force: true }));
  const path = join(directory, 'snapshot.bin');
  await writeFile(path, encoded);
  const fileResult = await decodeKafkaMetadataSnapshotFile(path);
  assert.equal(fileResult.sizeBytes, BigInt(encoded.byteLength));
  assert.deepEqual(fileResult.snapshot, snapshot);
  assert.deepEqual(await readFile(path), Buffer.from(encoded));
});

test('metadata snapshot options and feature levels are validated', () => {
  for (const overrides of [
    { leaderEpoch: -1 },
    { leaderEpoch: 0x8000_0000 },
    { leaderEpoch: 1.5 },
    { lastContainedLogTimestamp: -1 },
    { lastContainedLogTimestamp: Number.MAX_SAFE_INTEGER + 1 },
    { maxBatchBytes: 60 },
    { maxBatchBytes: 0x8000_0000 },
    { records: null },
  ]) {
    assert.throws(() => encodeKafkaMetadataSnapshot(snapshotOptions(overrides)), /options are invalid/);
  }
  assert.throws(() => encodeKafkaMetadataSnapshot(snapshotOptions({ controllerVoters: [] })), /at least one controller voter/);
  assert.throws(() => encodeKafkaMetadataSnapshot(snapshotOptions({ featureLevels: new Map([['kraft.version', 1]]) })), /finalized metadata.version/);
  for (const level of [1.5, 0x8000]) {
    assert.throws(() => encodeKafkaMetadataSnapshot(snapshotOptions({
      featureLevels: new Map([['metadata.version', 1], ['bad.feature', level]]),
    })), /invalid feature level/);
  }
  assert.throws(() => encodeKafkaMetadataSnapshot(snapshotOptions({
    featureLevels: new Map([['metadata.version', 1], ['', 1]]),
  })), /invalid feature level/);
  assert.throws(() => encodeKafkaMetadataSnapshot(snapshotOptions({
    records: [{ type: 'topic', name: 'orders', topicId: 'invalid' }],
  })), /16-byte base64url UUID/);
});

test('metadata snapshot batch generator releases an unfinished records iterator', () => {
  let returned = false;
  const records = {
    [Symbol.iterator]() {
      return {
        next() { return { value: topicRecord, done: false }; },
        return() { returned = true; return { value: undefined, done: true }; },
      };
    },
  };
  const generator = encodeKafkaMetadataSnapshotBatches(snapshotOptions({ records }));
  assert.equal(generator.next().done, false);
  assert.equal(generator.next().done, false);
  assert.equal(generator.next().done, false);
  generator.return();
  assert.equal(returned, true);
});

test('metadata snapshots encode an empty metadata record stream', () => {
  const options = snapshotOptions({ records: [] });
  const batches = [...encodeKafkaMetadataSnapshotBatches(options)];
  assert.equal(batches.length, 3);
  const decoded = decodeKafkaMetadataSnapshot(encodeKafkaMetadataSnapshot(options));
  assert.deepEqual(decoded.records, []);
  assert.equal(decoded.featureLevels.get('metadata.version'), 33);
});

test('static quorum snapshots retain records without a dynamic voter set', () => {
  const decoded = decodeKafkaMetadataSnapshot(encodeKafkaMetadataSnapshot(snapshotOptions({
    kraftVersion: 0, controllerVoters: [],
  })));
  assert.equal(decoded.kraftVersion, 0);
  assert.deepEqual(decoded.controllerVoters, []);
  assert.deepEqual(decoded.records, [topicRecord]);
  assert.equal(decoded.featureLevels.get('metadata.version'), 33);
});

test('snapshot file reads handle short reads and report truncation during recovery', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-snapshot-short-read-'));
  t.after(() => rm(root, { recursive: true, force: true }));
  const path = join(root, 'snapshot.checkpoint');
  await writeFile(path, encodeKafkaMetadataSnapshot(snapshotOptions()));
  const handle = await open(path, 'r');
  const prototype = Object.getPrototypeOf(handle);
  await handle.close();
  const read = prototype.read;
  let calls = 0;
  let truncateDuringRead = false;
  t.mock.method(prototype, 'read', async function (buffer, offset, length, position) {
    calls += 1;
    if (truncateDuringRead && calls === 3) {await truncate(path, 0);}
    return read.call(this, buffer, offset, Math.min(length, 7), position);
  });
  const decoded = await decodeKafkaMetadataSnapshotFile(path);
  assert.deepEqual(decoded.snapshot.records, [topicRecord]);
  assert.ok(calls > 3);
  calls = 0;
  truncateDuringRead = true;
  await assert.rejects(decodeKafkaMetadataSnapshotFile(path), /ended before the next batch was complete/u);
});

test('metadata snapshot decoder rejects missing, malformed, and out-of-order batches', () => {
  assert.throws(() => new KafkaMetadataSnapshotDecoder().finish(), /missing required KRaft records/);
  assert.throws(() => decodeKafkaMetadataSnapshot(Uint8Array.of(1, 2, 3)), /incomplete batch header/);
  const shortBatchLength = Buffer.alloc(12);
  shortBatchLength.writeInt32BE(20, 8);
  assert.throws(() => decodeKafkaMetadataSnapshot(shortBatchLength), /invalid batch length/);
  assert.throws(() => decodeKafkaMetadataSnapshot(new Uint8Array()), /missing required KRaft records/);

  const wrongFirstBatch = encodeRecordBatch([{ key: null, value: encodeKafkaMetadataRecord(topicRecord) }], 4096, {
    partitionLeaderEpoch: 0, baseOffset: 0n, baseTimestamp: 0,
  });
  assert.throws(() => new KafkaMetadataSnapshotDecoder().appendBatch(wrongFirstBatch), /missing its KRaft header/);

  const validBatches = [...encodeKafkaMetadataSnapshotBatches(snapshotOptions())];
  assert.throws(() => new KafkaMetadataSnapshotDecoder().appendBatch(validBatches[1]), /invalid batch sequence/);
  const decoder = new KafkaMetadataSnapshotDecoder();
  decoder.appendBatch(validBatches[0]);
  const wrongEpoch = encodeRecordBatch([{ key: null, value: encodeKafkaMetadataRecord(topicRecord) }], 4096, {
    partitionLeaderEpoch: 3, baseOffset: 3n, baseTimestamp: 1234,
  });
  assert.throws(() => decoder.appendBatch(wrongEpoch), /invalid batch sequence/);

  const controlBatch = (recordType, value, baseOffset) => encodeRecordBatch([{
    key: encodeKafkaControlRecordKey(recordType),
    value,
  }], 4096, {
    partitionLeaderEpoch: 2,
    baseOffset,
    baseTimestamp: 1234,
    isControlBatch: true,
  });
  const versionDecoder = new KafkaMetadataSnapshotDecoder();
  versionDecoder.appendBatch(controlBatch(3, new KafkaEncoder()
    .writeInt16(0).writeInt64(1234n).writeTaggedFields().toUint8Array(), 0n));
  assert.throws(() => versionDecoder.appendBatch(controlBatch(5, new KafkaEncoder()
    .writeInt16(0).writeInt16(2).writeTaggedFields().toUint8Array(), 1n)),
  /unsupported KRaft version/u);
});

test('metadata snapshot decoder rejects late or repeated feature records and unexpected controls', () => {
  const repeatedFeature = [...encodeKafkaMetadataSnapshotBatches(snapshotOptions({
    records: [{ type: 'feature-level', name: 'metadata.version', featureLevel: 33 }],
  }))];
  const repeatedDecoder = new KafkaMetadataSnapshotDecoder();
  repeatedDecoder.appendBatch(repeatedFeature[0]);
  repeatedDecoder.appendBatch(repeatedFeature[1]);
  assert.throws(() => repeatedDecoder.appendBatch(repeatedFeature[2]), /repeated feature level/u);

  const lateFeature = [...encodeKafkaMetadataSnapshotBatches(snapshotOptions({
    records: [topicRecord, { type: 'feature-level', name: 'late.feature', featureLevel: 1 }],
  }))];
  const lateDecoder = new KafkaMetadataSnapshotDecoder();
  lateDecoder.appendBatch(lateFeature[0]);
  lateDecoder.appendBatch(lateFeature[1]);
  assert.throws(() => lateDecoder.appendBatch(lateFeature[2]), /feature level after metadata records/u);

  const unexpectedControl = encodeRecordBatch([{
    key: encodeKafkaControlRecordKey(3),
    value: new KafkaEncoder().writeInt16(0).writeInt64(1234n).writeTaggedFields().toUint8Array(),
  }], 4096, {
    partitionLeaderEpoch: 2,
    baseOffset: 3n,
    baseTimestamp: 1234,
    isControlBatch: true,
  });
  const controlDecoder = new KafkaMetadataSnapshotDecoder();
  controlDecoder.appendBatch([...encodeKafkaMetadataSnapshotBatches(snapshotOptions())][0]);
  assert.throws(() => controlDecoder.appendBatch(unexpectedControl), /unexpected control record/u);
});

test('metadata snapshot decoder validates batch bounds, header timestamps, and control keys', () => {
  const decoder = new KafkaMetadataSnapshotDecoder();
  assert.throws(() => decoder.appendBatch({ byteLength: 100 * 1024 * 1024 + 1 }), /exceeds the supported size/u);

  const controlBatch = (key, value, baseOffset = 0n) => encodeRecordBatch([{ key, value }], 4096, {
    partitionLeaderEpoch: 2,
    baseOffset,
    baseTimestamp: 1234,
    isControlBatch: true,
  });
  const headerValue = (timestamp) => new KafkaEncoder()
    .writeInt16(0).writeInt64(timestamp).writeTaggedFields().toUint8Array();
  assert.throws(() => new KafkaMetadataSnapshotDecoder().appendBatch(controlBatch(
    encodeKafkaControlRecordKey(3), headerValue(-1n))), /invalid header timestamp/u);
  assert.throws(() => new KafkaMetadataSnapshotDecoder().appendBatch(controlBatch(null, headerValue(1n))),
    /must have keys and values/u);
  assert.throws(() => new KafkaMetadataSnapshotDecoder().appendBatch(controlBatch(
    new KafkaEncoder().writeInt16(1).writeInt16(3).toUint8Array(), headerValue(1n))), /unsupported control record key/u);

  const validBatches = [...encodeKafkaMetadataSnapshotBatches(snapshotOptions())];
  const keyedDecoder = new KafkaMetadataSnapshotDecoder();
  keyedDecoder.appendBatch(validBatches[0]);
  const keyedMetadata = encodeRecordBatch([{
    key: Uint8Array.of(1),
    value: encodeKafkaMetadataRecord(topicRecord),
  }], 4096, { partitionLeaderEpoch: 2, baseOffset: 3n, baseTimestamp: 1234 });
  assert.throws(() => keyedDecoder.appendBatch(keyedMetadata), /invalid metadata record/u);

  const countDecoder = new KafkaMetadataSnapshotDecoder();
  countDecoder.appendBatch(validBatches[0]);
  const wrongCount = Buffer.from(encodeRecordBatch([{
    key: null,
    value: encodeKafkaMetadataRecord(topicRecord),
  }], 4096, { partitionLeaderEpoch: 2, baseOffset: 3n, baseTimestamp: 1234 }));
  wrongCount.writeInt32BE(1, 23);
  wrongCount.writeUInt32BE(crc32c(wrongCount.subarray(21)), 17);
  assert.throws(() => countDecoder.appendBatch(wrongCount), /invalid record count or offset range/u);
});

test('metadata snapshot decoder rejects unsupported control and feature record versions', () => {
  const controlBatch = (recordType, value, baseOffset) => encodeRecordBatch([{
    key: encodeKafkaControlRecordKey(recordType),
    value,
  }], 4096, {
    partitionLeaderEpoch: 2,
    baseOffset,
    baseTimestamp: 1234,
    isControlBatch: true,
  });
  const validBatches = [...encodeKafkaMetadataSnapshotBatches(snapshotOptions())];
  const unsupportedHeader = new KafkaMetadataSnapshotDecoder();
  assert.throws(() => unsupportedHeader.appendBatch(controlBatch(3,
    new KafkaEncoder().writeInt16(1).writeInt64(1234n).writeTaggedFields().toUint8Array(), 0n)),
  /unsupported header version/u);

  const unsupportedKRaftRecord = new KafkaMetadataSnapshotDecoder();
  unsupportedKRaftRecord.appendBatch(controlBatch(3,
    new KafkaEncoder().writeInt16(0).writeInt64(1234n).writeTaggedFields().toUint8Array(), 0n));
  assert.throws(() => unsupportedKRaftRecord.appendBatch(controlBatch(5,
    new KafkaEncoder().writeInt16(1).writeInt16(1).writeTaggedFields().toUint8Array(), 1n)),
  /unsupported KRaftVersionRecord version/u);

  const unsupportedFeatureRecord = new KafkaMetadataSnapshotDecoder();
  unsupportedFeatureRecord.appendBatch(validBatches[0]);
  const featureValue = new KafkaEncoder()
    .writeUnsignedVarInt(1)
    .writeUnsignedVarInt(12)
    .writeUnsignedVarInt(1)
    .writeCompactString('sample.feature')
    .writeInt16(1)
    .writeTaggedFields()
    .toUint8Array();
  const malformedFeature = encodeRecordBatch([{ key: null, value: featureValue }], 4096, {
    partitionLeaderEpoch: 2,
    baseOffset: 3n,
    baseTimestamp: 1234,
  });
  assert.throws(() => unsupportedFeatureRecord.appendBatch(malformedFeature), /unsupported metadata record/u);
});

test('metadata snapshot decoder rejects empty and combined batches, missing KRaft records, and malformed footers', () => {
  const validBatches = [...encodeKafkaMetadataSnapshotBatches(snapshotOptions())];
  const combined = Buffer.concat([Buffer.from(validBatches[0]), Buffer.from(validBatches[1])]);
  assert.throws(() => new KafkaMetadataSnapshotDecoder().appendBatch(combined), /invalid batch sequence/u);

  const emptyBatch = Buffer.from(encodeRecordBatch([{
    key: null,
    value: encodeKafkaMetadataRecord(topicRecord),
  }], 4096, { partitionLeaderEpoch: 2, baseOffset: 0n, baseTimestamp: 1234 }).subarray(0, 61));
  emptyBatch.writeInt32BE(49, 8);
  emptyBatch.writeInt32BE(0, 57);
  emptyBatch.writeUInt32BE(crc32c(emptyBatch.subarray(21)), 17);
  assert.throws(() => new KafkaMetadataSnapshotDecoder().appendBatch(emptyBatch), /invalid batch sequence/u);

  const controlBatch = (recordType, value, baseOffset) => encodeRecordBatch([{
    key: encodeKafkaControlRecordKey(recordType),
    value,
  }], 4096, {
    partitionLeaderEpoch: 2,
    baseOffset,
    baseTimestamp: 1234,
    isControlBatch: true,
  });
  const header = new KafkaEncoder().writeInt16(0).writeInt64(1234n).writeTaggedFields().toUint8Array();
  const version = new KafkaEncoder().writeInt16(0).writeInt16(1).writeTaggedFields().toUint8Array();
  const missingVersion = new KafkaMetadataSnapshotDecoder();
  missingVersion.appendBatch(controlBatch(3, header, 0n));
  assert.throws(() => missingVersion.appendBatch(encodeRecordBatch([{
    key: null,
    value: encodeKafkaMetadataRecord(topicRecord),
  }], 4096, { partitionLeaderEpoch: 2, baseOffset: 1n, baseTimestamp: 1234 })), /missing its KRaft version/u);

  const missingVoters = new KafkaMetadataSnapshotDecoder();
  missingVoters.appendBatch(controlBatch(3, header, 0n));
  missingVoters.appendBatch(controlBatch(5, version, 1n));
  assert.throws(() => missingVoters.appendBatch(encodeRecordBatch([{
    key: null,
    value: encodeKafkaMetadataRecord(topicRecord),
  }], 4096, { partitionLeaderEpoch: 2, baseOffset: 2n, baseTimestamp: 1234 })), /missing its voter state/u);

  const malformedFooter = new KafkaEncoder().writeInt16(1).writeTaggedFields().toUint8Array();
  const footerDecoder = new KafkaMetadataSnapshotDecoder();
  for (const batch of validBatches.slice(0, 3)) {footerDecoder.appendBatch(batch);}
  assert.throws(() => footerDecoder.appendBatch(controlBatch(4, malformedFooter, 6n)), /unsupported footer version/u);
});

test('metadata snapshot decoder rejects records after the footer', () => {
  const batches = [...encodeKafkaMetadataSnapshotBatches(snapshotOptions())];
  const decoder = new KafkaMetadataSnapshotDecoder();
  for (const batch of batches) {decoder.appendBatch(batch);}

  const trailing = encodeRecordBatch([{
    key: null,
    value: encodeKafkaMetadataRecord(topicRecord),
  }], 4096, {
    partitionLeaderEpoch: 2,
    baseOffset: 7n,
    baseTimestamp: 1234,
  });
  assert.throws(() => decoder.appendBatch(trailing), /non-contiguous record sequence/u);
});

test('metadata snapshot files reject empty, truncated, and missing files', async (t) => {
  const directory = await mkdtemp(join(tmpdir(), 'kafka-metadata-snapshot-errors-'));
  t.after(() => rm(directory, { recursive: true, force: true }));
  const emptyPath = join(directory, 'empty.bin');
  await writeFile(emptyPath, new Uint8Array());
  await assert.rejects(decodeKafkaMetadataSnapshotFile(emptyPath), /invalid size/);

  const partialPath = join(directory, 'partial.bin');
  await writeFile(partialPath, Buffer.alloc(5));
  await assert.rejects(decodeKafkaMetadataSnapshotFile(partialPath), /incomplete batch header/);

  const missingPath = join(directory, 'missing.bin');
  await assert.rejects(decodeKafkaMetadataSnapshotFile(missingPath), (error) => {
    assert.match(error.message, /could not be decoded/);
    assert.ok(error.cause);
    return true;
  });
});
