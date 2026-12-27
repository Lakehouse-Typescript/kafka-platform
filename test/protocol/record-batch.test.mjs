import assert from 'node:assert/strict';
import test from 'node:test';
import { gzipSync, zstdCompressSync } from 'node:zlib';
import { KafkaCorruptMessageError } from '../../dist/errors.js';
import { crc32c } from '../../dist/protocol/crc32c.js';
import { KafkaDecoder, KafkaEncoder } from '../../dist/protocol/codec.js';
import { encodeKafkaLz4 } from '../../dist/protocol/lz4.js';
import { encodeKafkaSnappy } from '../../dist/protocol/snappy.js';
import {
  compressRecords,
  decodeRecordSet,
  decodeRecordSetWithPosition,
  filterRecordBatchByRemovedOffsets,
  filterRecordBatchFromOffset,
  filterRecordBatchRange,
  rewriteRecordSetCompression,
  rewriteRecordSetToLogAppendTime,
} from '../../dist/protocol/record-batch.js';
import { encodeRecordBatch } from '../../dist/protocol/produce.js';

const messages = [
  { key: 'k0', value: 'alpha', timestamp: 100, headers: [{ key: 'trace', value: 'one' }, { key: 'nil', value: null }] },
  { key: 'k1', value: 'beta', timestamp: 110, headers: [{ key: 'rebased', value: 'data' }] },
  { key: 'tombstone', value: null, timestamp: 105 },
];

test('decodes large valid batches without exceeding the JavaScript argument limit', () => {
  const count = 150_000;
  const encoded = encodeRecordBatch(Array(count).fill({ value: null }), 10_000_000, { baseTimestamp: 1 });
  const decoded = decodeRecordSetWithPosition(encoded);
  assert.equal(decoded.records.length, count);
  assert.equal(decoded.records[0].offset, 0n);
  assert.equal(decoded.records[count - 1].offset, BigInt(count - 1));
  assert.equal(decoded.nextOffset, BigInt(count));
});

function batch(options = {}) {
  return encodeRecordBatch(messages, 1_000_000, {
    baseOffset: 10n,
    partitionLeaderEpoch: 2,
    baseTimestamp: 100,
    ...options,
  });
}

function bytesText(value) {
  return value === null ? null : Buffer.from(value).toString('utf8');
}

function recordProjection(records) {
  return records.map(({ offset, timestamp, key, value, headers, producerId, isTransactional, isControlBatch }) => ({
    offset,
    timestamp,
    key: bytesText(key),
    value: bytesText(value),
    headers: headers.map(({ key: headerKey, value: headerValue }) => ({ key: headerKey, value: bytesText(headerValue) })),
    producerId,
    isTransactional,
    isControlBatch,
  }));
}

function rewriteBatch(recordSet, edit) {
  const result = Buffer.from(recordSet);
  edit(result);
  result.writeUInt32BE(crc32c(result.subarray(21)), 17);
  return result;
}

function withCompression(recordSet, codec) {
  const source = Buffer.from(recordSet);
  const encodedRecords = source.subarray(61);
  let compressed = encodedRecords;
  switch (codec) {
    case 1:
      compressed = gzipSync(encodedRecords);
      break;
    case 2:
      compressed = encodeKafkaSnappy(encodedRecords);
      break;
    case 3:
      compressed = encodeKafkaLz4(encodedRecords);
      break;
    case 4:
      compressed = zstdCompressSync(encodedRecords);
      break;
  }
  const attributes = source.readInt16BE(21) | codec;
  const attributesBytes = Buffer.from(source.subarray(21, 23));
  attributesBytes.writeInt16BE(attributes);
  const attributesAndRecords = Buffer.concat([
    attributesBytes,
    source.subarray(23, 61),
    Buffer.from(compressed),
  ]);
  const header = Buffer.from(source.subarray(0, 17));
  header.writeInt32BE(9 + attributesAndRecords.byteLength, 8);
  const checksum = Buffer.alloc(4);
  checksum.writeUInt32BE(crc32c(attributesAndRecords));
  return Buffer.concat([header, checksum, attributesAndRecords]);
}

function withRawRecords(recordSet, rawRecords, recordCount, lastOffsetDelta = 2) {
  const source = Buffer.from(recordSet);
  const attributesAndRecords = Buffer.from(source.subarray(21, 61));
  attributesAndRecords.writeInt32BE(lastOffsetDelta, 2);
  attributesAndRecords.writeInt32BE(recordCount, 36);
  const body = Buffer.concat([attributesAndRecords, Buffer.from(rawRecords)]);
  const header = Buffer.from(source.subarray(0, 17));
  header.writeInt32BE(9 + body.byteLength, 8);
  const checksum = Buffer.alloc(4);
  checksum.writeUInt32BE(crc32c(body));
  return Buffer.concat([header, checksum, body]);
}

test('non-idempotent record batches ignore unused producer epoch and sequence fields', () => {
  const kafkaJsBatch = rewriteBatch(batch(), (bytes) => {
    bytes.writeInt16BE(0, 51);
    bytes.writeInt32BE(0, 53);
  });
  const decoded = decodeRecordSetWithPosition(kafkaJsBatch);
  assert.equal(decoded.batches[0]?.producerId, -1n);
  assert.equal(decoded.batches[0]?.producerEpoch, 0);
  assert.equal(decoded.batches[0]?.baseSequence, 0);

  const invalidTransaction = rewriteBatch(kafkaJsBatch, (bytes) => {
    bytes.writeInt16BE(bytes.readInt16BE(21) | 0x10, 21);
  });
  assert.throws(() => decodeRecordSetWithPosition(invalidTransaction),
    /invalid producer metadata or offset fields/u);

  const invalidEpoch = rewriteBatch(batch(), (bytes) => {
    bytes.writeBigInt64BE(42n, 43);
    bytes.writeInt16BE(-2, 51);
    bytes.writeInt32BE(0, 53);
  });
  assert.throws(() => decodeRecordSetWithPosition(invalidEpoch),
    /invalid producer metadata or offset fields/u);
});

test('Record batches decode values, headers, tombstones, positions, and producer metadata', () => {
  const recordSet = batch({ producerId: 42n, producerEpoch: 3, baseSequence: 8, isTransactional: true });
  const decoded = decodeRecordSetWithPosition(recordSet);
  assert.equal(decoded.nextOffset, 13n);
  assert.equal(decoded.records.length, 3);
  assert.equal(decoded.records[0]?.offset, 10n);
  assert.equal(decoded.records[0]?.timestamp, 100n);
  assert.equal(decoded.records[0]?.producerId, 42n);
  assert.equal(decoded.records[0]?.isTransactional, true);
  assert.equal(bytesText(decoded.records[0]?.key ?? null), 'k0');
  assert.equal(bytesText(decoded.records[0]?.value ?? null), 'alpha');
  assert.deepEqual(decoded.records[0]?.headers, [
    { key: 'trace', value: Uint8Array.from(Buffer.from('one')) },
    { key: 'nil', value: null },
  ]);
  assert.equal(decoded.records[2]?.value, null);
  assert.deepEqual(decodeRecordSet(recordSet), decoded.records);
  assert.deepEqual(decoded.batches[0], {
    baseOffset: 10n, leaderEpoch: 2, lastOffsetDelta: 2, maxTimestamp: 110n,
    producerId: 42n, producerEpoch: 3, baseSequence: 8, recordCount: 3,
    checksum: decoded.batches[0].checksum, isTransactional: true, isControlBatch: false, usesLogAppendTime: false,
    deleteHorizonMs: null,
  });

  const logAppendTimeBatch = rewriteBatch(batch(), (bytes) => bytes.writeInt16BE(bytes.readInt16BE(21) | 0x08, 21));
  const logAppendTime = decodeRecordSetWithPosition(logAppendTimeBatch);
  assert.equal(logAppendTime.records[0]?.timestamp, 110n);
});

test('Record batch encoder writes exact record lengths across varint boundaries', () => {
  const bytes127 = new Uint8Array(127).fill(0x7f);
  const bytes128 = new Uint8Array(128).fill(0x80);
  const recordSet = encodeRecordBatch([
    {
      key: bytes127,
      value: bytes128,
      timestamp: Number.MIN_SAFE_INTEGER,
      headers: [{ key: '€'.repeat(43), value: bytes127 }],
    },
    { key: null, value: bytes128, timestamp: Number.MAX_SAFE_INTEGER },
  ], 100_000, { baseTimestamp: Number.MIN_SAFE_INTEGER });

  const records = decodeRecordSetWithPosition(recordSet).records;
  assert.equal(records.length, 2);
  assert.equal(records[0]?.timestamp, BigInt(Number.MIN_SAFE_INTEGER));
  assert.equal(records[0]?.key?.byteLength, 127);
  assert.deepEqual(records[0]?.key, bytes127);
  assert.equal(records[0]?.value?.byteLength, 128);
  assert.deepEqual(records[0]?.value, bytes128);
  assert.equal(records[0]?.headers[0]?.key, '€'.repeat(43));
  assert.equal(records[0]?.headers[0]?.value?.byteLength, 127);
  assert.equal(records[1]?.timestamp, BigInt(Number.MAX_SAFE_INTEGER));
  assert.equal(records[1]?.key, null);
  assert.equal(records[1]?.value?.byteLength, 128);
});

test('UTF-8 record fields match binary input at the exact batch size limit', () => {
  const text = 'é漢字🙂'.repeat(40) + '\ud800';
  const binary = Buffer.from(text);
  const records = (field) => [
    { key: field, value: field, headers: [{ key: text, value: field }, { key: '', value: '' }] },
    { key: field, value: null },
  ];
  const expected = encodeRecordBatch(records(binary), 10_000, { baseTimestamp: 1 });
  const actual = encodeRecordBatch(records(text), expected.length, { baseTimestamp: 1 });
  assert.deepEqual(actual, expected);
  assert.throws(() => encodeRecordBatch(records(text), expected.length - 1, { baseTimestamp: 1 }),
    /configured size limit/u);
  assert.equal(decodeRecordSet(actual)[0].headers[0].key, binary.toString());
});

test('record timestamps follow Kafka signed-long arithmetic across the INT64 boundary', () => {
  const minimum = -(1n << 63n);
  const maximum = (1n << 63n) - 1n;
  // The second record bytes were produced by Kafka 4.4 DefaultRecord.writeTo.
  const vectors = [
    [minimum, maximum, '0e00010201027600'],
    [maximum, minimum, '0e00020201027600'],
    [-1n, maximum, '2000ffffffffffffffffff010201027600'],
    [maximum, -1n, '2000ffffffffffffffffff010201027600'],
  ];
  for (const [first, second, secondRecordHex] of vectors) {
    const encoded = encodeRecordBatch([
      { value: 'v', timestamp: first },
      { value: 'v', timestamp: second },
    ], 10_000, { baseOffset: 10n });
    const expectedBytes = Buffer.from(secondRecordHex, 'hex');
    assert.deepEqual(Buffer.from(encoded.subarray(-expectedBytes.length)), expectedBytes);
    assert.deepEqual(decodeRecordSet(encoded).map(({ timestamp }) => timestamp), [first, second]);
  }

  const original = encodeRecordBatch([
    { key: 'a', value: null, timestamp: minimum },
    { key: 'b', value: 'v', timestamp: maximum },
    { key: 'c', value: 'v', timestamp: -1n },
  ], 10_000);
  const rebased = filterRecordBatchByRemovedOffsets(original, new Set([0n]));
  assert.deepEqual(decodeRecordSet(rebased).map(({ timestamp }) => timestamp), [maximum, -1n]);
  const marked = filterRecordBatchByRemovedOffsets(original, new Set(), { deleteHorizonMs: 1n });
  assert.deepEqual(decodeRecordSet(marked).map(({ timestamp }) => timestamp), [minimum, maximum, -1n]);
});

test('record decoding enforces each length even when another record follows', () => {
  const bytes = encodeRecordBatch([{ value: null }, { value: null }], 1024, { baseTimestamp: 1 });
  for (const borrowRecordPayloads of [false, true]) {
    const decode = (delta) => decodeRecordSetWithPosition(rewriteBatch(bytes, (data) => {
      data[61] += delta * 2; // One-byte zigzag length of the first record.
    }), { borrowRecordPayloads });
    assert.throws(() => decode(-1), /ended before a field was complete/u);
    assert.throws(() => decode(1), /Kafka record has 1 unread bytes/u);
    assert.deepEqual(decode(0).records.map(({ offset }) => offset), [0n, 1n]);
  }
});

test('validation retains batch metadata and checks record boundaries without retaining ordinary records', () => {
  const marker = encodeRecordBatch([{
    key: Uint8Array.of(0, 0, 0, 1), value: Uint8Array.of(0, 1, 0, 0, 0, 7),
  }], 1_000, { baseOffset: 13n, producerId: 99n, producerEpoch: 2, isTransactional: true, isControlBatch: true });
  for (const compression of ['none', 'gzip', 'snappy', 'lz4', 'zstd']) {
    const input = Buffer.concat([batch({ compression }), marker]);
    const timestamps = [];
    const result = decodeRecordSetWithPosition(input, { validateOnly: { onTimestamp: (t) => timestamps.push(t) } });
    assert.deepEqual(result.records, []);
    assert.deepEqual(timestamps, [100n, 110n, 105n]);
    assert.deepEqual(result.batches, decodeRecordSetWithPosition(input).batches);
    assert.equal(result.nextOffset, 14n);
    assert.throws(() => decodeRecordSetWithPosition(input, { validateOnly: {}, maxDecompressedMessageBytes: 1 }),
      /decompressed record limit/u);
  }
  const valid = encodeRecordBatch([{ value: 'abc' }, { value: 'def' }], 1_000, { baseTimestamp: 0 });
  const truncated = rewriteBatch(valid, (bytes) => { bytes[61] -= 4; });
  assert.throws(() => decodeRecordSetWithPosition(truncated, { validateOnly: {} }), /ended before a field/u);
});

test('record payload decoding copies by default and supports scoped internal views', () => {
  const bytes = Buffer.from(batch());
  const copied = decodeRecordSetWithPosition(bytes).records[0]?.value;
  const viewed = decodeRecordSetWithPosition(bytes, { borrowRecordPayloads: true }).records[0]?.value;

  assert.ok(copied);
  assert.ok(viewed);
  assert.notEqual(copied.buffer, bytes.buffer);
  assert.equal(viewed.buffer, bytes.buffer);
  assert.equal(bytesText(copied), 'alpha');
  assert.equal(bytesText(viewed), 'alpha');
});

test('record sets keep complete batches before an incomplete final fetch batch', () => {
  const completeBatch = batch();
  const incompleteBatch = batch({ baseOffset: 13n, baseTimestamp: 120 });
  const partialRecordSet = Buffer.concat([
    Buffer.from(completeBatch),
    Buffer.from(incompleteBatch.subarray(0, incompleteBatch.byteLength - 8)),
  ]);

  assert.throws(() => decodeRecordSetWithPosition(partialRecordSet), /invalid length/u);
  const decoded = decodeRecordSetWithPosition(partialRecordSet, { allowIncompleteLastBatch: true });
  assert.deepEqual(recordProjection(decoded.records), recordProjection(decodeRecordSet(completeBatch)));
  assert.equal(decoded.nextOffset, 13n);

  const partialHeader = Buffer.concat([Buffer.from(completeBatch), Buffer.from(incompleteBatch.subarray(0, 8))]);
  assert.throws(() => decodeRecordSetWithPosition(partialHeader), /incomplete batch header/u);
  assert.equal(
    decodeRecordSetWithPosition(partialHeader, { allowIncompleteLastBatch: true }).nextOffset,
    13n,
  );
});

test('Record batches round trip every supported compression codec and reject corrupt compressed data', () => {
  for (const codec of [0, 1, 2, 3, 4]) {
    const compressed = withCompression(batch(), codec);
    assert.deepEqual(recordProjection(decodeRecordSet(compressed)), recordProjection(decodeRecordSet(batch())));
  }

  const invalidCompression = rewriteBatch(batch(), (bytes) => bytes.writeInt16BE(5, 21));
  assert.throws(() => decodeRecordSet(invalidCompression), /unsupported compression codec 5/);

  const invalidGzip = withCompression(batch(), 1);
  const corruptGzip = rewriteBatch(invalidGzip, (bytes) => bytes.fill(0, 61));
  assert.throws(() => decodeRecordSet(corruptGzip), /invalid gzip data/);

  const corruptZstd = rewriteBatch(withCompression(batch(), 4), (bytes) => bytes.fill(0, 61));
  assert.throws(() => decodeRecordSet(corruptZstd), /invalid Zstandard data/);
});

test('Record batch encoder writes each configured compression codec', () => {
  for (const [codec, expectedType] of Object.entries({
    none: 0,
    gzip: 1,
    snappy: 2,
    lz4: 3,
    zstd: 4,
  })) {
    const encoded = batch({ compression: codec });
    const attributes = new DataView(encoded.buffer, encoded.byteOffset, encoded.byteLength).getInt16(21, false);
    assert.equal(attributes & 0x07, expectedType);
    assert.deepEqual(recordProjection(decodeRecordSet(encoded)), recordProjection(decodeRecordSet(batch())));
  }
});

test('Control batches expose marker metadata only when requested', () => {
  const marker = encodeRecordBatch([{
    key: Uint8Array.of(0, 0, 0, 1),
    value: Uint8Array.of(0, 1, 0, 0, 0, 7),
  }], 10_000, {
    baseOffset: 5n, baseTimestamp: 50, producerId: 99n, producerEpoch: 2,
    isTransactional: true, isControlBatch: true,
  });
  const normal = decodeRecordSetWithPosition(marker);
  assert.equal(normal.records.length, 0);
  assert.equal(normal.batches[0]?.controlRecordType, 1);
  assert.equal(normal.batches[0]?.coordinatorEpoch, 7);
  const included = decodeRecordSetWithPosition(marker, { includeControlRecords: true });
  assert.equal(included.records.length, 1);
  assert.equal(included.records[0]?.isControlBatch, true);
});

test('Record batch filtering preserves range boundaries and rewrites retained records', () => {
  const original = batch();
  assert.equal(filterRecordBatchRange(original, 10n), original);
  assert.equal(filterRecordBatchFromOffset(original, 10n), original);
  assert.equal(filterRecordBatchRange(original, 20n), null);
  assert.equal(filterRecordBatchRange(original, 10n, 9n), null);

  const filtered = filterRecordBatchRange(original, 11n, 11n);
  assert.deepEqual(decodeRecordSet(filtered).map(({ offset, value }) => ({ offset, value: bytesText(value) })), [
    { offset: 11n, value: 'beta' },
  ]);
  assert.equal(decodeRecordSetWithPosition(filtered).nextOffset, 12n);
  assert.throws(() => filterRecordBatchRange(Buffer.concat([Buffer.from(original), Buffer.from(original)]), 10n), /exactly one batch/);

  for (const codec of [1, 2, 3, 4]) {
    const compressedFiltered = filterRecordBatchRange(withCompression(original, codec), 11n, 12n);
    assert.deepEqual(
      decodeRecordSet(compressedFiltered).map(({ offset }) => offset),
      [11n, 12n],
    );
  }
});

test('Record set compression preserves records and control batches across codecs', () => {
  const codecs = { uncompressed: 'none', gzip: 'gzip', snappy: 'snappy', lz4: 'lz4', zstd: 'zstd' };
  const marker = encodeRecordBatch([{
    key: Uint8Array.of(0, 0, 0, 1), value: Uint8Array.of(0, 1, 0, 0, 0, 7),
  }], 10_000, { baseOffset: 9n, baseTimestamp: 50, producerId: 99n, producerEpoch: 2,
    isTransactional: true, isControlBatch: true });
  for (const [source, encoderCodec] of Object.entries(codecs)) {
    const original = batch({ compression: encoderCodec, producerId: 42n, producerEpoch: 3, baseSequence: 8, isTransactional: true });
    const mixed = Buffer.concat([Buffer.from(marker), Buffer.from(original)]);
    assert.equal(rewriteRecordSetCompression(mixed, 'producer'), mixed);
    for (const target of Object.keys(codecs)) {
      const rewritten = rewriteRecordSetCompression(mixed, target);
      if (source === target) {assert.equal(rewritten, mixed);}
      assert.deepEqual(Buffer.from(rewritten.subarray(0, marker.length)), Buffer.from(marker));
      const decoded = decodeRecordSetWithPosition(rewritten, { includeControlRecords: true });
      assert.deepEqual(recordProjection(decoded.records),
        recordProjection(decodeRecordSetWithPosition(mixed, { includeControlRecords: true }).records));
      assert.equal(decoded.batches[1].producerId, 42n);
      assert.equal(decoded.batches[1].isTransactional, true);
    }
  }
  assert.equal(rewriteRecordSetCompression(marker, 'gzip'), marker);
  assert.throws(() => rewriteRecordSetCompression(batch(), 'unsupported'), /compression.type/u);
  const corrupt = rewriteBatch(withCompression(batch(), 1), (bytes) => bytes.fill(0, 61));
  assert.throws(() => rewriteRecordSetCompression(corrupt, 'uncompressed'), /invalid gzip/u);
});

test('decompressed record limits apply to individual records across codecs', () => {
  const original = batch();
  const records = new KafkaDecoder(original.subarray(61));
  const lengths = [];
  while (records.remaining > 0) {
    const length = records.readVarInt();
    lengths.push(length);
    records.readRawBytesView(length);
  }
  const limit = Math.max(...lengths);
  for (const codec of [0, 1, 2, 3, 4]) {
    const encoded = codec === 0 ? original : withCompression(original, codec);
    assert.equal(decodeRecordSetWithPosition(encoded, { maxDecompressedMessageBytes: limit }).records.length, 3);
    assert.throws(() => decodeRecordSetWithPosition(encoded, { maxDecompressedMessageBytes: limit - 1 }),
      /exceeds the configured decompressed record limit/u);
  }
  for (const limit of [0, -1, 1.5, NaN, Infinity, 2_147_483_640]) {
    assert.throws(() => decodeRecordSetWithPosition(original, { maxDecompressedMessageBytes: limit }),
      /maximum decompressed record size must be a positive INT32/u);
  }
});

test('decompressed batch limits apply before parsing records across codecs', () => {
  const original = batch();
  const length = original.byteLength - 61;
  for (const codec of [0, 1, 2, 3, 4]) {
    const encoded = codec === 0 ? original : withCompression(original, codec);
    assert.equal(decodeRecordSetWithPosition(encoded, { maxDecompressedBatchBytes: length }).records.length, 3);
    assert.throws(() => decodeRecordSetWithPosition(encoded, { maxDecompressedBatchBytes: length - 1 }),
      /decompressed (size )?limit|decompressed size limit/u);
  }
  for (const limit of [0, -1, 1.5, NaN, Infinity, 2_147_483_640]) {
    assert.throws(() => decodeRecordSetWithPosition(original, { maxDecompressedBatchBytes: limit }),
      /maximum decompressed batch size must be a positive INT32/u);
  }
});

test('unsupported codecs and compression failures preserve the error context', () => {
  const payload = Uint8Array.of(1, 2, 3);
  assert.throws(() => compressRecords(99, payload), /unsupported compression codec 99/u);
  assert.throws(() => compressRecords(1, payload, { compressionGzipLevel: 100 }),
    (error) => /could not be re-encoded with compression codec 1/u.test(error.message) && error.cause instanceof Error);
  const unsupported = rewriteBatch(batch(), (bytes) => bytes.writeInt16BE(7, 21));
  for (const skipOrdinaryRecordParsing of [false, true]) {
    assert.throws(() => decodeRecordSetWithPosition(unsupported, { skipOrdinaryRecordParsing }),
      /unsupported compression codec 7/u);
  }
});

test('LogAppendTime rewrites ordinary batches and keeps control records intact', () => {
  const marker = encodeRecordBatch([{
    key: Uint8Array.of(0, 0, 0, 1), value: Uint8Array.of(0, 1, 0, 0, 0, 7),
  }], 10_000, { baseOffset: 9n, baseTimestamp: 50, producerId: 99n, producerEpoch: 2,
    isTransactional: true, isControlBatch: true });
  for (const compression of ['none', 'gzip', 'snappy', 'lz4', 'zstd']) {
    const mixed = Buffer.concat([Buffer.from(marker), Buffer.from(batch({ compression }))]);
    const rewritten = rewriteRecordSetToLogAppendTime(mixed, 999n);
    assert.deepEqual(Buffer.from(rewritten.subarray(0, marker.length)), Buffer.from(marker));
    const decoded = decodeRecordSetWithPosition(rewritten, { includeControlRecords: true });
    assert.equal(decoded.batches[0].usesLogAppendTime, false);
    assert.equal(decoded.batches[1].usesLogAppendTime, true);
    assert.deepEqual(decoded.records.slice(1).map(({ timestamp }) => timestamp), [999n, 999n, 999n]);
    assert.throws(() => rewriteRecordSetToLogAppendTime(rewritten, 1000n), /LogAppendTime/u);
  }
  assert.equal(rewriteRecordSetToLogAppendTime(marker, 0n), marker);
  assert.throws(() => rewriteRecordSetToLogAppendTime(batch(), -1n), /INT64 range/u);
  assert.throws(() => rewriteRecordSetToLogAppendTime(batch(), 0x8000_0000_0000_0000n), /INT64 range/u);
});

test('Record compaction removes offsets, rebases timestamps, and applies delete horizons', () => {
  const original = batch();
  assert.equal(filterRecordBatchByRemovedOffsets(original, new Set()), original);
  const noRecords = filterRecordBatchByRemovedOffsets(original, new Set([10n, 11n, 12n]));
  assert.deepEqual(decodeRecordSet(noRecords), []);
  const compacted = filterRecordBatchByRemovedOffsets(original, new Set([10n]));
  const records = decodeRecordSet(compacted);
  assert.deepEqual(records.map(({ offset }) => offset), [11n, 12n]);
  assert.equal(records[0]?.timestamp, 110n);
  assert.equal(records[1]?.timestamp, 105n);
  assert.equal(filterRecordBatchByRemovedOffsets(original, new Set([99n])), original);

  const tombstoneBatch = encodeRecordBatch([
    { key: 'key', value: null, timestamp: 100 },
    { key: 'later', value: 'value', timestamp: 120 },
  ], 10_000, { baseOffset: 30n, baseTimestamp: 100 });
  const horizon = filterRecordBatchByRemovedOffsets(tombstoneBatch, new Set(), { deleteHorizonMs: 90n });
  const decoded = decodeRecordSetWithPosition(horizon, { includeControlRecords: true });
  assert.equal(decoded.batches[0]?.deleteHorizonMs, 90n);
  assert.equal(decoded.records[0]?.timestamp, 100n);
  const alreadyMarked = filterRecordBatchByRemovedOffsets(horizon, new Set([1n]), { deleteHorizonMs: 91n });
  assert.equal(decodeRecordSetWithPosition(alreadyMarked).batches[0]?.deleteHorizonMs, 90n);
  const noTombstone = encodeRecordBatch([{ key: 'key', value: 'value', timestamp: 100 }], 10_000, { baseTimestamp: 100 });
  assert.doesNotThrow(() => filterRecordBatchByRemovedOffsets(noTombstone, new Set(), { deleteHorizonMs: -1n }));
  assert.throws(() => filterRecordBatchByRemovedOffsets(tombstoneBatch, new Set(), { deleteHorizonMs: -1n }), /delete horizon/);
  assert.throws(() => filterRecordBatchByRemovedOffsets(tombstoneBatch, new Set(), { deleteHorizonMs: 0x8000_0000_0000_0000n }), /delete horizon/);

  const control = encodeRecordBatch([{ value: 'marker' }], 10_000, {
    producerId: 2n, producerEpoch: 1, isControlBatch: true,
  });
  assert.equal(filterRecordBatchByRemovedOffsets(control, new Set([0n])), control);
  assert.throws(() => filterRecordBatchByRemovedOffsets(
    Buffer.concat([Buffer.from(original), Buffer.from(original)]), new Set([10n]),
  ), /exactly one batch/u);
});

test('Record batch framing, checksums, metadata, and record encodings reject malformed data', () => {
  assert.deepEqual(decodeRecordSetWithPosition(new Uint8Array()), { records: [], batches: [], nextOffset: null });
  assert.throws(() => decodeRecordSet(Uint8Array.of(1)), /incomplete batch header/);
  assert.throws(() => decodeRecordSet(batch().subarray(0, 20)), /invalid length/);

  const badCrc = Uint8Array.from(batch());
  badCrc[17] ^= 1;
  assert.throws(() => decodeRecordSet(badCrc), KafkaCorruptMessageError);

  const badMagic = rewriteBatch(batch(), (bytes) => { bytes[16] = 1; });
  assert.throws(() => decodeRecordSet(badMagic), /unsupported magic/);

  for (const edit of [
    (bytes) => bytes.writeInt32BE(-2, 12),
    (bytes) => bytes.writeInt32BE(-1, 57),
    (bytes) => bytes.writeBigInt64BE(-2n, 43),
  ]) {
    assert.throws(() => decodeRecordSet(rewriteBatch(batch(), edit)), /invalid producer metadata or offset fields/);
  }

  const corruptAttributes = rewriteBatch(batch(), (bytes) => bytes.writeInt16BE(0, 21));
  corruptAttributes[62] = 2;
  corruptAttributes.writeUInt32BE(crc32c(corruptAttributes.subarray(21)), 17);
  assert.throws(() => decodeRecordSet(corruptAttributes), /unsupported attributes/);

  const negativeHeaderCount = batch();
  const decodedRecord = new KafkaEncoder().writeInt8(0).writeVarLong(0n).writeVarInt(0)
    .writeVarInt(-1).writeVarInt(-1).writeVarInt(-1).toUint8Array();
  const malformedRecords = new KafkaEncoder().writeVarInt(decodedRecord.byteLength).writeRawBytes(decodedRecord).toUint8Array();
  const malformedBatch = Buffer.from(negativeHeaderCount);
  malformedBatch.writeInt32BE(9 + 40 + malformedRecords.byteLength, 8);
  const recordsBody = Buffer.concat([malformedBatch.subarray(21, 61), Buffer.from(malformedRecords)]);
  recordsBody.writeInt32BE(1, 36);
  const header = malformedBatch.subarray(0, 17);
  const checksum = Buffer.alloc(4);
  checksum.writeUInt32BE(crc32c(recordsBody));
  assert.throws(() => decodeRecordSet(Buffer.concat([header, checksum, recordsBody])), /invalid header count/);

  const negativeOffsetDelta = new KafkaEncoder().writeInt8(0).writeVarLong(0n).writeVarInt(-1)
    .writeVarInt(-1).writeVarInt(0).toUint8Array();
  const malformedOffsetRecord = Buffer.from(batch());
  const encodedBadRecord = new KafkaEncoder().writeVarInt(negativeOffsetDelta.byteLength)
    .writeRawBytes(negativeOffsetDelta).toUint8Array();
  const recordBody = Buffer.concat([malformedOffsetRecord.subarray(21, 61), Buffer.from(encodedBadRecord)]);
  recordBody.writeInt32BE(1, 36);
  const recordHeader = Buffer.from(malformedOffsetRecord.subarray(0, 17));
  recordHeader.writeInt32BE(9 + recordBody.byteLength, 8);
  const recordChecksum = Buffer.alloc(4);
  recordChecksum.writeUInt32BE(crc32c(recordBody));
  assert.throws(() => decodeRecordSet(Buffer.concat([recordHeader, recordChecksum, recordBody])), /negative offset delta/);

  const unsupportedRecordAttributes = new KafkaEncoder().writeInt8(1).writeVarLong(0n).writeVarInt(0)
    .writeVarInt(-1).writeVarInt(-1).writeVarInt(0).toUint8Array();
  const unsupportedAttributesBytes = new KafkaEncoder().writeVarInt(unsupportedRecordAttributes.byteLength)
    .writeRawBytes(unsupportedRecordAttributes).toUint8Array();
  assert.throws(() => decodeRecordSet(withRawRecords(batch(), unsupportedAttributesBytes, 1)),
    /unsupported attributes/u);

  assert.throws(() => decodeRecordSet(withRawRecords(batch(), Uint8Array.of(1), 1)), /negative length/);
  const invalidKeyRecord = new KafkaEncoder().writeInt8(0).writeVarLong(0n).writeVarInt(0)
    .writeVarInt(-2).toUint8Array();
  const invalidKeyBytes = new KafkaEncoder().writeVarInt(invalidKeyRecord.byteLength)
    .writeRawBytes(invalidKeyRecord).toUint8Array();
  assert.throws(() => decodeRecordSet(withRawRecords(batch(), invalidKeyBytes, 1)), /record key has an invalid negative length/);

  const invalidHeaderKeyRecord = new KafkaEncoder().writeInt8(0).writeVarLong(0n).writeVarInt(0)
    .writeVarInt(-1).writeVarInt(-1).writeVarInt(1).writeVarInt(-1).toUint8Array();
  const invalidHeaderKeyBytes = new KafkaEncoder().writeVarInt(invalidHeaderKeyRecord.byteLength)
    .writeRawBytes(invalidHeaderKeyRecord).toUint8Array();
  assert.throws(() => decodeRecordSet(withRawRecords(batch(), invalidHeaderKeyBytes, 1)), /header key has an invalid length/);

  const invalidHeaderValueRecord = new KafkaEncoder().writeInt8(0).writeVarLong(0n).writeVarInt(0)
    .writeVarInt(-1).writeVarInt(-1).writeVarInt(1).writeVarInt(1).writeRawBytes(Buffer.from('a'))
    .writeVarInt(-2).toUint8Array();
  const invalidHeaderValueBytes = new KafkaEncoder().writeVarInt(invalidHeaderValueRecord.byteLength)
    .writeRawBytes(invalidHeaderValueRecord).toUint8Array();
  assert.throws(() => decodeRecordSet(withRawRecords(batch(), invalidHeaderValueBytes, 1)), /header value has an invalid negative length/u);

  const invalidUtf8HeaderRecord = new KafkaEncoder().writeInt8(0).writeVarLong(0n).writeVarInt(0)
    .writeVarInt(-1).writeVarInt(-1).writeVarInt(1).writeVarInt(1).writeRawBytes(Uint8Array.of(0xff))
    .writeVarInt(-1).toUint8Array();
  const invalidUtf8HeaderBytes = new KafkaEncoder().writeVarInt(invalidUtf8HeaderRecord.byteLength)
    .writeRawBytes(invalidUtf8HeaderRecord).toUint8Array();
  const invalidUtf8 = withRawRecords(batch(), invalidUtf8HeaderBytes, 1);
  assert.throws(() => decodeRecordSet(invalidUtf8), TypeError);
  assert.throws(() => decodeRecordSetWithPosition(invalidUtf8, { validateOnly: {} }), TypeError);

  const pastLastOffset = withRawRecords(batch(), batch().subarray(61), 3, 0);
  assert.throws(() => decodeRecordSet(pastLastOffset), /offset exceeds its record batch range/);
  assert.throws(() => decodeRecordSetWithPosition(pastLastOffset, { validateOnly: {} }),
    /offset exceeds its record batch range/u);
  const tooManyRecords = rewriteBatch(batch(), (bytes) => bytes.writeInt32BE(1_000_001, 57));
  assert.throws(() => decodeRecordSet(tooManyRecords), /invalid producer metadata or offset fields/);

  assert.throws(() => decodeRecordSetWithPosition(Uint8Array.of(0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 50)), /invalid length/);
});

test('distinguishes header names that differ by a leading U+FEFF', () => {
  const keys = ['id', '\uFEFFid'];
  const headers = keys.map(key => ({ key, value: null }));
  const batch = encodeRecordBatch([{ value: 'hello', headers }], 1024, { baseTimestamp: 1 });
  assert.deepEqual(decodeRecordSet(batch)[0].headers.map(header => header.key), keys);
});
