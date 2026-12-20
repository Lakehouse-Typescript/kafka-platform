import assert from 'node:assert/strict';
import { mkdir, mkdtemp, readFile, rm, truncate, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { crc32c } from '../../dist/protocol/crc32c.js';
import { encodeRecordBatch } from '../../dist/protocol/produce.js';
import { decodeRecordSetWithPosition } from '../../dist/protocol/record-batch.js';
import { encodeCleanShutdownMarker, encodeLogTruncationMarker } from '../../dist/storage/partition-log-format.js';
import { clampTruncationHighWatermark, writeBufferVectors } from '../../dist/storage/partition-log-internal.js';
import { KafkaPartitionLog } from '../../dist/storage/partition-log.js';

test('recovery reports a segment truncated while it is being read and can be retried', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-recovery-short-read-'));
  const path = join(root, 'orders-0.log');
  const options = { path, topic: 'orders', partition: 0, maxBatchBytes: 1_000_000 };
  t.after(() => rm(root, { recursive: true, force: true }));
  const log = await KafkaPartitionLog.open(options);
  await log.append(encodeRecordBatch([{ value: 'kept', timestamp: 1 }], options.maxBatchBytes));
  await log.advanceHighWatermark(1n);
  await log.close();
  await rm(path + '.clean');
  const original = await readFile(path);
  const createReader = KafkaPartitionLog.prototype.createRecoveryReader;
  let truncated = false;
  const reader = t.mock.method(KafkaPartitionLog.prototype, 'createRecoveryReader', function () {
    const read = createReader.call(this);
    return async (...args) => {
      if (!truncated) {
        truncated = true;
        await truncate(path, 8);
      }
      return read(...args);
    };
  });
  try {
    await assert.rejects(KafkaPartitionLog.open(options), /ended while reading a record batch/u);
    assert.equal(truncated, true);
  } finally {
    reader.mock.restore();
  }
  await writeFile(path, original);
  const recovered = await KafkaPartitionLog.open(options);
  try {
    assert.equal(recovered.logEndOffset, 1n);
    assert.ok((await recovered.fetch(0n, options.maxBatchBytes)).records);
  } finally {
    await recovered.close();
  }
});

test('opening a later segment failure closes earlier segments and allows recovery', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-segment-open-failure-'));
  const path = join(root, 'orders.log');
  const options = { path, topic: 'orders', partition: 0, maxBatchBytes: 1_000_000 };
  t.after(() => rm(root, { recursive: true, force: true }));
  const log = await KafkaPartitionLog.open(options);
  await log.append(encodeRecordBatch([{ value: 'first', timestamp: 1 }], options.maxBatchBytes));
  await log.advanceHighWatermark(1n);
  await log.close();
  const invalidSegment = `${path}.segment.00000000000000000001`;
  await mkdir(invalidSegment);
  await assert.rejects(KafkaPartitionLog.open(options), { code: 'EISDIR' });
  await rm(invalidSegment, { recursive: true });
  const recovered = await KafkaPartitionLog.open(options);
  try {
    assert.equal(recovered.logEndOffset, 1n);
    assert.ok((await recovered.fetch(0n, options.maxBatchBytes)).records);
  } finally {
    await recovered.close();
  }
});

test('partition checkpoints reject offsets outside their supported bounds', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-checkpoint-bounds-'));
  const options = { path: join(root, 'orders.log'), topic: 'orders', partition: 0, maxBatchBytes: 1_000_000 };
  const log = await KafkaPartitionLog.open(options);
  t.after(async () => {await log.close(); await rm(root, { recursive: true, force: true });});
  for (const offset of [-1n, 0x8000_0000_0000_0000n]) {
    await assert.rejects(log.writeCleanerOffset(offset), /cleaner offset is outside the supported range/u);
  }
  await log.append(encodeRecordBatch([{ value: 'first', timestamp: 1 }], options.maxBatchBytes));
  await log.advanceHighWatermark(1n);
  await log.advanceStateSnapshot(1n);
  await log.advanceStateSnapshot(1n);
  await assert.rejects(log.advanceStateSnapshot(0n), /snapshot offset cannot move backwards/u);
});

test('unusable clean markers fall back to log recovery', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-clean-marker-recovery-'));
  t.after(() => rm(root, { recursive: true, force: true }));
  for (const damage of ['oversized', 'empty', 'invalid', 'write-failure']) {
    const path = join(root, `${damage}.log`);
    const options = { path, topic: 'orders', partition: 0, maxBatchBytes: 1_000_000 };
    const batch = encodeRecordBatch([{ value: damage, timestamp: 1 }], options.maxBatchBytes);
    let log = await KafkaPartitionLog.open(options);
    try {
      await log.append(batch);
      if (damage === 'write-failure') {await mkdir(`${path}.clean`);}
      await log.close();
      if (damage === 'write-failure') {
        await rm(`${path}.clean`, { recursive: true });
      } else {
        const marker = await readFile(`${path}.clean`);
        if (damage === 'oversized') {await writeFile(`${path}.clean`, Buffer.concat([marker, Buffer.of(0)]));}
        if (damage === 'empty') {await writeFile(`${path}.clean`, encodeCleanShutdownMarker([]));}
        if (damage === 'invalid') {marker[0] ^= 0xff; await writeFile(`${path}.clean`, marker);}
      }
      const recover = KafkaPartitionLog.prototype.recover;
      let recoveries = 0;
      KafkaPartitionLog.prototype.recover = async function (...args) {
        recoveries += 1;
        return recover.apply(this, args);
      };
      try {
        log = await KafkaPartitionLog.open(options);
      } finally {
        KafkaPartitionLog.prototype.recover = recover;
      }
      assert.equal(recoveries, 1, damage);
      assert.equal(log.logEndOffset, 1n);
      assert.ok((await log.fetch(0n, options.maxBatchBytes)).records);
    } finally {
      await log.close();
    }
  }
});

test('recovery retries short reads and reports an unexpected end of file', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-recovery-short-read-'));
  const path = join(root, 'orders.log');
  const options = { path, topic: 'orders', partition: 0, maxBatchBytes: 1_000_000 };
  let log = await KafkaPartitionLog.open(options);
  t.after(async () => {await log.close(); await rm(root, { recursive: true, force: true });});
  await log.append(encodeRecordBatch([{ value: 'first', timestamp: 1 }], options.maxBatchBytes));
  await log.close();
  await rm(`${path}.clean`);
  const readBuffer = KafkaPartitionLog.prototype.readRecoveryBuffer;
  let calls = 0;
  let fail = true;
  KafkaPartitionLog.prototype.readRecoveryBuffer = async function (buffer, segment, position) {
    const read = segment.file.read;
    segment.file.read = async (target, offset, length, filePosition) => {
      calls += 1;
      if (fail && calls === 2) {return { bytesRead: 0, buffer: target };}
      return read.call(segment.file, target, offset, Math.min(length, 7), filePosition);
    };
    try {
      return await readBuffer.call(this, buffer, segment, position);
    } finally {
      segment.file.read = read;
    }
  };
  try {
    await assert.rejects(KafkaPartitionLog.open(options), /ended while reading a record batch/u);
    fail = false;
    log = await KafkaPartitionLog.open(options);
    assert.equal(log.logEndOffset, 1n);
    assert.ok(calls > 3);
    assert.ok((await log.fetch(0n, options.maxBatchBytes)).records);
  } finally {
    KafkaPartitionLog.prototype.readRecoveryBuffer = readBuffer;
  }
});

test('full recovery restores batches larger than the recovery read buffer', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-recovery-large-batch-'));
  const path = join(root, 'orders.log');
  const options = {path, topic: 'orders', partition: 0, maxBatchBytes: 3_000_000};
  let log = await KafkaPartitionLog.open(options);
  t.after(async () => {await log.close(); await rm(root, {recursive: true, force: true});});
  const large = Buffer.alloc(2_000_000, 0x61);
  large[large.length - 1] = 0x7a;
  for (const value of ['before', large, 'after']) {
    await log.append(encodeRecordBatch([{value, timestamp: 1}], options.maxBatchBytes));
  }
  await log.advanceHighWatermark(3n);
  await log.close();
  await rm(`${path}.clean`);

  log = await KafkaPartitionLog.open(options);
  assert.equal(log.logEndOffset, 3n);
  const records = decodeRecordSetWithPosition((await log.fetch(0n, options.maxBatchBytes)).records).records;
  assert.deepEqual(records.map(({offset}) => offset), [0n, 1n, 2n]);
  assert.deepEqual(Buffer.from(records[1].value), large);
  assert.equal(Buffer.from(records[2].value).toString(), 'after');
});

test('vectored writes preserve bytes across short writes and buffer limits', async () => {
  const buffers = Array.from({ length: 140 }, (_, index) => Buffer.alloc(index % 7, index));
  const written = [];
  let calls = 0;
  const file = {
    async writev(pending) {
      assert.ok(pending.length <= 64);
      calls += 1;
      const bytes = Buffer.concat(pending).subarray(0, 1 + calls % 13);
      written.push(bytes);
      return { bytesWritten: bytes.length };
    },
  };
  const expected = Buffer.concat(buffers);
  assert.equal(await writeBufferVectors(file, buffers), expected.length);
  assert.deepEqual(Buffer.concat(written), expected);
  assert.ok(calls > 1);
  assert.equal(await writeBufferVectors({ writev() {throw new Error('Unexpected write');} }, [Buffer.alloc(0)]), 0);
  for (const bytesWritten of [0, -1, 4]) {
    await assert.rejects(writeBufferVectors({ async writev() {return { bytesWritten };} }, [Buffer.from('abc')]),
      /did not make valid progress/u);
  }
});

test('interrupted truncation keeps its marker until the high watermark can be recovered', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-truncation-io-'));
  const path = join(root, 'orders-0.log');
  const options = { path, topic: 'orders', partition: 0, maxBatchBytes: 1_000_000, logSegmentBytes: 1_000_000 };
  let log = await KafkaPartitionLog.open(options);
  t.after(async () => {
    await log?.close().catch(() => undefined);
    await rm(root, { recursive: true, force: true });
  });
  const batch = (value, timestamp) => encodeRecordBatch([{ key: value, value, timestamp }], 1_000_000);
  const first = batch('first', 1);
  await log.append(first);
  await log.append(batch('second', 2));
  await log.advanceHighWatermark(2n);
  await log.close();
  log = undefined;
  const marker = encodeLogTruncationMarker({ segmentBaseOffset: 0n, offset: 1n,
    truncatePosition: first.byteLength, legacySegment: true });
  await writeFile(`${path}.truncate`, marker);
  const watermark = await readFile(`${path}.highwatermark`);
  await writeFile(`${path}.highwatermark`, Buffer.from('damaged'));
  await assert.rejects(KafkaPartitionLog.open(options), /high watermark .*invalid format/u);
  assert.deepEqual(await readFile(`${path}.truncate`), marker);
  await writeFile(`${path}.highwatermark`, watermark);
  log = await KafkaPartitionLog.open(options);
  assert.equal(log.logEndOffset, 1n);
  assert.equal(log.highWatermark, 1n);
  await assert.rejects(readFile(`${path}.truncate`), { code: 'ENOENT' });
});

test('truncation recovery validates markers and watermark checkpoints before proceeding', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-truncation-validation-'));
  t.after(() => rm(root, { recursive: true, force: true }));
  const path = join(root, 'orders-0.log');
  const options = { path, topic: 'orders', partition: 0, maxBatchBytes: 1_000_000 };
  const marker = (position) => encodeLogTruncationMarker({ segmentBaseOffset: 0n, offset: 0n,
    truncatePosition: position, legacySegment: true });
  await writeFile(`${path}.truncate`, Buffer.from('invalid'));
  await assert.rejects(KafkaPartitionLog.open(options), /truncation marker has an invalid format/u);
  await writeFile(`${path}.truncate`, marker(10));
  await assert.rejects(KafkaPartitionLog.open(options), /target segment could not be recovered/u);
  await writeFile(path, 'short');
  await assert.rejects(KafkaPartitionLog.open(options), /marker is beyond the target segment end/u);
  assert.equal((await readFile(path)).toString(), 'short');
  const checkpoint = Buffer.alloc(16);
  checkpoint.write('KHW2');
  checkpoint.writeBigInt64BE(-1n, 4);
  checkpoint.writeUInt32BE(crc32c(checkpoint.subarray(0, 12)), 12);
  await writeFile(`${path}.highwatermark`, checkpoint);
  await assert.rejects(clampTruncationHighWatermark(options, 0n), /outside the log bounds/u);
  await rm(`${path}.highwatermark`);
  await mkdir(`${path}.highwatermark`);
  await assert.rejects(clampTruncationHighWatermark(options, 0n), /could not be read during truncation recovery/u);
});

test('truncation recovery reports unreadable markers and preserves the log', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-truncation-unreadable-'));
  const path = join(root, 'orders-0.log');
  const options = { path, topic: 'orders', partition: 0, maxBatchBytes: 1_000_000 };
  t.after(() => rm(root, { recursive: true, force: true }));
  const log = await KafkaPartitionLog.open(options);
  await log.append(encodeRecordBatch([{ value: 'kept', timestamp: 1 }], options.maxBatchBytes));
  await log.advanceHighWatermark(1n);
  await log.close();
  await mkdir(`${path}.truncate`);
  await assert.rejects(KafkaPartitionLog.open(options), (error) =>
    /truncation marker could not be read/u.test(error.message) && error.cause?.code === 'EISDIR');
  await rm(`${path}.truncate`, { recursive: true });
  const recovered = await KafkaPartitionLog.open(options);
  try {assert.equal(recovered.logEndOffset, 1n);}
  finally {await recovered.close();}
});

test('full recovery restores producer sequences from retained batches', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-producer-scan-'));
  const path = join(root, 'orders-0.log');
  const logOptions = { path, topic: 'orders', partition: 0, maxBatchBytes: 1_000_000 };
  let log = await KafkaPartitionLog.open(logOptions);
  t.after(async () => {
    await log?.close().catch(() => undefined);
    await rm(root, { recursive: true, force: true });
  });
  const timestamp = Date.now();
  const batch = (producerId, baseSequence) => encodeRecordBatch([{ key: 'k', value: 'v', timestamp }],
    1_000_000, { producerId, producerEpoch: 2, baseSequence, baseTimestamp: timestamp });
  await log.append(batch(31n, 0), 1);
  await log.append(batch(32n, 0), 2);
  await log.append(batch(31n, 1), 2);
  await log.advanceHighWatermark(3n);
  await log.close();
  log = undefined;
  await rm(path + '.clean');
  log = await KafkaPartitionLog.open(logOptions);
  assert.deepEqual(log.getActiveProducerStates().map(({ producerId, lastSequence }) => [producerId, lastSequence]),
    [[31n, 1], [32n, 0]]);
  await assert.rejects(log.append(batch(31n, 1), 2), (error) => error?.errorCode === 46);
  assert.equal(await log.append(batch(31n, 2), 2), 3n);
});

test('partition recovery rejects unreadable or unstable start checkpoints and repairs stale cleaner progress', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-checkpoint-bounds-'));
  const path = join(root, 'orders-0.log');
  const options = { path, topic: 'orders', partition: 0, maxBatchBytes: 1_000_000 };
  t.after(() => rm(root, { recursive: true, force: true }));
  let log = await KafkaPartitionLog.open(options);
  await log.append(encodeRecordBatch([{ key: 'k', value: 'v', timestamp: Date.now() }], 1_000_000));
  await log.advanceHighWatermark(1n);
  await log.writeLocalLogStartOffset(0n);
  await log.writeCleanerOffset(0n);
  await log.close();

  function checkpoint(magic, offset) {
    const bytes = Buffer.alloc(16);
    bytes.write(magic);
    bytes.writeBigInt64BE(offset, 4);
    bytes.writeUInt32BE(crc32c(bytes.subarray(0, 12)), 12);
    return bytes;
  }

  for (const [suffix, label] of [
    ['.localstart', 'local log start offset'],
    ['.logstart', 'log start offset'],
    ['.cleaner-offset-checkpoint', 'cleaner offset'],
  ]) {
    const file = path + suffix;
    const saved = await readFile(file);
    await rm(file);
    await mkdir(file);
    await assert.rejects(KafkaPartitionLog.open(options), new RegExp(label + ' .*could not be read', 'u'));
    await rm(file, { recursive: true });
    await writeFile(file, saved);
  }
  for (const suffix of ['.localstart', '.logstart']) {
    const file = path + suffix;
    const saved = await readFile(file);
    for (const offset of [-1n, 2n]) {
      await writeFile(file, checkpoint('KLS1', offset));
      await assert.rejects(KafkaPartitionLog.open(options), /log start offset .*outside the stable log bounds/u);
    }
    await writeFile(file, saved);
  }
  await writeFile(path + '.cleaner-offset-checkpoint', checkpoint('KCC1', 2n));
  log = await KafkaPartitionLog.open(options);
  assert.equal(log.cleanerOffsetValue, 0n);
  assert.deepEqual(await readFile(path + '.cleaner-offset-checkpoint'), checkpoint('KCC1', 0n));
  assert.equal(log.logEndOffset, 1n);
  await log.close();
});

test('truncating to the first retained offset keeps the log writable after restart', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-retained-truncation-'));
  const options = { path: join(root, 'orders.log'), topic: 'orders', partition: 0, maxBatchBytes: 1_000_000 };
  let log = await KafkaPartitionLog.open(options);
  t.after(async () => {
    await log.close();
    await rm(root, { recursive: true, force: true });
  });
  log = await log.truncateFullyAndStartAt(5n);
  const batch = (value) => encodeRecordBatch([{ key: value, value, timestamp: 100 }], 1_000_000);
  assert.equal(await log.append(batch('first')), 5n);
  assert.equal(await log.append(batch('second')), 6n);
  await log.advanceHighWatermark(7n);
  await log.truncateTo(5n);
  assert.equal(log.logEndOffset, 5n);
  assert.equal(log.highWatermark, 5n);
  assert.equal((await log.fetch(5n, 1_000_000)).records, null);
  await log.close();
  log = await KafkaPartitionLog.open(options);
  assert.equal(log.logEndOffset, 5n);
  assert.equal(await log.append(batch('replacement')), 5n);
});
