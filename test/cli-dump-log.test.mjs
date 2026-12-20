import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { mkdtemp, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { fileURLToPath } from 'node:url';
import { encodeKafkaMetadataRecord } from '../dist/protocol/metadata-record.js';
import { encodeRecordBatch } from '../dist/protocol/produce.js';
import { encodeKafkaControlRecordKey, encodeKafkaVotersRecord } from '../dist/storage/bootstrap-snapshot.js';
import { encodeKafkaMetadataSnapshot } from '../dist/storage/metadata-snapshot.js';

const cli = fileURLToPath(new URL('../dist/bin/kafka-dump-log.js', import.meta.url));
const voter = {
  nodeId: 1, directoryId: 'AQEBAQEBAQEBAQEBAQEBAQ',
  endpoints: [{ name: 'CONTROLLER', host: 'localhost', port: 9093 }],
  minSupportedKRaftVersion: 0, maxSupportedKRaftVersion: 1,
};
const topic = { type: 'topic', name: 'orders', topicId: 'AAAAAAAAAAAAAAAAAAAAAA' };

function run(args) {
  return new Promise((resolve, reject) => {
    const child = spawn(process.execPath, [cli, ...args], { stdio: ['ignore', 'pipe', 'pipe'] });
    let stdout = '';
    let stderr = '';
    child.stdout.setEncoding('utf8').on('data', (chunk) => {stdout += chunk;});
    child.stderr.setEncoding('utf8').on('data', (chunk) => {stderr += chunk;});
    child.once('error', reject);
    child.once('close', (code, signal) => signal
      ? reject(new Error(`Command stopped with ${signal}: ${stderr}`)) : resolve({ code, stdout, stderr }));
  });
}

function entries(output, prefix) {
  return output.split('\n').filter((line) => line.startsWith(prefix)).map((line) => JSON.parse(line.slice(prefix.length)));
}

async function directory(t) {
  const root = await mkdtemp(join(tmpdir(), 'dump-log-'));
  t.after(() => rm(root, { recursive: true, force: true }));
  return root;
}

test('dump log displays batch and record details across compressed segments', async (t) => {
  const root = await directory(t);
  const segment = join(root, '00000000000000000010.log');
  const first = encodeRecordBatch([
    { key: 'alpha', value: 'one', timestamp: 1000, headers: [{ key: 'format', value: 'json' }, { key: 'empty', value: null }] },
    { key: null, value: null, timestamp: 1010 },
  ], 1_000_000, { baseOffset: 10n, baseTimestamp: 1000, partitionLeaderEpoch: 4 });
  const second = encodeRecordBatch([{ key: Uint8Array.of(0, 255), value: 'two', timestamp: 1020 }],
    1_000_000, { baseOffset: 12n, baseTimestamp: 1020, compression: 'gzip' });
  await writeFile(segment, Buffer.concat([first, second]));

  const summary = await run(['--files', segment]);
  assert.equal(summary.code, 0, summary.stderr);
  assert.deepEqual(entries(summary.stdout, 'Batch ').map(({ baseOffset, records, leaderEpoch }) =>
    [baseOffset, records, leaderEpoch]), [['10', 2, 4], ['12', 1, -1]]);
  assert.deepEqual(entries(summary.stdout, 'Record '), []);

  const detailed = await run(['--files', segment, '--print-data-log']);
  assert.equal(detailed.code, 0, detailed.stderr);
  const records = entries(detailed.stdout, 'Record ');
  assert.deepEqual(records.map(({ offset, timestamp }) => [offset, timestamp]), [['10', '1000'], ['11', '1010'], ['12', '1020']]);
  assert.deepEqual(records[0].headers, [{ key: 'format', value: { utf8: 'json', base64: 'anNvbg==' } }, { key: 'empty', value: null }]);
  assert.equal(records[1].valueSize, -1);
  assert.equal(records[2].key.base64, 'AP8=');

  const payloads = await run(['--files', segment, '--deep-iteration', '--skip-record-metadata']);
  assert.equal(payloads.code, 0, payloads.stderr);
  const payloadRecords = entries(payloads.stdout, 'Record ');
  assert.equal(payloadRecords.length, 3);
  assert.equal('offset' in payloadRecords[0], false);
  assert.deepEqual(payloadRecords[1], { keySize: -1, valueSize: -1, key: null, value: null, headers: [] });
});

test('dump log decodes metadata records, control records and snapshots', async (t) => {
  const root = await directory(t);
  const segment = join(root, 'metadata.log');
  const snapshot = join(root, '00000000000000000000-0000000000.checkpoint');
  const control = encodeRecordBatch([
    { key: encodeKafkaControlRecordKey(6), value: encodeKafkaVotersRecord([voter]) },
    { key: encodeKafkaControlRecordKey(3), value: Uint8Array.of(1, 2) },
    { key: Uint8Array.of(1), value: null },
  ], 1_000_000, { baseOffset: 0n, baseTimestamp: 1000, isControlBatch: true });
  const metadata = encodeRecordBatch([{ value: encodeKafkaMetadataRecord(topic), timestamp: 1000 }],
    1_000_000, { baseOffset: 3n, baseTimestamp: 1000 });
  await writeFile(segment, Buffer.concat([control, metadata]));
  await writeFile(snapshot, encodeKafkaMetadataSnapshot({
    controllerVoters: [voter], records: [topic], leaderEpoch: 3,
    lastContainedLogTimestamp: 1000, maxBatchBytes: 1_000_000,
  }));
  const result = await run(['--files', `${segment}, ${snapshot}`, '--cluster-metadata-decoder']);
  assert.equal(result.code, 0, result.stderr);
  const controls = entries(result.stdout, 'ControlRecord ');
  assert.deepEqual(controls.map(({ type }) => type), [6, 3, null]);
  assert.deepEqual(controls[0].value, [voter]);
  assert.equal(controls[1].value.base64, 'AQI=');
  assert.equal(controls[2].value, null);
  assert.deepEqual(entries(result.stdout, 'MetadataRecord '), [{ offset: '3', record: topic }, { record: topic }]);
  assert.match(result.stdout, /Leader epoch: 3\nLast contained log timestamp: 1000/u);
  assert.match(result.stdout, /Feature levels: .*metadata.version/u);
});

test('dump log renders binary remote segment metadata as base64', async (t) => {
  const root = await directory(t);
  const segment = join(root, 'remote.log');
  const record = {
    type: 'remote-log-segment-update', clusterId: voter.directoryId, topicId: topic.topicId,
    partition: 0, segmentId: voter.directoryId, brokerId: 1, eventTimestampMs: 102n,
    customMetadata: Uint8Array.of(1, 2, 255), state: 'DELETE_SEGMENT_STARTED',
  };
  await writeFile(segment, encodeRecordBatch([{ value: encodeKafkaMetadataRecord(record), timestamp: 1000 }],
    1_000_000, { baseTimestamp: 1000 }));
  const result = await run(['--files', segment, '--cluster-metadata-decoder']);
  assert.equal(result.code, 0, result.stderr);
  assert.deepEqual(entries(result.stdout, 'MetadataRecord ')[0].record, {
    ...record, eventTimestampMs: '102', customMetadata: { base64: 'AQL/' },
  });
});

test('dump log reports bad inputs and continues with later files', async (t) => {
  const root = await directory(t);
  const empty = join(root, 'empty.log');
  const short = join(root, 'short.log');
  const oversized = join(root, 'oversized.log');
  const invalidMetadata = join(root, 'invalid.log');
  const valid = join(root, 'valid.log');
  const badSnapshot = join(root, 'bad.checkpoint');
  const batch = encodeRecordBatch([{ key: 'key', value: 'value', timestamp: 1000 }], 1_000_000, { baseTimestamp: 1000 });
  await Promise.all([
    writeFile(empty, ''), writeFile(short, Buffer.of(1, 2)), writeFile(oversized, batch),
    writeFile(invalidMetadata, batch), writeFile(valid, batch), writeFile(badSnapshot, Buffer.of(1, 2)),
  ]);
  assert.match((await run(['--help'])).stdout, /Usage: kafka-dump-log/u);
  assert.match((await run([])).stderr, /requires --files/u);
  assert.match((await run(['--files', valid, '--max-message-size', '48'])).stderr, /must be an integer/u);
  const errors = await run(['--files', [empty, short, oversized, join(root, 'missing.log'), badSnapshot, valid].join(','),
    '--max-message-size', '49']);
  assert.equal(errors.code, 1);
  assert.match(errors.stderr, /invalid size/u);
  assert.match(errors.stderr, /incomplete batch header/u);
  assert.match(errors.stderr, /invalid or oversized batch/u);
  assert.match(errors.stderr, /ENOENT/u);
  assert.match(errors.stderr, /snapshot file ends with an incomplete batch header/u);
  const metadataError = await run(['--files', `${invalidMetadata},${valid}`, '--cluster-metadata-decoder']);
  assert.equal(metadataError.code, 1);
  assert.match(metadataError.stderr, /metadata log record at offset 0 has an invalid key or value/u);
  assert.match(metadataError.stdout, new RegExp(`Dumping ${valid}`, 'u'));
});
