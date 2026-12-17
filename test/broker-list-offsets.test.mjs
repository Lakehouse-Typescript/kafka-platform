import assert from 'node:assert/strict';
import test from 'node:test';
import { listOffsetsApiResponse } from '../dist/broker/list-offsets-api-handler.js';
import { KafkaInvalidRecordError } from '../dist/errors.js';
import {
  fencedLeaderEpoch, invalidRecord, invalidRequest, kafkaStorageError, leaderNotAvailable,
  notLeaderOrFollower, offsetNotAvailable, topicAuthorizationFailed, unknownLeaderEpoch,
  unknownTopicOrPartition, unsupportedVersion,
} from '../dist/protocol/error-codes.js';
import {
  decodeListOffsetsResponse, encodeListOffsetsRequest,
} from '../dist/protocol/list-offsets.js';

function fixture() {
  const log = {
    logStartOffset: 2n, localLogStartOffset: 5n, highWatermark: 10n, lastStableOffset: 8n, logEndOffset: 12n,
    leaderEpochForOffset: (offset) => offset >= 5n ? 4 : 3,
    findOffsetByMaxTimestamp: async () => ({ timestamp: 100n, offset: 7n, leaderEpoch: 4 }),
    findOffsetByTimestamp: async (timestamp, maximum) => {
      assert.equal(maximum, 8n);
      if (timestamp === 999n) {throw new KafkaInvalidRecordError('bad record');}
      if (timestamp === 998n) {throw new Error('storage unavailable');}
      return timestamp === 100n ? { timestamp, offset: 6n, leaderEpoch: 4 } : null;
    },
  };
  const metadata = [
    { leaderId: 1, leaderEpoch: 4 }, { leaderId: -1 }, { leaderId: 2 }, { leaderId: 1 },
  ];
  const remote = [
    { segmentId: 'a', startOffset: 2n, endOffset: 4n, eventTimestampMs: 10n,
      state: 'COPY_SEGMENT_FINISHED', segmentLeaderEpochs: [{ epoch: 3 }] },
    { segmentId: 'b', startOffset: 5n, endOffset: 6n, eventTimestampMs: 11n,
      state: 'COPY_SEGMENT_FINISHED', segmentLeaderEpochs: [{ epoch: 4 }] },
    { segmentId: 'missing', startOffset: 7n, endOffset: 7n, eventTimestampMs: 12n,
      state: 'COPY_SEGMENT_FINISHED', segmentLeaderEpochs: [{ epoch: 4 }] },
    { segmentId: 'uncommitted', startOffset: 8n, endOffset: 9n, eventTimestampMs: 13n,
      state: 'COPY_SEGMENT_FINISHED', segmentLeaderEpochs: [{ epoch: 4 }] },
  ];
  const manager = {
    clusterId: 'cluster', getTopicPartitionMetadata: (name) => name === 'orders' ? metadata : [],
    getTopic: (name) => name === 'orders' ? [log, log, log, undefined] : undefined,
    getTopicId: (name) => name === 'orders' ? 'topic-id' : undefined,
    listRemoteLogSegments: async () => remote,
    remoteLogStorageProvider: {
      listSegments: async () => remote.filter(({ segmentId }) => segmentId !== 'missing')
        .map(({ segmentId, startOffset: baseOffset, endOffset }) => ({ segmentId, baseOffset, endOffset })),
    },
  };
  const context = { nodeId: 1, logManager: manager, isAuthorized: (_principal, _host, _type, name) => name !== 'denied' };
  const request = async (version, topics, extra = {}) => {
    const body = encodeListOffsetsRequest(version, { topics, ...extra });
    return decodeListOffsetsResponse(version, await listOffsetsApiResponse(context, version, body, 'user', 'host'));
  };
  return { log, manager, request };
}

const partition = (partitionIndex, timestamp, currentLeaderEpoch = -1) => ({ partitionIndex, timestamp, currentLeaderEpoch });
const topic = (name, ...partitions) => ({ name, partitions });

test('list offsets routes partitions and reports duplicates and stale epochs', async () => {
  const { request } = fixture();
  const result = await request(11, [
    topic('orders', partition(0, -1n, 3), partition(1, -1n), partition(2, -1n), partition(3, -1n)),
    topic('orders', partition(0, -1n)), topic('denied', partition(0, -1n)), topic('unknown', partition(0, -1n)),
  ]);
  assert.deepEqual(result.topics.map(({ name, partitions }) => [name, partitions.map(({ errorCode }) => errorCode)]), [
    ['orders', [invalidRequest, offsetNotAvailable, notLeaderOrFollower, kafkaStorageError]],
    ['denied', [topicAuthorizationFailed]], ['unknown', [unknownTopicOrPartition]],
  ]);
  assert.equal((await request(4, [topic('orders', partition(1, -1n))])).topics[0].partitions[0].errorCode, leaderNotAvailable);
  for (const [epoch, expected] of [[3, fencedLeaderEpoch], [5, unknownLeaderEpoch]]) {
    const response = await request(11, [topic('orders', partition(0, -1n, epoch))]);
    assert.equal(response.topics[0].partitions[0].errorCode, expected);
  }
});

test('list offsets resolves local, stable and tiered boundaries across protocol versions', async () => {
  const { request, manager, log } = fixture();
  const query = async (timestamp, version = 11, extra = { isolationLevel: 1 }) =>
    (await request(version, [topic('orders', partition(0, timestamp))], extra)).topics[0].partitions[0];
  for (const [timestamp, offset, epoch] of [
    [-2n, 2n, 3], [-4n, 5n, 4], [-1n, 8n, 4], [-3n, 7n, 4], [-5n, 6n, 4], [-6n, 7n, 4], [100n, 6n, 4],
  ]) {
    const result = await query(timestamp);
    assert.deepEqual([result.errorCode, result.offset, result.leaderEpoch], [0, offset, epoch]);
  }
  assert.equal((await query(-1n, 11, { replicaId: 1 })).offset, 12n);
  assert.equal((await query(101n)).offset, -1n);
  assert.equal((await query(999n)).errorCode, invalidRecord);
  await assert.rejects(query(998n), /storage unavailable/u);
  for (const [timestamp, version] of [[-3n, 6], [-4n, 7], [-5n, 8], [-6n, 10], [-7n, 11]]) {
    assert.equal((await query(timestamp, version)).errorCode, unsupportedVersion);
  }
  log.findOffsetByMaxTimestamp = async () => ({ timestamp: 100n, offset: 8n });
  assert.equal((await query(-3n)).offset, -1n);
  manager.remoteLogStorageProvider = undefined;
  assert.equal((await query(-5n)).offset, -1n);
  assert.equal((await query(-6n)).offset, -1n);
  log.localLogStartOffset = 1n;
  assert.equal((await query(-4n)).offset, 2n);
});
