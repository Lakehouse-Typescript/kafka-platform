import assert from 'node:assert/strict';
import test from 'node:test';
import {
  decodeOffsetCommitRequest,
  decodeOffsetCommitResponse,
  decodeOffsetFetchRequest,
  decodeOffsetFetchResponse,
  encodeOffsetCommitRequest,
  encodeOffsetCommitResponse,
  encodeOffsetFetchRequest,
  encodeOffsetFetchResponse,
} from '../../dist/protocol/offset.js';

const topicId = 'AAAAAAAAAAAAAAAAAAAAAA';

function topicIdentity(version) {
  return version >= 10 ? { name: null, topicId } : { name: 'orders' };
}

test('OffsetCommit request and response codecs cover version boundaries and topic IDs', () => {
  for (const version of [2, 4, 5, 6, 7, 8, 9, 10]) {
    const request = {
      groupId: 'group-a', generationId: 4, memberId: 'member-a',
      ...(version >= 7 ? { groupInstanceId: 'instance-a' } : {}),
      ...(version >= 2 && version <= 4 ? { retentionTimeMs: 120n } : {}),
      topics: [{
        ...topicIdentity(version),
        ...(version < 10 ? { topicId } : {}),
        partitions: [{
          partitionIndex: 1, committedOffset: 42n,
          ...(version >= 6 ? { committedLeaderEpoch: 3 } : {}), committedMetadata: 'metadata',
        }],
      }],
    };
    const expected = {
      groupId: 'group-a', generationId: 4, memberId: 'member-a',
      ...(version >= 7 ? { groupInstanceId: 'instance-a' } : {}),
      ...(version >= 2 && version <= 4 ? { retentionTimeMs: 120n } : {}),
      topics: [{
        ...topicIdentity(version),
        partitions: [{
          partitionIndex: 1, committedOffset: 42n,
          ...(version >= 6 ? { committedLeaderEpoch: 3 } : {}), committedMetadata: 'metadata',
        }],
      }],
    };
    assert.deepEqual(decodeOffsetCommitRequest(version, encodeOffsetCommitRequest(version, request)), expected);

    const responseTopic = {
      ...topicIdentity(version),
      partitions: [{ partitionIndex: 1, errorCode: 0 }],
    };
    const decodedResponse = decodeOffsetCommitResponse(
      version,
      encodeOffsetCommitResponse(version, [responseTopic], 9),
    );
    assert.deepEqual(decodedResponse, { throttleTimeMs: version >= 3 ? 9 : 0, topics: [responseTopic] });
  }

  const flexibleRequest = {
    groupId: 'g', generationId: 4, memberId: 'm', topics: [],
  };
  const expectedWire = [2, 103, 0, 0, 0, 4, 2, 109, 0, 1, 0];
  for (const version of [8, 9]) {
    assert.deepEqual([...encodeOffsetCommitRequest(version, flexibleRequest)], expectedWire);
    assert.deepEqual(decodeOffsetCommitRequest(version, new Uint8Array(expectedWire)), {
      ...flexibleRequest,
      groupInstanceId: null,
    });
  }
});

test('OffsetFetch requests cover classic, flexible, grouped, and topic ID forms', () => {
  const namedTopic = { name: 'orders', partitions: [0, 1] };
  const identifiedTopic = { name: null, topicId, partitions: [0, 1] };
  const cases = [
    [1, { groupId: 'group-a', topics: [namedTopic] }, { groupId: 'group-a', topics: [namedTopic], requireStable: false }],
    [2, { groupId: 'group-a', topics: null }, { groupId: 'group-a', topics: null, requireStable: false }],
    [6, { groupId: 'group-a', topics: [namedTopic] }, { groupId: 'group-a', topics: [namedTopic], requireStable: false }],
    [7, { groupId: 'group-a', topics: [namedTopic], requireStable: true }, { groupId: 'group-a', topics: [namedTopic], requireStable: true }],
    [8, {
      groups: [{ groupId: 'group-a', topics: null }, { groupId: 'group-b', topics: [namedTopic] }],
      requireStable: true,
    }, {
      groups: [{ groupId: 'group-a', topics: null }, { groupId: 'group-b', topics: [namedTopic] }],
      requireStable: true,
    }],
    [9, {
      groups: [{ groupId: 'group-a', memberId: 'member-a', memberEpoch: 4, topics: [namedTopic] }],
    }, {
      groups: [{ groupId: 'group-a', memberId: 'member-a', memberEpoch: 4, topics: [namedTopic] }],
      requireStable: false,
    }],
    [10, {
      groups: [{ groupId: 'group-a', memberId: null, memberEpoch: -1, topics: [identifiedTopic] }],
      requireStable: true,
    }, {
      groups: [{ groupId: 'group-a', memberId: null, memberEpoch: -1, topics: [identifiedTopic] }],
      requireStable: true,
    }],
  ];
  for (const [version, request, expected] of cases) {
    assert.deepEqual(decodeOffsetFetchRequest(version, encodeOffsetFetchRequest(version, request)), expected);
  }
});

test('OffsetFetch responses decode flat and grouped response schemas', () => {
  for (const version of [1, 2, 3, 5, 6, 7, 8, 9, 10]) {
    const responseTopic = {
      ...topicIdentity(version),
      partitions: [{
        partitionIndex: 1, committedOffset: 42n,
        ...(version >= 5 ? { committedLeaderEpoch: 3 } : {}),
        metadata: null, errorCode: 0,
      }],
    };
    const throttleTimeMs = version >= 3 ? 6 : 0;
    const errorCode = version >= 2 ? 14 : 0;
    const groups = version >= 8
      ? [{ groupId: 'group-a', topics: [responseTopic], errorCode: 0 }]
      : undefined;
    assert.deepEqual(
      decodeOffsetFetchResponse(version, encodeOffsetFetchResponse(version, [responseTopic], errorCode, throttleTimeMs, groups)),
      {
        throttleTimeMs,
        errorCode: version >= 8 ? 0 : errorCode,
        topics: [responseTopic],
        groups: groups ?? [],
      },
    );
  }
});

test('Offset codecs reject missing topic identities, unsupported versions, and invalid throttles', () => {
  const namedTopic = { name: 'orders', partitions: [0] };
  assert.throws(() => encodeOffsetFetchRequest(1, { topics: [namedTopic] }), /requires a group ID/);
  assert.throws(() => encodeOffsetFetchRequest(1, { groupId: 'group-a', topics: null }), /requires a topic list/);
  assert.throws(() => encodeOffsetFetchRequest(10, { groups: [{ groupId: 'group-a', topics: [namedTopic] }] }), /require a topic ID/);
  for (const topicId of ['bad', 'AAAAAAAAAAAAAAAAAAAAAA=']) {
    const topic = { name: 'orders', topicId, partitions: [] };
    assert.throws(() => encodeOffsetFetchRequest(10, { groups: [{ groupId: 'group-a', topics: [topic] }] }),
      /16-byte base64url UUID/u);
    assert.throws(() => encodeOffsetCommitRequest(10, {
      groupId: 'group-a', generationId: 0, memberId: 'member-a', topics: [topic],
    }), /16-byte base64url UUID/u);
  }
  assert.throws(() => encodeOffsetCommitRequest(10, {
    groupId: 'group-a', generationId: 0, memberId: 'member-a', topics: [{ name: 'orders', partitions: [] }],
  }), /require a topic ID/);
  assert.throws(() => encodeOffsetCommitRequest(11, { groupId: 'g', generationId: 0, memberId: 'm', topics: [] }), /not supported/);
  assert.throws(() => encodeOffsetFetchResponse(8, [], 0, -1), /throttle time/);
});
