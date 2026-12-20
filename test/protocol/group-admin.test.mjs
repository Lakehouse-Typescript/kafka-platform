import assert from 'node:assert/strict';
import test from 'node:test';
import { KafkaEncoder } from '../../dist/protocol/codec.js';
import {
  decodeDeleteGroupsRequest,
  decodeDeleteGroupsResponse,
  decodeDescribeGroupsRequest,
  decodeDescribeGroupsResponse,
  decodeListGroupsRequest,
  decodeListGroupsResponse,
  encodeDeleteGroupsRequest,
  encodeDeleteGroupsResponse,
  encodeDescribeGroupsRequest,
  encodeDescribeGroupsResponse,
  encodeListGroupsRequest,
  encodeListGroupsResponse,
  isDeleteGroupsFlexibleVersion,
  isDescribeGroupsFlexibleVersion,
  isListGroupsFlexibleVersion,
} from '../../dist/protocol/group-admin.js';

test('DeleteGroups request and response codecs round trip classic and flexible versions', () => {
  for (const version of [0, 1, 2, 3]) {
    const request = { groupIds: ['group-a', 'group-b'] };
    assert.deepEqual(decodeDeleteGroupsRequest(version, encodeDeleteGroupsRequest(version, request)), request);
    const results = [{ groupId: 'group-a', errorCode: 0, ...(version >= 3 ? { errorMessage: null } : {}) }];
    const expected = { groupId: 'group-a', errorCode: 0, ...(version >= 3 ? { errorMessage: null } : {}) };
    assert.deepEqual(decodeDeleteGroupsResponse(version, encodeDeleteGroupsResponse(version, results, 2)), {
      throttleTimeMs: 2, results: [expected],
    });
  }
});

test('ListGroups codecs handle filters and response fields by version', () => {
  for (const version of [0, 1, 3, 4, 5]) {
    const options = {
      ...(version >= 4 ? { statesFilter: ['Stable'] } : {}),
      ...(version >= 5 ? { typesFilter: ['consumer'] } : {}),
    };
    assert.deepEqual(decodeListGroupsRequest(version, encodeListGroupsRequest(version, options)), {
      statesFilter: options.statesFilter ?? [], typesFilter: options.typesFilter ?? [],
    });
    const group = {
      groupId: 'group-a', protocolType: 'consumer',
      ...(version >= 4 ? { state: 'Stable' } : {}),
      ...(version >= 5 ? { type: 'consumer' } : {}),
    };
    assert.deepEqual(decodeListGroupsResponse(version, encodeListGroupsResponse(version, 0, [group], 4)), {
      errorCode: 0, throttleTimeMs: version >= 1 ? 4 : 0, groups: [group],
    });
  }
  assert.equal(isListGroupsFlexibleVersion(3), true);
  assert.equal(isListGroupsFlexibleVersion(2), false);
});

test('DescribeGroups codecs round trip fields across versions 0 through 6', () => {
  for (const version of [0, 1, 2, 3, 4, 5, 6]) {
    const request = { groupIds: ['group-a'], ...(version >= 3 ? { includeAuthorizedOperations: true } : {}) };
    assert.deepEqual(decodeDescribeGroupsRequest(version, encodeDescribeGroupsRequest(version, request)), {
      groupIds: ['group-a'], includeAuthorizedOperations: version >= 3,
    });
    const group = {
      errorCode: 0, ...(version >= 6 ? { errorMessage: null } : {}),
      groupId: 'group-a', groupState: 'Stable', protocolType: 'consumer', protocolData: 'range',
      members: [{
        memberId: 'member-a', ...(version >= 4 ? { groupInstanceId: null } : {}),
        clientId: 'client-a', clientHost: 'localhost', memberMetadata: Uint8Array.of(1, 2),
        memberAssignment: Uint8Array.of(3),
      }],
      ...(version >= 3 ? { authorizedOperations: 3 } : {}),
    };
    assert.deepEqual(decodeDescribeGroupsResponse(version, encodeDescribeGroupsResponse(version, [group], 5)), {
      throttleTimeMs: version >= 1 ? 5 : 0, groups: [group],
    });
  }
  assert.equal(isDescribeGroupsFlexibleVersion(5), true);
  assert.equal(isDescribeGroupsFlexibleVersion(4), false);
  assert.equal(isDeleteGroupsFlexibleVersion(2), true);
  assert.equal(isDeleteGroupsFlexibleVersion(1), false);
});

test('group administration codecs preserve optional messages, identities, and defaults', () => {
  const deleteResults = [{ groupId: 'deleted-group', errorCode: 42, errorMessage: 'group is active' }];
  assert.deepEqual(decodeDeleteGroupsResponse(3, encodeDeleteGroupsResponse(3, deleteResults)), {
    throttleTimeMs: 0,
    results: deleteResults,
  });

  const listedGroups = [{ groupId: 'empty-group', protocolType: 'consumer' }];
  assert.deepEqual(decodeListGroupsResponse(5, encodeListGroupsResponse(5, 0, listedGroups)), {
    errorCode: 0,
    throttleTimeMs: 0,
    groups: [{ ...listedGroups[0], state: '', type: '' }],
  });

  const describedGroups = [{
    errorCode: 25,
    errorMessage: 'member is unknown',
    groupId: 'dynamic-group',
    groupState: 'Dead',
    protocolType: 'consumer',
    protocolData: 'range',
    members: [{
      memberId: 'member-a',
      groupInstanceId: 'static-member-a',
      clientId: 'client-a',
      clientHost: 'localhost',
      memberMetadata: new Uint8Array(),
      memberAssignment: new Uint8Array(),
    }],
  }];
  assert.deepEqual(decodeDescribeGroupsResponse(6, encodeDescribeGroupsResponse(6, describedGroups)), {
    throttleTimeMs: 0,
    groups: [{ ...describedGroups[0], authorizedOperations: -0x8000_0000 }],
  });
  assert.deepEqual(decodeDescribeGroupsRequest(3,
    encodeDescribeGroupsRequest(3, { groupIds: ['group-a'] })), {
    groupIds: ['group-a'],
    includeAuthorizedOperations: false,
  });
});

test('group administration codecs reject unsupported versions and unavailable filters', () => {
  assert.throws(() => encodeDeleteGroupsRequest(4, { groupIds: [] }), /not supported/);
  assert.throws(() => encodeListGroupsRequest(3, { statesFilter: ['Stable'] }), /cannot encode/);
  assert.throws(() => encodeListGroupsRequest(4, { typesFilter: ['consumer'] }), /cannot encode/);
  assert.throws(() => encodeDescribeGroupsRequest(7, { groupIds: [] }), /not supported/);
  assert.throws(() => decodeDescribeGroupsResponse(-1, new Uint8Array()), /not supported/);
});

test('every group administration codec rejects non-integer and out-of-range versions', () => {
  const codecs = [
    [encodeDeleteGroupsRequest, { groupIds: [] }],
    [decodeDeleteGroupsRequest, new Uint8Array()],
    [encodeDeleteGroupsResponse, []],
    [decodeDeleteGroupsResponse, new Uint8Array()],
    [encodeListGroupsRequest, {}],
    [decodeListGroupsRequest, new Uint8Array()],
    [encodeListGroupsResponse, 0, []],
    [decodeListGroupsResponse, new Uint8Array()],
    [encodeDescribeGroupsRequest, { groupIds: [] }],
    [decodeDescribeGroupsRequest, new Uint8Array()],
    [encodeDescribeGroupsResponse, []],
    [decodeDescribeGroupsResponse, new Uint8Array()],
  ];
  const maximumVersions = [3, 3, 3, 3, 5, 5, 5, 5, 6, 6, 6, 6];
  for (const [index, [codec, ...args]] of codecs.entries()) {
    for (const version of [-1, maximumVersions[index] + 1, 1.5]) {
      assert.throws(() => codec(version, ...args), /not supported/);
    }
  }
});

test('group administration decoders reject null group arrays', () => {
  const nullClassicArray = () => new KafkaEncoder().writeInt32(-1).toUint8Array();
  assert.throws(() => decodeDeleteGroupsRequest(0, nullClassicArray()), /DeleteGroups request has a null group list/u);
  assert.throws(() => decodeDeleteGroupsResponse(0,
    new KafkaEncoder().writeInt32(0).writeInt32(-1).toUint8Array()), /DeleteGroups response has a null results list/u);
  assert.throws(() => decodeListGroupsResponse(0,
    new KafkaEncoder().writeInt16(0).writeInt32(-1).toUint8Array()), /ListGroups response has a null group list/u);
  assert.throws(() => decodeDescribeGroupsRequest(0, nullClassicArray()), /DescribeGroups request has a null group list/u);
  assert.throws(() => decodeDescribeGroupsResponse(0,
    new KafkaEncoder().writeInt32(-1).toUint8Array()), /DescribeGroups response has a null group list/u);
});

test('flexible group administration decoders reject null compact arrays', () => {
  const writeNullCompactArray = (encoder) => encoder.writeCompactNullableArray(null, () => {});
  assert.throws(() => decodeDeleteGroupsRequest(2,
    writeNullCompactArray(new KafkaEncoder()).writeTaggedFields().toUint8Array()), /DeleteGroups request has a null group list/u);
  assert.throws(() => decodeDeleteGroupsResponse(2,
    writeNullCompactArray(new KafkaEncoder().writeInt32(0)).writeTaggedFields().toUint8Array()), /DeleteGroups response has a null results list/u);
  assert.throws(() => decodeListGroupsResponse(3,
    writeNullCompactArray(new KafkaEncoder().writeInt32(0).writeInt16(0)).writeTaggedFields().toUint8Array()), /ListGroups response has a null group list/u);
  assert.throws(() => decodeDescribeGroupsRequest(5,
    writeNullCompactArray(new KafkaEncoder()).writeBoolean(false).writeTaggedFields().toUint8Array()), /DescribeGroups request has a null group list/u);
  assert.throws(() => decodeDescribeGroupsResponse(5,
    writeNullCompactArray(new KafkaEncoder().writeInt32(0)).writeTaggedFields().toUint8Array()), /DescribeGroups response has a null group list/u);
});
