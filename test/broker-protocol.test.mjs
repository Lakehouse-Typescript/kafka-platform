import assert from 'node:assert/strict';
import test from 'node:test';
import { KafkaDecoder, KafkaEncoder } from '../dist/protocol/codec.js';
import { KafkaFrameDecoder, encodeRequestFrame } from '../dist/protocol/frame.js';
import {
  brokerApiVersions,
  brokerErrorResponse,
  decodeApiVersionsRequest,
  decodeBrokerRequest,
  decodeCreatePartitionsRequest,
  decodeCreateTopicsRequest,
  decodeDeleteRecordsRequest,
  decodeDeleteTopicsRequest,
  decodeFindCoordinatorRequestV0,
  decodeHeartbeatRequestV0,
  decodeJoinGroupRequestV1,
  decodeLeaveGroupRequestV0,
  decodeMetadataRequest,
  decodeOffsetCommitRequestV2,
  decodeOffsetFetchRequestV1,
  decodeSyncGroupRequestV0,
  encodeApiVersionsResponse,
  encodeBrokerResponse,
  encodeCreatePartitionsResponse,
  encodeCreateTopicsResponse,
  encodeDeleteRecordsResponse,
  encodeDeleteTopicsResponse,
  encodeFindCoordinatorResponseV0,
  encodeJoinGroupResponseV1,
  encodeMetadataResponse,
  encodeOffsetCommitResponseV2,
  encodeOffsetFetchResponseV1,
  encodeSyncGroupResponseV0,
} from '../dist/broker/protocol.js';

const topicId = 'AQEBAQEBAQEBAQEBAQEBAQ';

function writeNullableArray(output, version, values, writeValue) {
  return version >= 9
    ? output.writeCompactNullableArray(values, writeValue)
    : output.writeNullableArray(values, writeValue);
}

function writeString(output, version, value) {
  return version >= 9 ? output.writeCompactString(value) : output.writeString(value);
}

function writeNullableString(output, version, value) {
  return version >= 9 ? output.writeCompactNullableString(value) : output.writeNullableString(value);
}

function metadataRequest(version, topics = [{ name: 'orders', topicId }]) {
  const encoder = new KafkaEncoder();
  if (version === 0) {
    encoder.writeArray(topics ?? [], (topic, output) => output.writeString(topic.name));
  } else {
    writeNullableArray(encoder, version, topics, (topic, output) => {
      if (version >= 10) {
        output.writeRawBytes(Buffer.from(topic.topicId ?? Buffer.alloc(16).toString('base64url'), 'base64url'));
        writeNullableString(output, version, topic.name);
      } else {
        writeString(output, version, topic.name);
      }
      if (version >= 9) {output.writeTaggedFields();}
    });
  }
  if (version >= 4) {encoder.writeBoolean(true);}
  if (version >= 8 && version <= 10) {encoder.writeBoolean(true);}
  if (version >= 8) {encoder.writeBoolean(true);}
  if (version >= 9) {encoder.writeTaggedFields();}
  return encoder.toUint8Array();
}

function createTopicsRequest(version) {
  const flexible = version >= 5;
  const encoder = new KafkaEncoder();
  const writeName = (output, value) => flexible ? output.writeCompactString(value) : output.writeString(value);
  const writeNullable = (output, value) => flexible
    ? output.writeCompactNullableString(value)
    : output.writeNullableString(value);
  const writeList = (output, values, callback) => flexible
    ? output.writeCompactArray(values, callback)
    : output.writeArray(values, callback);
  writeList(encoder, [{ name: 'orders', numPartitions: 2, replicationFactor: 1 }], (topic, output) => {
    writeName(output, topic.name);
    output.writeInt32(topic.numPartitions).writeInt16(topic.replicationFactor);
    writeList(output, [{ partitionIndex: 0, brokerIds: [1] }], (assignment, nested) => {
      nested.writeInt32(assignment.partitionIndex);
      writeList(nested, assignment.brokerIds, (brokerId, entry) => entry.writeInt32(brokerId));
      if (flexible) {nested.writeTaggedFields();}
    });
    writeList(output, [{ name: 'cleanup.policy', value: 'compact' }], (config, nested) => {
      writeName(nested, config.name);
      writeNullable(nested, config.value);
      if (flexible) {nested.writeTaggedFields();}
    });
    if (flexible) {output.writeTaggedFields();}
  });
  encoder.writeInt32(1000).writeBoolean(false);
  if (flexible) {encoder.writeTaggedFields();}
  return encoder.toUint8Array();
}

function createPartitionsRequest(version) {
  const flexible = version >= 2;
  const encoder = new KafkaEncoder();
  const writeList = (output, values, callback, nullable = false) => {
    if (flexible) {return nullable
      ? output.writeCompactNullableArray(values, callback)
      : output.writeCompactArray(values, callback);}
    return nullable ? output.writeNullableArray(values, callback) : output.writeArray(values, callback);
  };
  const writeName = (output, value) => flexible ? output.writeCompactString(value) : output.writeString(value);
  writeList(encoder, [{ name: 'orders', count: 3, assignments: [{ brokerIds: [1, 2] }] }], (topic, output) => {
    writeName(output, topic.name);
    output.writeInt32(topic.count);
    writeList(output, topic.assignments, (assignment, nested) => {
      writeList(nested, assignment.brokerIds, (brokerId, entry) => entry.writeInt32(brokerId));
      if (flexible) {nested.writeTaggedFields();}
    }, true);
    if (flexible) {output.writeTaggedFields();}
  });
  encoder.writeInt32(1000).writeBoolean(true);
  if (flexible) {encoder.writeTaggedFields();}
  return encoder.toUint8Array();
}

function deleteTopicsRequest(version) {
  const flexible = version >= 4;
  const encoder = new KafkaEncoder();
  const writeTopics = (output, values, callback) => flexible
    ? output.writeCompactArray(values, callback)
    : output.writeArray(values, callback);
  writeTopics(encoder, [{ name: 'orders', topicId }], (topic, output) => {
    if (version >= 6) {
      output.writeCompactNullableString(topic.name).writeRawBytes(Buffer.from(topic.topicId, 'base64url'))
        .writeTaggedFields();
    } else if (flexible) {
      output.writeCompactString(topic.name);
    } else {
      output.writeString(topic.name);
    }
  });
  encoder.writeInt32(1000);
  if (flexible) {encoder.writeTaggedFields();}
  return encoder.toUint8Array();
}

function deleteRecordsRequest(version) {
  const flexible = version >= 2;
  const encoder = new KafkaEncoder();
  const writeList = (output, values, callback) => flexible
    ? output.writeCompactArray(values, callback)
    : output.writeArray(values, callback);
  writeList(encoder, [{ name: 'orders', partitions: [{ partition: 0, offset: 42n }] }], (topic, output) => {
    if (flexible) {output.writeCompactString(topic.name);}
    else {output.writeString(topic.name);}
    writeList(output, topic.partitions, (partition, nested) => {
      nested.writeInt32(partition.partition).writeInt64(partition.offset);
      if (flexible) {nested.writeTaggedFields();}
    });
    if (flexible) {output.writeTaggedFields();}
  });
  encoder.writeInt32(1000);
  if (flexible) {encoder.writeTaggedFields();}
  return encoder.toUint8Array();
}

test('broker request frames decode classic and flexible headers', () => {
  const classic = encodeRequestFrame({ apiKey: 1, apiVersion: 4, correlationId: 17, clientId: 'client' }, Uint8Array.of(1, 2));
  const flexible = encodeRequestFrame({ apiKey: 3, apiVersion: 9, correlationId: 18, clientId: 'client', headerVersion: 2 }, Uint8Array.of(3));
  const decoder = new KafkaFrameDecoder();
  assert.deepEqual(decodeBrokerRequest(decoder.push(classic)[0]), {
    apiKey: 1, apiVersion: 4, correlationId: 17, clientId: 'client', body: Uint8Array.of(1, 2),
  });
  assert.deepEqual(decodeBrokerRequest(decoder.push(flexible)[0]), {
    apiKey: 3, apiVersion: 9, correlationId: 18, clientId: 'client', body: Uint8Array.of(3),
  });
  assert.throws(() => decodeBrokerRequest(Uint8Array.of(0)), /field was complete/);
  const body = Uint8Array.of(4, 5, 6);
  for (const flexibleHeader of [false, true]) {
    const header = new KafkaEncoder().writeInt32(18);
    if (flexibleHeader) {header.writeTaggedFields();}
    const encodedHeader = header.toUint8Array();
    const expected = new Uint8Array(4 + encodedHeader.byteLength + body.byteLength);
    const view = new DataView(expected.buffer);
    view.setInt32(0, encodedHeader.byteLength + body.byteLength, false);
    expected.set(encodedHeader, 4);
    expected.set(body, 4 + encodedHeader.byteLength);
    assert.deepEqual(encodeBrokerResponse(18, body, 100, flexibleHeader), expected);
  }
});

test('broker request bodies copy by default and can use a scoped view', () => {
  const encoded = encodeRequestFrame({ apiKey: 1, apiVersion: 4, correlationId: 17, clientId: 'client' },
    Uint8Array.of(1, 2));
  const frame = new KafkaFrameDecoder().push(encoded)[0];
  const copied = decodeBrokerRequest(frame).body;
  const viewed = decodeBrokerRequest(frame, { borrowBody: true }).body;
  assert.notEqual(copied.buffer, frame.buffer);
  assert.equal(viewed.buffer, frame.buffer);
  viewed[0] = 9;
  assert.deepEqual(copied, Uint8Array.of(1, 2));
});

test('ApiVersions request schemas validate client identity fields', () => {
  for (const version of [0, 1, 2]) {
    assert.deepEqual(decodeApiVersionsRequest(version, new Uint8Array()), {
      clusterId: null, nodeId: -1, valid: true, clientSoftwareName: null, clientSoftwareVersion: null,
    });
  }
  for (const version of [3, 4, 5]) {
    const encoder = new KafkaEncoder().writeCompactString('client.name').writeCompactString('1.2.3');
    if (version >= 5) {encoder.writeCompactNullableString('cluster-a').writeInt32(2);}
    encoder.writeTaggedFields();
    assert.deepEqual(decodeApiVersionsRequest(version, encoder.toUint8Array()), {
      clusterId: version >= 5 ? 'cluster-a' : null,
      nodeId: version >= 5 ? 2 : -1,
      valid: true,
      clientSoftwareName: 'client.name',
      clientSoftwareVersion: '1.2.3',
    });
  }
  const invalid = new KafkaEncoder().writeCompactString('bad name').writeCompactString('1.2').writeTaggedFields();
  assert.equal(decodeApiVersionsRequest(3, invalid.toUint8Array()).valid, false);
  const badIdentity = new KafkaEncoder().writeCompactString('client').writeCompactString('1')
    .writeCompactNullableString(null).writeInt32(2).writeTaggedFields();
  assert.equal(decodeApiVersionsRequest(5, badIdentity.toUint8Array()).valid, false);
  assert.throws(() => decodeApiVersionsRequest(3, Uint8Array.of(0)), /cannot be null/);
});

test('ApiVersions responses encode every supported schema and feature filters', () => {
  for (const version of [0, 1, 2, 3, 4, 5]) {
    assert.ok(encodeApiVersionsResponse(version).byteLength > 0);
  }
  assert.ok(encodeApiVersionsResponse(3, 0, brokerApiVersions, {
    supportedFeatures: [{ name: 'zero', minVersion: 0, maxVersion: 1 }, { name: 'one', minVersion: 1, maxVersion: 2 }],
    finalizedFeatures: [{ name: 'feature', maxVersionLevel: 2, minVersionLevel: 1 }],
    finalizedFeaturesEpoch: 4n,
    zkMigrationReady: true,
  }).byteLength > 0);
  assert.ok(encodeApiVersionsResponse(4, 0, [], {
    supportedFeatures: [], finalizedFeatures: [], finalizedFeaturesEpoch: -1n, zkMigrationReady: false,
  }).byteLength > 0);
  for (const version of [-1, 6, 1.2]) {assert.throws(() => encodeApiVersionsResponse(version), /not supported/);}
});

test('Metadata request decoder covers classic, flexible, null, and topic ID schemas', () => {
  for (let version = 0; version <= 13; version += 1) {
    const decoded = decodeMetadataRequest(version, metadataRequest(version));
    assert.equal(decoded.topics?.length, 1);
    assert.equal(decoded.topics?.[0]?.name, 'orders');
    if (version >= 10) {assert.equal(decoded.topics?.[0]?.topicId, topicId);}
    assert.equal(decoded.allowAutoTopicCreation, true);
    assert.equal(decoded.includeTopicAuthorizedOperations, version >= 8);
    assert.equal(decoded.includeClusterAuthorizedOperations, version >= 8 && version <= 10);
  }
  assert.equal(decodeMetadataRequest(0, metadataRequest(0, [])).topics, null);
  for (const version of [1, 4, 9, 12]) {assert.equal(decodeMetadataRequest(version, metadataRequest(version, null)).topics, null);}
  for (const version of [-1, 14, 1.5]) {assert.throws(() => decodeMetadataRequest(version, new Uint8Array()), /not supported/);}
  assert.throws(() => decodeMetadataRequest(8, new Uint8Array()), /field was complete/);
});

test('Metadata response encoder covers all versioned fields', () => {
  const brokers = [{ nodeId: 1, host: 'localhost', port: 9092, rack: 'rack-a' }];
  const topics = [{
    errorCode: 0, name: 'orders', topicId,
    isInternal: true, topicAuthorizedOperations: 7,
    partitions: [{ errorCode: 0, partition: 0, leaderId: 1, leaderEpoch: 3, replicas: [1], isr: [1] }],
  }];
  for (let version = 0; version <= 13; version += 1) {
    assert.ok(encodeMetadataResponse(version, brokers, topics, 1, 'cluster-a', 3, 4).byteLength > 0);
  }
  assert.throws(() => encodeMetadataResponse(0, brokers, [{ errorCode: 0, name: null, partitions: [] }], 1, 'c'), /null topic name/);
  for (const version of [-1, 14, 1.5]) {assert.throws(() => encodeMetadataResponse(version, [], [], -1, ''), /not supported/);}
});

test('CreateTopics requests and responses cover classic and flexible versions', () => {
  for (let version = 2; version <= 7; version += 1) {
    assert.deepEqual(decodeCreateTopicsRequest(version, createTopicsRequest(version)), {
      topics: [{
        name: 'orders', numPartitions: 2, replicationFactor: 1,
        assignments: [{ partitionIndex: 0, brokerIds: [1] }],
        configs: [{ name: 'cleanup.policy', value: 'compact' }],
      }],
      timeoutMs: 1000,
      validateOnly: false,
    });
    const encodedResponse = encodeCreateTopicsResponse(version, [{
      name: 'orders', topicId, errorCode: 0, errorMessage: null, numPartitions: 2, replicationFactor: 1,
    }]);
    assert.ok(encodedResponse.byteLength > 0);
    if (version >= 5) {
      const response = new KafkaDecoder(encodedResponse);
      assert.equal(response.readInt32(), 0);
      const topicConfigs = response.readCompactArray((topic) => {
        topic.readCompactString();
        if (version >= 7) {topic.readRawBytes(16);}
        topic.readInt16();
        topic.readCompactNullableString();
        topic.readInt32();
        topic.readInt16();
        const configs = topic.readCompactArray(() => undefined, true);
        topic.readTaggedFields();
        return configs;
      });
      response.readTaggedFields();
      response.expectEnd();
      assert.deepEqual(topicConfigs, [[]]);
    }
    assert.ok(encodeCreateTopicsResponse(version, [{
      name: 'bad', errorCode: 3, errorMessage: 'invalid', numPartitions: 0, replicationFactor: 0,
    }]).byteLength > 0);
  }
  for (const version of [1, 8]) {
    assert.throws(() => decodeCreateTopicsRequest(version, new Uint8Array()), /not supported/);
    assert.throws(() => encodeCreateTopicsResponse(version, []), /not supported/);
  }
  const negativeTimeout = new KafkaEncoder().writeArray([], () => {}).writeInt32(-1).writeBoolean(false).toUint8Array();
  assert.throws(() => decodeCreateTopicsRequest(2, negativeTimeout), /timeout/);
  assert.throws(() => encodeCreateTopicsResponse(7, [{
    name: 'bad-id', topicId: 'bad', errorCode: 0, errorMessage: null, numPartitions: 1, replicationFactor: 1,
  }]), /16-byte base64url UUID/);
  assert.throws(() => encodeCreateTopicsResponse(7, [{
    name: 'bad-config-error', errorCode: 0, errorMessage: null,
    topicConfigErrorCode: 32768, numPartitions: 1, replicationFactor: 1,
  }]), /INT16 is outside its valid range/);
});

test('CreatePartitions request and response codecs cover classic and flexible schemas', () => {
  for (let version = 0; version <= 3; version += 1) {
    assert.deepEqual(decodeCreatePartitionsRequest(version, createPartitionsRequest(version)), {
      topics: [{ name: 'orders', count: 3, assignments: [{ brokerIds: [1, 2] }] }],
      timeoutMs: 1000, validateOnly: true,
    });
    assert.ok(encodeCreatePartitionsResponse(version, [{ name: 'orders', errorCode: 0, errorMessage: null }], 4).byteLength > 0);
  }
  assert.equal(decodeCreatePartitionsRequest(0, new KafkaEncoder().writeArray([
    { name: 'orders', count: 2, assignments: null },
  ], (topic, output) => output.writeString(topic.name).writeInt32(topic.count).writeNullableArray(null, () => {}))
    .writeInt32(0).writeBoolean(false).toUint8Array()).topics[0].assignments, null);
  assert.throws(() => decodeCreatePartitionsRequest(4, new Uint8Array()), /not supported/);
  assert.throws(() => encodeCreatePartitionsResponse(-1, []), /not supported/);
  assert.throws(() => decodeCreatePartitionsRequest(2, new KafkaEncoder().writeCompactArray([], () => {})
    .writeInt32(-1).writeBoolean(false).writeTaggedFields().toUint8Array()), /timeout/);
});

test('DeleteTopics request and response codecs cover name and topic ID variants', () => {
  for (let version = 1; version <= 6; version += 1) {
    const result = decodeDeleteTopicsRequest(version, deleteTopicsRequest(version));
    assert.equal(result.topics.length, 1);
    assert.equal(result.topics[0].name, 'orders');
    if (version >= 6) {assert.equal(result.topics[0].topicId, topicId);}
    assert.equal(result.timeoutMs, 1000);
    assert.ok(encodeDeleteTopicsResponse(version, [{
      name: version >= 6 ? null : 'orders', topicId, errorCode: 3, errorMessage: 'unknown',
    }]).byteLength > 0);
  }
  assert.throws(() => encodeDeleteTopicsResponse(5, [{ name: null, errorCode: 3, errorMessage: null }]), /cannot be null/);
  assert.throws(() => encodeDeleteTopicsResponse(1, [{ name: null, errorCode: 3, errorMessage: null }]), /cannot be null/);
  assert.throws(() => decodeDeleteTopicsRequest(0, new Uint8Array()), /not supported/);
  assert.throws(() => encodeDeleteTopicsResponse(7, []), /not supported/);
  assert.throws(() => decodeDeleteTopicsRequest(4, new KafkaEncoder().writeCompactArray([], () => {})
    .writeInt32(-1).writeTaggedFields().toUint8Array()), /timeout/);
});

test('DeleteRecords request and response codecs validate fields by version', () => {
  for (let version = 0; version <= 2; version += 1) {
    assert.deepEqual(decodeDeleteRecordsRequest(version, deleteRecordsRequest(version)), {
      topics: [{ name: 'orders', partitions: [{ partition: 0, offset: 42n }] }], timeoutMs: 1000,
    });
    assert.ok(encodeDeleteRecordsResponse(version, [{
      name: 'orders', partitions: [{ partition: 0, lowWatermark: 42n, errorCode: 0 }],
    }]).byteLength > 0);
  }
  assert.throws(() => decodeDeleteRecordsRequest(3, new Uint8Array()), /not supported/);
  assert.throws(() => encodeDeleteRecordsResponse(-1, []), /not supported/);
  for (const [name, partition, offset, timeout] of [['', 0, 1n, 0], ['orders', -1, 1n, 0], ['orders', 0, -2n, 0], ['orders', 0, 1n, -1]]) {
    const bad = new KafkaEncoder().writeArray([{ name, partition, offset }], (topic, output) => {
      output.writeString(topic.name).writeArray([topic], (entry, nested) => nested.writeInt32(entry.partition).writeInt64(entry.offset));
    }).writeInt32(timeout).toUint8Array();
    assert.throws(() => decodeDeleteRecordsRequest(0, bad), /invalid topic, partition, offset, or timeout/);
  }
});

test('legacy group request and response codecs preserve payloads', () => {
  const findCoordinator = new KafkaEncoder().writeString('group-a').toUint8Array();
  assert.equal(decodeFindCoordinatorRequestV0(findCoordinator), 'group-a');
  const join = new KafkaEncoder().writeString('group-a').writeInt32(1000).writeInt32(2000)
    .writeString('member-a').writeString('consumer')
    .writeArray([{ name: 'range', metadata: Uint8Array.of(1, 2) }], (entry, output) => output.writeString(entry.name).writeBytes(entry.metadata))
    .toUint8Array();
  assert.deepEqual(decodeJoinGroupRequestV1(join), {
    groupId: 'group-a', sessionTimeoutMs: 1000, rebalanceTimeoutMs: 2000,
    memberId: 'member-a', protocolType: 'consumer', protocols: [{ name: 'range', metadata: Uint8Array.of(1, 2) }],
  });
  assert.throws(() => decodeJoinGroupRequestV1(new KafkaEncoder().writeString('g').writeInt32(1).writeInt32(1)
    .writeString('m').writeString('consumer').writeArray([], () => {}).toUint8Array()), /no supported protocols/);
  assert.ok(encodeJoinGroupResponseV1({
    errorCode: 0, generationId: 1, protocolName: 'range', leader: 'member-a', memberId: 'member-a',
    members: [{ memberId: 'member-a', metadata: Uint8Array.of(1) }],
  }).byteLength > 0);

  const sync = new KafkaEncoder().writeString('group-a').writeInt32(2).writeString('member-a')
    .writeArray([{ memberId: 'member-a', assignment: Uint8Array.of(3) }], (entry, output) => output.writeString(entry.memberId).writeBytes(entry.assignment))
    .toUint8Array();
  assert.deepEqual(decodeSyncGroupRequestV0(sync), {
    groupId: 'group-a', generationId: 2, memberId: 'member-a',
    assignments: [{ memberId: 'member-a', assignment: Uint8Array.of(3) }],
  });
  assert.ok(encodeSyncGroupResponseV0(0, Uint8Array.of(4)).byteLength > 0);
  assert.deepEqual(decodeHeartbeatRequestV0(new KafkaEncoder().writeString('g').writeInt32(2).writeString('m').toUint8Array()), {
    groupId: 'g', generationId: 2, memberId: 'm',
  });
  assert.deepEqual(decodeLeaveGroupRequestV0(new KafkaEncoder().writeString('g').writeString('m').toUint8Array()), {
    groupId: 'g', memberId: 'm',
  });
});

test('Offset v1 and v2 compatibility wrappers preserve grouped values', () => {
  const commitV2 = new KafkaEncoder().writeString('group-a').writeInt32(2).writeString('member-a')
    .writeInt64(120n).writeArray([{ name: 'orders', partitions: [{ partition: 0, offset: 42n, metadata: null }] }], (topic, output) => {
      output.writeString(topic.name).writeArray(topic.partitions, (partition, nested) => {
        nested.writeInt32(partition.partition).writeInt64(partition.offset).writeNullableString(partition.metadata);
      });
    }).toUint8Array();
  assert.equal(decodeOffsetCommitRequestV2(commitV2).retentionTimeMs, 120n);
  assert.ok(encodeOffsetCommitResponseV2([{ name: 'orders', partitions: [{ partitionIndex: 0, errorCode: 0 }] }]).byteLength > 0);
  const fetchV1 = new KafkaEncoder().writeString('group-a').writeArray([{ name: 'orders', partitions: [0] }], (topic, output) => {
    output.writeString(topic.name).writeArray(topic.partitions, (partition, nested) => nested.writeInt32(partition));
  }).toUint8Array();
  assert.deepEqual(decodeOffsetFetchRequestV1(fetchV1), {
    groupId: 'group-a', topics: [{ name: 'orders', partitions: [0] }],
  });
  assert.ok(encodeOffsetFetchResponseV1([{ name: 'orders', partitions: [{
    partitionIndex: 0, committedOffset: 1n, metadata: null, errorCode: 0,
  }] }]).byteLength > 0);
});

test('coordinator and error response encoders write expected primitive fields', () => {
  const coordinator = new KafkaDecoder(encodeFindCoordinatorResponseV0({ nodeId: 3, host: 'broker', port: 9092 }, 7));
  assert.equal(coordinator.readInt16(), 7);
  assert.equal(coordinator.readInt32(), 3);
  assert.equal(coordinator.readString(), 'broker');
  assert.equal(coordinator.readInt32(), 9092);
  const error = new KafkaDecoder(brokerErrorResponse(58));
  assert.equal(error.readInt16(), 58);
});
