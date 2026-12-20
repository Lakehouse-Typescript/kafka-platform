import assert from 'node:assert/strict';
import test from 'node:test';
import { KafkaDecoder, KafkaEncoder } from '../../dist/protocol/codec.js';
import { encodeRecordBatch } from '../../dist/protocol/produce.js';
import { kafka44BootstrapFeatureLevels } from '../../dist/protocol/features.js';
import {
  decodeKafkaBootstrapSnapshot,
  decodeKafkaVotersRecord,
  encodeKafkaBootstrapSnapshot,
  encodeKafkaControlRecordKey,
  encodeKafkaVotersRecord,
  kafkaStaticControllerVotersAsBootstrapVoters,
  validateKafkaBootstrapVoters,
  validateKafkaStaticControllerVoters,
} from '../../dist/storage/bootstrap-snapshot.js';
import { encodeKafkaUuid } from '../../dist/protocol/uuid.js';

const directoryId = 'AQEBAQEBAQEBAQEBAQEBAQ';
const endpoint = { name: 'CONTROLLER', host: 'controller.local', port: 9093 };
const voters = [{
  nodeId: 2, directoryId, endpoints: [endpoint],
  minSupportedKRaftVersion: 0, maxSupportedKRaftVersion: 1,
}];

test('bootstrap snapshots preserve KRaft voter state and Kafka feature levels', () => {
  const bytes = encodeKafkaBootstrapSnapshot({
    nodeId: 2, directoryId, controllerEndpoint: endpoint, voters, lastContainedLogTimestamp: 1234,
  });
  const snapshot = decodeKafkaBootstrapSnapshot(bytes, { nodeId: 2, directoryId });
  assert.equal(snapshot.lastContainedLogTimestamp, 1234n);
  assert.equal(snapshot.kraftVersion, 1);
  assert.deepEqual(snapshot.voters, voters);
  assert.equal(snapshot.featureLevels.get('metadata.version'), 33);
  assert.ok(snapshot.featureLevels.size > 5);

  const defaultSnapshot = decodeKafkaBootstrapSnapshot(encodeKafkaBootstrapSnapshot({
    nodeId: 2, directoryId, controllerEndpoint: endpoint, lastContainedLogTimestamp: 0,
  }), { nodeId: 2, directoryId });
  assert.equal(defaultSnapshot.lastContainedLogTimestamp, 0n);
  assert.deepEqual(defaultSnapshot.voters, [{
    nodeId: 2, directoryId, endpoints: [endpoint],
    minSupportedKRaftVersion: 0, maxSupportedKRaftVersion: 1,
  }]);

  assert.deepEqual(decodeKafkaVotersRecord(encodeKafkaVotersRecord(voters)), voters);
  const key = new KafkaDecoder(encodeKafkaControlRecordKey(6));
  assert.equal(key.readInt16(), 0);
  assert.equal(key.readInt16(), 6);
  key.expectEnd();
});

test('bootstrap voter validation rejects invalid identities, ranges, and endpoints', () => {
  assert.throws(() => validateKafkaBootstrapVoters([]), /at least one controller voter/u);
  const invalidVoters = [
    [{ ...voters[0], nodeId: -1 }],
    [{ ...voters[0], nodeId: 0x8000_0000 }],
    [{ ...voters[0], directoryId: 'bad' }],
    [{ ...voters[0], endpoints: [] }],
    [{ ...voters[0], minSupportedKRaftVersion: -1 }],
    [{ ...voters[0], minSupportedKRaftVersion: 2, maxSupportedKRaftVersion: 1 }],
    [{ ...voters[0], maxSupportedKRaftVersion: 2 }],
    [{ ...voters[0], endpoints: [{ ...endpoint, name: '' }] }],
    [{ ...voters[0], endpoints: [{ ...endpoint, host: '' }] }],
    [{ ...voters[0], endpoints: [{ ...endpoint, port: 0 }] }],
    [{ ...voters[0], endpoints: [{ ...endpoint, port: 0x1_0000 }] }],
    [{ ...voters[0], endpoints: [endpoint, { ...endpoint, host: 'other' }] }],
    [voters[0], { ...voters[0], nodeId: 2, directoryId: 'AgICAgICAgICAgICAgICAg' }],
    [voters[0], { ...voters[0], nodeId: 3, directoryId }],
  ];
  for (const invalid of invalidVoters) {
    assert.throws(() => validateKafkaBootstrapVoters(invalid), /invalid|repeats|UUID/u);
  }
  assert.throws(() => validateKafkaBootstrapVoters(voters, { nodeId: 3, directoryId }), /does not match/u);
});

test('bootstrap snapshot encoders reject invalid options and voter records', () => {
  const options = { nodeId: 2, directoryId, controllerEndpoint: endpoint, voters };
  assert.throws(() => encodeKafkaBootstrapSnapshot({ ...options, nodeId: -1 }), /node ID/u);
  assert.throws(() => encodeKafkaBootstrapSnapshot({ ...options, directoryId: 'bad' }), /UUID/u);
  assert.throws(() => encodeKafkaBootstrapSnapshot({ ...options, lastContainedLogTimestamp: -1 }), /timestamp/u);
  assert.throws(() => encodeKafkaBootstrapSnapshot({ ...options, maxBatchBytes: 60 }), /batch limit/u);
  assert.throws(() => encodeKafkaBootstrapSnapshot({ ...options, maxBatchBytes: 0x8000_0000 }), /batch limit/u);
  assert.throws(() => encodeKafkaVotersRecord([]), /at least one controller voter/u);
  assert.throws(() => decodeKafkaVotersRecord(null), /null VotersRecord value/u);
  assert.throws(() => decodeKafkaVotersRecord(new KafkaEncoder()
    .writeInt16(1).writeCompactArray([], () => {}).writeTaggedFields().toUint8Array()), /unsupported VotersRecord version/u);
  assert.throws(() => decodeKafkaVotersRecord(encodeRawVotersRecord({ nodeId: -1 })), /invalid voter metadata/u);
  assert.throws(() => decodeKafkaVotersRecord(encodeRawVotersRecord({ endpoints: [] })), /invalid voter metadata/u);
  assert.throws(() => decodeKafkaVotersRecord(encodeRawVotersRecord({ minSupportedKRaftVersion: -1 })), /invalid voter metadata/u);
  assert.throws(() => decodeKafkaVotersRecord(encodeRawVotersRecord({ maxSupportedKRaftVersion: -1 })), /invalid voter metadata/u);
  assert.throws(() => decodeKafkaVotersRecord(encodeRawVotersRecord({ endpointName: '' })), /invalid endpoint/u);
});

test('static quorum snapshots preserve feature overrides without dynamic voters', () => {
  const options = {
    nodeId: 2, directoryId, controllerEndpoint: endpoint, kraftVersion: 0,
    lastContainedLogTimestamp: 1234, metadataVersion: 33,
    featureLevels: new Map([['metadata.version', 33], ['share.version', 1], ['group.version', 0]]),
  };
  const snapshot = decodeKafkaBootstrapSnapshot(encodeKafkaBootstrapSnapshot(options), options);
  assert.equal(snapshot.kraftVersion, 0);
  assert.deepEqual(snapshot.voters, []);
  assert.equal(snapshot.featureLevels.get('metadata.version'), 33);
  assert.equal(snapshot.featureLevels.get('share.version'), 1);
  assert.equal(snapshot.featureLevels.get('group.version'), 0);
  assert.throws(() => encodeKafkaBootstrapSnapshot({ ...options, featureLevels: new Map([['metadata.version', 32]]) }),
    /do not match metadata.version/u);
  assert.throws(() => encodeKafkaBootstrapSnapshot({ ...options, voters }), /invalid static KRaft configuration/u);
  assert.throws(() => encodeKafkaBootstrapSnapshot({ ...options, kraftVersion: 2 }), /invalid static KRaft configuration/u);
});

test('static voter conversion validates identities and endpoints and copies endpoint values', () => {
  const staticVoters = [{ nodeId: 2, endpoints: [endpoint] }];
  const converted = kafkaStaticControllerVotersAsBootstrapVoters(staticVoters);
  assert.deepEqual(converted, [{
    nodeId: 2, directoryId: 'AAAAAAAAAAAAAAAAAAAAAA', endpoints: [endpoint],
    minSupportedKRaftVersion: 0, maxSupportedKRaftVersion: 1,
  }]);
  assert.notEqual(converted[0].endpoints[0], endpoint);
  for (const invalid of [
    [], [{ nodeId: -1, endpoints: [endpoint] }], [{ nodeId: 2, endpoints: [] }],
    [...staticVoters, ...staticVoters],
    [{ nodeId: 2, endpoints: [{ ...endpoint, host: '' }] }],
    [{ nodeId: 2, endpoints: [{ ...endpoint, port: 65536 }] }],
    [{ nodeId: 2, endpoints: [endpoint, endpoint] }],
  ]) {
    assert.throws(() => validateKafkaStaticControllerVoters(invalid), /static controller/u);
  }
});

test('bootstrap snapshot decoder rejects invalid record layouts and feature levels', () => {
  const identity = { nodeId: 2, directoryId };
  assert.throws(() => decodeKafkaBootstrapSnapshot(new Uint8Array(), identity), /leader epoch zero/u);
  const oneRecord = encodeRecordBatch([{ key: null, value: 'value' }], 4096, {
    partitionLeaderEpoch: 0, baseOffset: 0n, baseTimestamp: 0,
  });
  assert.throws(() => decodeKafkaBootstrapSnapshot(oneRecord, identity), /record count or offset range/u);

  const invalidSnapshots = [
    [buildBootstrapSnapshot({ leaderEpoch: 1 }), /leader epoch zero/u],
    [buildBootstrapSnapshot({ featureBaseOffset: 4n }), /non-contiguous offset/u],
    [buildBootstrapSnapshot({ headerType: 9 }), /invalid KRaft control records/u],
    [buildBootstrapSnapshot({ headerKey: null }), /must have keys and values/u],
    [buildBootstrapSnapshot({ headerValue: null }), /must have keys and values/u],
    [buildBootstrapSnapshot({ headerKeyVersion: 1 }), /unsupported control record key version/u],
    [buildBootstrapSnapshot({ headerValue: new KafkaEncoder().writeInt16(1).toUint8Array() }), /unsupported header version/u],
    [buildBootstrapSnapshot({ headerValue: new KafkaEncoder().writeInt16(0).writeInt64(-1n).writeTaggedFields().toUint8Array() }), /invalid header timestamp/u],
    [buildBootstrapSnapshot({ kraftType: 7 }), /missing its KRaft version/u],
    [buildBootstrapSnapshot({ kraftValue: new KafkaEncoder().writeInt16(1).toUint8Array() }), /unsupported KRaftVersionRecord version/u],
    [buildBootstrapSnapshot({ kraftVersion: 2 }), /unsupported KRaft version/u],
    [buildBootstrapSnapshot({ voters: [{ ...voters[0], directoryId: 'AgICAgICAgICAgICAgICAg' }] }), /does not match meta.properties/u],
    [buildBootstrapSnapshot({ firstFeatureKey: Uint8Array.of(1) }), /invalid metadata.version feature record/u],
    [buildBootstrapSnapshot({ firstFeatureValue: null }), /invalid metadata.version feature record/u],
    [buildBootstrapSnapshot({ firstFeatureName: 'future.feature' }), /missing metadata.version/u],
    [buildBootstrapSnapshot({ firstFeatureLevel: 6 }), /unsupported metadata.version/u],
    [buildBootstrapSnapshot({ featureOverrides: { 'group.version': { name: 'future.feature' } } }), /unexpected feature level/u],
    [buildBootstrapSnapshot({ featureOverrides: { 'group.version': { level: 99 } } }), /unsupported feature levels/u],
    [buildBootstrapSnapshot({ firstFeatureFrameVersion: 2 }), /unsupported metadata record/u],
    [buildBootstrapSnapshot({ invalidFeatureKey: 'group.version' }), /invalid feature level record/u],
    [buildBootstrapSnapshot({ extraFeature: true }), /record count or offset range/u],
    [buildBootstrapSnapshot({ footerValue: new KafkaEncoder().writeInt16(1).toUint8Array() }), /unsupported footer version/u],
  ];
  for (const [bytes, message] of invalidSnapshots) {
    assert.throws(() => decodeKafkaBootstrapSnapshot(bytes, identity), message);
  }
});

function encodeRawVotersRecord({
  nodeId = 2,
  endpoints: endpointValues = [endpoint],
  minSupportedKRaftVersion = 0,
  maxSupportedKRaftVersion = 1,
  endpointName = endpoint.name,
} = {}) {
  return new KafkaEncoder().writeInt16(0)
    .writeCompactArray([{ nodeId, endpointValues, minSupportedKRaftVersion, maxSupportedKRaftVersion }], (voter, output) => output
      .writeInt32(voter.nodeId).writeRawBytes(encodeKafkaUuid(directoryId))
      .writeCompactArray(voter.endpointValues, (_value, endpointOutput) => endpointOutput
        .writeCompactString(endpointName).writeCompactString(endpoint.host)
        .writeUInt16(endpoint.port).writeTaggedFields())
      .writeInt16(voter.minSupportedKRaftVersion).writeInt16(voter.maxSupportedKRaftVersion)
      .writeTaggedFields().writeTaggedFields())
    .writeTaggedFields().toUint8Array();
}

function buildBootstrapSnapshot(options = {}) {
  const headerValue = options.headerValue === undefined ? new KafkaEncoder()
    .writeInt16(0).writeInt64(0n).writeTaggedFields().toUint8Array() : options.headerValue;
  const kraftValue = options.kraftValue ?? new KafkaEncoder()
    .writeInt16(0).writeInt16(options.kraftVersion ?? 1).writeTaggedFields().toUint8Array();
  const votersValue = encodeKafkaVotersRecord(options.voters ?? voters);
  const controlRecord = (type, value, keyVersion = options.headerKeyVersion ?? 0, key = undefined) => ({
    key: key === undefined ? new KafkaEncoder().writeInt16(keyVersion).writeInt16(type).toUint8Array() : key,
    value,
  });
  const controlRecords = [
    controlRecord(options.headerType ?? 3, headerValue, options.headerKeyVersion ?? 0, options.headerKey),
    controlRecord(options.kraftType ?? 5, kraftValue),
    controlRecord(6, votersValue),
  ];
  const featureKey = (name, index) => {
    if (index === 0) {return options.firstFeatureKey ?? null;}
    return name === options.invalidFeatureKey ? Uint8Array.of(1) : null;
  };
  const featureEntries = [
    ['metadata.version', 33], ...kafka44BootstrapFeatureLevels,
  ].map(([name, level], index) => ({
    key: featureKey(name, index),
    value: index === 0 && options.firstFeatureValue === null
      ? null
      : encodeFeatureRecord(
        index === 0 ? options.firstFeatureName ?? name : options.featureOverrides?.[name]?.name ?? name,
        index === 0 ? options.firstFeatureLevel ?? level : options.featureOverrides?.[name]?.level ?? level,
        index === 0 ? options.firstFeatureFrameVersion ?? 1 : 1,
      ),
  }));
  if (options.extraFeature) {featureEntries.push({ key: null, value: encodeFeatureRecord('extra.version', 0, 1) });}
  const footer = controlRecord(4, options.footerValue ?? new KafkaEncoder()
    .writeInt16(0).writeTaggedFields().toUint8Array());
  const leaderEpoch = options.leaderEpoch ?? 0;
  const controlBatch = encodeRecordBatch(controlRecords, 1_000_000, {
    partitionLeaderEpoch: leaderEpoch, baseOffset: 0n, baseTimestamp: 0, isControlBatch: true,
  });
  const featureBatch = encodeRecordBatch(featureEntries, 1_000_000, {
    partitionLeaderEpoch: 0, baseOffset: options.featureBaseOffset ?? BigInt(controlRecords.length), baseTimestamp: 0,
  });
  const footerBatch = encodeRecordBatch([footer], 1_000_000, {
    partitionLeaderEpoch: 0, baseOffset: BigInt(controlRecords.length + featureEntries.length),
    baseTimestamp: 0, isControlBatch: true,
  });
  return Buffer.concat([controlBatch, featureBatch, footerBatch]);
}

function encodeFeatureRecord(name, level, frameVersion) {
  return new KafkaEncoder().writeUnsignedVarInt(frameVersion).writeUnsignedVarInt(12)
    .writeUnsignedVarInt(0).writeCompactString(name).writeInt16(level).writeTaggedFields().toUint8Array();
}
