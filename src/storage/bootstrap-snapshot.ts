import { KafkaProtocolError } from '../errors.js';
import { KafkaDecoder, KafkaEncoder } from '../protocol/codec.js';
import { encodeRecordBatch, type KafkaProduceMessage } from '../protocol/produce.js';
import {
  decodeRecordSetWithPosition,
  type KafkaDecodedRecord,
  type KafkaDecodedRecordSet,
} from '../protocol/record-batch.js';
import {
  kafka44BootstrapFeatureLevels,
  kafka44MetadataVersionForLevel,
  resolveKafka44InitialFeatureLevels,
} from '../protocol/features.js';

const snapshotHeaderRecordType = 3;
const snapshotFooterRecordType = 4;
const kraftVersionRecordType = 5;
const kraftVotersRecordType = 6;
const metadataFrameVersion = 1;
const featureLevelRecordType = 12;
const kraftVersionDynamicQuorum = 1;
const kraftVersionStaticQuorum = 0;

export const kafkaNoDirectoryId = 'AAAAAAAAAAAAAAAAAAAAAA';

export interface KafkaControllerEndpoint {
  readonly name: string;
  readonly host: string;
  readonly port: number;
}

export interface KafkaBootstrapSnapshotOptions {
  readonly nodeId: number;
  readonly directoryId: string;
  readonly controllerEndpoint: KafkaControllerEndpoint;
  readonly voters?: readonly KafkaBootstrapVoter[];
  readonly kraftVersion?: number;
  readonly metadataVersion?: number;
  readonly featureLevels?: ReadonlyMap<string, number>;
  readonly lastContainedLogTimestamp?: number;
  readonly maxBatchBytes?: number;
}

export interface KafkaBootstrapVoter {
  readonly nodeId: number;
  readonly directoryId: string;
  readonly endpoints: readonly KafkaControllerEndpoint[];
  readonly minSupportedKRaftVersion: number;
  readonly maxSupportedKRaftVersion: number;
}

export interface KafkaStaticControllerVoter {
  readonly nodeId: number;
  readonly endpoints: readonly KafkaControllerEndpoint[];
}

export interface KafkaBootstrapSnapshot {
  readonly lastContainedLogTimestamp: bigint;
  readonly kraftVersion: number;
  readonly voters: readonly KafkaBootstrapVoter[];
  readonly featureLevels: ReadonlyMap<string, number>;
}

export function encodeKafkaBootstrapSnapshot(options: KafkaBootstrapSnapshotOptions): Uint8Array {
  const kraftVersion = options.kraftVersion ?? kraftVersionDynamicQuorum;
  const voters = options.voters ?? (kraftVersion === kraftVersionDynamicQuorum ? [{
    nodeId: options.nodeId,
    directoryId: options.directoryId,
    endpoints: [options.controllerEndpoint],
    minSupportedKRaftVersion: 0,
    maxSupportedKRaftVersion: kraftVersionDynamicQuorum,
  }] : []);
  validateSnapshotOptions(options, voters, kraftVersion);
  const metadataVersion = options.metadataVersion ?? 33;
  const requestedFeatureLevels = options.featureLevels === undefined
    ? []
    : [...options.featureLevels]
      .filter(([name]) => name !== 'metadata.version')
      .map(([name, featureLevel]) => ({ name, featureLevel }));
  if (options.featureLevels?.has('metadata.version') && options.featureLevels.get('metadata.version') !== metadataVersion) {
    throw new KafkaProtocolError('Kafka bootstrap feature levels do not match metadata.version');
  }
  const featureLevels = resolveKafka44InitialFeatureLevels(metadataVersion, requestedFeatureLevels, kraftVersion);
  const maxBatchBytes = options.maxBatchBytes ?? 1024 * 1024;
  const timestamp = options.lastContainedLogTimestamp ?? Date.now();
  const controlRecords: KafkaProduceMessage[] = [
    {
      key: encodeKafkaControlRecordKey(snapshotHeaderRecordType),
      value: new KafkaEncoder()
        .writeInt16(0)
        .writeInt64(BigInt(timestamp))
        .writeTaggedFields()
        .toUint8Array(),
    },
    {
      key: encodeKafkaControlRecordKey(kraftVersionRecordType),
      value: new KafkaEncoder()
        .writeInt16(0)
        .writeInt16(kraftVersion)
        .writeTaggedFields()
        .toUint8Array(),
    },
    ...(kraftVersion === kraftVersionDynamicQuorum && voters.length > 0 ? [{
      key: encodeKafkaControlRecordKey(kraftVotersRecordType),
      value: encodeKafkaVotersRecord(voters),
    }] : []),
  ];
  const featureRecords = [
    encodeFeatureLevelRecord('metadata.version', metadataVersion),
    ...kafka44BootstrapFeatureLevels.map(([name]) =>
      encodeFeatureLevelRecord(name, featureLevels.get(name) ?? 0)),
  ].map((value) => ({ key: null, value }));
  const footer: KafkaProduceMessage = {
    key: encodeKafkaControlRecordKey(snapshotFooterRecordType),
    value: new KafkaEncoder().writeInt16(0).writeTaggedFields().toUint8Array(),
  };
  const controlBatch = encodeRecordBatch(controlRecords, maxBatchBytes, {
    partitionLeaderEpoch: 0,
    baseOffset: 0n,
    baseTimestamp: timestamp,
    isControlBatch: true,
  });
  const featureBatch = encodeRecordBatch(featureRecords, maxBatchBytes, {
    partitionLeaderEpoch: 0,
    baseOffset: BigInt(controlRecords.length),
    baseTimestamp: timestamp,
  });
  const footerBatch = encodeRecordBatch([footer], maxBatchBytes, {
    partitionLeaderEpoch: 0,
    baseOffset: BigInt(controlRecords.length + featureRecords.length),
    baseTimestamp: timestamp,
    isControlBatch: true,
  });
  const totalBytes = controlBatch.byteLength + featureBatch.byteLength + footerBatch.byteLength;
  const snapshot = new Uint8Array(totalBytes);
  snapshot.set(controlBatch, 0);
  snapshot.set(featureBatch, controlBatch.byteLength);
  snapshot.set(footerBatch, controlBatch.byteLength + featureBatch.byteLength);
  return snapshot;
}

export function decodeKafkaBootstrapSnapshot(
  bytes: Uint8Array,
  identity: { readonly nodeId: number; readonly directoryId: string },
): KafkaBootstrapSnapshot {
  const decoded = decodeRecordSetWithPosition(bytes, { includeControlRecords: true });
  const records = validateBootstrapSnapshotRecords(decoded);
  const kraftVersionRecord = records[1];
  if (!kraftVersionRecord || !kraftVersionRecord.isControlBatch ||
    controlRecordType(kraftVersionRecord) !== kraftVersionRecordType) {
    throw new KafkaProtocolError('Kafka bootstrap snapshot is missing its KRaft version');
  }
  const kraftVersion = decodeKRaftVersionRecord(kraftVersionRecord.value);
  if (kraftVersion !== kraftVersionStaticQuorum && kraftVersion !== kraftVersionDynamicQuorum) {
    throw new KafkaProtocolError(`Kafka bootstrap snapshot uses unsupported KRaft version ${kraftVersion}`);
  }
  const possibleVotersRecord = records[2];
  const hasVotersRecord = kraftVersion === kraftVersionDynamicQuorum &&
    possibleVotersRecord?.isControlBatch === true && controlRecordType(possibleVotersRecord) === kraftVotersRecordType;
  const { header, votersRecord, footer } = validateBootstrapControlRecords(records, hasVotersRecord);

  const lastContainedLogTimestamp = decodeSnapshotHeader(header.value);
  const voters = votersRecord ? decodeKafkaVotersRecord(votersRecord.value) : [];
  const localVoter = voters.find((voter) => voter.nodeId === identity.nodeId);
  if (localVoter && localVoter.directoryId !== identity.directoryId) {
    throw new KafkaProtocolError('Kafka bootstrap snapshot voter state does not match meta.properties');
  }
  decodeSnapshotFooter(footer.value);
  const featureOffset = hasVotersRecord ? 3 : 2;
  const featureLevels = decodeBootstrapFeatureLevels(records, featureOffset, kraftVersion);
  if (records.length !== featureOffset + featureLevels.size + 1) {
    throw new KafkaProtocolError('Kafka bootstrap snapshot has an invalid record count or offset range');
  }
  return { lastContainedLogTimestamp, kraftVersion, voters, featureLevels };
}

function validateBootstrapSnapshotRecords(decoded: KafkaDecodedRecordSet): readonly KafkaDecodedRecord[] {
  if (decoded.batches.length === 0 || decoded.batches.some((batch) => batch.leaderEpoch !== 0)) {
    throw new KafkaProtocolError('Kafka bootstrap snapshot batches must use leader epoch zero');
  }
  const records = decoded.records;
  if (decoded.nextOffset !== BigInt(records.length) || records.length < kafka44BootstrapFeatureLevels.length + 4) {
    throw new KafkaProtocolError('Kafka bootstrap snapshot has an invalid record count or offset range');
  }
  for (let index = 0; index < records.length; index += 1) {
    if (records[index]?.offset !== BigInt(index)) {
      throw new KafkaProtocolError('Kafka bootstrap snapshot has a non-contiguous offset sequence');
    }
  }
  return records;
}

function validateBootstrapControlRecords(records: readonly KafkaDecodedRecord[], hasVoters: boolean): {
  readonly header: KafkaDecodedRecord;
  readonly votersRecord?: KafkaDecodedRecord;
  readonly footer: KafkaDecodedRecord;
} {
  const header = records[0];
  const votersRecord = hasVoters ? records[2] : undefined;
  const footer = records[records.length - 1];
  if (!header || !footer || !header.isControlBatch || !footer.isControlBatch ||
    controlRecordType(header) !== snapshotHeaderRecordType ||
    (votersRecord !== undefined && (!votersRecord.isControlBatch ||
      controlRecordType(votersRecord) !== kraftVotersRecordType)) ||
    controlRecordType(footer) !== snapshotFooterRecordType) {
    throw new KafkaProtocolError('Kafka bootstrap snapshot has invalid KRaft control records');
  }
  return { header, ...(votersRecord === undefined ? {} : { votersRecord }), footer };
}

function decodeBootstrapFeatureLevels(
  records: readonly KafkaDecodedRecord[],
  featureOffset: number,
  kraftVersion: number,
): Map<string, number> {
  const metadataRecord = records[featureOffset];
  if (!metadataRecord || metadataRecord.isControlBatch || metadataRecord.key !== null || metadataRecord.value === null) {
    throw new KafkaProtocolError('Kafka bootstrap snapshot has an invalid metadata.version feature record');
  }
  const metadataFeature = decodeFeatureLevelRecord(metadataRecord.value);
  if (metadataFeature.name !== 'metadata.version') {
    throw new KafkaProtocolError('Kafka bootstrap snapshot is missing metadata.version');
  }
  try {
    kafka44MetadataVersionForLevel(metadataFeature.featureLevel);
  } catch (cause) {
    throw new KafkaProtocolError('Kafka bootstrap snapshot has an unsupported metadata.version', { cause });
  }

  const overrides: Array<{ readonly name: string; readonly featureLevel: number }> = [];
  for (let index = 0; index < kafka44BootstrapFeatureLevels.length; index += 1) {
    const record = records[index + featureOffset + 1];
    if (!record || record.isControlBatch || record.key !== null || record.value === null) {
      throw new KafkaProtocolError('Kafka bootstrap snapshot has an invalid feature level record');
    }
    const feature = decodeFeatureLevelRecord(record.value);
    const expected = kafka44BootstrapFeatureLevels[index];
    if (!expected || feature.name !== expected[0]) {
      throw new KafkaProtocolError('Kafka bootstrap snapshot has an unexpected feature level record');
    }
    overrides.push(feature);
  }
  try {
    const resolved = resolveKafka44InitialFeatureLevels(metadataFeature.featureLevel, overrides, kraftVersion);
    return new Map([...resolved].filter(([name]) => name !== 'kraft.version'));
  } catch (cause) {
    throw new KafkaProtocolError('Kafka bootstrap snapshot has unsupported feature levels', { cause });
  }
}

function encodeFeatureLevelRecord(name: string, featureLevel: number): Uint8Array {
  return new KafkaEncoder()
    .writeUnsignedVarInt(metadataFrameVersion)
    .writeUnsignedVarInt(featureLevelRecordType)
    .writeUnsignedVarInt(0)
    .writeCompactString(name)
    .writeInt16(featureLevel)
    .writeTaggedFields()
    .toUint8Array();
}

function decodeFeatureLevelRecord(value: Uint8Array): { readonly name: string; readonly featureLevel: number } {
  const decoder = new KafkaDecoder(value);
  if (decoder.readUnsignedVarInt() !== metadataFrameVersion ||
    decoder.readUnsignedVarInt() !== featureLevelRecordType ||
    decoder.readUnsignedVarInt() !== 0) {
    throw new KafkaProtocolError('Kafka bootstrap snapshot contains an unsupported metadata record');
  }
  const name = decoder.readCompactString();
  const featureLevel = decoder.readInt16();
  decoder.readTaggedFields();
  decoder.expectEnd('Kafka FeatureLevelRecord');
  return { name, featureLevel };
}

function controlRecordType(record: KafkaDecodedRecord): number {
  if (record.key === null || record.value === null) {
    throw new KafkaProtocolError('Kafka bootstrap snapshot control records must have keys and values');
  }
  const key = new KafkaDecoder(record.key);
  if (key.readInt16() !== 0) {
    throw new KafkaProtocolError('Kafka bootstrap snapshot uses an unsupported control record key version');
  }
  const type = key.readInt16();
  key.expectEnd('Kafka control record key');
  return type;
}

function decodeSnapshotHeader(value: Uint8Array | null): bigint {
  const decoder = new KafkaDecoder(requireControlValue(value, 'SnapshotHeaderRecord'));
  if (decoder.readInt16() !== 0) {
    throw new KafkaProtocolError('Kafka bootstrap snapshot has an unsupported header version');
  }
  const timestamp = decoder.readInt64();
  decoder.readTaggedFields();
  decoder.expectEnd('Kafka SnapshotHeaderRecord');
  if (timestamp < 0n) {
    throw new KafkaProtocolError('Kafka bootstrap snapshot has an invalid header timestamp');
  }
  return timestamp;
}

function decodeKRaftVersionRecord(value: Uint8Array | null): number {
  const decoder = new KafkaDecoder(requireControlValue(value, 'KRaftVersionRecord'));
  if (decoder.readInt16() !== 0) {
    throw new KafkaProtocolError('Kafka bootstrap snapshot has an unsupported KRaftVersionRecord version');
  }
  const kraftVersion = decoder.readInt16();
  decoder.readTaggedFields();
  decoder.expectEnd('Kafka KRaftVersionRecord');
  return kraftVersion;
}

export function decodeKafkaVotersRecord(value: Uint8Array | null): KafkaBootstrapVoter[] {
  const decoder = new KafkaDecoder(requireControlValue(value, 'VotersRecord'));
  if (decoder.readInt16() !== 0) {
    throw new KafkaProtocolError('Kafka bootstrap snapshot has an unsupported VotersRecord version');
  }
  const voters = decoder.readCompactArray((input) => {
    const nodeId = input.readInt32();
    const directoryId = readUuid(input);
    const endpoints = input.readCompactArray((endpointInput) => {
      const endpoint: KafkaControllerEndpoint = {
        name: endpointInput.readCompactString(),
        host: endpointInput.readCompactString(),
        port: endpointInput.readUInt16(),
      };
      endpointInput.readTaggedFields();
      if (endpoint.name.length === 0 || endpoint.host.length === 0) {
        throw new KafkaProtocolError('Kafka bootstrap voter has an invalid endpoint');
      }
      return endpoint;
    });
    const minSupportedKRaftVersion = input.readInt16();
    const maxSupportedKRaftVersion = input.readInt16();
    input.readTaggedFields();
    input.readTaggedFields();
    if (nodeId < 0 || endpoints.length === 0 || minSupportedKRaftVersion < 0 ||
      maxSupportedKRaftVersion < minSupportedKRaftVersion) {
      throw new KafkaProtocolError('Kafka bootstrap snapshot contains invalid voter metadata');
    }
    return {
      nodeId,
      directoryId,
      endpoints,
      minSupportedKRaftVersion,
      maxSupportedKRaftVersion,
    };
  });
  decoder.readTaggedFields();
  decoder.expectEnd('Kafka VotersRecord');
  validateKafkaBootstrapVoters(voters);
  return voters;
}

function decodeSnapshotFooter(value: Uint8Array | null): void {
  const decoder = new KafkaDecoder(requireControlValue(value, 'SnapshotFooterRecord'));
  if (decoder.readInt16() !== 0) {
    throw new KafkaProtocolError('Kafka bootstrap snapshot has an unsupported footer version');
  }
  decoder.readTaggedFields();
  decoder.expectEnd('Kafka SnapshotFooterRecord');
}

function requireControlValue(value: Uint8Array | null, label: string): Uint8Array {
  if (value === null) {
    throw new KafkaProtocolError('Kafka bootstrap snapshot has a null ' + label + ' value');
  }
  return value;
}

function readUuid(decoder: KafkaDecoder): string {
  return Buffer.from(decoder.readRawBytes(16)).toString('base64url');
}

export function encodeKafkaVotersRecord(voters: readonly KafkaBootstrapVoter[]): Uint8Array {
  validateKafkaBootstrapVoters(voters);
  return new KafkaEncoder()
    .writeInt16(0)
    .writeCompactArray(voters, (voter, output) => {
      output.writeInt32(voter.nodeId).writeRawBytes(uuidBytes(voter.directoryId, 'Kafka voter directory ID'))
        .writeCompactArray(voter.endpoints, (address, addressOutput) => {
          addressOutput.writeCompactString(address.name)
            .writeCompactString(address.host)
            .writeUInt16(address.port)
            .writeTaggedFields();
        })
        .writeInt16(voter.minSupportedKRaftVersion)
        .writeInt16(voter.maxSupportedKRaftVersion)
        .writeTaggedFields()
        .writeTaggedFields();
    })
    .writeTaggedFields()
    .toUint8Array();
}

export function encodeKafkaControlRecordKey(recordType: number): Uint8Array {
  return new KafkaEncoder().writeInt16(0).writeInt16(recordType).toUint8Array();
}

export const kafkaVotersControlRecordType = kraftVotersRecordType;

function uuidBytes(value: string, label: string): Uint8Array {
  const bytes = Buffer.from(value, 'base64url');
  if (bytes.byteLength !== 16 || bytes.toString('base64url') !== value) {
    throw new KafkaProtocolError(label + ' must be a 16-byte base64url UUID');
  }
  return bytes;
}

function validateSnapshotOptions(
  options: KafkaBootstrapSnapshotOptions,
  voters: readonly KafkaBootstrapVoter[],
  kraftVersion: number,
): void {
  if (!Number.isSafeInteger(options.nodeId) || options.nodeId < 0 || options.nodeId > 0x7fff_ffff) {
    throw new KafkaProtocolError('Kafka bootstrap voter node ID must be a non-negative INT32');
  }
  uuidBytes(options.directoryId, 'Kafka directory ID');
  if (kraftVersion === kraftVersionDynamicQuorum) {
    if (voters.length > 0) {
      validateKafkaBootstrapVoters(voters);
    }
  } else if (kraftVersion !== kraftVersionStaticQuorum || voters.length !== 0) {
    throw new KafkaProtocolError('Kafka bootstrap snapshot has an invalid static KRaft configuration');
  }
  const timestamp = options.lastContainedLogTimestamp ?? Date.now();
  if (!Number.isSafeInteger(timestamp) || timestamp < 0) {
    throw new KafkaProtocolError('Kafka snapshot timestamp must be a non-negative safe integer');
  }
  const maxBatchBytes = options.maxBatchBytes ?? 1024 * 1024;
  if (!Number.isSafeInteger(maxBatchBytes) || maxBatchBytes < 61 || maxBatchBytes > 0x7fff_ffff) {
    throw new KafkaProtocolError('Kafka snapshot batch limit must be between 61 and INT32_MAX');
  }
}

export function validateKafkaBootstrapVoters(
  voters: readonly KafkaBootstrapVoter[],
  identity?: { readonly nodeId: number; readonly directoryId: string },
): void {
  if (voters.length === 0) {
    throw new KafkaProtocolError('Kafka bootstrap snapshot must contain at least one controller voter');
  }
  const nodeIds = new Set<number>();
  const directoryIds = new Set<string>();
  for (const voter of voters) {
    if (!Number.isSafeInteger(voter.nodeId) || voter.nodeId < 0 || voter.nodeId > 0x7fff_ffff ||
      voter.endpoints.length === 0 || !Number.isSafeInteger(voter.minSupportedKRaftVersion) ||
      !Number.isSafeInteger(voter.maxSupportedKRaftVersion) || voter.minSupportedKRaftVersion < 0 ||
      voter.maxSupportedKRaftVersion < voter.minSupportedKRaftVersion ||
      voter.maxSupportedKRaftVersion > kraftVersionDynamicQuorum) {
      throw new KafkaProtocolError('Kafka bootstrap snapshot contains invalid voter metadata');
    }
    uuidBytes(voter.directoryId, 'Kafka voter directory ID');
    if (nodeIds.has(voter.nodeId) || directoryIds.has(voter.directoryId)) {
      throw new KafkaProtocolError('Kafka bootstrap snapshot repeats a voter node ID or directory ID');
    }
    nodeIds.add(voter.nodeId);
    directoryIds.add(voter.directoryId);
    const endpointNames = new Set<string>();
    for (const { name, host, port } of voter.endpoints) {
      if (name.length === 0 || host.length === 0 || !Number.isSafeInteger(port) || port < 1 || port > 0xffff ||
        endpointNames.has(name)) {
        throw new KafkaProtocolError('Kafka bootstrap voter has an invalid or repeated controller endpoint');
      }
      endpointNames.add(name);
    }
  }
  if (identity && !voters.some((voter) => voter.nodeId === identity.nodeId && voter.directoryId === identity.directoryId)) {
    throw new KafkaProtocolError('Kafka bootstrap snapshot voter state does not match meta.properties');
  }
}

export function validateKafkaStaticControllerVoters(voters: readonly KafkaStaticControllerVoter[]): void {
  if (voters.length === 0) {
    throw new KafkaProtocolError('Kafka static controller quorum must contain at least one voter');
  }
  const nodeIds = new Set<number>();
  for (const voter of voters) {
    if (!Number.isSafeInteger(voter.nodeId) || voter.nodeId < 0 || voter.nodeId > 0x7fff_ffff ||
      voter.endpoints.length === 0 || nodeIds.has(voter.nodeId)) {
      throw new KafkaProtocolError('Kafka static controller quorum contains invalid or repeated voter metadata');
    }
    nodeIds.add(voter.nodeId);
    const endpointNames = new Set<string>();
    for (const { name, host, port } of voter.endpoints) {
      if (name.length === 0 || host.length === 0 || !Number.isSafeInteger(port) || port < 1 || port > 0xffff ||
        endpointNames.has(name)) {
        throw new KafkaProtocolError('Kafka static controller voter has an invalid or repeated endpoint');
      }
      endpointNames.add(name);
    }
  }
}

export function kafkaStaticControllerVotersAsBootstrapVoters(
  voters: readonly KafkaStaticControllerVoter[],
): KafkaBootstrapVoter[] {
  validateKafkaStaticControllerVoters(voters);
  return voters.map((voter) => ({
    nodeId: voter.nodeId,
    directoryId: kafkaNoDirectoryId,
    endpoints: voter.endpoints.map((endpoint) => ({ ...endpoint })),
    minSupportedKRaftVersion: kraftVersionStaticQuorum,
    maxSupportedKRaftVersion: kraftVersionDynamicQuorum,
  }));
}

