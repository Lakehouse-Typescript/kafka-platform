import { KafkaProtocolError } from '../errors.js';
import { KafkaDecoder, KafkaEncoder } from './codec.js';

export interface KafkaTopicRecord {
  readonly type: 'topic';
  readonly name: string;
  readonly topicId: string;
}

export interface KafkaPartitionRecord {
  readonly type: 'partition';
  readonly partitionId: number;
  readonly topicId: string;
  readonly replicas: readonly number[];
  readonly isr: readonly number[];
  readonly removingReplicas: readonly number[];
  readonly addingReplicas: readonly number[];
  readonly leader: number;
  readonly leaderRecoveryState: number;
  readonly leaderEpoch: number;
  readonly partitionEpoch: number;
  readonly directories: readonly string[];
  readonly eligibleLeaderReplicas: readonly number[] | null;
  readonly lastKnownElr: readonly number[] | null;
}

export interface KafkaPartitionChangeRecord {
  readonly type: 'partition-change';
  readonly partitionId: number;
  readonly topicId: string;
  readonly isr: readonly number[] | null;
  readonly leader: number;
  readonly replicas?: readonly number[] | null;
  readonly removingReplicas?: readonly number[] | null;
  readonly addingReplicas?: readonly number[] | null;
  readonly leaderRecoveryState?: number;
  readonly directories?: readonly string[] | null;
  readonly eligibleLeaderReplicas?: readonly number[] | null;
  readonly lastKnownElr?: readonly number[] | null;
}

export interface KafkaRemoveTopicRecord {
  readonly type: 'remove-topic';
  readonly topicId: string;
}

export interface KafkaProducerIdsRecord {
  readonly type: 'producer-ids';
  readonly brokerId: number;
  readonly brokerEpoch: bigint;
  readonly nextProducerId: bigint;
}

export interface KafkaBrokerEndpointRecord {
  readonly name: string;
  readonly host: string;
  readonly port: number;
  readonly securityProtocol: number;
}

export interface KafkaBrokerFeatureRecord {
  readonly name: string;
  readonly minSupportedVersion: number;
  readonly maxSupportedVersion: number;
}

export interface KafkaBrokerRegistrationRecord {
  readonly type: 'broker-registration';
  readonly brokerId: number;
  readonly incarnationId: string;
  readonly brokerEpoch: bigint;
  readonly endpoints: readonly KafkaBrokerEndpointRecord[];
  readonly features: readonly KafkaBrokerFeatureRecord[];
  readonly rack: string | null;
  readonly fenced: boolean;
  readonly inControlledShutdown: boolean;
  readonly isMigratingZkBroker: boolean;
  readonly logDirs: readonly string[];
  readonly cordonedLogDirs: readonly string[] | null;
}

export interface KafkaBrokerRegistrationChangeRecord {
  readonly type: 'broker-registration-change';
  readonly brokerId: number;
  readonly brokerEpoch: bigint;
  readonly fenced?: -1 | 0 | 1;
  readonly inControlledShutdown?: -1 | 0 | 1;
  readonly logDirs?: readonly string[];
  readonly cordonedLogDirs?: readonly string[] | null;
}

export interface KafkaControllerRegistrationRecord {
  readonly type: 'controller-registration';
  readonly controllerId: number;
  readonly incarnationId: string;
  readonly zkMigrationReady: boolean;
  readonly endpoints: readonly KafkaBrokerEndpointRecord[];
  readonly features: readonly KafkaBrokerFeatureRecord[];
}

export interface KafkaUnregisterControllerRecord {
  readonly type: 'unregister-controller';
  readonly controllerId: number;
}

export interface KafkaUnregisterBrokerRecord {
  readonly type: 'unregister-broker';
  readonly brokerId: number;
  readonly brokerEpoch: bigint;
}

export interface KafkaTopicConfigRecord {
  readonly type: 'topic-config';
  readonly topicName: string;
  readonly name: string;
  readonly value: string | null;
}

export interface KafkaClientMetricsConfigRecord {
  readonly type: 'client-metrics-config';
  readonly resourceName: string;
  readonly name: string;
  readonly value: string | null;
}

export interface KafkaDynamicConfigRecord {
  readonly type: 'dynamic-config';
  readonly resourceType: 4 | 32;
  readonly resourceName: string;
  readonly name: string;
  readonly value: string | null;
}

export interface KafkaUserScramCredentialRecord {
  readonly type: 'user-scram-credential';
  readonly name: string;
  readonly mechanism: 1 | 2;
  readonly salt: Uint8Array;
  readonly storedKey: Uint8Array;
  readonly serverKey: Uint8Array;
  readonly iterations: number;
}

export interface KafkaRemoveUserScramCredentialRecord {
  readonly type: 'remove-user-scram-credential';
  readonly name: string;
  readonly mechanism: 1 | 2;
}

export interface KafkaDelegationTokenRecord {
  readonly type: 'delegation-token';
  readonly owner: string;
  readonly requester: string;
  readonly renewers: readonly string[];
  readonly issueTimestamp: bigint;
  readonly maxTimestamp: bigint;
  readonly expirationTimestamp: bigint;
  readonly tokenId: string;
}

export interface KafkaRemoveDelegationTokenRecord {
  readonly type: 'remove-delegation-token';
  readonly tokenId: string;
}

export interface KafkaAccessControlEntryRecord {
  readonly type: 'access-control-entry';
  readonly id: string;
  readonly resourceType: number;
  readonly resourceName: string;
  readonly patternType: number;
  readonly principal: string;
  readonly host: string;
  readonly operation: number;
  readonly permissionType: number;
}

export interface KafkaRemoveAccessControlEntryRecord {
  readonly type: 'remove-access-control-entry';
  readonly id: string;
}

export interface KafkaFeatureLevelRecord {
  readonly type: 'feature-level';
  readonly name: string;
  readonly featureLevel: number;
}

export interface KafkaClientQuotaRecord {
  readonly type: 'client-quota';
  readonly entity: readonly {
    readonly entityType: string;
    readonly entityName: string | null;
  }[];
  readonly key: string;
  readonly value: number;
  readonly remove: boolean;
}

export interface KafkaRemoteLogSegmentRecord {
  readonly type: 'remote-log-segment';
  readonly clusterId: string;
  readonly topicId: string;
  readonly partition: number;
  readonly segmentId: string;
  readonly startOffset: bigint;
  readonly endOffset: bigint;
  readonly maxTimestampMs: bigint;
  readonly brokerId: number;
  readonly eventTimestampMs: bigint;
  readonly segmentSizeBytes: number;
  readonly segmentLeaderEpochs: readonly { readonly epoch: number; readonly startOffset: bigint }[];
  readonly transactionIndexEmpty: boolean;
  readonly customMetadata?: Uint8Array;
  readonly state: KafkaRemoteLogSegmentMetadataStateRecord;
}

export type KafkaRemoteLogSegmentMetadataStateRecord =
  | 'COPY_SEGMENT_STARTED'
  | 'COPY_SEGMENT_FINISHED'
  | 'DELETE_SEGMENT_STARTED'
  | 'DELETE_SEGMENT_FINISHED';

export interface KafkaRemoteLogSegmentUpdateRecord {
  readonly type: 'remote-log-segment-update';
  readonly clusterId: string;
  readonly topicId: string;
  readonly partition: number;
  readonly segmentId: string;
  readonly eventTimestampMs: bigint;
  readonly brokerId: number;
  readonly customMetadata?: Uint8Array | null;
  readonly state: Exclude<KafkaRemoteLogSegmentMetadataStateRecord, 'COPY_SEGMENT_STARTED'>;
}

export type KafkaMetadataRecord =
  | KafkaTopicRecord
  | KafkaPartitionRecord
  | KafkaPartitionChangeRecord
  | KafkaRemoveTopicRecord
  | KafkaProducerIdsRecord
  | KafkaBrokerRegistrationRecord
  | KafkaBrokerRegistrationChangeRecord
  | KafkaControllerRegistrationRecord
  | KafkaUnregisterControllerRecord
  | KafkaUnregisterBrokerRecord
  | KafkaTopicConfigRecord
  | KafkaClientMetricsConfigRecord
  | KafkaDynamicConfigRecord
  | KafkaUserScramCredentialRecord
  | KafkaRemoveUserScramCredentialRecord
  | KafkaDelegationTokenRecord
  | KafkaRemoveDelegationTokenRecord
  | KafkaAccessControlEntryRecord
  | KafkaRemoveAccessControlEntryRecord
  | KafkaFeatureLevelRecord
  | KafkaClientQuotaRecord
  | KafkaRemoteLogSegmentRecord
  | KafkaRemoteLogSegmentUpdateRecord;

const metadataFrameVersion = 1;
const topicRecordType = 2;
const unregisterBrokerRecordType = 1;
const partitionRecordType = 3;
const configRecordType = 4;
const partitionChangeRecordType = 5;
const removeTopicRecordType = 9;
const producerIdsRecordType = 15;
const userScramCredentialRecordType = 11;
const delegationTokenRecordType = 10;
const removeDelegationTokenRecordType = 26;
const accessControlEntryRecordType = 18;
const removeAccessControlEntryRecordType = 19;
const removeUserScramCredentialRecordType = 22;
const featureLevelRecordType = 12;
const brokerRegistrationRecordType = 0;
const brokerRegistrationChangeRecordType = 17;
const controllerRegistrationRecordType = 27;
const unregisterControllerRecordType = 29;
const clientQuotaRecordType = 14;
const remoteLogSegmentRecordType = 100;
const remoteLogSegmentUpdateRecordType = 101;
const latestPartitionRecordVersion = 2;
const maximumMetadataCollectionLength = 1_000_000;
const remoteLogSegmentStates = new Set([
  'COPY_SEGMENT_STARTED',
  'COPY_SEGMENT_FINISHED',
  'DELETE_SEGMENT_STARTED',
  'DELETE_SEGMENT_FINISHED',
]);

function uuidBytes(value: string, label: string): Uint8Array {
  const bytes = Buffer.from(value, 'base64url');
  if (bytes.byteLength !== 16 || bytes.toString('base64url') !== value) {
    throw new KafkaProtocolError(`${label} must be a 16-byte base64url UUID`);
  }
  return bytes;
}

function readUuid(decoder: KafkaDecoder): string {
  return Buffer.from(decoder.readRawBytesView(16)).toString('base64url');
}

function writeInt32Array(encoder: KafkaEncoder, values: readonly number[]): void {
  encoder.writeCompactArray(values, (value, output) => output.writeInt32(value));
}

function readInt32Array(decoder: KafkaDecoder): number[] {
  return decoder.readCompactArray((input) => input.readInt32());
}

function writeInt32Tag(values: readonly number[] | null): Uint8Array | undefined {
  if (values === null) {
    return undefined;
  }
  const output = new KafkaEncoder().writeCompactArray(values, (value, encoder) => encoder.writeInt32(value));
  return output.toUint8Array();
}

function writePartitionRecord(record: KafkaPartitionRecord, encoder: KafkaEncoder): void {
  encoder.writeUnsignedVarInt(latestPartitionRecordVersion)
    .writeInt32(record.partitionId)
    .writeRawBytes(uuidBytes(record.topicId, 'Kafka topic ID'));
  writeInt32Array(encoder, record.replicas);
  writeInt32Array(encoder, record.isr);
  writeInt32Array(encoder, record.removingReplicas);
  writeInt32Array(encoder, record.addingReplicas);
  encoder.writeInt32(record.leader)
    .writeInt32(record.leaderEpoch)
    .writeInt32(record.partitionEpoch)
    .writeCompactArray(record.directories, (directoryId, output) => {
      output.writeRawBytes(uuidBytes(directoryId, 'Kafka directory ID'));
    });

  const fields = new Map<number, Uint8Array>();
  if (record.leaderRecoveryState !== 0) {
    fields.set(0, new KafkaEncoder(1).writeInt8(record.leaderRecoveryState).toUint8Array());
  }
  const eligibleLeaderReplicas = writeInt32Tag(record.eligibleLeaderReplicas);
  if (eligibleLeaderReplicas) {
    fields.set(1, eligibleLeaderReplicas);
  }
  const lastKnownElr = writeInt32Tag(record.lastKnownElr);
  if (lastKnownElr) {
    fields.set(2, lastKnownElr);
  }
  encoder.writeTaggedFields(fields);
}

function writePartitionChangeRecord(record: KafkaPartitionChangeRecord, encoder: KafkaEncoder): void {
  let version = 0;
  if (record.eligibleLeaderReplicas != null || record.lastKnownElr != null) {
    version = 2;
  } else if (record.directories !== undefined) {
    version = 1;
  }
  encoder.writeUnsignedVarInt(version)
    .writeInt32(record.partitionId)
    .writeRawBytes(uuidBytes(record.topicId, 'Kafka topic ID'));
  const fields = new Map<number, Uint8Array>();
  if (record.isr !== null) {
    fields.set(0, new KafkaEncoder().writeCompactArray(record.isr, (value, output) => output.writeInt32(value))
      .toUint8Array());
  }
  if (record.leader !== -2) {
    fields.set(1, new KafkaEncoder(4).writeInt32(record.leader).toUint8Array());
  }
  for (const [tag, replicas] of [
    [2, record.replicas],
    [3, record.removingReplicas],
    [4, record.addingReplicas],
  ] as const) {
    if (replicas !== undefined && replicas !== null) {
      fields.set(tag, new KafkaEncoder().writeCompactArray(replicas, (replica, output) => output.writeInt32(replica))
        .toUint8Array());
    }
  }
  if (record.leaderRecoveryState !== undefined && record.leaderRecoveryState !== -1) {
    fields.set(5, new KafkaEncoder(1).writeInt8(record.leaderRecoveryState).toUint8Array());
  }
  for (const [tag, replicas] of [
    [6, record.eligibleLeaderReplicas],
    [7, record.lastKnownElr],
  ] as const) {
    const encoded = writeInt32Tag(replicas ?? null);
    if (encoded) {
      fields.set(tag, encoded);
    }
  }
  if (record.directories !== undefined) {
    fields.set(8, encodeNullableUuidArray(record.directories, 'Kafka partition directory ID'));
  }
  encoder.writeTaggedFields(fields);
}

type MetadataRecordEncoderMap = {
  [T in KafkaMetadataRecord['type']]: (record: Extract<KafkaMetadataRecord, { type: T }>, encoder: KafkaEncoder) => void;
};

function encodeTopicMetadataRecord(record: KafkaTopicRecord, encoder: KafkaEncoder): void {
  encoder.writeUnsignedVarInt(topicRecordType)
    .writeUnsignedVarInt(0)
    .writeCompactString(record.name)
    .writeRawBytes(uuidBytes(record.topicId, 'Kafka topic ID'))
    .writeTaggedFields();
}

function encodePartitionMetadataRecord(record: KafkaPartitionRecord, encoder: KafkaEncoder): void {
  encoder.writeUnsignedVarInt(partitionRecordType);
  writePartitionRecord(record, encoder);
}

function encodePartitionChangeMetadataRecord(record: KafkaPartitionChangeRecord, encoder: KafkaEncoder): void {
  encoder.writeUnsignedVarInt(partitionChangeRecordType);
  writePartitionChangeRecord(record, encoder);
}

function encodeRemoveTopicMetadataRecord(record: KafkaRemoveTopicRecord, encoder: KafkaEncoder): void {
  encoder.writeUnsignedVarInt(removeTopicRecordType)
    .writeUnsignedVarInt(0)
    .writeRawBytes(uuidBytes(record.topicId, 'Kafka topic ID'))
    .writeTaggedFields();
}

function encodeUnregisterBrokerMetadataRecord(record: KafkaUnregisterBrokerRecord, encoder: KafkaEncoder): void {
  encoder.writeUnsignedVarInt(unregisterBrokerRecordType)
    .writeUnsignedVarInt(0)
    .writeInt32(record.brokerId)
    .writeInt64(record.brokerEpoch)
    .writeTaggedFields();
}

function encodeProducerIdsMetadataRecord(record: KafkaProducerIdsRecord, encoder: KafkaEncoder): void {
  encoder.writeUnsignedVarInt(producerIdsRecordType)
    .writeUnsignedVarInt(0)
    .writeInt32(record.brokerId)
    .writeInt64(record.brokerEpoch)
    .writeInt64(record.nextProducerId)
    .writeTaggedFields();
}

function encodeBrokerRegistrationMetadataRecord(record: KafkaBrokerRegistrationRecord, encoder: KafkaEncoder): void {
  const version = 4;
  const fields = new Map<number, Uint8Array>();
  fields.set(0, encodeUuidArray(record.logDirs, 'Kafka log directory ID'));
  if (record.cordonedLogDirs !== null) {
    fields.set(1, encodeNullableUuidArray(record.cordonedLogDirs, 'Kafka cordoned log directory ID'));
  }
  encoder.writeUnsignedVarInt(brokerRegistrationRecordType)
    .writeUnsignedVarInt(version)
    .writeInt32(record.brokerId)
    .writeBoolean(record.isMigratingZkBroker)
    .writeRawBytes(uuidBytes(record.incarnationId, 'Kafka broker incarnation ID'))
    .writeInt64(record.brokerEpoch)
    .writeCompactArray(record.endpoints, (endpoint, output) => {
      output.writeCompactString(endpoint.name)
        .writeCompactString(endpoint.host)
        .writeUInt16(endpoint.port)
        .writeInt16(endpoint.securityProtocol);
    })
    .writeCompactArray(record.features, (feature, output) => {
      output.writeCompactString(feature.name)
        .writeInt16(feature.minSupportedVersion)
        .writeInt16(feature.maxSupportedVersion);
    })
    .writeCompactNullableString(record.rack)
    .writeBoolean(record.fenced)
    .writeBoolean(record.inControlledShutdown)
    .writeTaggedFields(fields);
}

function encodeBrokerRegistrationChangeMetadataRecord(record: KafkaBrokerRegistrationChangeRecord, encoder: KafkaEncoder): void {
  const fields = new Map<number, Uint8Array>();
  if (record.fenced !== undefined) {
    fields.set(0, new KafkaEncoder(1).writeInt8(record.fenced).toUint8Array());
  }
  if (record.inControlledShutdown !== undefined) {
    fields.set(1, new KafkaEncoder(1).writeInt8(record.inControlledShutdown).toUint8Array());
  }
  if (record.logDirs !== undefined) {
    fields.set(2, encodeUuidArray(record.logDirs, 'Kafka log directory ID'));
  }
  if (record.cordonedLogDirs !== undefined) {
    fields.set(3, record.cordonedLogDirs === null
      ? new KafkaEncoder(1).writeUnsignedVarInt(0).toUint8Array()
      : encodeUuidArray(record.cordonedLogDirs, 'Kafka cordoned log directory ID'));
  }
  encoder.writeUnsignedVarInt(brokerRegistrationChangeRecordType)
    .writeUnsignedVarInt(3)
    .writeInt32(record.brokerId)
    .writeInt64(record.brokerEpoch)
    .writeTaggedFields(fields);
}

function encodeControllerRegistrationMetadataRecord(record: KafkaControllerRegistrationRecord, encoder: KafkaEncoder): void {
  encoder.writeUnsignedVarInt(controllerRegistrationRecordType)
    .writeUnsignedVarInt(0)
    .writeInt32(record.controllerId)
    .writeRawBytes(uuidBytes(record.incarnationId, 'Kafka controller incarnation ID'))
    .writeBoolean(record.zkMigrationReady)
    .writeCompactArray(record.endpoints, (endpoint, output) => {
      output.writeCompactString(endpoint.name)
        .writeCompactString(endpoint.host)
        .writeUInt16(endpoint.port)
        .writeInt16(endpoint.securityProtocol);
    })
    .writeCompactArray(record.features, (feature, output) => {
      output.writeCompactString(feature.name)
        .writeInt16(feature.minSupportedVersion)
        .writeInt16(feature.maxSupportedVersion);
    })
    .writeTaggedFields();
}

function encodeUnregisterControllerMetadataRecord(record: KafkaUnregisterControllerRecord, encoder: KafkaEncoder): void {
  encoder.writeUnsignedVarInt(unregisterControllerRecordType)
    .writeUnsignedVarInt(0)
    .writeInt32(record.controllerId)
    .writeTaggedFields();
}

function encodeUserScramCredentialMetadataRecord(record: KafkaUserScramCredentialRecord, encoder: KafkaEncoder): void {
  encoder.writeUnsignedVarInt(userScramCredentialRecordType)
    .writeUnsignedVarInt(0)
    .writeCompactString(record.name)
    .writeInt8(record.mechanism)
    .writeCompactBytes(record.salt)
    .writeCompactBytes(record.storedKey)
    .writeCompactBytes(record.serverKey)
    .writeInt32(record.iterations)
    .writeTaggedFields();
}

function encodeRemoveUserScramCredentialMetadataRecord(record: KafkaRemoveUserScramCredentialRecord, encoder: KafkaEncoder): void {
  encoder.writeUnsignedVarInt(removeUserScramCredentialRecordType)
    .writeUnsignedVarInt(0)
    .writeCompactString(record.name)
    .writeInt8(record.mechanism)
    .writeTaggedFields();
}

function encodeDelegationTokenMetadataRecord(record: KafkaDelegationTokenRecord, encoder: KafkaEncoder): void {
  encoder.writeUnsignedVarInt(delegationTokenRecordType)
    .writeUnsignedVarInt(0)
    .writeCompactString(record.owner)
    .writeCompactString(record.requester)
    .writeCompactArray(record.renewers, (renewer, output) => output.writeCompactString(renewer))
    .writeInt64(record.issueTimestamp)
    .writeInt64(record.maxTimestamp)
    .writeInt64(record.expirationTimestamp)
    .writeCompactString(record.tokenId)
    .writeTaggedFields();
}

function encodeRemoveDelegationTokenMetadataRecord(record: KafkaRemoveDelegationTokenRecord, encoder: KafkaEncoder): void {
  encoder.writeUnsignedVarInt(removeDelegationTokenRecordType)
    .writeUnsignedVarInt(0)
    .writeCompactString(record.tokenId)
    .writeTaggedFields();
}

function encodeAccessControlEntryMetadataRecord(record: KafkaAccessControlEntryRecord, encoder: KafkaEncoder): void {
  encoder.writeUnsignedVarInt(accessControlEntryRecordType)
    .writeUnsignedVarInt(0)
    .writeRawBytes(uuidBytes(record.id, 'Kafka ACL ID'))
    .writeInt8(record.resourceType)
    .writeCompactString(record.resourceName)
    .writeInt8(record.patternType)
    .writeCompactString(record.principal)
    .writeCompactString(record.host)
    .writeInt8(record.operation)
    .writeInt8(record.permissionType)
    .writeTaggedFields();
}

function encodeRemoveAccessControlEntryMetadataRecord(record: KafkaRemoveAccessControlEntryRecord, encoder: KafkaEncoder): void {
  encoder.writeUnsignedVarInt(removeAccessControlEntryRecordType)
    .writeUnsignedVarInt(0)
    .writeRawBytes(uuidBytes(record.id, 'Kafka ACL ID'))
    .writeTaggedFields();
}

function encodeClientQuotaMetadataRecord(record: KafkaClientQuotaRecord, encoder: KafkaEncoder): void {
  encoder.writeUnsignedVarInt(clientQuotaRecordType)
    .writeUnsignedVarInt(0)
    .writeCompactArray(record.entity, (component, output) => {
      output.writeCompactString(component.entityType)
        .writeCompactNullableString(component.entityName);
    })
    .writeCompactString(record.key)
    .writeFloat64(record.value)
    .writeBoolean(record.remove)
    .writeTaggedFields();
}

function encodeFeatureLevelMetadataRecord(record: KafkaFeatureLevelRecord, encoder: KafkaEncoder): void {
  if (record.name.length === 0 || !Number.isInteger(record.featureLevel) ||
    record.featureLevel < 0 || record.featureLevel > 0x7fff) {
    throw new KafkaProtocolError('Kafka FeatureLevelRecord contains invalid feature metadata');
  }
  encoder.writeUnsignedVarInt(featureLevelRecordType)
    .writeUnsignedVarInt(0)
    .writeCompactString(record.name)
    .writeInt16(record.featureLevel)
    .writeTaggedFields();
}

function encodeClientMetricsConfigMetadataRecord(record: KafkaClientMetricsConfigRecord, encoder: KafkaEncoder): void {
  if (record.resourceName.length === 0 || record.name.length === 0) {
    throw new KafkaProtocolError('Kafka client metrics ConfigRecord contains an empty name');
  }
  encoder.writeUnsignedVarInt(configRecordType)
    .writeUnsignedVarInt(0)
    .writeInt8(16)
    .writeCompactString(record.resourceName)
    .writeCompactString(record.name)
    .writeCompactNullableString(record.value)
    .writeTaggedFields();
}

function encodeTopicConfigMetadataRecord(record: KafkaTopicConfigRecord, encoder: KafkaEncoder): void {
  encoder.writeUnsignedVarInt(configRecordType)
    .writeUnsignedVarInt(0)
    .writeInt8(2)
    .writeCompactString(record.topicName)
    .writeCompactString(record.name)
    .writeCompactNullableString(record.value)
    .writeTaggedFields();
}

function encodeDynamicConfigMetadataRecord(record: KafkaDynamicConfigRecord, encoder: KafkaEncoder): void {
  if ((record.resourceType !== 4 && record.resourceType !== 32) || record.name.length === 0 ||
    (record.resourceType === 32 && record.resourceName.length === 0)) {
    throw new KafkaProtocolError('Kafka dynamic ConfigRecord contains an invalid resource or empty name');
  }
  encoder.writeUnsignedVarInt(configRecordType)
    .writeUnsignedVarInt(0)
    .writeInt8(record.resourceType)
    .writeCompactString(record.resourceName)
    .writeCompactString(record.name)
    .writeCompactNullableString(record.value)
    .writeTaggedFields();
}

function encodeRemoteLogSegmentMetadataRecord(record: KafkaRemoteLogSegmentRecord, encoder: KafkaEncoder): void {
  encoder.writeUnsignedVarInt(remoteLogSegmentRecordType)
    .writeUnsignedVarInt(0)
    .writeRawBytes(uuidBytes(record.clusterId, 'Kafka cluster ID'))
    .writeRawBytes(uuidBytes(record.topicId, 'Kafka topic ID'))
    .writeInt32(record.partition)
    .writeRawBytes(uuidBytes(record.segmentId, 'Kafka remote segment ID'))
    .writeInt64(record.startOffset)
    .writeInt64(record.endOffset)
    .writeInt64(record.maxTimestampMs)
    .writeInt32(record.brokerId)
    .writeInt64(record.eventTimestampMs)
    .writeInt32(record.segmentSizeBytes)
    .writeCompactArray(record.segmentLeaderEpochs, (entry, output) => {
      output.writeInt32(entry.epoch).writeInt64(entry.startOffset);
    })
    .writeBoolean(record.transactionIndexEmpty)
    .writeCompactNullableBytes(record.customMetadata ?? null)
    .writeCompactString(record.state)
    .writeTaggedFields();
}

function encodeRemoteLogSegmentUpdateMetadataRecord(
  record: KafkaRemoteLogSegmentUpdateRecord,
  encoder: KafkaEncoder,
): void {
  encoder.writeUnsignedVarInt(remoteLogSegmentUpdateRecordType)
    .writeUnsignedVarInt(0)
    .writeRawBytes(uuidBytes(record.clusterId, 'Kafka cluster ID'))
    .writeRawBytes(uuidBytes(record.topicId, 'Kafka topic ID'))
    .writeInt32(record.partition)
    .writeRawBytes(uuidBytes(record.segmentId, 'Kafka remote segment ID'))
    .writeInt64(record.eventTimestampMs)
    .writeInt32(record.brokerId)
    .writeBoolean(record.customMetadata !== undefined);
  if (record.customMetadata !== undefined) {
    encoder.writeCompactNullableBytes(record.customMetadata);
  }
  encoder.writeCompactString(record.state).writeTaggedFields();
}

const metadataRecordEncoders: MetadataRecordEncoderMap = {
  'topic': encodeTopicMetadataRecord,
  'partition': encodePartitionMetadataRecord,
  'partition-change': encodePartitionChangeMetadataRecord,
  'remove-topic': encodeRemoveTopicMetadataRecord,
  'unregister-broker': encodeUnregisterBrokerMetadataRecord,
  'producer-ids': encodeProducerIdsMetadataRecord,
  'broker-registration': encodeBrokerRegistrationMetadataRecord,
  'broker-registration-change': encodeBrokerRegistrationChangeMetadataRecord,
  'controller-registration': encodeControllerRegistrationMetadataRecord,
  'unregister-controller': encodeUnregisterControllerMetadataRecord,
  'user-scram-credential': encodeUserScramCredentialMetadataRecord,
  'remove-user-scram-credential': encodeRemoveUserScramCredentialMetadataRecord,
  'delegation-token': encodeDelegationTokenMetadataRecord,
  'remove-delegation-token': encodeRemoveDelegationTokenMetadataRecord,
  'access-control-entry': encodeAccessControlEntryMetadataRecord,
  'remove-access-control-entry': encodeRemoveAccessControlEntryMetadataRecord,
  'client-quota': encodeClientQuotaMetadataRecord,
  'feature-level': encodeFeatureLevelMetadataRecord,
  'client-metrics-config': encodeClientMetricsConfigMetadataRecord,
  'dynamic-config': encodeDynamicConfigMetadataRecord,
  'topic-config': encodeTopicConfigMetadataRecord,
  'remote-log-segment': encodeRemoteLogSegmentMetadataRecord,
  'remote-log-segment-update': encodeRemoteLogSegmentUpdateMetadataRecord,
};

export function encodeKafkaMetadataRecord(record: KafkaMetadataRecord): Uint8Array {
  const encoder = new KafkaEncoder().writeUnsignedVarInt(metadataFrameVersion);
  const encodeRecord = metadataRecordEncoders[record.type] as unknown as
    (value: KafkaMetadataRecord, output: KafkaEncoder) => void;
  encodeRecord(record, encoder);
  return encoder.toUint8Array();
}
function encodeUuidArray(values: readonly string[], label: string): Uint8Array {
  return new KafkaEncoder().writeCompactArray(values, (value, output) => {
    output.writeRawBytes(uuidBytes(value, label));
  }).toUint8Array();
}

function encodeNullableUuidArray(values: readonly string[] | null, label: string): Uint8Array {
  return new KafkaEncoder().writeCompactNullableArray(values, (value, output) => {
    output.writeRawBytes(uuidBytes(value, label));
  }).toUint8Array();
}

function decodeUuidArray(bytes: Uint8Array, label: string): string[];
function decodeUuidArray(bytes: Uint8Array, label: string, nullable: true): string[] | null;
function decodeUuidArray(bytes: Uint8Array, label: string, nullable = false): string[] | null {
  const decoder = new KafkaDecoder(bytes);
  const values = nullable
    ? decoder.readCompactArray((input) => readUuid(input), true)
    : decoder.readCompactArray((input) => readUuid(input));
  decoder.expectEnd(label);
  return values;
}

type MetadataRecordDecoder = (decoder: KafkaDecoder, version: number) => KafkaMetadataRecord;

function decodeTopicRecord(decoder: KafkaDecoder, version: number): KafkaMetadataRecord {
  if (version !== 0) {
    throw new KafkaProtocolError(`Kafka TopicRecord uses unsupported version ${version}`);
  }
  const record: KafkaTopicRecord = {
    type: 'topic',
    name: decoder.readCompactString(),
    topicId: readUuid(decoder),
  };
  decoder.readTaggedFields();
  decoder.expectEnd('Kafka TopicRecord');
  return record;
}

function decodeRemoveTopicRecord(decoder: KafkaDecoder, version: number): KafkaMetadataRecord {
  if (version !== 0) {
    throw new KafkaProtocolError(`Kafka RemoveTopicRecord uses unsupported version ${version}`);
  }
  const record: KafkaRemoveTopicRecord = { type: 'remove-topic', topicId: readUuid(decoder) };
  decoder.readTaggedFields();
  decoder.expectEnd('Kafka RemoveTopicRecord');
  return record;
}

function decodeUnregisterBrokerRecord(decoder: KafkaDecoder, version: number): KafkaMetadataRecord {
  if (version !== 0) {
    throw new KafkaProtocolError(`Kafka UnregisterBrokerRecord uses unsupported version ${version}`);
  }
  const brokerId = decoder.readInt32();
  const brokerEpoch = decoder.readInt64();
  decoder.readTaggedFields();
  decoder.expectEnd('Kafka UnregisterBrokerRecord');
  if (brokerId < 0 || brokerEpoch < 0n) {
    throw new KafkaProtocolError('Kafka UnregisterBrokerRecord contains invalid broker metadata');
  }
  return { type: 'unregister-broker', brokerId, brokerEpoch };
}

function decodeProducerIdsRecord(decoder: KafkaDecoder, version: number): KafkaMetadataRecord {
  if (version !== 0) {
    throw new KafkaProtocolError(`Kafka ProducerIdsRecord uses unsupported version ${version}`);
  }
  const brokerId = decoder.readInt32();
  const brokerEpoch = decoder.readInt64();
  const nextProducerId = decoder.readInt64();
  decoder.readTaggedFields();
  decoder.expectEnd('Kafka ProducerIdsRecord');
  const snapshotProducerId = brokerId === -1 && brokerEpoch === -1n;
  if ((!snapshotProducerId && brokerId < 0) || brokerEpoch < -1n ||
    (brokerId === -1 && !snapshotProducerId) || nextProducerId < 0n ||
    (nextProducerId === 0n && !snapshotProducerId)) {
    throw new KafkaProtocolError('Kafka ProducerIdsRecord contains invalid producer ID allocation data');
  }
  return { type: 'producer-ids', brokerId, brokerEpoch, nextProducerId };
}

function decodeBrokerRegistrationRecord(decoder: KafkaDecoder, version: number): KafkaMetadataRecord {
  if (version > 4) {
    throw new KafkaProtocolError(`Kafka RegisterBrokerRecord uses unsupported version ${version}`);
  }
  const brokerId = decoder.readInt32();
  const isMigratingZkBroker = version >= 2 ? decoder.readBoolean() : false;
  const incarnationId = readUuid(decoder);
  const brokerEpoch = decoder.readInt64();
  const endpoints = decoder.readCompactArray((input) => ({
    name: input.readCompactString(),
    host: input.readCompactString(),
    port: input.readUInt16(),
    securityProtocol: input.readInt16(),
  }));
  const features = decoder.readCompactArray((input) => ({
    name: input.readCompactString(),
    minSupportedVersion: input.readInt16(),
    maxSupportedVersion: input.readInt16(),
  }));
  const rack = decoder.readCompactNullableString();
  const fenced = decoder.readBoolean();
  const inControlledShutdown = version >= 1 ? decoder.readBoolean() : false;
  const fields = decoder.readTaggedFields();
  const logDirsTag = fields.get(0);
  const cordonedLogDirsTag = fields.get(1);
  const logDirs = version >= 3 && logDirsTag
    ? decodeUuidArray(logDirsTag, 'Kafka RegisterBrokerRecord log directories') ?? []
    : [];
  const cordonedLogDirs = version >= 4 && cordonedLogDirsTag
    ? decodeUuidArray(cordonedLogDirsTag, 'Kafka RegisterBrokerRecord cordoned log directories', true)
    : null;
  decoder.expectEnd('Kafka RegisterBrokerRecord');
  if (brokerId < 0 || brokerEpoch < 0n || endpoints.length === 0 ||
    endpoints.some(({ name, host, securityProtocol }) => name.length === 0 || host.length === 0 ||
      securityProtocol < 0 || securityProtocol > 3) ||
    features.some(({ name, minSupportedVersion, maxSupportedVersion }) => name.length === 0 ||
      minSupportedVersion < 0 || maxSupportedVersion < minSupportedVersion)) {
    throw new KafkaProtocolError('Kafka RegisterBrokerRecord contains invalid broker metadata');
  }
  return {
    type: 'broker-registration',
    brokerId,
    incarnationId,
    brokerEpoch,
    endpoints,
    features,
    rack,
    fenced,
    inControlledShutdown,
    isMigratingZkBroker,
    logDirs,
    cordonedLogDirs,
  };
}

function decodeBrokerRegistrationChangeRecord(decoder: KafkaDecoder, version: number): KafkaMetadataRecord {
  if (version > 3) {
    throw new KafkaProtocolError(`Kafka BrokerRegistrationChangeRecord uses unsupported version ${version}`);
  }
  const brokerId = decoder.readInt32();
  const brokerEpoch = decoder.readInt64();
  const fields = decoder.readTaggedFields();
  const readInt8Tag = (tag: number, label: string): number | undefined => {
    const bytes = fields.get(tag);
    if (!bytes) {
      return undefined;
    }
    const input = new KafkaDecoder(bytes);
    const value = input.readInt8();
    input.expectEnd(`Kafka BrokerRegistrationChangeRecord ${label}`);
    return value;
  };
  const fenced = readInt8Tag(0, 'fenced');
  const inControlledShutdown = version >= 1 ? readInt8Tag(1, 'controlled shutdown') : undefined;
  const logDirsTag = version >= 2 ? fields.get(2) : undefined;
  const cordonedLogDirsTag = version >= 3 ? fields.get(3) : undefined;
  const logDirs = logDirsTag
    ? decodeUuidArray(logDirsTag, 'Kafka BrokerRegistrationChangeRecord log directories') ?? undefined
    : undefined;
  const cordonedLogDirs = cordonedLogDirsTag
    ? decodeUuidArray(cordonedLogDirsTag, 'Kafka BrokerRegistrationChangeRecord cordoned log directories', true)
    : undefined;
  decoder.expectEnd('Kafka BrokerRegistrationChangeRecord');
  if (brokerId < 0 || brokerEpoch < 0n ||
    (fenced !== undefined && fenced !== -1 && fenced !== 0 && fenced !== 1) ||
    (inControlledShutdown !== undefined && inControlledShutdown !== -1 && inControlledShutdown !== 0 &&
      inControlledShutdown !== 1)) {
    throw new KafkaProtocolError('Kafka BrokerRegistrationChangeRecord contains invalid broker metadata');
  }
  return {
    type: 'broker-registration-change',
    brokerId,
    brokerEpoch,
    ...(fenced === undefined ? {} : { fenced: fenced as -1 | 0 | 1 }),
    ...(inControlledShutdown === undefined ? {} : { inControlledShutdown: inControlledShutdown as -1 | 0 | 1 }),
    ...(logDirs === undefined ? {} : { logDirs }),
    ...(cordonedLogDirs === undefined ? {} : { cordonedLogDirs }),
  };
}

function decodeControllerRegistrationRecord(decoder: KafkaDecoder, version: number): KafkaMetadataRecord {
  if (version !== 0) {
    throw new KafkaProtocolError(`Kafka RegisterControllerRecord uses unsupported version ${version}`);
  }
  const controllerId = decoder.readInt32();
  const incarnationId = readUuid(decoder);
  const zkMigrationReady = decoder.readBoolean();
  const endpoints = decoder.readCompactArray((input) => ({
    name: input.readCompactString(),
    host: input.readCompactString(),
    port: input.readUInt16(),
    securityProtocol: input.readInt16(),
  }));
  const features = decoder.readCompactArray((input) => ({
    name: input.readCompactString(),
    minSupportedVersion: input.readInt16(),
    maxSupportedVersion: input.readInt16(),
  }));
  decoder.readTaggedFields();
  decoder.expectEnd('Kafka RegisterControllerRecord');
  if (controllerId < 0 || endpoints.length === 0 ||
    new Set(endpoints.map(({ name }) => name)).size !== endpoints.length ||
    new Set(features.map(({ name }) => name)).size !== features.length ||
    endpoints.some(({ name, host, port, securityProtocol }) => name.length === 0 || host.length === 0 || port === 0 ||
      securityProtocol < 0 || securityProtocol > 3) ||
    features.some(({ name, minSupportedVersion, maxSupportedVersion }) => name.length === 0 ||
      minSupportedVersion < 0 || maxSupportedVersion < minSupportedVersion)) {
    throw new KafkaProtocolError('Kafka RegisterControllerRecord contains invalid controller metadata');
  }
  return { type: 'controller-registration', controllerId, incarnationId, zkMigrationReady, endpoints, features };
}

function decodeUnregisterControllerRecord(decoder: KafkaDecoder, version: number): KafkaMetadataRecord {
  if (version !== 0) {
    throw new KafkaProtocolError(`Kafka UnregisterControllerRecord uses unsupported version ${version}`);
  }
  const controllerId = decoder.readInt32();
  decoder.readTaggedFields();
  decoder.expectEnd('Kafka UnregisterControllerRecord');
  if (controllerId < 0) {
    throw new KafkaProtocolError('Kafka UnregisterControllerRecord contains an invalid controller ID');
  }
  return { type: 'unregister-controller', controllerId };
}

function decodeConfigRecord(decoder: KafkaDecoder, version: number): KafkaMetadataRecord {
  if (version !== 0) {
    throw new KafkaProtocolError(`Kafka ConfigRecord uses unsupported version ${version}`);
  }
  const resourceType = decoder.readInt8();
  const topicName = decoder.readCompactString();
  const name = decoder.readCompactString();
  const value = decoder.readCompactNullableString();
  decoder.readTaggedFields();
  decoder.expectEnd('Kafka ConfigRecord');
  if (![2, 4, 16, 32].includes(resourceType) || name.length === 0 ||
    (resourceType !== 4 && topicName.length === 0)) {
    throw new KafkaProtocolError('Kafka ConfigRecord has an unsupported resource type or empty name');
  }
  if (resourceType === 2) {
    return { type: 'topic-config', topicName, name, value };
  }
  if (resourceType === 16) {
    return { type: 'client-metrics-config', resourceName: topicName, name, value };
  }
  if (resourceType === 4 || resourceType === 32) {
    return { type: 'dynamic-config', resourceType, resourceName: topicName, name, value };
  }
  throw new KafkaProtocolError('Kafka ConfigRecord has an unsupported resource type');
}

function decodeFeatureLevelRecord(decoder: KafkaDecoder, version: number): KafkaMetadataRecord {
  if (version !== 0) {
    throw new KafkaProtocolError(`Kafka FeatureLevelRecord uses unsupported version ${version}`);
  }
  const name = decoder.readCompactString();
  const featureLevel = decoder.readInt16();
  decoder.readTaggedFields();
  decoder.expectEnd('Kafka FeatureLevelRecord');
  if (name.length === 0 || featureLevel < 0) {
    throw new KafkaProtocolError('Kafka FeatureLevelRecord contains invalid feature metadata');
  }
  return { type: 'feature-level', name, featureLevel };
}

function decodeUserScramCredentialRecord(decoder: KafkaDecoder, version: number): KafkaMetadataRecord {
  if (version !== 0) {
    throw new KafkaProtocolError(`Kafka UserScramCredentialRecord uses unsupported version ${version}`);
  }
  const name = decoder.readCompactString();
  const mechanism = decoder.readInt8();
  const salt = decoder.readCompactBytes();
  const storedKey = decoder.readCompactBytes();
  const serverKey = decoder.readCompactBytes();
  const iterations = decoder.readInt32();
  decoder.readTaggedFields();
  decoder.expectEnd('Kafka UserScramCredentialRecord');
    let expectedKeyLength = 0;
    if (mechanism === 1) {
      expectedKeyLength = 32;
    } else if (mechanism === 2) {
      expectedKeyLength = 64;
    }
  if (name.length === 0 || expectedKeyLength === 0 || salt.byteLength === 0 ||
    storedKey.byteLength !== expectedKeyLength || serverKey.byteLength !== expectedKeyLength ||
    iterations < 4_096 || iterations > 16_384) {
    throw new KafkaProtocolError('Kafka UserScramCredentialRecord contains invalid credentials');
  }
  return {
    type: 'user-scram-credential',
    name,
    mechanism: mechanism as 1 | 2,
    salt,
    storedKey,
    serverKey,
    iterations,
  };
}

function decodeRemoveUserScramCredentialRecord(decoder: KafkaDecoder, version: number): KafkaMetadataRecord {
  if (version !== 0) {
    throw new KafkaProtocolError(`Kafka RemoveUserScramCredentialRecord uses unsupported version ${version}`);
  }
  const name = decoder.readCompactString();
  const mechanism = decoder.readInt8();
  decoder.readTaggedFields();
  decoder.expectEnd('Kafka RemoveUserScramCredentialRecord');
  if (name.length === 0 || (mechanism !== 1 && mechanism !== 2)) {
    throw new KafkaProtocolError('Kafka RemoveUserScramCredentialRecord contains invalid credentials');
  }
  return { type: 'remove-user-scram-credential', name, mechanism };
}

function decodeDelegationTokenRecord(decoder: KafkaDecoder, version: number): KafkaMetadataRecord {
  if (version !== 0) {
    throw new KafkaProtocolError(`Kafka DelegationTokenRecord uses unsupported version ${version}`);
  }
  const owner = decoder.readCompactString();
  const requester = decoder.readCompactString();
  const renewers = decoder.readCompactArray((input) => input.readCompactString());
  const issueTimestamp = decoder.readInt64();
  const maxTimestamp = decoder.readInt64();
  const expirationTimestamp = decoder.readInt64();
  const tokenId = decoder.readCompactString();
  decoder.readTaggedFields();
  decoder.expectEnd('Kafka DelegationTokenRecord');
  if (!owner.includes(':') || !requester.includes(':') || renewers.some((renewer) => !renewer.includes(':')) ||
    issueTimestamp < 0n || maxTimestamp < issueTimestamp || expirationTimestamp > maxTimestamp ||
    tokenId.length === 0) {
    throw new KafkaProtocolError('Kafka DelegationTokenRecord contains invalid token metadata');
  }
  return {
    type: 'delegation-token',
    owner,
    requester,
    renewers,
    issueTimestamp,
    maxTimestamp,
    expirationTimestamp,
    tokenId,
  };
}

function decodeRemoveDelegationTokenRecord(decoder: KafkaDecoder, version: number): KafkaMetadataRecord {
  if (version !== 0) {
    throw new KafkaProtocolError(`Kafka RemoveDelegationTokenRecord uses unsupported version ${version}`);
  }
  const tokenId = decoder.readCompactString();
  decoder.readTaggedFields();
  decoder.expectEnd('Kafka RemoveDelegationTokenRecord');
  if (tokenId.length === 0) {
    throw new KafkaProtocolError('Kafka RemoveDelegationTokenRecord has an empty token ID');
  }
  return { type: 'remove-delegation-token', tokenId };
}

function decodeAccessControlEntryRecord(decoder: KafkaDecoder, version: number): KafkaMetadataRecord {
  if (version !== 0) {
    throw new KafkaProtocolError(`Kafka AccessControlEntryRecord uses unsupported version ${version}`);
  }
  const id = readUuid(decoder);
  const resourceType = decoder.readInt8();
  const resourceName = decoder.readCompactString();
  const patternType = decoder.readInt8();
  const principal = decoder.readCompactString();
  const host = decoder.readCompactString();
  const operation = decoder.readInt8();
  const permissionType = decoder.readInt8();
  decoder.readTaggedFields();
  decoder.expectEnd('Kafka AccessControlEntryRecord');
  if (resourceType < 2 || resourceType > 7 || resourceName.length === 0 ||
    (patternType !== 3 && patternType !== 4) || !principal.includes(':') || host.length === 0 ||
    operation < 2 || operation > 15 || (permissionType !== 2 && permissionType !== 3)) {
    throw new KafkaProtocolError('Kafka AccessControlEntryRecord contains invalid ACL data');
  }
  return {
    type: 'access-control-entry', id, resourceType, resourceName, patternType,
    principal, host, operation, permissionType,
  };
}

function decodeRemoveAccessControlEntryRecord(decoder: KafkaDecoder, version: number): KafkaMetadataRecord {
  if (version !== 0) {
    throw new KafkaProtocolError(`Kafka RemoveAccessControlEntryRecord uses unsupported version ${version}`);
  }
  const id = readUuid(decoder);
  decoder.readTaggedFields();
  decoder.expectEnd('Kafka RemoveAccessControlEntryRecord');
  return { type: 'remove-access-control-entry', id };
}

function decodeClientQuotaRecord(decoder: KafkaDecoder, version: number): KafkaMetadataRecord {
  if (version !== 0) {
    throw new KafkaProtocolError(`Kafka ClientQuotaRecord uses unsupported version ${version}`);
  }
  const entity = decoder.readCompactArray((input) => ({
    entityType: input.readCompactString(),
    entityName: input.readCompactNullableString(),
  }));
  const key = decoder.readCompactString();
  const value = decoder.readFloat64();
  const remove = decoder.readBoolean();
  decoder.readTaggedFields();
  decoder.expectEnd('Kafka ClientQuotaRecord');
  const entityTypes = new Set(entity.map(({ entityType }) => entityType));
  if (entity.length === 0 || entity.length > 2 || entity.some(({ entityType, entityName }) =>
    entityType.length === 0 || entityName === '' || entityTypes.size !== entity.length) ||
    key.length === 0 || !Number.isFinite(value)) {
    throw new KafkaProtocolError('Kafka ClientQuotaRecord contains invalid quota metadata');
  }
  return { type: 'client-quota', entity, key, value, remove };
}

type MetadataTaggedFields = ReadonlyMap<number, Uint8Array>;

function readTaggedNullableInt32Array(fields: MetadataTaggedFields, tag: number, label: string): readonly number[] | null {
  const value = fields.get(tag);
  if (!value) {
    return null;
  }
  const input = new KafkaDecoder(value);
  const result = input.readCompactArray((nested) => nested.readInt32(), true);
  input.expectEnd(`Kafka PartitionChangeRecord ${label}`);
  return result;
}

function readTaggedInt32OrDefault(fields: MetadataTaggedFields, tag: number, label: string, fallback: number): number {
  const value = fields.get(tag);
  if (!value) {
    return fallback;
  }
  const input = new KafkaDecoder(value);
  const result = input.readInt32();
  input.expectEnd(`Kafka PartitionChangeRecord ${label}`);
  return result;
}

function readTaggedInt8OrDefault(fields: MetadataTaggedFields, tag: number, label: string, fallback: number): number {
  const value = fields.get(tag);
  if (!value) {
    return fallback;
  }
  const input = new KafkaDecoder(value);
  const result = input.readInt8();
  input.expectEnd(`Kafka PartitionChangeRecord ${label}`);
  return result;
}

function readPartitionChangeDirectories(fields: MetadataTaggedFields, version: number): readonly string[] | null | undefined {
  if (version < 1) {
    return undefined;
  }
  const value = fields.get(8);
  if (!value) {
    return undefined;
  }
  return decodeUuidArray(value, 'Kafka PartitionChangeRecord directories', true);
}

interface PartitionChangeRecordMetadata {
  readonly partitionId: number;
  readonly isr: readonly number[] | null;
  readonly leader: number;
  readonly leaderRecoveryState: number;
  readonly replicas: readonly number[] | null;
  readonly removingReplicas: readonly number[] | null;
  readonly addingReplicas: readonly number[] | null;
  readonly directories: readonly string[] | null | undefined;
  readonly eligibleLeaderReplicas: readonly number[] | null;
  readonly lastKnownElr: readonly number[] | null;
}

function exceedsMetadataCollectionLimit(values: readonly unknown[] | null | undefined): boolean {
  return values !== null && values !== undefined && values.length > maximumMetadataCollectionLength;
}

function hasInvalidPartitionChangeMetadata(record: PartitionChangeRecordMetadata): boolean {
  return record.partitionId < 0 || exceedsMetadataCollectionLimit(record.isr) ||
    exceedsMetadataCollectionLimit(record.replicas) || exceedsMetadataCollectionLimit(record.removingReplicas) ||
    exceedsMetadataCollectionLimit(record.addingReplicas) || exceedsMetadataCollectionLimit(record.directories) ||
    exceedsMetadataCollectionLimit(record.eligibleLeaderReplicas) || exceedsMetadataCollectionLimit(record.lastKnownElr) ||
    record.leader < -2 || (record.leaderRecoveryState !== -1 && record.leaderRecoveryState !== 0 &&
      record.leaderRecoveryState !== 1);
}

function decodePartitionChangeRecord(decoder: KafkaDecoder, version: number): KafkaMetadataRecord {
  if (version > latestPartitionRecordVersion) {
    throw new KafkaProtocolError(`Kafka PartitionChangeRecord uses unsupported version ${version}`);
  }
  const partitionId = decoder.readInt32();
  const topicId = readUuid(decoder);
  const fields = decoder.readTaggedFields();
  const isr = readTaggedNullableInt32Array(fields, 0, 'ISR');
  const leader = readTaggedInt32OrDefault(fields, 1, 'leader', -2);
  const replicas = readTaggedNullableInt32Array(fields, 2, 'replicas');
  const removingReplicas = readTaggedNullableInt32Array(fields, 3, 'removing replicas');
  const addingReplicas = readTaggedNullableInt32Array(fields, 4, 'adding replicas');
  const leaderRecoveryState = readTaggedInt8OrDefault(fields, 5, 'leader recovery state', -1);
  const eligibleLeaderReplicas = readTaggedNullableInt32Array(fields, 6, 'eligible leader replicas');
  const lastKnownElr = readTaggedNullableInt32Array(fields, 7, 'last known ELR');
  const directories = readPartitionChangeDirectories(fields, version);
  decoder.expectEnd('Kafka PartitionChangeRecord');
  const record = {
    partitionId,
    isr,
    leader,
    leaderRecoveryState,
    replicas,
    removingReplicas,
    addingReplicas,
    directories,
    eligibleLeaderReplicas,
    lastKnownElr,
  };
  if (hasInvalidPartitionChangeMetadata(record)) {
    throw new KafkaProtocolError('Kafka PartitionChangeRecord contains invalid partition metadata');
  }
  return {
    type: 'partition-change',
    partitionId,
    topicId,
    isr,
    leader,
    replicas,
    removingReplicas,
    addingReplicas,
    leaderRecoveryState,
    ...(directories === undefined ? {} : { directories }),
    eligibleLeaderReplicas,
    lastKnownElr,
  };
}

function decodePartitionRecord(decoder: KafkaDecoder, version: number): KafkaMetadataRecord {
  if (version > latestPartitionRecordVersion) {
    throw new KafkaProtocolError(`Kafka PartitionRecord uses unsupported version ${version}`);
  }
  const partitionId = decoder.readInt32();
  const topicId = readUuid(decoder);
  const replicas = readInt32Array(decoder);
  const isr = readInt32Array(decoder);
  const removingReplicas = readInt32Array(decoder);
  const addingReplicas = readInt32Array(decoder);
  const leader = decoder.readInt32();
  let leaderRecoveryState = 0;
  const leaderEpoch = decoder.readInt32();
  const partitionEpoch = decoder.readInt32();
  const directories = version >= 1
    ? decoder.readCompactArray((input) => readUuid(input))
    : [];
  const fields = decoder.readTaggedFields();
  const recoveryState = fields.get(0);
  if (recoveryState) {
    const input = new KafkaDecoder(recoveryState);
    leaderRecoveryState = input.readInt8();
    input.expectEnd('Kafka PartitionRecord leader recovery state');
  }
  let eligibleLeaderReplicas: readonly number[] | null = null;
  let lastKnownElr: readonly number[] | null = null;
  if (version >= 2) {
    const eligible = fields.get(1);
    if (eligible) {
      const input = new KafkaDecoder(eligible);
      eligibleLeaderReplicas = input.readCompactArray((tagged) => tagged.readInt32(), true);
      input.expectEnd('Kafka PartitionRecord eligible leader replicas');
    }
    const lastKnown = fields.get(2);
    if (lastKnown) {
      const input = new KafkaDecoder(lastKnown);
      lastKnownElr = input.readCompactArray((tagged) => tagged.readInt32(), true);
      input.expectEnd('Kafka PartitionRecord last known ELR');
    }
  }
  decoder.expectEnd('Kafka PartitionRecord');
  if (partitionId < 0 || replicas.length > maximumMetadataCollectionLength ||
    isr.length > maximumMetadataCollectionLength) {
    throw new KafkaProtocolError('Kafka PartitionRecord contains invalid partition metadata');
  }
  return {
    type: 'partition',
    partitionId,
    topicId,
    replicas,
    isr,
    removingReplicas,
    addingReplicas,
    leader,
    leaderRecoveryState,
    leaderEpoch,
    partitionEpoch,
    directories,
    eligibleLeaderReplicas,
    lastKnownElr,
  };
}

function readRemoteLogSegmentState(decoder: KafkaDecoder): KafkaRemoteLogSegmentMetadataStateRecord {
  const state = decoder.readCompactString();
  if (!remoteLogSegmentStates.has(state)) {
    throw new KafkaProtocolError('Kafka remote log metadata contains an unsupported lifecycle state');
  }
  return state as KafkaRemoteLogSegmentMetadataStateRecord;
}

function decodeRemoteLogSegmentMetadataRecord(decoder: KafkaDecoder, version: number): KafkaMetadataRecord {
  if (version !== 0) {
    throw new KafkaProtocolError(`Kafka remote log segment metadata uses unsupported version ${version}`);
  }
  const clusterId = readUuid(decoder);
  const topicId = readUuid(decoder);
  const partition = decoder.readInt32();
  const segmentId = readUuid(decoder);
  const startOffset = decoder.readInt64();
  const endOffset = decoder.readInt64();
  const maxTimestampMs = decoder.readInt64();
  const brokerId = decoder.readInt32();
  const eventTimestampMs = decoder.readInt64();
  const segmentSizeBytes = decoder.readInt32();
  const segmentLeaderEpochs = decoder.readCompactArray((input) => ({
    epoch: input.readInt32(),
    startOffset: input.readInt64(),
  }));
  const transactionIndexEmpty = decoder.readBoolean();
  const customMetadata = decoder.readCompactNullableBytes();
  const state = readRemoteLogSegmentState(decoder);
  decoder.readTaggedFields();
  decoder.expectEnd('Kafka remote log segment metadata record');
  return {
    type: 'remote-log-segment',
    clusterId,
    topicId,
    partition,
    segmentId,
    startOffset,
    endOffset,
    maxTimestampMs,
    brokerId,
    eventTimestampMs,
    segmentSizeBytes,
    segmentLeaderEpochs,
    transactionIndexEmpty,
    ...(customMetadata === null ? {} : { customMetadata }),
    state,
  };
}

function decodeRemoteLogSegmentUpdateMetadataRecord(decoder: KafkaDecoder, version: number): KafkaMetadataRecord {
  if (version !== 0) {
    throw new KafkaProtocolError(`Kafka remote log segment update uses unsupported version ${version}`);
  }
  const clusterId = readUuid(decoder);
  const topicId = readUuid(decoder);
  const partition = decoder.readInt32();
  const segmentId = readUuid(decoder);
  const eventTimestampMs = decoder.readInt64();
  const brokerId = decoder.readInt32();
  const hasCustomMetadata = decoder.readBoolean();
  const customMetadata = hasCustomMetadata ? decoder.readCompactNullableBytes() : undefined;
  const state = readRemoteLogSegmentState(decoder);
  if (state === 'COPY_SEGMENT_STARTED') {
    throw new KafkaProtocolError('Kafka remote log segment update cannot return to the copy-started state');
  }
  decoder.readTaggedFields();
  decoder.expectEnd('Kafka remote log segment update record');
  return {
    type: 'remote-log-segment-update',
    clusterId,
    topicId,
    partition,
    segmentId,
    eventTimestampMs,
    brokerId,
    ...(customMetadata === undefined ? {} : { customMetadata }),
    state,
  };
}

const metadataRecordDecoders: ReadonlyMap<number, MetadataRecordDecoder> = new Map([
  [topicRecordType, decodeTopicRecord],
  [removeTopicRecordType, decodeRemoveTopicRecord],
  [unregisterBrokerRecordType, decodeUnregisterBrokerRecord],
  [producerIdsRecordType, decodeProducerIdsRecord],
  [brokerRegistrationRecordType, decodeBrokerRegistrationRecord],
  [brokerRegistrationChangeRecordType, decodeBrokerRegistrationChangeRecord],
  [controllerRegistrationRecordType, decodeControllerRegistrationRecord],
  [unregisterControllerRecordType, decodeUnregisterControllerRecord],
  [configRecordType, decodeConfigRecord],
  [featureLevelRecordType, decodeFeatureLevelRecord],
  [userScramCredentialRecordType, decodeUserScramCredentialRecord],
  [removeUserScramCredentialRecordType, decodeRemoveUserScramCredentialRecord],
  [delegationTokenRecordType, decodeDelegationTokenRecord],
  [removeDelegationTokenRecordType, decodeRemoveDelegationTokenRecord],
  [accessControlEntryRecordType, decodeAccessControlEntryRecord],
  [removeAccessControlEntryRecordType, decodeRemoveAccessControlEntryRecord],
  [clientQuotaRecordType, decodeClientQuotaRecord],
  [partitionChangeRecordType, decodePartitionChangeRecord],
  [partitionRecordType, decodePartitionRecord],
  [remoteLogSegmentRecordType, decodeRemoteLogSegmentMetadataRecord],
  [remoteLogSegmentUpdateRecordType, decodeRemoteLogSegmentUpdateMetadataRecord],
]);

export function decodeKafkaMetadataRecord(bytes: Uint8Array): KafkaMetadataRecord {
  const decoder = new KafkaDecoder(bytes);
  const frameVersion = decoder.readUnsignedVarInt();
  if (frameVersion !== metadataFrameVersion) {
    throw new KafkaProtocolError(`Kafka metadata record uses unsupported frame version ${frameVersion}`);
  }
  const apiKey = decoder.readUnsignedVarInt();
  const version = decoder.readUnsignedVarInt();
  const decode = metadataRecordDecoders.get(apiKey);
  if (!decode) {
    throw new KafkaProtocolError(`Kafka metadata record uses unsupported type ${apiKey}`);
  }
  return decode(decoder, version);
}
