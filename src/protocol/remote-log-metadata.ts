import { KafkaProtocolError } from '../errors.js';
import { KafkaDecoder, KafkaEncoder } from './codec.js';
import {
  decodeKafkaMetadataRecord,
  encodeKafkaMetadataRecord,
  type KafkaRemoteLogSegmentRecord,
  type KafkaRemoteLogSegmentUpdateRecord,
} from './metadata-record.js';

/** Kafka Platform's controller-only remote segment metadata API. */
export const remoteLogMetadataApiKey = 1000;
export const remoteLogMetadataApiVersion = 0;

export type KafkaRemoteLogMetadataRecord = KafkaRemoteLogSegmentRecord | KafkaRemoteLogSegmentUpdateRecord;

export interface KafkaRemoteLogMetadataRequest {
  readonly brokerEpoch: bigint;
  readonly leaderEpoch: number;
  readonly record: KafkaRemoteLogMetadataRecord;
}

export interface KafkaRemoteLogMetadataResponse {
  readonly errorCode: number;
  readonly committedOffset: bigint;
}

export function encodeRemoteLogMetadataRequest(request: KafkaRemoteLogMetadataRequest): Uint8Array {
  return new KafkaEncoder().writeInt64(request.brokerEpoch).writeInt32(request.leaderEpoch)
    .writeCompactBytes(encodeKafkaMetadataRecord(request.record)).writeTaggedFields().toUint8Array();
}

export function decodeRemoteLogMetadataRequest(bytes: Uint8Array): KafkaRemoteLogMetadataRequest {
  const decoder = new KafkaDecoder(bytes);
  const brokerEpoch = decoder.readInt64();
  const leaderEpoch = decoder.readInt32();
  const record = decodeKafkaMetadataRecord(decoder.readCompactBytes());
  decoder.readTaggedFields();
  decoder.expectEnd('Kafka remote log metadata request');
  if (brokerEpoch < 0n || leaderEpoch < 0 ||
    (record.type !== 'remote-log-segment' && record.type !== 'remote-log-segment-update')) {
    throw new KafkaProtocolError('Kafka remote log metadata request is invalid');
  }
  return { brokerEpoch, leaderEpoch, record };
}

export function encodeRemoteLogMetadataResponse(response: KafkaRemoteLogMetadataResponse): Uint8Array {
  return new KafkaEncoder().writeInt16(response.errorCode).writeInt64(response.committedOffset)
    .writeTaggedFields().toUint8Array();
}

export function decodeRemoteLogMetadataResponse(bytes: Uint8Array): KafkaRemoteLogMetadataResponse {
  const decoder = new KafkaDecoder(bytes);
  const response = { errorCode: decoder.readInt16(), committedOffset: decoder.readInt64() };
  decoder.readTaggedFields();
  decoder.expectEnd('Kafka remote log metadata response');
  return response;
}
