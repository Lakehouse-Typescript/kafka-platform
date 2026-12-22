import { KafkaProtocolError } from '../errors.js';
import { KafkaDecoder, KafkaEncoder } from '../protocol/codec.js';
import { requestHeaderVersionForApi } from '../protocol/frame.js';
import { assignReplicasToDirsApiKey } from '../protocol/assign-replicas-to-dirs.js';
import { kafka44ApiVersionsFeatureState, type KafkaApiVersionsFeatureState } from '../protocol/features.js';
import {
  brokerHeartbeatApiKey,
  brokerHeartbeatMaxVersion,
  brokerRegistrationApiKey,
  brokerRegistrationMaxVersion,
  unregisterBrokerApiKey,
  unregisterBrokerMaxVersion,
} from '../protocol/broker-lifecycle.js';
import {
  controllerRegistrationApiKey,
  controllerRegistrationMaxVersion,
  unregisterControllerApiKey,
  unregisterControllerMaxVersion,
} from '../protocol/controller-lifecycle.js';
import {
  listConfigResourcesApiKey,
  listConfigResourcesMaxVersion,
  listConfigResourcesMinVersion,
} from '../protocol/config-resources.js';
import {
  getTelemetrySubscriptionsApiKey,
  getTelemetrySubscriptionsMaxVersion,
  getTelemetrySubscriptionsMinVersion,
  pushTelemetryApiKey,
  pushTelemetryMaxVersion,
  pushTelemetryMinVersion,
} from '../protocol/telemetry.js';
import { describeTransactionsApiKey, listTransactionsApiKey } from '../protocol/transaction-admin.js';
import {
  createDelegationTokenApiKey,
  createDelegationTokenMaxVersion,
  createDelegationTokenMinVersion,
  describeDelegationTokenApiKey,
  describeDelegationTokenMaxVersion,
  describeDelegationTokenMinVersion,
  expireDelegationTokenApiKey,
  expireDelegationTokenMaxVersion,
  expireDelegationTokenMinVersion,
  renewDelegationTokenApiKey,
  renewDelegationTokenMaxVersion,
  renewDelegationTokenMinVersion,
} from '../protocol/delegation-token.js';
import { describeQuorumApiKey, describeQuorumMaxVersion, describeQuorumMinVersion } from '../protocol/describe-quorum.js';
import {
  addRaftVoterApiKey,
  addRaftVoterMaxVersion,
  removeRaftVoterApiKey,
  removeRaftVoterMaxVersion,
  updateRaftVoterApiKey,
  updateRaftVoterMaxVersion,
} from '../protocol/raft-voters.js';
import {
  deleteShareGroupStateApiKey,
  initializeShareGroupStateApiKey,
  readShareGroupStateApiKey,
  readShareGroupStateSummaryApiKey,
  readShareGroupStateSummaryMaxVersion,
  readShareGroupStateSummaryMinVersion,
  writeShareGroupStateApiKey,
} from '../protocol/share-state.js';
import {
  alterShareGroupOffsetsApiKey,
  alterShareGroupOffsetsMaxVersion,
  alterShareGroupOffsetsMinVersion,
  deleteShareGroupOffsetsApiKey,
  deleteShareGroupOffsetsMaxVersion,
  deleteShareGroupOffsetsMinVersion,
  describeShareGroupOffsetsApiKey,
  describeShareGroupOffsetsMaxVersion,
  describeShareGroupOffsetsMinVersion,
} from '../protocol/share-offsets.js';
import {
  streamsGroupHeartbeatApiKey,
  streamsGroupHeartbeatMaxVersion,
  streamsGroupHeartbeatMinVersion,
  streamsGroupDescribeApiKey,
  streamsGroupDescribeMaxVersion,
  streamsGroupDescribeMinVersion,
  streamsGroupTopologyDescriptionUpdateApiKey,
  streamsGroupTopologyDescriptionUpdateMaxVersion,
  streamsGroupTopologyDescriptionUpdateMinVersion,
} from '../protocol/streams-group.js';
import {
  decodeOffsetCommitRequest as decodeOffsetCommitRequestShared,
  decodeOffsetFetchRequest as decodeOffsetFetchRequestShared,
  encodeOffsetCommitResponse as encodeOffsetCommitResponseShared,
  encodeOffsetFetchResponse as encodeOffsetFetchResponseShared,
} from '../protocol/offset.js';
import type { KafkaOffsetCommitRequest } from '../protocol/offset.js';
import type { KafkaMetadataTopicQuery } from '../protocol/metadata.js';
import type { KafkaTopicPartitionMetadata } from '../storage/log-manager.js';
export {
  decodeFetchRequest,
  decodeFetchRequestV4,
  decodeFetchRequestV5,
  encodeFetchResponse,
  encodeFetchResponseV4,
  encodeFetchResponseV5,
} from '../protocol/fetch.js';
export type {
  KafkaFetchRequest as KafkaFetchRequestV4,
  KafkaFetchRequestPartition,
  KafkaFetchRequestTopic,
} from '../protocol/fetch.js';

const produceApiVersionsResponseMinVersion = 0;

export const brokerApiVersions = [
  { apiKey: 17, minVersion: 0, maxVersion: 1 },
  { apiKey: 36, minVersion: 0, maxVersion: 2 },
  // Kafka advertises Produce v0 for librdkafka compatibility; request handling starts at v3.
  { apiKey: 0, minVersion: produceApiVersionsResponseMinVersion, maxVersion: 13 },
  { apiKey: 1, minVersion: 4, maxVersion: 18 },
  { apiKey: 2, minVersion: 1, maxVersion: 11 },
  { apiKey: 3, minVersion: 0, maxVersion: 13 },
  { apiKey: 8, minVersion: 2, maxVersion: 10 },
  { apiKey: 9, minVersion: 1, maxVersion: 10 },
  { apiKey: 10, minVersion: 0, maxVersion: 6 },
  { apiKey: 11, minVersion: 0, maxVersion: 9 },
  { apiKey: 12, minVersion: 0, maxVersion: 4 },
  { apiKey: 13, minVersion: 0, maxVersion: 5 },
  { apiKey: 14, minVersion: 0, maxVersion: 5 },
  { apiKey: 15, minVersion: 0, maxVersion: 6 },
  { apiKey: 16, minVersion: 0, maxVersion: 5 },
  { apiKey: 68, minVersion: 0, maxVersion: 1 },
  { apiKey: 69, minVersion: 0, maxVersion: 1 },
  { apiKey: 75, minVersion: 0, maxVersion: 0 },
  { apiKey: 76, minVersion: 1, maxVersion: 1 },
  { apiKey: 77, minVersion: 1, maxVersion: 1 },
  {
    apiKey: streamsGroupHeartbeatApiKey,
    minVersion: streamsGroupHeartbeatMinVersion,
    maxVersion: streamsGroupHeartbeatMaxVersion,
  },
  {
    apiKey: streamsGroupDescribeApiKey,
    minVersion: streamsGroupDescribeMinVersion,
    maxVersion: streamsGroupDescribeMaxVersion,
  },
  {
    apiKey: streamsGroupTopologyDescriptionUpdateApiKey,
    minVersion: streamsGroupTopologyDescriptionUpdateMinVersion,
    maxVersion: streamsGroupTopologyDescriptionUpdateMaxVersion,
  },
  { apiKey: 78, minVersion: 1, maxVersion: 2 },
  { apiKey: 79, minVersion: 1, maxVersion: 2 },
  { apiKey: initializeShareGroupStateApiKey, minVersion: 0, maxVersion: 0 },
  { apiKey: readShareGroupStateApiKey, minVersion: 0, maxVersion: 0 },
  { apiKey: writeShareGroupStateApiKey, minVersion: 0, maxVersion: 1 },
  { apiKey: deleteShareGroupStateApiKey, minVersion: 0, maxVersion: 0 },
  {
    apiKey: readShareGroupStateSummaryApiKey,
    minVersion: readShareGroupStateSummaryMinVersion,
    maxVersion: readShareGroupStateSummaryMaxVersion,
  },
  {
    apiKey: describeShareGroupOffsetsApiKey,
    minVersion: describeShareGroupOffsetsMinVersion,
    maxVersion: describeShareGroupOffsetsMaxVersion,
  },
  {
    apiKey: alterShareGroupOffsetsApiKey,
    minVersion: alterShareGroupOffsetsMinVersion,
    maxVersion: alterShareGroupOffsetsMaxVersion,
  },
  {
    apiKey: deleteShareGroupOffsetsApiKey,
    minVersion: deleteShareGroupOffsetsMinVersion,
    maxVersion: deleteShareGroupOffsetsMaxVersion,
  },
  { apiKey: 18, minVersion: 0, maxVersion: 5 },
  { apiKey: 19, minVersion: 2, maxVersion: 7 },
  { apiKey: 20, minVersion: 1, maxVersion: 6 },
  { apiKey: 21, minVersion: 0, maxVersion: 2 },
  { apiKey: 22, minVersion: 0, maxVersion: 6 },
  { apiKey: 23, minVersion: 2, maxVersion: 4 },
  { apiKey: 24, minVersion: 0, maxVersion: 5 },
  { apiKey: 25, minVersion: 0, maxVersion: 4 },
  { apiKey: 26, minVersion: 0, maxVersion: 5 },
  { apiKey: 27, minVersion: 1, maxVersion: 2 },
  { apiKey: 28, minVersion: 0, maxVersion: 6 },
  { apiKey: 29, minVersion: 1, maxVersion: 3 },
  { apiKey: 30, minVersion: 1, maxVersion: 3 },
  { apiKey: 31, minVersion: 1, maxVersion: 3 },
  { apiKey: 60, minVersion: 0, maxVersion: 2 },
  { apiKey: 61, minVersion: 0, maxVersion: 0 },
  { apiKey: 32, minVersion: 1, maxVersion: 4 },
  { apiKey: 33, minVersion: 0, maxVersion: 2 },
  { apiKey: 34, minVersion: 1, maxVersion: 2 },
  { apiKey: 35, minVersion: 1, maxVersion: 5 },
  { apiKey: 37, minVersion: 0, maxVersion: 3 },
  { apiKey: createDelegationTokenApiKey, minVersion: createDelegationTokenMinVersion, maxVersion: createDelegationTokenMaxVersion },
  { apiKey: renewDelegationTokenApiKey, minVersion: renewDelegationTokenMinVersion, maxVersion: renewDelegationTokenMaxVersion },
  { apiKey: expireDelegationTokenApiKey, minVersion: expireDelegationTokenMinVersion, maxVersion: expireDelegationTokenMaxVersion },
  { apiKey: describeDelegationTokenApiKey, minVersion: describeDelegationTokenMinVersion, maxVersion: describeDelegationTokenMaxVersion },
  { apiKey: 42, minVersion: 0, maxVersion: 3 },
  { apiKey: 43, minVersion: 0, maxVersion: 2 },
  { apiKey: 44, minVersion: 0, maxVersion: 1 },
  { apiKey: 45, minVersion: 0, maxVersion: 1 },
  { apiKey: 46, minVersion: 0, maxVersion: 0 },
  { apiKey: 47, minVersion: 0, maxVersion: 0 },
  { apiKey: 48, minVersion: 0, maxVersion: 1 },
  { apiKey: 49, minVersion: 0, maxVersion: 1 },
  { apiKey: 50, minVersion: 0, maxVersion: 0 },
  { apiKey: 51, minVersion: 0, maxVersion: 0 },
  { apiKey: describeTransactionsApiKey, minVersion: 0, maxVersion: 0 },
  { apiKey: listTransactionsApiKey, minVersion: 0, maxVersion: 2 },
  { apiKey: 57, minVersion: 0, maxVersion: 2 },
  { apiKey: describeQuorumApiKey, minVersion: describeQuorumMinVersion, maxVersion: describeQuorumMaxVersion },
  { apiKey: addRaftVoterApiKey, minVersion: 0, maxVersion: addRaftVoterMaxVersion },
  { apiKey: removeRaftVoterApiKey, minVersion: 0, maxVersion: removeRaftVoterMaxVersion },
  { apiKey: unregisterBrokerApiKey, minVersion: 0, maxVersion: unregisterBrokerMaxVersion },
  { apiKey: unregisterControllerApiKey, minVersion: 0, maxVersion: unregisterControllerMaxVersion },
  { apiKey: listConfigResourcesApiKey, minVersion: listConfigResourcesMinVersion, maxVersion: listConfigResourcesMaxVersion },
  {
    apiKey: getTelemetrySubscriptionsApiKey,
    minVersion: getTelemetrySubscriptionsMinVersion,
    maxVersion: getTelemetrySubscriptionsMaxVersion,
  },
  { apiKey: pushTelemetryApiKey, minVersion: pushTelemetryMinVersion, maxVersion: pushTelemetryMaxVersion },
] as const;

export const controllerApiVersions = [
  { apiKey: 17, minVersion: 0, maxVersion: 1 },
  { apiKey: 1, minVersion: 4, maxVersion: 18 },
  { apiKey: 18, minVersion: 0, maxVersion: 5 },
  { apiKey: 19, minVersion: 2, maxVersion: 7 },
  { apiKey: 20, minVersion: 1, maxVersion: 6 },
  { apiKey: 32, minVersion: 1, maxVersion: 4 },
  { apiKey: 33, minVersion: 0, maxVersion: 2 },
  { apiKey: 37, minVersion: 0, maxVersion: 3 },
  { apiKey: createDelegationTokenApiKey, minVersion: createDelegationTokenMinVersion, maxVersion: createDelegationTokenMaxVersion },
  { apiKey: renewDelegationTokenApiKey, minVersion: renewDelegationTokenMinVersion, maxVersion: renewDelegationTokenMaxVersion },
  { apiKey: expireDelegationTokenApiKey, minVersion: expireDelegationTokenMinVersion, maxVersion: expireDelegationTokenMaxVersion },
  { apiKey: describeDelegationTokenApiKey, minVersion: describeDelegationTokenMinVersion, maxVersion: describeDelegationTokenMaxVersion },
  { apiKey: 43, minVersion: 0, maxVersion: 2 },
  { apiKey: 44, minVersion: 0, maxVersion: 1 },
  { apiKey: 45, minVersion: 0, maxVersion: 1 },
  { apiKey: 46, minVersion: 0, maxVersion: 0 },
  { apiKey: 52, minVersion: 0, maxVersion: 2 },
  { apiKey: 53, minVersion: 0, maxVersion: 1 },
  { apiKey: 54, minVersion: 0, maxVersion: 1 },
  { apiKey: 59, minVersion: 0, maxVersion: 1 },
  { apiKey: describeQuorumApiKey, minVersion: describeQuorumMinVersion, maxVersion: describeQuorumMaxVersion },
  { apiKey: addRaftVoterApiKey, minVersion: 0, maxVersion: addRaftVoterMaxVersion },
  { apiKey: removeRaftVoterApiKey, minVersion: 0, maxVersion: removeRaftVoterMaxVersion },
  { apiKey: updateRaftVoterApiKey, minVersion: 0, maxVersion: updateRaftVoterMaxVersion },
  { apiKey: 56, minVersion: 2, maxVersion: 3 },
  { apiKey: 57, minVersion: 0, maxVersion: 2 },
  { apiKey: 58, minVersion: 0, maxVersion: 0 },
  { apiKey: assignReplicasToDirsApiKey, minVersion: 0, maxVersion: 0 },
  { apiKey: 60, minVersion: 0, maxVersion: 2 },
  { apiKey: 29, minVersion: 1, maxVersion: 3 },
  { apiKey: 30, minVersion: 1, maxVersion: 3 },
  { apiKey: 31, minVersion: 1, maxVersion: 3 },
  { apiKey: 50, minVersion: 0, maxVersion: 0 },
  { apiKey: 51, minVersion: 0, maxVersion: 0 },
  { apiKey: 67, minVersion: 0, maxVersion: 0 },
  { apiKey: 49, minVersion: 0, maxVersion: 1 },
  { apiKey: 36, minVersion: 0, maxVersion: 2 },
  { apiKey: brokerRegistrationApiKey, minVersion: 0, maxVersion: brokerRegistrationMaxVersion },
  { apiKey: brokerHeartbeatApiKey, minVersion: 0, maxVersion: brokerHeartbeatMaxVersion },
  { apiKey: unregisterBrokerApiKey, minVersion: 0, maxVersion: unregisterBrokerMaxVersion },
  { apiKey: controllerRegistrationApiKey, minVersion: 0, maxVersion: controllerRegistrationMaxVersion },
  { apiKey: unregisterControllerApiKey, minVersion: 0, maxVersion: unregisterControllerMaxVersion },
] as const;

export interface KafkaBrokerRequest {
  readonly apiKey: number;
  readonly apiVersion: number;
  readonly correlationId: number;
  readonly clientId: string | null;
  readonly body: Uint8Array;
}

export interface BrokerTopicMetadata {
  readonly name: string | null;
  readonly errorCode: number;
  readonly topicId?: string;
  readonly isInternal?: boolean;
  readonly topicAuthorizedOperations?: number;
  readonly partitions: readonly (KafkaTopicPartitionMetadata & {
    readonly errorCode?: number;
    readonly offlineReplicas?: readonly number[];
  })[];
}

export interface KafkaMetadataRequest {
  readonly topics: readonly KafkaMetadataTopicQuery[] | null;
  readonly allowAutoTopicCreation: boolean;
  readonly includeClusterAuthorizedOperations: boolean;
  readonly includeTopicAuthorizedOperations: boolean;
}

export interface ApiVersionsClientIdentity {
  readonly clusterId: string | null;
  readonly nodeId: number;
  readonly valid: boolean;
  readonly clientSoftwareName: string | null;
  readonly clientSoftwareVersion: string | null;
}

export function decodeBrokerRequest(
  frame: Uint8Array,
  options: {
    /** Return the body as a view of the input frame. */
    readonly borrowBody?: boolean;
  } = {},
): KafkaBrokerRequest {
  const decoder = new KafkaDecoder(frame);
  const apiKey = decoder.readInt16();
  const apiVersion = decoder.readInt16();
  const correlationId = decoder.readInt32();
  const flexibleHeader = requestHeaderVersionForApi(apiKey, apiVersion) === 2;
  const clientId = decoder.readNullableString();
  if (flexibleHeader) {
    decoder.readTaggedFields();
  }
  return {
    apiKey,
    apiVersion,
    correlationId,
    clientId,
    body: options.borrowBody
      ? decoder.readRawBytesView(decoder.remaining)
      : decoder.readRawBytes(decoder.remaining),
  };
}

export function encodeBrokerResponse(
  correlationId: number,
  body: Uint8Array,
  maxFrameBytes: number,
  flexibleHeader = false,
): Uint8Array {
  const encoder = new KafkaEncoder(maxFrameBytes).writeInt32(correlationId);
  if (flexibleHeader) {
    encoder.writeTaggedFields();
  }
  const header = encoder.toUint8Array();
  const responseBytes = header.byteLength + body.byteLength;
  if (responseBytes > maxFrameBytes) {
    throw new KafkaProtocolError('Encoded Kafka message exceeds the configured size limit');
  }
  if (responseBytes > 0x7fff_ffff) {
    throw new KafkaProtocolError('Kafka frame exceeds the configured size limit');
  }
  const frame = new Uint8Array(responseBytes + 4);
  const view = new DataView(frame.buffer, frame.byteOffset, frame.byteLength);
  view.setInt32(0, responseBytes, false);
  frame.set(header, 4);
  frame.set(body, 4 + header.byteLength);
  return frame;
}

export function decodeApiVersionsRequest(apiVersion: number, body: Uint8Array): ApiVersionsClientIdentity {
  const decoder = new KafkaDecoder(body);
  let clusterId: string | null = null;
  let nodeId = -1;
  let valid = true;
  let clientSoftwareName: string | null = null;
  let clientSoftwareVersion: string | null = null;
  if (apiVersion >= 3) {
    clientSoftwareName = decoder.readCompactString();
    clientSoftwareVersion = decoder.readCompactString();
    valid = validSoftwareNameOrVersion(clientSoftwareName) &&
      validSoftwareNameOrVersion(clientSoftwareVersion);
    if (apiVersion >= 5) {
      clusterId = decoder.readCompactNullableString();
      nodeId = decoder.readInt32();
      valid = valid && ((clusterId === null && nodeId === -1) || (clusterId !== null && nodeId !== -1));
    }
    decoder.readTaggedFields();
  }
  decoder.expectEnd(`ApiVersions v${apiVersion} request`);
  return { clusterId, nodeId, valid, clientSoftwareName, clientSoftwareVersion };
}

function validSoftwareNameOrVersion(value: string): boolean {
  return /^[a-zA-Z0-9](?:[a-zA-Z0-9.-]*[a-zA-Z0-9])?$/.test(value);
}

export function encodeApiVersionsResponse(
  apiVersion: number,
  errorCode = 0,
  versions: readonly {
    readonly apiKey: number;
    readonly minVersion: number;
    readonly maxVersion: number;
  }[] = brokerApiVersions,
  featureState: KafkaApiVersionsFeatureState = kafka44ApiVersionsFeatureState,
  throttleTimeMs = 0,
): Uint8Array {
  if (!Number.isInteger(apiVersion) || apiVersion < 0 || apiVersion > 5) {
    throw new KafkaProtocolError(`ApiVersions response version ${apiVersion} is not supported`);
  }
  const encoder = new KafkaEncoder().writeInt16(errorCode);
  if (apiVersion >= 3) {
    const supportedFeatures = featureState.supportedFeatures.filter(({ minVersion }) =>
      apiVersion >= 4 || minVersion > 0);
    const featureData = new KafkaEncoder().writeCompactArray(supportedFeatures, (feature, output) => {
      output.writeCompactString(feature.name)
        .writeInt16(feature.minVersion)
        .writeInt16(feature.maxVersion)
        .writeTaggedFields();
    }).toUint8Array();
    const finalizedFeatures = new KafkaEncoder().writeCompactArray(featureState.finalizedFeatures, (feature, output) => {
      output.writeCompactString(feature.name)
        .writeInt16(feature.maxVersionLevel)
        .writeInt16(feature.minVersionLevel)
        .writeTaggedFields();
    }).toUint8Array();
    encoder.writeCompactArray(versions, (version, output) => {
      output.writeInt16(version.apiKey)
        .writeInt16(version.minVersion)
        .writeInt16(version.maxVersion)
        .writeTaggedFields();
    }).writeInt32(throttleTimeMs).writeTaggedFields(new Map([
      [0, featureData],
      [1, new KafkaEncoder().writeInt64(featureState.finalizedFeaturesEpoch).toUint8Array()],
      [2, finalizedFeatures],
      ...(featureState.zkMigrationReady ? [[3, new KafkaEncoder().writeBoolean(true).toUint8Array()] as const] : []),
    ]));
  } else {
    encoder.writeArray(versions, (version, output) => {
      output.writeInt16(version.apiKey)
        .writeInt16(version.minVersion)
        .writeInt16(version.maxVersion);
    });
    if (apiVersion >= 1) {
      encoder.writeInt32(throttleTimeMs);
    }
  }
  return encoder.toUint8Array();
}

function isLegacyAllTopicsMetadataRequest(apiVersion: number, body: Uint8Array): boolean {
  // librdkafka leaves a four-byte zero count for an all-topics request in
  // flexible versions. Accept that specific encoding before reading the flags.
  return apiVersion >= 9 &&
    body.length === (apiVersion <= 10 ? 8 : 7) &&
    body[0] === 0 && body[1] === 0 && body[2] === 0 && body[3] === 0 &&
    (body[4] === 0 || body[4] === 1) &&
    (body[5] === 0 || body[5] === 1) &&
    (apiVersion > 10 || body[6] === 0 || body[6] === 1) &&
    body[body.length - 1] === 0;
}

export function decodeMetadataRequest(apiVersion: number, body: Uint8Array): KafkaMetadataRequest {
  if (!Number.isInteger(apiVersion) || apiVersion < 0 || apiVersion > 13) {
    throw new KafkaProtocolError(`Metadata request version ${apiVersion} is not supported`);
  }
  const flexible = apiVersion >= 9;
  if (isLegacyAllTopicsMetadataRequest(apiVersion, body)) {
    body = body.subarray(3);
  }
  const decoder = new KafkaDecoder(body);
  const readString = (input: KafkaDecoder): string =>
    flexible ? input.readCompactString() : input.readString();
  const readNullableString = (input: KafkaDecoder): string | null =>
    flexible ? input.readCompactNullableString() : input.readNullableString();
  const readTopics = (input: KafkaDecoder, nullable: boolean): KafkaMetadataTopicQuery[] | null => {
    const readTopic = (topicInput: KafkaDecoder): KafkaMetadataTopicQuery => {
      const topicId = apiVersion >= 10 ? kafkaUuidString(topicInput.readRawBytes(16)) : undefined;
      const name = apiVersion >= 10 ? readNullableString(topicInput) : readString(topicInput);
      if (flexible) {
        topicInput.readTaggedFields();
      }
      return {
        name,
        ...(topicId === undefined ? {} : { topicId }),
      };
    };
    if (flexible) {
      return nullable ? input.readCompactArray(readTopic, true) : input.readCompactArray(readTopic);
    }
    return nullable ? input.readArray(readTopic, true) : input.readArray(readTopic);
  };
  let topics: readonly KafkaMetadataTopicQuery[] | null;
  let allowAutoTopicCreation = true;
  if (apiVersion === 0) {
    const requestedTopics = decoder.readArray((input) => ({ name: input.readString() }));
    topics = requestedTopics.length === 0 ? null : requestedTopics;
  } else {
    topics = readTopics(decoder, true);
  }
  if (apiVersion >= 4) {
    allowAutoTopicCreation = decoder.readBoolean();
  }
  const includeClusterAuthorizedOperations = apiVersion >= 8 && apiVersion <= 10
    ? decoder.readBoolean()
    : false;
  const includeTopicAuthorizedOperations = apiVersion >= 8 ? decoder.readBoolean() : false;
  if (flexible) {
    decoder.readTaggedFields();
  }
  decoder.expectEnd(`Metadata v${apiVersion} request`);
  return {
    topics,
    allowAutoTopicCreation,
    includeClusterAuthorizedOperations,
    includeTopicAuthorizedOperations,
  };
}

export function encodeMetadataResponse(
  apiVersion: number,
  brokers: readonly {
    readonly nodeId: number;
    readonly host: string;
    readonly port: number;
    readonly rack?: string | null;
  }[],
  topics: readonly BrokerTopicMetadata[],
  controllerId: number,
  clusterId: string | null,
  clusterAuthorizedOperations = -0x8000_0000,
  throttleTimeMs = 0,
  errorCode = 0,
): Uint8Array {
  if (!Number.isInteger(apiVersion) || apiVersion < 0 || apiVersion > 13) {
    throw new KafkaProtocolError(`Metadata response version ${apiVersion} is not supported`);
  }
  const flexible = apiVersion >= 9;
  const encoder = new KafkaEncoder();
  if (apiVersion >= 3) {
    encoder.writeInt32(throttleTimeMs);
  }
  const writeArray = <Value>(values: readonly Value[], writeValue: (value: Value, output: KafkaEncoder) => void) => {
    if (flexible) {
      encoder.writeCompactArray(values, writeValue);
    } else {
      encoder.writeArray(values, writeValue);
    }
  };
  const writeString = (value: string, output: KafkaEncoder) => {
    if (flexible) {
      output.writeCompactString(value);
    } else {
      output.writeString(value);
    }
  };
  const writeNullableString = (value: string | null, output: KafkaEncoder) => {
    if (flexible) {
      output.writeCompactNullableString(value);
    } else {
      output.writeNullableString(value);
    }
  };
  writeArray(brokers, (broker, output) => {
    output.writeInt32(broker.nodeId);
    writeString(broker.host, output);
    output.writeInt32(broker.port);
    if (apiVersion >= 1) {
      writeNullableString(broker.rack ?? null, output);
    }
    if (flexible) {
      output.writeTaggedFields();
    }
  });
  if (apiVersion >= 2) {
    writeNullableString(clusterId, encoder);
  }
  if (apiVersion >= 1) {
    encoder.writeInt32(controllerId);
  }
  writeArray(topics, (topic, output) => {
    output.writeInt16(topic.errorCode);
    if (apiVersion >= 12) {
      writeNullableString(topic.name, output);
    } else {
      if (topic.name === null) {
        throw new KafkaProtocolError(`Metadata v${apiVersion} response does not support a null topic name`);
      }
      writeString(topic.name, output);
    }
    if (apiVersion >= 10) {
      output.writeRawBytes(kafkaUuidBytes(topic.topicId ?? ZERO_TOPIC_ID));
    }
    if (apiVersion >= 1) {
      output.writeBoolean(topic.isInternal ?? false);
    }
    writeArray(topic.partitions, (partition, partitionOutput) => {
      partitionOutput.writeInt16(partition.errorCode ?? 0)
        .writeInt32(partition.partition)
        .writeInt32(partition.leaderId);
      if (apiVersion >= 7) {
        partitionOutput.writeInt32(partition.leaderEpoch);
      }
      writeArray(partition.replicas, (replica, replicaOutput) => replicaOutput.writeInt32(replica));
      writeArray(partition.isr, (replica, replicaOutput) => replicaOutput.writeInt32(replica));
      if (apiVersion >= 5) {
        writeArray(partition.offlineReplicas ?? [], (replica, replicaOutput) => replicaOutput.writeInt32(replica));
      }
      if (flexible) {
        partitionOutput.writeTaggedFields();
      }
    });
    if (apiVersion >= 8) {
      output.writeInt32(topic.topicAuthorizedOperations ?? -0x8000_0000);
    }
    if (flexible) {
      output.writeTaggedFields();
    }
  });
  if (apiVersion >= 8 && apiVersion <= 10) {
    encoder.writeInt32(clusterAuthorizedOperations);
  }
  if (apiVersion >= 13) {
    encoder.writeInt16(errorCode);
  }
  if (flexible) {
    encoder.writeTaggedFields();
  }
  return encoder.toUint8Array();
}

const ZERO_TOPIC_ID = Buffer.alloc(16).toString('base64url');

function kafkaUuidString(value: Uint8Array): string {
  return Buffer.from(value).toString('base64url');
}

export interface KafkaCreateTopicsAssignment {
  readonly partitionIndex: number;
  readonly brokerIds: readonly number[];
}

export interface KafkaCreateTopicsConfig {
  readonly name: string;
  readonly value: string | null;
}

export interface KafkaCreateTopicsTopic {
  readonly name: string;
  readonly numPartitions: number;
  readonly replicationFactor: number;
  readonly assignments: readonly KafkaCreateTopicsAssignment[];
  readonly configs: readonly KafkaCreateTopicsConfig[];
}

export interface KafkaCreateTopicsRequest {
  readonly topics: readonly KafkaCreateTopicsTopic[];
  readonly timeoutMs: number;
  readonly validateOnly: boolean;
}

export interface KafkaCreateTopicsResult {
  readonly name: string;
  readonly topicId?: string;
  readonly errorCode: number;
  readonly errorMessage: string | null;
  readonly topicConfigErrorCode?: number;
  readonly numPartitions: number;
  readonly replicationFactor: number;
  readonly configs?: readonly {
    readonly name: string;
    readonly value: string | null;
    readonly readOnly: boolean;
    readonly configSource: number;
    readonly isSensitive: boolean;
  }[] | null;
}

export function decodeCreateTopicsRequest(apiVersion: number, body: Uint8Array): KafkaCreateTopicsRequest {
  if (!Number.isInteger(apiVersion) || apiVersion < 2 || apiVersion > 7) {
    throw new KafkaProtocolError(`CreateTopics request version ${apiVersion} is not supported`);
  }
  const flexible = apiVersion >= 5;
  const decoder = new KafkaDecoder(body);
  const topics = flexible
    ? decoder.readCompactArray((input) => readCreateTopicsTopic(input, true))
    : decoder.readArray((input) => readCreateTopicsTopic(input, false));
  const timeoutMs = decoder.readInt32();
  const validateOnly = decoder.readBoolean();
  if (flexible) {
    decoder.readTaggedFields();
  }
  decoder.expectEnd(`CreateTopics v${apiVersion} request`);
  if (timeoutMs < 0) {
    throw new KafkaProtocolError('CreateTopics timeout must be a non-negative INT32');
  }
  return { topics, timeoutMs, validateOnly };
}

function readCreateTopicsTopic(decoder: KafkaDecoder, flexible: boolean): KafkaCreateTopicsTopic {
  const name = flexible ? decoder.readCompactString() : decoder.readString();
  const numPartitions = decoder.readInt32();
  const replicationFactor = decoder.readInt16();
  const assignments = flexible
    ? decoder.readCompactArray((input) => {
      const partitionIndex = input.readInt32();
      const brokerIds = input.readCompactArray((broker) => broker.readInt32());
      input.readTaggedFields();
      return { partitionIndex, brokerIds };
    })
    : decoder.readArray((input) => ({
      partitionIndex: input.readInt32(),
      brokerIds: input.readArray((broker) => broker.readInt32()),
    }));
  const configs = flexible
    ? decoder.readCompactArray((input) => {
      const config = { name: input.readCompactString(), value: input.readCompactNullableString() };
      input.readTaggedFields();
      return config;
    })
    : decoder.readArray((input) => ({ name: input.readString(), value: input.readNullableString() }));
  if (flexible) {
    decoder.readTaggedFields();
  }
  return { name, numPartitions, replicationFactor, assignments, configs };
}

export function encodeCreateTopicsResponse(
  apiVersion: number,
  topics: readonly KafkaCreateTopicsResult[],
  throttleTimeMs = 0,
): Uint8Array {
  if (!Number.isInteger(apiVersion) || apiVersion < 2 || apiVersion > 7) {
    throw new KafkaProtocolError(`CreateTopics response version ${apiVersion} is not supported`);
  }
  const flexible = apiVersion >= 5;
  const encoder = new KafkaEncoder().writeInt32(throttleTimeMs);
  if (flexible) {
    encoder.writeCompactArray(topics, (topic, output) => {
      output.writeCompactString(topic.name);
      if (apiVersion >= 7) {
        output.writeRawBytes(topic.topicId ? kafkaUuidBytes(topic.topicId) : Buffer.alloc(16));
      }
      output.writeInt16(topic.errorCode)
        .writeCompactNullableString(topic.errorMessage);
      if (apiVersion >= 5) {
        output.writeInt32(topic.errorCode === 0 ? topic.numPartitions : -1)
          .writeInt16(topic.errorCode === 0 ? topic.replicationFactor : -1)
          .writeCompactNullableArray(topic.configs === undefined ? [] : topic.configs, (config, configOutput) => {
            configOutput.writeCompactString(config.name)
              .writeCompactNullableString(config.value)
              .writeBoolean(config.readOnly)
              .writeInt8(config.configSource)
              .writeBoolean(config.isSensitive)
              .writeTaggedFields();
          });
        const taggedFields = new Map<number, Uint8Array>();
        if (topic.topicConfigErrorCode !== undefined && topic.topicConfigErrorCode !== 0) {
          taggedFields.set(0, new KafkaEncoder().writeInt16(topic.topicConfigErrorCode).toUint8Array());
        }
        output.writeTaggedFields(taggedFields);
      }
    });
    encoder.writeTaggedFields();
    return encoder.toUint8Array();
  }

  encoder.writeArray(topics, (topic, output) => {
    output.writeString(topic.name);
    if (apiVersion >= 7) {
      output.writeRawBytes(topic.topicId ? kafkaUuidBytes(topic.topicId) : Buffer.alloc(16));
    }
    output.writeInt16(topic.errorCode);
    if (apiVersion >= 2) {
      output.writeNullableString(topic.errorMessage);
    }
  });
  return encoder.toUint8Array();
}

function kafkaUuidBytes(value: string): Uint8Array {
  const bytes = Buffer.from(value, 'base64url');
  if (bytes.byteLength !== 16 || bytes.toString('base64url') !== value) {
    throw new KafkaProtocolError('Kafka topic ID must be a 16-byte base64url UUID');
  }
  return bytes;
}

export interface KafkaCreatePartitionsAssignment {
  readonly brokerIds: readonly number[];
}

export interface KafkaCreatePartitionsTopic {
  readonly name: string;
  readonly count: number;
  readonly assignments: readonly KafkaCreatePartitionsAssignment[] | null;
}

export interface KafkaCreatePartitionsRequest {
  readonly topics: readonly KafkaCreatePartitionsTopic[];
  readonly timeoutMs: number;
  readonly validateOnly: boolean;
}

export interface KafkaCreatePartitionsResult {
  readonly name: string;
  readonly errorCode: number;
  readonly errorMessage: string | null;
}

export function decodeCreatePartitionsRequest(apiVersion: number, body: Uint8Array): KafkaCreatePartitionsRequest {
  if (!Number.isInteger(apiVersion) || apiVersion < 0 || apiVersion > 3) {
    throw new KafkaProtocolError(`CreatePartitions request version ${apiVersion} is not supported`);
  }
  const flexible = apiVersion >= 2;
  const decoder = new KafkaDecoder(body);
  const topics = flexible
    ? decoder.readCompactArray((input) => {
      const name = input.readCompactString();
      const count = input.readInt32();
      const assignments = input.readCompactArray((assignment) => {
        const brokerIds = assignment.readCompactArray((broker) => broker.readInt32());
        assignment.readTaggedFields();
        return { brokerIds };
      }, true);
      input.readTaggedFields();
      return { name, count, assignments };
    })
    : decoder.readArray((input) => ({
      name: input.readString(),
      count: input.readInt32(),
      assignments: input.readArray((assignment) => ({
        brokerIds: assignment.readArray((broker) => broker.readInt32()),
      }), true),
    }));
  const timeoutMs = decoder.readInt32();
  const validateOnly = decoder.readBoolean();
  if (flexible) {
    decoder.readTaggedFields();
  }
  decoder.expectEnd(`CreatePartitions v${apiVersion} request`);
  if (timeoutMs < 0) {
    throw new KafkaProtocolError('CreatePartitions timeout must be a non-negative INT32');
  }
  return { topics, timeoutMs, validateOnly };
}

export function encodeCreatePartitionsResponse(
  apiVersion: number,
  topics: readonly KafkaCreatePartitionsResult[],
  throttleTimeMs = 0,
): Uint8Array {
  if (!Number.isInteger(apiVersion) || apiVersion < 0 || apiVersion > 3) {
    throw new KafkaProtocolError(`CreatePartitions response version ${apiVersion} is not supported`);
  }
  const flexible = apiVersion >= 2;
  const encoder = new KafkaEncoder().writeInt32(throttleTimeMs);
  if (flexible) {
    encoder.writeCompactArray(topics, (topic, output) => {
      output.writeCompactString(topic.name)
        .writeInt16(topic.errorCode)
        .writeCompactNullableString(topic.errorMessage)
        .writeTaggedFields();
    }).writeTaggedFields();
  } else {
    encoder.writeArray(topics, (topic, output) => {
      output.writeString(topic.name)
        .writeInt16(topic.errorCode)
        .writeNullableString(topic.errorMessage);
    });
  }
  return encoder.toUint8Array();
}

export interface KafkaDeleteTopicsEntry {
  readonly name: string | null;
  readonly topicId?: string;
}

export interface KafkaDeleteTopicsRequest {
  readonly topics: readonly KafkaDeleteTopicsEntry[];
  readonly timeoutMs: number;
}

export interface KafkaDeleteTopicsResult {
  readonly name: string | null;
  readonly topicId?: string;
  readonly errorCode: number;
  readonly errorMessage: string | null;
}

export function decodeDeleteTopicsRequest(apiVersion: number, body: Uint8Array): KafkaDeleteTopicsRequest {
  if (!Number.isInteger(apiVersion) || apiVersion < 1 || apiVersion > 6) {
    throw new KafkaProtocolError(`DeleteTopics request version ${apiVersion} is not supported`);
  }
  const flexible = apiVersion >= 4;
  const decoder = new KafkaDecoder(body);
  let topics: KafkaDeleteTopicsRequest['topics'];
  if (apiVersion >= 6) {
    topics = decoder.readCompactArray((input) => {
      const name = input.readCompactNullableString();
      const topicId = Buffer.from(input.readRawBytes(16)).toString('base64url');
      input.readTaggedFields();
      return { name, topicId };
    });
  } else if (flexible) {
    topics = decoder.readCompactArray((input) => ({ name: input.readCompactString() }));
  } else {
    topics = decoder.readArray((input) => ({ name: input.readString() }));
  }
  const timeoutMs = decoder.readInt32();
  if (flexible) {
    decoder.readTaggedFields();
  }
  decoder.expectEnd(`DeleteTopics v${apiVersion} request`);
  if (timeoutMs < 0) {
    throw new KafkaProtocolError('DeleteTopics timeout must be a non-negative INT32');
  }
  return { topics, timeoutMs };
}

export function encodeDeleteTopicsResponse(
  apiVersion: number,
  topics: readonly KafkaDeleteTopicsResult[],
  throttleTimeMs = 0,
): Uint8Array {
  if (!Number.isInteger(apiVersion) || apiVersion < 1 || apiVersion > 6) {
    throw new KafkaProtocolError(`DeleteTopics response version ${apiVersion} is not supported`);
  }
  const flexible = apiVersion >= 4;
  const encoder = new KafkaEncoder().writeInt32(throttleTimeMs);
  if (flexible) {
    encoder.writeCompactArray(topics, (topic, output) => {
      if (apiVersion >= 6) {
        output.writeCompactNullableString(topic.name)
          .writeRawBytes(topic.topicId ? kafkaUuidBytes(topic.topicId) : Buffer.alloc(16));
      } else {
        if (topic.name === null) {
          throw new KafkaProtocolError('DeleteTopics response name cannot be null before version 6');
        }
        output.writeCompactString(topic.name);
      }
      output.writeInt16(topic.errorCode);
      if (apiVersion >= 5) {
        output.writeCompactNullableString(topic.errorMessage);
      }
      output.writeTaggedFields();
    }).writeTaggedFields();
  } else {
    encoder.writeArray(topics, (topic, output) => {
      if (topic.name === null) {
        throw new KafkaProtocolError('DeleteTopics response name cannot be null before version 6');
      }
      output.writeString(topic.name).writeInt16(topic.errorCode);
    });
  }
  return encoder.toUint8Array();
}

export interface KafkaDeleteRecordsRequest {
  readonly topics: readonly {
    readonly name: string;
    readonly partitions: readonly { readonly partition: number; readonly offset: bigint }[];
  }[];
  readonly timeoutMs: number;
}

export interface KafkaDeleteRecordsResult {
  readonly name: string;
  readonly partitions: readonly {
    readonly partition: number;
    readonly lowWatermark: bigint;
    readonly errorCode: number;
  }[];
}

export function decodeDeleteRecordsRequest(apiVersion: number, body: Uint8Array): KafkaDeleteRecordsRequest {
  if (!Number.isInteger(apiVersion) || apiVersion < 0 || apiVersion > 2) {
    throw new KafkaProtocolError(`DeleteRecords request version ${apiVersion} is not supported`);
  }
  const flexible = apiVersion >= 2;
  const decoder = new KafkaDecoder(body);
  const topics = flexible
    ? decoder.readCompactArray((input) => {
      const name = input.readCompactString();
      const partitions = input.readCompactArray((partition) => {
        const value = { partition: partition.readInt32(), offset: partition.readInt64() };
        partition.readTaggedFields();
        return value;
      });
      input.readTaggedFields();
      return { name, partitions };
    })
    : decoder.readArray((input) => ({
      name: input.readString(),
      partitions: input.readArray((partition) => ({
        partition: partition.readInt32(),
        offset: partition.readInt64(),
      })),
    }));
  const timeoutMs = decoder.readInt32();
  if (flexible) {
    decoder.readTaggedFields();
  }
  decoder.expectEnd(`DeleteRecords v${apiVersion} request`);
  if (timeoutMs < 0 || topics.some((topic) => !topic.name || topic.partitions.some(({ partition, offset }) =>
    partition < 0 || offset < -1n))) {
    throw new KafkaProtocolError('DeleteRecords request contains invalid topic, partition, offset, or timeout fields');
  }
  return { topics, timeoutMs };
}

export function encodeDeleteRecordsResponse(
  apiVersion: number,
  topics: readonly KafkaDeleteRecordsResult[],
  throttleTimeMs = 0,
): Uint8Array {
  if (!Number.isInteger(apiVersion) || apiVersion < 0 || apiVersion > 2) {
    throw new KafkaProtocolError(`DeleteRecords response version ${apiVersion} is not supported`);
  }
  const flexible = apiVersion >= 2;
  const encoder = new KafkaEncoder().writeInt32(throttleTimeMs);
  if (flexible) {
    encoder.writeCompactArray(topics, (topic, output) => {
      output.writeCompactString(topic.name).writeCompactArray(topic.partitions, (partition, partitionOutput) => {
        partitionOutput.writeInt32(partition.partition)
          .writeInt64(partition.lowWatermark)
          .writeInt16(partition.errorCode)
          .writeTaggedFields();
      }).writeTaggedFields();
    }).writeTaggedFields();
  } else {
    encoder.writeArray(topics, (topic, output) => {
      output.writeString(topic.name).writeArray(topic.partitions, (partition, partitionOutput) => {
        partitionOutput.writeInt32(partition.partition)
          .writeInt64(partition.lowWatermark)
          .writeInt16(partition.errorCode);
      });
    });
  }
  return encoder.toUint8Array();
}

export {
  decodeProduceRequest,
  decodeProduceRequestV3,
  encodeProduceResponse,
  encodeProduceResponseV3,
} from '../protocol/produce.js';
export type {
  KafkaProduceRequest as KafkaProduceRequestV3,
  KafkaProducePartition as KafkaProduceRequestPartition,
  KafkaProduceTopic as KafkaProduceRequestTopic,
} from '../protocol/produce.js';

export {
  decodeListOffsetsRequest,
  decodeListOffsetsRequestV1,
  decodeListOffsetsResponse,
  decodeListOffsetsResponseV1,
  encodeListOffsetsRequest,
  encodeListOffsetsRequestV1,
  encodeListOffsetsResponse,
  encodeListOffsetsResponseV1,
} from '../protocol/list-offsets.js';
export type {
  KafkaListOffsetsRequest,
  KafkaListOffsetsRequestPartition,
  KafkaListOffsetsRequestTopic,
  KafkaListOffsetsResponse,
  KafkaListOffsetsPartitionResponse,
  KafkaListOffsetsTopicResponse,
} from '../protocol/list-offsets.js';

export function decodeFindCoordinatorRequestV0(body: Uint8Array): string {
  const decoder = new KafkaDecoder(body);
  const groupId = decoder.readString();
  decoder.expectEnd('FindCoordinator v0 request');
  return groupId;
}

export interface KafkaJoinGroupRequestV1 {
  readonly groupId: string;
  readonly sessionTimeoutMs: number;
  readonly rebalanceTimeoutMs: number;
  readonly memberId: string;
  readonly protocolType: string;
  readonly protocols: readonly { readonly name: string; readonly metadata: Uint8Array }[];
  readonly clientId?: string;
  readonly clientHost?: string;
}

export function decodeJoinGroupRequestV1(body: Uint8Array): KafkaJoinGroupRequestV1 {
  const decoder = new KafkaDecoder(body);
  const groupId = decoder.readString();
  const sessionTimeoutMs = decoder.readInt32();
  const rebalanceTimeoutMs = decoder.readInt32();
  const memberId = decoder.readString();
  const protocolType = decoder.readString();
  const protocols = decoder.readArray((input) => ({
    name: input.readString(),
    metadata: input.readBytes(),
  }));
  decoder.expectEnd('JoinGroup v1 request');
  if (!protocols || protocols.length === 0) {
    throw new KafkaProtocolError('JoinGroup v1 request has no supported protocols');
  }
  return { groupId, sessionTimeoutMs, rebalanceTimeoutMs, memberId, protocolType, protocols };
}

export function encodeJoinGroupResponseV1(response: {
  readonly errorCode: number;
  readonly generationId: number;
  readonly protocolName: string;
  readonly leader: string;
  readonly memberId: string;
  readonly members: readonly { readonly memberId: string; readonly metadata: Uint8Array }[];
}): Uint8Array {
  return new KafkaEncoder()
    .writeInt16(response.errorCode)
    .writeInt32(response.generationId)
    .writeString(response.protocolName)
    .writeString(response.leader)
    .writeString(response.memberId)
    .writeArray(response.members, (member, output) => {
      output.writeString(member.memberId).writeBytes(member.metadata);
    })
    .toUint8Array();
}

export function decodeSyncGroupRequestV0(body: Uint8Array): {
  readonly groupId: string;
  readonly generationId: number;
  readonly memberId: string;
  readonly assignments: readonly { readonly memberId: string; readonly assignment: Uint8Array }[];
} {
  const decoder = new KafkaDecoder(body);
  const groupId = decoder.readString();
  const generationId = decoder.readInt32();
  const memberId = decoder.readString();
  const assignments = decoder.readArray((input) => ({
    memberId: input.readString(),
    assignment: input.readBytes(),
  }));
  decoder.expectEnd('SyncGroup v0 request');
  return { groupId, generationId, memberId, assignments };
}

export function encodeSyncGroupResponseV0(errorCode: number, assignment: Uint8Array): Uint8Array {
  return new KafkaEncoder().writeInt16(errorCode).writeBytes(assignment).toUint8Array();
}

export function decodeHeartbeatRequestV0(body: Uint8Array): {
  readonly groupId: string;
  readonly generationId: number;
  readonly memberId: string;
} {
  const decoder = new KafkaDecoder(body);
  const request = {
    groupId: decoder.readString(),
    generationId: decoder.readInt32(),
    memberId: decoder.readString(),
  };
  decoder.expectEnd('Heartbeat v0 request');
  return request;
}

export function decodeLeaveGroupRequestV0(body: Uint8Array): {
  readonly groupId: string;
  readonly memberId: string;
} {
  const decoder = new KafkaDecoder(body);
  const request = { groupId: decoder.readString(), memberId: decoder.readString() };
  decoder.expectEnd('LeaveGroup v0 request');
  return request;
}

export {
  decodeOffsetCommitRequest,
  decodeOffsetFetchRequest,
  encodeOffsetCommitResponse,
  encodeOffsetFetchResponse,
} from '../protocol/offset.js';
export type {
  KafkaOffsetCommitRequest,
  KafkaOffsetFetchRequest,
  KafkaOffsetFetchResponseGroup,
} from '../protocol/offset.js';

export function decodeOffsetCommitRequestV2(body: Uint8Array): KafkaOffsetCommitRequest & {
  readonly retentionTimeMs: bigint;
} {
  return decodeOffsetCommitRequestShared(2, body) as KafkaOffsetCommitRequest & { readonly retentionTimeMs: bigint };
}

export function encodeOffsetCommitResponseV2(topics: readonly {
  readonly name: string;
  readonly partitions: readonly { readonly partitionIndex: number; readonly errorCode: number }[];
}[]): Uint8Array {
  return encodeOffsetCommitResponseShared(2, topics);
}

export function decodeOffsetFetchRequestV1(body: Uint8Array): {
  readonly groupId: string;
  readonly topics: readonly { readonly name: string; readonly partitions: readonly number[] }[];
} {
  const request = decodeOffsetFetchRequestShared(1, body);
  if (!request.topics || request.groupId === undefined) {
    throw new KafkaProtocolError('OffsetFetch v1 request has a null topic list');
  }
  if (request.topics.some((topic) => topic.name === null || topic.name === undefined)) {
    throw new KafkaProtocolError('OffsetFetch v1 request contains a topic ID');
  }
  return {
    groupId: request.groupId,
    topics: request.topics.map((topic) => ({ name: topic.name as string, partitions: topic.partitions })),
  };
}

export function encodeOffsetFetchResponseV1(topics: readonly {
  readonly name: string;
  readonly partitions: readonly {
    readonly partitionIndex: number;
    readonly committedOffset: bigint;
    readonly metadata: string | null;
    readonly errorCode: number;
  }[];
}[]): Uint8Array {
  return encodeOffsetFetchResponseShared(1, topics);
}

export function encodeFindCoordinatorResponseV0(broker: {
  readonly nodeId: number;
  readonly host: string;
  readonly port: number;
}, errorCode = 0): Uint8Array {
  return new KafkaEncoder()
    .writeInt16(errorCode)
    .writeInt32(broker.nodeId)
    .writeString(broker.host)
    .writeInt32(broker.port)
    .toUint8Array();
}

export function brokerErrorResponse(errorCode: number): Uint8Array {
  return new KafkaEncoder().writeInt16(errorCode).toUint8Array();
}
