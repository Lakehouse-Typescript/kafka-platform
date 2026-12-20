import { KafkaBrokerError, KafkaProtocolError } from '../errors.js';
import { kafkaPlatformVersion } from '../version.js';
import { rebootstrapRequired } from './error-codes.js';
import { KafkaDecoder, KafkaEncoder } from './codec.js';
import { decodeResponseBody, encodeRequestFrame } from './frame.js';

export const apiVersionsKey = 18;

export interface KafkaApiVersion {
  readonly apiKey: number;
  readonly minVersion: number;
  readonly maxVersion: number;
}

export interface ApiVersionRange {
  readonly minimum: number;
  readonly maximum: number;
}

export interface KafkaSupportedFeature {
  readonly name: string;
  readonly minVersion: number;
  readonly maxVersion: number;
}

export interface KafkaApiVersionsNodeIdentity {
  readonly clusterId: string;
  readonly nodeId: number;
}

export interface KafkaFinalizedFeature {
  readonly name: string;
  readonly maxVersionLevel: number;
  readonly minVersionLevel: number;
}

export interface KafkaApiVersionsResponse {
  readonly errorCode: number;
  readonly versions: readonly KafkaApiVersion[];
  readonly supportedFeatures: readonly KafkaSupportedFeature[];
  readonly finalizedFeaturesEpoch: bigint;
  readonly finalizedFeatures: readonly KafkaFinalizedFeature[];
  readonly zkMigrationReady: boolean;
}

export function encodeApiVersionsRequest(
  correlationId: number,
  clientId: string | null = 'kafka-platform',
): Uint8Array {
  return encodeRequestFrame({
    apiKey: apiVersionsKey,
    apiVersion: 0,
    correlationId,
    clientId,
    headerVersion: 1,
  }, new Uint8Array(0));
}

export function decodeApiVersionsResponse(
  frame: Uint8Array,
  expectedCorrelationId: number,
): readonly KafkaApiVersion[] {
  const body = decodeResponseBody(frame, expectedCorrelationId, 0);
  return decodeApiVersionsBody(body);
}

export function decodeApiVersionsBody(body: Uint8Array): readonly KafkaApiVersion[] {
  const decoder = new KafkaDecoder(body);
  const errorCode = decoder.readInt16();
  const versions = decoder.readArray((input) => ({
    apiKey: input.readInt16(),
    minVersion: input.readInt16(),
    maxVersion: input.readInt16(),
  }), true);
  decoder.expectEnd('ApiVersions response');
  if (errorCode !== 0) {
    throw new KafkaProtocolError(`Kafka ApiVersions request failed with error code ${errorCode}`);
  }
  if (!versions) {
    throw new KafkaProtocolError('ApiVersions response has a null API version list');
  }
  const seen = new Set<number>();
  for (const version of versions) {
    if (version.apiKey < 0 || version.minVersion < 0 || version.maxVersion < version.minVersion) {
      throw new KafkaProtocolError('ApiVersions response contains an invalid API version range');
    }
    if (seen.has(version.apiKey)) {
      throw new KafkaProtocolError(`ApiVersions response repeats API key ${version.apiKey}`);
    }
    seen.add(version.apiKey);
  }
  return versions;
}

export function encodeApiVersionsRequestBodyV3(softwareVersion = kafkaPlatformVersion): Uint8Array {
  return new KafkaEncoder()
    .writeCompactString('kafka-platform')
    .writeCompactString(softwareVersion)
    .writeTaggedFields()
    .toUint8Array();
}

export function encodeApiVersionsRequestBodyV5(identity: KafkaApiVersionsNodeIdentity): Uint8Array {
  if (identity.clusterId.length === 0 || !Number.isSafeInteger(identity.nodeId) || identity.nodeId < 0) {
    throw new KafkaProtocolError('ApiVersions v5 request requires a cluster ID and non-negative node ID');
  }
  return new KafkaEncoder()
    .writeCompactString('kafka-platform')
    .writeCompactString(kafkaPlatformVersion)
    .writeCompactNullableString(identity.clusterId)
    .writeInt32(identity.nodeId)
    .writeTaggedFields()
    .toUint8Array();
}

function readApiVersion(input: KafkaDecoder, flexible: boolean): KafkaApiVersion {
  const version = {
    apiKey: input.readInt16(),
    minVersion: input.readInt16(),
    maxVersion: input.readInt16(),
  };
  if (flexible) {
    input.readTaggedFields();
  }
  return version;
}

function readSupportedFeatures(bytes: Uint8Array): KafkaSupportedFeature[] {
  const decoder = new KafkaDecoder(bytes);
  const features = decoder.readCompactArray((input) => {
    const feature = {
      name: input.readCompactString(),
      minVersion: input.readInt16(),
      maxVersion: input.readInt16(),
    };
    input.readTaggedFields();
    return feature;
  }, true);
  decoder.expectEnd('ApiVersions supported features');
  if (features === null) {
    throw new KafkaProtocolError('ApiVersions response has a null supported feature list');
  }
  return features;
}

function readFinalizedFeatures(bytes: Uint8Array): KafkaFinalizedFeature[] {
  const decoder = new KafkaDecoder(bytes);
  const features = decoder.readCompactArray((input) => {
    const feature = {
      name: input.readCompactString(),
      maxVersionLevel: input.readInt16(),
      minVersionLevel: input.readInt16(),
    };
    input.readTaggedFields();
    return feature;
  }, true);
  decoder.expectEnd('ApiVersions finalized features');
  if (features === null) {
    throw new KafkaProtocolError('ApiVersions response has a null finalized feature list');
  }
  return features;
}

function readFinalizedFeaturesEpoch(bytes: Uint8Array): bigint {
  const decoder = new KafkaDecoder(bytes);
  const epoch = decoder.readInt64();
  decoder.expectEnd('ApiVersions finalized features epoch');
  return epoch;
}

function readMigrationReadiness(bytes: Uint8Array): boolean {
  const decoder = new KafkaDecoder(bytes);
  const ready = decoder.readBoolean();
  decoder.expectEnd('ApiVersions ZooKeeper migration readiness');
  return ready;
}

function validateApiVersionRanges(versions: readonly KafkaApiVersion[]): void {
  for (const version of versions) {
    if (version.apiKey < 0 || version.minVersion < 0 || version.maxVersion < version.minVersion) {
      throw new KafkaProtocolError('ApiVersions response contains an invalid API version range');
    }
  }
}

function validateSupportedFeatureRanges(features: readonly KafkaSupportedFeature[]): void {
  for (const feature of features) {
    if (!feature.name || feature.minVersion < 0 || feature.maxVersion < feature.minVersion) {
      throw new KafkaProtocolError('ApiVersions response contains an invalid supported feature range');
    }
  }
}

function validateFinalizedFeatureRanges(features: readonly KafkaFinalizedFeature[]): void {
  for (const feature of features) {
    if (!feature.name || feature.minVersionLevel < 0 || feature.maxVersionLevel < feature.minVersionLevel) {
      throw new KafkaProtocolError('ApiVersions response contains an invalid finalized feature range');
    }
  }
}

export function decodeApiVersionsResponseBody(
  apiVersion: number,
  body: Uint8Array,
): KafkaApiVersionsResponse {
  if (!Number.isInteger(apiVersion) || apiVersion < 0 || apiVersion > 5) {
    throw new KafkaProtocolError(`ApiVersions response version ${apiVersion} is not supported`);
  }
  const decoder = new KafkaDecoder(body);
  const errorCode = decoder.readInt16();
  const flexible = apiVersion >= 3;
  const versions = apiVersion >= 3
    ? decoder.readCompactArray((input) => readApiVersion(input, flexible), true)
    : decoder.readArray((input) => readApiVersion(input, flexible), true);
  if (versions === null) {
    throw new KafkaProtocolError('ApiVersions response has a null API version list');
  }
  if (apiVersion >= 1) {
    decoder.readInt32();
  }
  let finalizedFeaturesEpoch = -1n;
  let supportedFeatures: KafkaSupportedFeature[] = [];
  let finalizedFeatures: KafkaFinalizedFeature[] = [];
  let zkMigrationReady = false;
  if (flexible) {
    const taggedFields = decoder.readTaggedFields();
    const featureBytes = taggedFields.get(0);
    if (featureBytes) {
      supportedFeatures = readSupportedFeatures(featureBytes);
    }
    const finalizedFeaturesEpochBytes = taggedFields.get(1);
    if (finalizedFeaturesEpochBytes) {
      finalizedFeaturesEpoch = readFinalizedFeaturesEpoch(finalizedFeaturesEpochBytes);
    }
    const finalizedFeatureBytes = taggedFields.get(2);
    if (finalizedFeatureBytes) {
      finalizedFeatures = readFinalizedFeatures(finalizedFeatureBytes);
    }
    const migrationReadyBytes = taggedFields.get(3);
    if (migrationReadyBytes) {
      zkMigrationReady = readMigrationReadiness(migrationReadyBytes);
    }
  }
  decoder.expectEnd(`ApiVersions v${apiVersion} response`);
  if (errorCode !== 0) {
    if (errorCode === rebootstrapRequired) {
      throw new KafkaBrokerError(errorCode, 'Kafka broker requires the client to rebootstrap');
    }
    throw new KafkaProtocolError(`Kafka ApiVersions request failed with error code ${errorCode}`);
  }
  validateApiVersionRanges(versions);
  validateSupportedFeatureRanges(supportedFeatures);
  if (finalizedFeaturesEpoch < -1n) {
    throw new KafkaProtocolError('ApiVersions response contains an invalid finalized features epoch');
  }
  validateFinalizedFeatureRanges(finalizedFeatures);
  return { errorCode, versions, supportedFeatures, finalizedFeaturesEpoch, finalizedFeatures, zkMigrationReady };
}

export function negotiateApiVersion(
  brokerVersions: readonly KafkaApiVersion[],
  apiKey: number,
  clientRange: ApiVersionRange,
): number {
  if (clientRange.minimum < 0 || clientRange.maximum < clientRange.minimum) {
    throw new KafkaProtocolError('Client API version range is invalid');
  }
  const brokerRange = brokerVersions.find((version) => version.apiKey === apiKey);
  if (!brokerRange) {
    throw new KafkaProtocolError(`Kafka broker does not support API key ${apiKey}`);
  }
  const minimum = Math.max(clientRange.minimum, brokerRange.minVersion);
  const maximum = Math.min(clientRange.maximum, brokerRange.maxVersion);
  if (maximum < minimum) {
    throw new KafkaProtocolError(`Kafka API key ${apiKey} has no mutually supported version`);
  }
  return maximum;
}
