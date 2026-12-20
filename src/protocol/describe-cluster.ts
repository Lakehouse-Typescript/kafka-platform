import { KafkaProtocolError } from '../errors.js';
import { KafkaDecoder, KafkaEncoder } from './codec.js';

export const describeClusterApiKey = 60;
export const describeClusterMinVersion = 0;
export const describeClusterMaxVersion = 2;
export const describeClusterBrokerEndpoint = 1;
export const describeClusterControllerEndpoint = 2;
export const describeClusterAuthorizedOperationsOmitted = -0x8000_0000;

export interface KafkaDescribeClusterRequest {
  readonly includeClusterAuthorizedOperations?: boolean;
  readonly endpointType?: number;
  readonly includeFencedBrokers?: boolean;
}

export interface KafkaDescribeClusterBroker {
  readonly brokerId: number;
  readonly host: string;
  readonly port: number;
  readonly rack?: string | null;
  readonly isFenced?: boolean;
}

export interface KafkaDescribeClusterResponse {
  readonly throttleTimeMs: number;
  readonly errorCode: number;
  readonly errorMessage: string | null;
  readonly endpointType?: number;
  readonly clusterId: string;
  readonly controllerId: number;
  readonly brokers: readonly KafkaDescribeClusterBroker[];
  readonly clusterAuthorizedOperations: number;
}

function assertVersion(apiVersion: number): void {
  if (!Number.isInteger(apiVersion) || apiVersion < describeClusterMinVersion ||
    apiVersion > describeClusterMaxVersion) {
    throw new KafkaProtocolError(`DescribeCluster API version ${apiVersion} is not supported`);
  }
}

function validateInt8(value: number, label: string): void {
  if (!Number.isInteger(value) || value < -0x80 || value > 0x7f) {
    throw new KafkaProtocolError(`${label} must be an INT8`);
  }
}

export function encodeDescribeClusterRequest(
  apiVersion: number,
  request: KafkaDescribeClusterRequest = {},
): Uint8Array {
  assertVersion(apiVersion);
  const endpointType = request.endpointType ?? describeClusterBrokerEndpoint;
  if (apiVersion >= 1) {
    validateInt8(endpointType, 'DescribeCluster endpoint type');
  }
  const encoder = new KafkaEncoder()
    .writeBoolean(request.includeClusterAuthorizedOperations ?? false);
  if (apiVersion >= 1) {
    encoder.writeInt8(endpointType);
  }
  if (apiVersion >= 2) {
    encoder.writeBoolean(request.includeFencedBrokers ?? false);
  }
  encoder.writeTaggedFields();
  return encoder.toUint8Array();
}

export function decodeDescribeClusterRequest(
  apiVersion: number,
  body: Uint8Array,
): KafkaDescribeClusterRequest & { readonly includeClusterAuthorizedOperations: boolean } {
  assertVersion(apiVersion);
  const decoder = new KafkaDecoder(body);
  const includeClusterAuthorizedOperations = decoder.readBoolean();
  const endpointType = apiVersion >= 1 ? decoder.readInt8() : describeClusterBrokerEndpoint;
  const includeFencedBrokers = apiVersion >= 2 ? decoder.readBoolean() : false;
  decoder.readTaggedFields();
  decoder.expectEnd(`DescribeCluster v${apiVersion} request`);
  return { includeClusterAuthorizedOperations, endpointType, includeFencedBrokers };
}

export function encodeDescribeClusterResponse(
  apiVersion: number,
  response: KafkaDescribeClusterResponse,
): Uint8Array {
  assertVersion(apiVersion);
  const encoder = new KafkaEncoder()
    .writeInt32(response.throttleTimeMs)
    .writeInt16(response.errorCode)
    .writeCompactNullableString(response.errorMessage);
  if (apiVersion >= 1) {
    const endpointType = response.endpointType ?? describeClusterBrokerEndpoint;
    validateInt8(endpointType, 'DescribeCluster response endpoint type');
    encoder.writeInt8(endpointType);
  }
  encoder.writeCompactString(response.clusterId)
    .writeInt32(response.controllerId)
    .writeCompactArray(response.brokers, (broker, output) => {
      output.writeInt32(broker.brokerId)
        .writeCompactString(broker.host)
        .writeInt32(broker.port)
        .writeCompactNullableString(broker.rack ?? null);
      if (apiVersion >= 2) {
        output.writeBoolean(broker.isFenced ?? false);
      }
      output.writeTaggedFields();
    })
    .writeInt32(response.clusterAuthorizedOperations)
    .writeTaggedFields();
  return encoder.toUint8Array();
}

export function decodeDescribeClusterResponse(
  apiVersion: number,
  body: Uint8Array,
): KafkaDescribeClusterResponse {
  assertVersion(apiVersion);
  const decoder = new KafkaDecoder(body);
  const throttleTimeMs = decoder.readInt32();
  const errorCode = decoder.readInt16();
  const errorMessage = decoder.readCompactNullableString();
  const endpointType = apiVersion >= 1 ? decoder.readInt8() : undefined;
  const clusterId = decoder.readCompactString();
  const controllerId = decoder.readInt32();
  const brokers = decoder.readCompactArray((input) => {
    const brokerId = input.readInt32();
    const host = input.readCompactString();
    const port = input.readInt32();
    const rack = input.readCompactNullableString();
    const isFenced = apiVersion >= 2 ? input.readBoolean() : undefined;
    input.readTaggedFields();
    return {
      brokerId,
      host,
      port,
      rack,
      ...(isFenced === undefined ? {} : { isFenced }),
    };
  }, true);
  const clusterAuthorizedOperations = decoder.readInt32();
  decoder.readTaggedFields();
  decoder.expectEnd(`DescribeCluster v${apiVersion} response`);
  if (brokers === null) {
    throw new KafkaProtocolError('DescribeCluster response has a null broker list');
  }
  return {
    throttleTimeMs,
    errorCode,
    errorMessage,
    ...(endpointType === undefined ? {} : { endpointType }),
    clusterId,
    controllerId,
    brokers,
    clusterAuthorizedOperations,
  };
}
