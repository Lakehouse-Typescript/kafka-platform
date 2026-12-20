import { KafkaProtocolError } from '../errors.js';
import { KafkaDecoder, KafkaEncoder } from './codec.js';

export const updateFeaturesApiKey = 57;
export const updateFeaturesMinVersion = 0;
export const updateFeaturesMaxVersion = 2;

export interface KafkaFeatureUpdate {
  readonly feature: string;
  readonly maxVersionLevel: number;
  readonly allowDowngrade?: boolean;
  readonly upgradeType?: number;
}

export interface KafkaUpdateFeaturesRequest {
  readonly timeoutMs: number;
  readonly featureUpdates: readonly KafkaFeatureUpdate[];
  readonly validateOnly: boolean;
}

export interface KafkaUpdateFeaturesOptions {
  readonly timeoutMs?: number;
  readonly featureUpdates: readonly KafkaFeatureUpdate[];
  readonly validateOnly?: boolean;
}

export interface KafkaUpdateFeatureResult {
  readonly feature: string;
  readonly errorCode: number;
  readonly errorMessage: string | null;
}

export interface KafkaUpdateFeaturesResponse {
  readonly throttleTimeMs: number;
  readonly errorCode: number;
  readonly errorMessage: string | null;
  readonly results: readonly KafkaUpdateFeatureResult[];
}

function validateApiVersion(apiVersion: number): void {
  if (!Number.isInteger(apiVersion) || apiVersion < updateFeaturesMinVersion ||
    apiVersion > updateFeaturesMaxVersion) {
    throw new KafkaProtocolError(`UpdateFeatures API version ${apiVersion} is not supported`);
  }
}

export function encodeUpdateFeaturesRequest(
  apiVersion: number,
  request: KafkaUpdateFeaturesRequest,
): Uint8Array {
  validateApiVersion(apiVersion);
  if (!Number.isSafeInteger(request.timeoutMs) || request.timeoutMs < 0 ||
    request.timeoutMs > 0x7fff_ffff || !Array.isArray(request.featureUpdates)) {
    throw new KafkaProtocolError('UpdateFeatures request has invalid timeout or feature updates');
  }
  const encoder = new KafkaEncoder()
    .writeInt32(request.timeoutMs)
    .writeCompactArray(request.featureUpdates, (feature, output) => {
      if (feature.feature.length === 0 || !Number.isInteger(feature.maxVersionLevel) ||
        feature.maxVersionLevel < -0x8000 || feature.maxVersionLevel > 0x7fff) {
        throw new KafkaProtocolError('UpdateFeatures request contains an invalid feature update');
      }
      output.writeCompactString(feature.feature).writeInt16(feature.maxVersionLevel);
      if (apiVersion === 0) {
        output.writeBoolean(feature.allowDowngrade ?? false);
      } else {
        const upgradeType = feature.upgradeType ?? 1;
        if (!Number.isInteger(upgradeType) || upgradeType < -0x80 || upgradeType > 0x7f) {
          throw new KafkaProtocolError('UpdateFeatures request contains an invalid upgrade type');
        }
        output.writeInt8(upgradeType);
      }
      output.writeTaggedFields();
    });
  if (apiVersion >= 1) {
    encoder.writeBoolean(request.validateOnly);
  }
  return encoder.writeTaggedFields().toUint8Array();
}

export function decodeUpdateFeaturesRequest(
  apiVersion: number,
  body: Uint8Array,
): KafkaUpdateFeaturesRequest {
  validateApiVersion(apiVersion);
  const decoder = new KafkaDecoder(body);
  const timeoutMs = decoder.readInt32();
  const featureUpdates = decoder.readCompactArray((input) => {
    const feature = input.readCompactString();
    const maxVersionLevel = input.readInt16();
    const downgradeOrUpgrade = apiVersion === 0
      ? { allowDowngrade: input.readBoolean() }
      : { upgradeType: input.readInt8() };
    input.readTaggedFields();
    return { feature, maxVersionLevel, ...downgradeOrUpgrade };
  }, true);
  const validateOnly = apiVersion >= 1 ? decoder.readBoolean() : false;
  decoder.readTaggedFields();
  decoder.expectEnd(`UpdateFeatures v${apiVersion} request`);
  if (timeoutMs < 0 || featureUpdates === null) {
    throw new KafkaProtocolError('UpdateFeatures request has invalid timeout or feature updates');
  }
  return { timeoutMs, featureUpdates, validateOnly };
}

export function encodeUpdateFeaturesResponse(
  apiVersion: number,
  response: KafkaUpdateFeaturesResponse,
): Uint8Array {
  validateApiVersion(apiVersion);
  const encoder = new KafkaEncoder()
    .writeInt32(response.throttleTimeMs)
    .writeInt16(response.errorCode)
    .writeCompactNullableString(response.errorMessage);
  if (apiVersion <= 1) {
    encoder.writeCompactArray(response.results, (result, output) => {
      output.writeCompactString(result.feature)
        .writeInt16(result.errorCode)
        .writeCompactNullableString(result.errorMessage)
        .writeTaggedFields();
    });
  }
  return encoder.writeTaggedFields().toUint8Array();
}

export function decodeUpdateFeaturesResponse(
  apiVersion: number,
  body: Uint8Array,
): KafkaUpdateFeaturesResponse {
  validateApiVersion(apiVersion);
  const decoder = new KafkaDecoder(body);
  const throttleTimeMs = decoder.readInt32();
  const errorCode = decoder.readInt16();
  const errorMessage = decoder.readCompactNullableString();
  const results = apiVersion <= 1
    ? decoder.readCompactArray((input) => {
      const result = {
        feature: input.readCompactString(),
        errorCode: input.readInt16(),
        errorMessage: input.readCompactNullableString(),
      };
      input.readTaggedFields();
      return result;
    }, true)
    : [];
  decoder.readTaggedFields();
  decoder.expectEnd(`UpdateFeatures v${apiVersion} response`);
  if (results === null || throttleTimeMs < 0) {
    throw new KafkaProtocolError('UpdateFeatures response has invalid throttle time or results');
  }
  return { throttleTimeMs, errorCode, errorMessage, results };
}
