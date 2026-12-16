import assert from 'node:assert/strict';
import test from 'node:test';
import { KafkaProtocolError } from '../../dist/errors.js';
import { kafkaPlatformVersion } from '../../dist/version.js';
import { KafkaDecoder, KafkaEncoder } from '../../dist/protocol/codec.js';
import {
  decodeApiVersionsBody,
  decodeApiVersionsResponse,
  decodeApiVersionsResponseBody,
  encodeApiVersionsRequest,
  encodeApiVersionsRequestBodyV3,
  negotiateApiVersion,
} from '../../dist/protocol/api-versions.js';

function apiVersionsBody(version, overrides = {}) {
  const versions = overrides.versions ?? [{ apiKey: 3, minVersion: 0, maxVersion: 13 }];
  const encoder = new KafkaEncoder().writeInt16(overrides.errorCode ?? 0);
  if (version >= 3) {
    encoder.writeCompactArray(versions, (value, output) => {
      output.writeInt16(value.apiKey).writeInt16(value.minVersion).writeInt16(value.maxVersion)
        .writeTaggedFields();
    });
  } else {
    encoder.writeArray(versions, (value, output) => {
      output.writeInt16(value.apiKey).writeInt16(value.minVersion).writeInt16(value.maxVersion);
    });
  }
  if (version >= 1) {encoder.writeInt32(overrides.throttleTimeMs ?? 4);}
  if (version >= 3) {
    const tags = new Map();
    if (overrides.supportedFeatures !== undefined) {
      tags.set(0, overrides.supportedFeatures === null
        ? Uint8Array.of(0)
        : new KafkaEncoder().writeCompactArray(overrides.supportedFeatures, (feature, output) => {
          output.writeCompactString(feature.name)
            .writeInt16(feature.minVersion)
            .writeInt16(feature.maxVersion)
            .writeTaggedFields();
        }).toUint8Array());
    }
    if (overrides.finalizedFeaturesEpoch !== undefined) {
      tags.set(1, new KafkaEncoder().writeInt64(overrides.finalizedFeaturesEpoch).toUint8Array());
    }
    if (overrides.finalizedFeatures !== undefined) {
      tags.set(2, overrides.finalizedFeatures === null
        ? Uint8Array.of(0)
        : new KafkaEncoder().writeCompactArray(overrides.finalizedFeatures, (feature, output) => {
          output.writeCompactString(feature.name)
            .writeInt16(feature.maxVersionLevel)
            .writeInt16(feature.minVersionLevel)
            .writeTaggedFields();
        }).toUint8Array());
    }
    if (overrides.zkMigrationReady !== undefined) {
      tags.set(3, new KafkaEncoder().writeBoolean(overrides.zkMigrationReady).toUint8Array());
    }
    encoder.writeTaggedFields(tags);
  }
  return encoder.toUint8Array();
}

test('ApiVersions v0 request matches the Kafka request envelope', () => {
  assert.equal(
    Buffer.from(encodeApiVersionsRequest(0x10203040)).toString('hex'),
    '000000180012000010203040000e6b61666b612d706c6174666f726d',
  );
  assert.ok(encodeApiVersionsRequest(1, null).byteLength > 0);
  const requestBody = new KafkaDecoder(encodeApiVersionsRequestBodyV3());
  assert.equal(requestBody.readCompactString(), 'kafka-platform');
  assert.equal(requestBody.readCompactString(), kafkaPlatformVersion);
  requestBody.readTaggedFields();
  requestBody.expectEnd('ApiVersions v3 request');
});

test('ApiVersions v0 response returns the broker-supported API ranges', () => {
  const body = new KafkaEncoder()
    .writeInt32(0x10203040)
    .writeInt16(0)
    .writeArray([
      { apiKey: 0, minVersion: 0, maxVersion: 11 },
      { apiKey: 3, minVersion: 0, maxVersion: 13 },
    ], (value, output) => {
      output.writeInt16(value.apiKey).writeInt16(value.minVersion).writeInt16(value.maxVersion);
    })
    .toUint8Array();
  const response = decodeApiVersionsResponse(body, 0x10203040);

  assert.deepEqual(response, [
    { apiKey: 0, minVersion: 0, maxVersion: 11 },
    { apiKey: 3, minVersion: 0, maxVersion: 13 },
  ]);
});

test('ApiVersions checks correlation IDs and broker errors', () => {
  const mismatched = new KafkaEncoder()
    .writeInt32(7)
    .writeInt16(0)
    .writeArray([], () => {})
    .toUint8Array();
  assert.throws(() => decodeApiVersionsResponse(mismatched, 8), KafkaProtocolError);

  const failed = new KafkaEncoder()
    .writeInt32(8)
    .writeInt16(35)
    .writeArray([], () => {})
    .toUint8Array();
  assert.throws(() => decodeApiVersionsResponse(failed, 8), /error code 35/u);
});

test('ApiVersions response body decoders handle classic and flexible feature fields', () => {
  const expectedRange = [{ apiKey: 3, minVersion: 0, maxVersion: 13 }];
  assert.deepEqual(decodeApiVersionsBody(apiVersionsBody(0)), expectedRange);
  assert.deepEqual(decodeApiVersionsResponseBody(0, apiVersionsBody(0)), {
    errorCode: 0,
    versions: expectedRange,
    supportedFeatures: [],
    finalizedFeaturesEpoch: -1n,
    finalizedFeatures: [],
    zkMigrationReady: false,
  });
  for (const version of [1, 2]) {
    const result = decodeApiVersionsResponseBody(version, apiVersionsBody(version));
    assert.equal(result.versions[0]?.apiKey, 3);
    assert.deepEqual(result.supportedFeatures, []);
    assert.equal(result.finalizedFeaturesEpoch, -1n);
    assert.equal(result.zkMigrationReady, false);
  }

  const featureOptions = {
    supportedFeatures: [{ name: 'metadata.version', minVersion: 1, maxVersion: 4 }],
    finalizedFeaturesEpoch: 12n,
    finalizedFeatures: [{ name: 'metadata.version', maxVersionLevel: 4, minVersionLevel: 3 }],
    zkMigrationReady: true,
  };
  for (const version of [3, 4, 5]) {
    assert.deepEqual(decodeApiVersionsResponseBody(version, apiVersionsBody(version, featureOptions)), {
      errorCode: 0,
      versions: expectedRange,
      supportedFeatures: featureOptions.supportedFeatures,
      finalizedFeaturesEpoch: 12n,
      finalizedFeatures: featureOptions.finalizedFeatures,
      zkMigrationReady: true,
    });
  }
});

test('ApiVersions validation rejects unsupported versions, bad ranges, duplicate keys, and malformed tags', () => {
  assert.throws(() => decodeApiVersionsResponseBody(6, new Uint8Array()), /not supported/);
  assert.throws(() => decodeApiVersionsResponseBody(0, apiVersionsBody(0, { errorCode: 35 })), /error code 35/);
  assert.throws(() => decodeApiVersionsBody(apiVersionsBody(0, { errorCode: 35 })), /error code 35/);
  assert.throws(() => decodeApiVersionsBody(apiVersionsBody(0, {
    versions: [{ apiKey: -1, minVersion: 0, maxVersion: 1 }],
  })), /invalid API version range/);
  assert.throws(() => decodeApiVersionsBody(apiVersionsBody(0, {
    versions: [{ apiKey: 1, minVersion: 2, maxVersion: 1 }],
  })), /invalid API version range/);
  assert.throws(() => decodeApiVersionsBody(apiVersionsBody(0, {
    versions: [
      { apiKey: 1, minVersion: 0, maxVersion: 1 },
      { apiKey: 1, minVersion: 0, maxVersion: 1 },
    ],
  })), /repeats API key/);
  assert.deepEqual(decodeApiVersionsBody(apiVersionsBody(0, { versions: [] })), []);
  assert.throws(() => decodeApiVersionsResponseBody(3, Uint8Array.of(0, 0, 0)), /COMPACT_ARRAY cannot be null/);
  assert.throws(() => decodeApiVersionsResponseBody(3, apiVersionsBody(3, {
    versions: [{ apiKey: 1, minVersion: 0, maxVersion: -1 }],
  })), /invalid API version range/);
  assert.throws(() => decodeApiVersionsResponseBody(3, apiVersionsBody(3, {
    supportedFeatures: [{ name: '', minVersion: 0, maxVersion: 1 }],
  })), /invalid supported feature range/);
  assert.throws(() => decodeApiVersionsResponseBody(3, apiVersionsBody(3, {
    supportedFeatures: [{ name: 'feature', minVersion: 2, maxVersion: 1 }],
  })), /invalid supported feature range/);
  assert.throws(() => decodeApiVersionsResponseBody(3, apiVersionsBody(3, {
    supportedFeatures: null,
  })), /COMPACT_ARRAY cannot be null/);
  assert.throws(() => decodeApiVersionsResponseBody(3, apiVersionsBody(3, {
    finalizedFeaturesEpoch: -2n,
  })), /invalid finalized features epoch/);
  assert.throws(() => decodeApiVersionsResponseBody(3, apiVersionsBody(3, {
    finalizedFeatures: [{ name: '', maxVersionLevel: 1, minVersionLevel: 0 }],
  })), /invalid finalized feature range/);
  assert.throws(() => decodeApiVersionsResponseBody(3, apiVersionsBody(3, {
    finalizedFeatures: [{ name: 'feature', maxVersionLevel: 1, minVersionLevel: 2 }],
  })), /invalid finalized feature range/);
  assert.throws(() => decodeApiVersionsResponseBody(3, apiVersionsBody(3, {
    finalizedFeatures: null,
  })), /COMPACT_ARRAY cannot be null/);
  assert.throws(() => decodeApiVersionsResponseBody(3, apiVersionsBody(3, {
    zkMigrationReady: true,
  }).subarray(0, -1)), KafkaProtocolError);
});

test('API version negotiation chooses the highest shared version', () => {
  const broker = [
    { apiKey: 3, minVersion: 0, maxVersion: 13 },
  ];
  assert.equal(negotiateApiVersion(broker, 3, { minimum: 4, maximum: 12 }), 12);
  assert.throws(
    () => negotiateApiVersion(broker, 3, { minimum: 14, maximum: 15 }),
    KafkaProtocolError,
  );
  assert.throws(
    () => negotiateApiVersion(broker, 18, { minimum: 0, maximum: 5 }),
    KafkaProtocolError,
  );
  assert.throws(() => negotiateApiVersion(broker, 3, { minimum: -1, maximum: 3 }), /range is invalid/);
});
