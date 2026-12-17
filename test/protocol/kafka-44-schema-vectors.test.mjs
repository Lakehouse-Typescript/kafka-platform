import assert from 'node:assert/strict';
import { readFile } from 'node:fs/promises';
import test from 'node:test';
import {
  brokerApiVersions,
  controllerApiVersions,
  decodeApiVersionsRequest,
  decodeCreatePartitionsRequest,
  decodeCreateTopicsRequest,
  decodeDeleteRecordsRequest,
  decodeDeleteTopicsRequest,
  encodeApiVersionsResponse,
  encodeCreatePartitionsResponse,
  encodeCreateTopicsResponse,
  encodeDeleteRecordsResponse,
  encodeDeleteTopicsResponse,
  encodeMetadataResponse,
} from '../../dist/broker/protocol.js';
import { decodeApiVersionsResponseBody } from '../../dist/protocol/api-versions.js';
import { KafkaDecoder } from '../../dist/protocol/codec.js';
import { produceApiVersion } from '../../dist/protocol/produce.js';
import { kafka44Codecs } from './kafka-44-codecs.mjs';

const readFixture = async (name) => JSON.parse(await readFile(new URL('../fixtures/' + name, import.meta.url), 'utf8'));
const reference = await readFixture('kafka-4.4.0-schema-vectors.json');
const schemas = await readFixture('kafka-4.4.0-api-schemas.json');
const apiNames = new Map(schemas.apiSchemas.map(({ apiKey, name }) => [apiKey, name]));
const modules = new Map();
const topicId = 'AQEBAQEBAQEBAQEBAQEBAQ';
const brokerRequests = {
  ApiVersions: decodeApiVersionsRequest,
  CreateTopics: decodeCreateTopicsRequest,
  DeleteTopics: decodeDeleteTopicsRequest,
  DeleteRecords: decodeDeleteRecordsRequest,
  CreatePartitions: decodeCreatePartitionsRequest,
};
const brokerResponses = {
  CreateTopics: encodeCreateTopicsResponse,
  DeleteTopics: encodeDeleteTopicsResponse,
  DeleteRecords: encodeDeleteRecordsResponse,
  CreatePartitions: encodeCreatePartitionsResponse,
};

function expectedBrokerRequest(api, version) {
  switch (api) {
    case 'ApiVersions':
      return {
        clusterId: version >= 5 ? 'cluster-id' : null,
        nodeId: version >= 5 ? 7 : -1,
        valid: true,
        clientSoftwareName: version >= 3 ? 'client-software-name' : null,
        clientSoftwareVersion: version >= 3 ? 'client-software-version' : null,
      };
    case 'CreateTopics':
      return {
        topics: [{
          name: 'name', numPartitions: 7, replicationFactor: 1,
          assignments: [{ partitionIndex: 7, brokerIds: [7] }],
          configs: [{ name: 'name', value: 'value' }],
        }],
        timeoutMs: 7,
        validateOnly: true,
      };
    case 'DeleteTopics':
      return { topics: [version >= 6 ? { name: 'name', topicId } : { name: 'topic-names' }], timeoutMs: 7 };
    case 'DeleteRecords':
      return { topics: [{ name: 'name', partitions: [{ partition: 7, offset: 7n }] }], timeoutMs: 7 };
    case 'CreatePartitions':
      return {
        topics: [{ name: 'name', count: 7, assignments: [{ brokerIds: [7] }] }],
        timeoutMs: 7, validateOnly: true,
      };
    default:
      throw new Error('Unknown broker request ' + api);
  }
}

function expectedBrokerResult(api) {
  switch (api) {
    case 'CreateTopics':
      return [{
        name: 'name', topicId, errorCode: 0, errorMessage: 'error-message',
        topicConfigErrorCode: 1, numPartitions: 7, replicationFactor: 1,
        configs: [{ name: 'name', value: 'value', readOnly: true, configSource: 1, isSensitive: true }],
      }];
    case 'DeleteTopics':
      return [{ name: 'name', topicId, errorCode: 0, errorMessage: 'error-message' }];
    case 'DeleteRecords':
      return [{ name: 'name', partitions: [{ partition: 7, lowWatermark: 7n, errorCode: 0 }] }];
    case 'CreatePartitions':
      return [{ name: 'name', errorCode: 0, errorMessage: 'error-message' }];
    default:
      throw new Error('Unknown broker result ' + api);
  }
}

function apiVersionsThrottle(version, body) {
  const decoder = new KafkaDecoder(body);
  decoder.readInt16();
  const readVersion = (input) => {
    input.readInt16();
    input.readInt16();
    input.readInt16();
    if (version >= 3) {
      input.readTaggedFields();
    }
  };
  if (version >= 3) {
    decoder.readCompactArray(readVersion);
  } else {
    decoder.readArray(readVersion);
  }
  return version >= 1 ? decoder.readInt32() : 0;
}

async function getModule(path) {
  if (!modules.has(path)) {
    modules.set(path, import(new URL('../../dist/' + path + '.js', import.meta.url)));
  }
  return modules.get(path);
}

function decode(codec, mode, version, body) {
  switch (mode) {
    case 'version': return codec(version, body);
    case 'last': return codec(body, version);
    case 'body': return codec(body);
    default: throw new Error('Unknown decoder mode ' + mode);
  }
}

function encode(api, direction, codec, mode, version, value) {
  if (direction === 'request' && api === 'Metadata') {
    return codec(version, value.topics, value.allowAutoTopicCreation,
      value.includeClusterAuthorizedOperations, value.includeTopicAuthorizedOperations);
  }
  if (direction === 'response') {
    switch (api) {
      case 'Metadata':
        return encodeMetadataResponse(version, value.brokers, value.topics.map((topic) => ({
          ...topic,
          partitions: topic.partitions.map((partition) => ({
            ...partition, partition: partition.partitionIndex, isr: partition.inSyncReplicas,
          })),
        })), value.controllerId ?? -1, value.clusterId ?? null,
        value.clusterAuthorizedOperations, value.throttleTimeMs, value.errorCode);
      case 'Fetch': return codec(version, value.topics, value);
      case 'OffsetCommit': return codec(version, value.topics, value.throttleTimeMs);
      case 'OffsetFetch': return codec(version, value.topics, value.errorCode, value.throttleTimeMs, value.groups);
      case 'DescribeGroups': return codec(version, value.groups, value.throttleTimeMs);
      case 'ListGroups': return codec(version, value.errorCode, value.groups, value.throttleTimeMs);
      case 'DeleteGroups': return codec(version, value.results, value.throttleTimeMs);
      case 'AddPartitionsToTxn':
        return codec(version, version >= 4 ? value.transactions : value.topics, value.throttleTimeMs, value.errorCode);
      case 'AddOffsetsToTxn': return codec(version, value.errorCode, value.throttleTimeMs);
      case 'EndTxn':
        return codec(version, value.errorCode, value.throttleTimeMs, value.producerId, value.producerEpoch);
      case 'TxnOffsetCommit': return codec(version, value.topics, value.throttleTimeMs);
      default: break;
    }
  }
  if (mode === 'version') {
    return codec(version, value);
  }
  if (mode === 'body') {
    return codec(value);
  }
  throw new Error('Unknown encoder mode ' + mode);
}

async function checkVector(api, version, direction, hex) {
  const body = Buffer.from(hex, 'hex');
  if (direction === 'request' && Object.hasOwn(brokerRequests, api)) {
    assert.deepEqual(brokerRequests[api](version, body), expectedBrokerRequest(api, version));
    return;
  }
  if (direction === 'response' && api === 'ApiVersions') {
    const value = decodeApiVersionsResponseBody(version, body);
    const actual = encodeApiVersionsResponse(version, value.errorCode, value.versions, value, apiVersionsThrottle(version, body));
    assert.deepEqual(Buffer.from(actual), body);
    return;
  }
  if (direction === 'response' && Object.hasOwn(brokerResponses, api)) {
    const actual = brokerResponses[api](version, expectedBrokerResult(api), 7);
    assert.deepEqual(Buffer.from(actual), body);
    return;
  }
  const key = api + ' ' + direction;
  const binding = kafka44Codecs[key + ' v' + version] ?? kafka44Codecs[key];
  assert.ok(binding, 'Missing codec binding for ' + key);
  const [decodePath, decodeName, decodeMode, encodePath, encodeName, encodeMode] = binding;
  const decoder = (await getModule(decodePath))[decodeName];
  const encoder = (await getModule(encodePath))[encodeName];
  assert.equal(typeof decoder, 'function', decodeName);
  assert.equal(typeof encoder, 'function', encodeName);
  const value = decode(decoder, decodeMode, version, body);
  const actual = encode(api, direction, encoder, encodeMode, version, value);
  assert.deepEqual(Buffer.from(actual), body);
}

test('Kafka 4.4 schema vectors cover every advertised API version', () => {
  assert.equal(reference.revision, schemas.revision);
  const expected = new Set();
  for (const { apiKey, minVersion, maxVersion } of [...brokerApiVersions, ...controllerApiVersions]) {
    // Produce advertises legacy versions for librdkafka negotiation.
    const minimum = apiKey === 0 ? Math.max(minVersion, produceApiVersion) : minVersion;
    for (let version = minimum; version <= maxVersion; version++) {
      for (const direction of ['request', 'response']) {
        expected.add([apiKey, version, direction].join(':'));
      }
    }
  }
  const actual = new Set();
  for (const [apiKey, version, direction, hex] of reference.vectors) {
    const key = [apiKey, version, direction].join(':');
    assert.ok(apiNames.has(apiKey), 'Unknown API key ' + apiKey);
    assert.match(hex, /^(?:[0-9a-f]{2})*$/u);
    assert.ok(!actual.has(key), 'Duplicate vector ' + key);
    actual.add(key);
  }
  assert.deepEqual(actual, expected);
});

const vectorsByApi = new Map();
for (const [apiKey, version, direction, hex] of reference.vectors) {
  const api = apiNames.get(apiKey);
  const vectors = vectorsByApi.get(api) ?? [];
  vectors.push([version, direction, hex]);
  vectorsByApi.set(api, vectors);
}
for (const [api, vectors] of vectorsByApi) {
  test('Kafka 4.4 ' + api + ' schema vectors', async () => {
    for (const [version, direction, hex] of vectors) {
      try {
        await checkVector(api, version, direction, hex);
      } catch (cause) {
        throw new Error(api + ' v' + version + ' ' + direction, { cause });
      }
    }
  });
}
