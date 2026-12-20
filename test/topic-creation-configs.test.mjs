import assert from 'node:assert/strict';
import test from 'node:test';
import { kafkaAclOperations, kafkaAclResourceTypes } from '../dist/broker/acl-authorizer.js';
import { KafkaTopicAdminResponseHandler } from '../dist/broker/topic-admin-response-handler.js';
import { KafkaDecoder, KafkaEncoder } from '../dist/protocol/codec.js';

const topicId = 'AQEBAQEBAQEBAQEBAQEBAQ';

function createTopicsRequest(validateOnly) {
  return new KafkaEncoder()
    .writeCompactArray(['orders'], (name, topic) => {
      topic.writeCompactString(name).writeInt32(2).writeInt16(1)
        .writeCompactArray([], () => undefined)
        .writeCompactArray([{ name: 'retention.ms', value: '123' }], (config, output) => {
          output.writeCompactString(config.name).writeCompactNullableString(config.value).writeTaggedFields();
        })
        .writeTaggedFields();
    })
    .writeInt32(1000).writeBoolean(validateOnly).writeTaggedFields().toUint8Array();
}

function readCreateTopicsResponse(body, version) {
  const decoder = new KafkaDecoder(body);
  const throttleTimeMs = decoder.readInt32();
  const topics = decoder.readCompactArray((topic) => {
    const name = topic.readCompactString();
    const id = version >= 7 ? Buffer.from(topic.readRawBytes(16)).toString('base64url') : undefined;
    const errorCode = topic.readInt16();
    const errorMessage = topic.readCompactNullableString();
    const numPartitions = topic.readInt32();
    const replicationFactor = topic.readInt16();
    const configs = topic.readCompactArray((config) => {
      const value = {
        name: config.readCompactString(), value: config.readCompactNullableString(),
        readOnly: config.readBoolean(), configSource: config.readInt8(), isSensitive: config.readBoolean(),
      };
      config.readTaggedFields();
      return value;
    }, true);
    const tags = topic.readTaggedFields();
    const configError = tags.get(0);
    return {
      name, id, errorCode, errorMessage, numPartitions, replicationFactor, configs,
      configError: configError === undefined ? 0 : new KafkaDecoder(configError).readInt16(),
    };
  });
  decoder.readTaggedFields();
  decoder.expectEnd('CreateTopics response');
  return { throttleTimeMs, topics };
}

function handlerFor({
  describeAllowed = true,
  createAllowed = true,
  recordControllerMutation = () => ({ exceeded: false, throttleTimeMs: 0 }),
} = {}) {
  let created = false;
  const logManager = {
    getTopic: () => undefined,
    getTopicDefaultConfigValues: () => new Map([['retention.ms', '1000'], ['cleanup.policy', 'delete']]),
    getTopicConfigSource: () => 5,
    createTopicIfAbsent: async () => { created = true; return { committed: true, created: true }; },
    getTopicId: () => topicId,
  };
  const handler = new KafkaTopicAdminResponseHandler({
    requireLogManager: () => logManager,
    requireController: () => ({ isLeader: true }),
    defaultPartitions: () => 1,
    defaultReplicationFactor: () => 1,
    brokers: () => [{ nodeId: 1 }],
    isValidTopicName: () => true,
    isAuthorized: (_principal, _host, resourceType, _name, operation) => {
      if (resourceType === kafkaAclResourceTypes.topic && operation === kafkaAclOperations.describeConfigs) {
        return describeAllowed;
      }
      return createAllowed;
    },
    clientQuotaManager: { recordControllerMutation },
  });
  return { handler, wasCreated: () => created };
}

test('topic creation returns sorted effective configs with their sources', async () => {
  for (const version of [5, 7]) {
    const { handler, wasCreated } = handlerFor();
    const response = await handler.createTopicsResponse(
      version, createTopicsRequest(false), 'User:user03', 'localhost', null, { throttleTimeMs: 0 },
    );
    const [topic] = readCreateTopicsResponse(response, version).topics;
    assert.equal(wasCreated(), true);
    assert.equal(topic.errorCode, 0);
    assert.equal(topic.numPartitions, 2);
    assert.equal(topic.replicationFactor, 1);
    assert.equal(topic.configError, 0);
    assert.deepEqual(topic.configs, [
      { name: 'cleanup.policy', value: 'delete', readOnly: false, configSource: 5, isSensitive: false },
      { name: 'retention.ms', value: '123', readOnly: false, configSource: 1, isSensitive: false },
    ]);
    if (version >= 7) {
      assert.equal(topic.id, topicId);
    }
  }
});

test('validate-only returns configs without creating a topic', async () => {
  const { handler, wasCreated } = handlerFor();
  const response = await handler.createTopicsResponse(
    7, createTopicsRequest(true), 'User:user03', 'localhost', null, { throttleTimeMs: 0 },
  );
  const [topic] = readCreateTopicsResponse(response, 7).topics;
  assert.equal(wasCreated(), false);
  assert.equal(topic.errorCode, 0);
  assert.equal(topic.configs.length, 2);
});

test('topic creation hides configs when describe authorization is denied', async () => {
  const { handler, wasCreated } = handlerFor({ describeAllowed: false });
  const response = await handler.createTopicsResponse(
    7, createTopicsRequest(false), 'User:user03', 'localhost', null, { throttleTimeMs: 0 },
  );
  const [topic] = readCreateTopicsResponse(response, 7).topics;
  assert.equal(wasCreated(), true);
  assert.equal(topic.errorCode, 0);
  assert.equal(topic.configError, 29);
  assert.equal(topic.numPartitions, -1);
  assert.equal(topic.replicationFactor, -1);
  assert.deepEqual(topic.configs, []);
});

test('topic creation reports controller throttling without creating the topic', async () => {
  const calls = [];
  const { handler, wasCreated } = handlerFor({
    recordControllerMutation: (...args) => {
      calls.push(args);
      return { exceeded: true, throttleTimeMs: 250 };
    },
  });
  const quota = { throttleTimeMs: 10 };
  const response = await handler.createTopicsResponse(
    7, createTopicsRequest(false), 'User:user03', 'localhost', 'admin', quota,
  );
  const { throttleTimeMs, topics: [topic] } = readCreateTopicsResponse(response, 7);
  assert.deepEqual(calls, [['User:user03', 'admin', 2, true]]);
  assert.equal(wasCreated(), false);
  assert.equal(throttleTimeMs, 250);
  assert.equal(quota.throttleTimeMs, 250);
  assert.equal(topic.errorCode, 89);
  assert.equal(topic.errorMessage, 'The controller mutation quota has been exceeded.');
});
