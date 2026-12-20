import assert from 'node:assert/strict';
import { readFile } from 'node:fs/promises';
import test from 'node:test';
import * as api from 'kafka-platform';
import * as protocol from 'kafka-platform/protocol';
import * as storage from 'kafka-platform/storage';

const clientDeclarations = await readFile(new URL('../dist/client/kafka-client.d.ts', import.meta.url), 'utf8');
const adminDeclarations = await readFile(new URL('../dist/client/kafka-client-admin-types.d.ts', import.meta.url), 'utf8');

test('package entry points separate application APIs from advanced APIs', () => {
  assert.equal(typeof api.KafkaClient, 'function');
  assert.equal(typeof api.KafkaConsumer, 'function');
  assert.equal(typeof api.KafkaBrokerServer, 'function');
  assert.equal('KafkaConnection' in api, false);
  assert.equal('KafkaDecoder' in api, false);
  assert.equal('KafkaLogManager' in api, false);
  assert.equal(typeof protocol.KafkaDecoder, 'function');
  assert.equal(typeof storage.KafkaLogManager, 'function');
  assert.equal(typeof storage.KafkaPartitionLog, 'function');
  const client = new api.KafkaClient({ brokers: ['127.0.0.1:9092'] });
  assert.equal(typeof client.admin.topics.createTopics, 'function');
  assert.equal(typeof client.admin.groups.describeGroups, 'function');
  assert.equal(typeof client.admin.security.createAcls, 'function');
  assert.equal(typeof client.admin.configs.incrementalAlterConfigs, 'function');
  assert.match(clientDeclarations, /readonly admin: KafkaAdminClient/u);
  assert.match(adminDeclarations, /readonly topics: KafkaAdminTopics/u);
  assert.match(adminDeclarations, /createTopics: \(options: KafkaCreateTopicsOptions\)/u);
  assert.match(adminDeclarations, /describeGroups: \(options: KafkaDescribeGroupsOptions\)/u);
  assert.doesNotMatch(clientDeclarations, /^\s+(?:async )?(?:createTopics|describeGroups)\(/mu);
  assert.doesNotMatch(clientDeclarations + adminDeclarations,
    /\b(?:KafkaBrokerRequestOptions|requestBootstrapBroker|requestBroker|requestBrokerWithVersion|releaseConsumerConnections)\b/u);
});
