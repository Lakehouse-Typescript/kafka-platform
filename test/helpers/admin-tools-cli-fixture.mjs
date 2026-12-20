import { appendFileSync } from 'node:fs';
import { KafkaClient } from '../../dist/client/kafka-client.js';
import { kafkaConfigResourceTypes } from '../../dist/protocol/config-resources.js';

const scenario = process.env.KAFKA_ADMIN_TOOLS_SCENARIO;
const calls = process.env.KAFKA_ADMIN_TOOLS_CALLS;

function record(method, request) {
  if (calls) {
    appendFileSync(calls, JSON.stringify({ method, request }, (_key, value) =>
      typeof value === 'bigint' ? String(value) : value) + '\n');
  }
}

KafkaClient.prototype.listConfigResources = async (request) => {
  record('list', request);
  return { errorCode: scenario === 'list-error' ? 3 : 0, resources: [
    { resourceType: kafkaConfigResourceTypes.clientMetrics, resourceName: 'first' },
    { resourceType: kafkaConfigResourceTypes.topic, resourceName: 'ignored' },
    { resourceType: kafkaConfigResourceTypes.clientMetrics, resourceName: 'second' },
  ] };
};
KafkaClient.prototype.describeConfigs = async (request) => {
  record('describe', request);
  const resource = request.resources[0];
  if (scenario === 'describe-missing') {return { results: [] };}
  return { results: [{ ...resource, errorCode: scenario === 'describe-error' ? 3 : 0, errorMessage: null,
    configs: scenario === 'empty-config' ? [] : [{ name: 'interval.ms', value: '1000' }, { name: 'match', value: null }] }] };
};
KafkaClient.prototype.incrementalAlterConfigs = async (request) => {
  record('alter', request);
  const results = request.resources.map(({ resourceType, resourceName }) => ({ resourceType, resourceName,
    errorCode: scenario === 'alter-error' ? 3 : 0, errorMessage: null }));
  return { responses: scenario === 'alter-missing' ? [] : scenario === 'alter-duplicate' ? [...results, ...results] : results };
};
KafkaClient.prototype.alterClientQuotas = async (request) => {
  record('alter-quotas', request);
  const result = { errorCode: scenario === 'quota-error' ? 3 : 0, errorMessage: null };
  return { entries: scenario === 'quota-missing' ? [] : scenario === 'quota-duplicate' ? [result, result] : [result] };
};
KafkaClient.prototype.createAcls = async (request) => {
  record('create-acls', request);
  if (scenario === 'acl-create-missing') {return {results: []};}
  return {results: request.creations.map(() => ({
    errorCode: scenario === 'acl-create-error' ? 3 : 0,
    errorMessage: scenario === 'acl-create-error' ? 'resource unavailable' : null,
  }))};
};
KafkaClient.prototype.deleteAcls = async (request) => {
  record('delete-acls', request);
  return {filterResults: request.filters.map(() => ({
    errorCode: scenario === 'acl-delete-error' ? 3 : 0,
    errorMessage: null,
    matchingAcls: [{errorCode: scenario === 'acl-match-error' ? 9999 : 0, errorMessage: null}],
  }))};
};
KafkaClient.prototype.createTopics = async (request) => {
  record('create-topics', request);
  return { topics: request.topics.map(({ name }, index) => ({ name,
    errorCode: scenario === 'topic-results' ? [0, 36, 3][index] : 0,
    errorMessage: scenario === 'topic-results' && index === 2 ? 'creation failed' : null })) };
};
KafkaClient.prototype.disconnect = () => {record('disconnect');};
KafkaClient.prototype.disconnectAsync = async () => {record('disconnect');};
