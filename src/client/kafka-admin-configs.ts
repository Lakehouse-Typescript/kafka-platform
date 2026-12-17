import { decodeMetadataResponseV1, type KafkaBroker } from '../protocol/metadata.js';
import { decodeDescribeConfigsResponse, decodeIncrementalAlterConfigsResponse, describeConfigsApiKey, describeConfigsMaxVersion, describeConfigsMinVersion, encodeDescribeConfigsRequest, encodeIncrementalAlterConfigsRequest, incrementalAlterConfigsApiKey, incrementalAlterConfigsMaxVersion, incrementalAlterConfigsMinVersion, type KafkaDescribeConfigsRequest, type KafkaDescribeConfigsResponse, type KafkaIncrementalAlterConfigsRequest, type KafkaIncrementalAlterConfigsResponse } from '../protocol/configs.js';
import { kafkaConfigResourceTypes } from '../protocol/config-resources.js';
import type { KafkaAdminApiTransport } from './kafka-admin-api.js';

export async function describeConfigsWithBrokerResources(
  transport: KafkaAdminApiTransport,
  request: KafkaDescribeConfigsRequest,
): Promise<KafkaDescribeConfigsResponse | null> {
  const namedBrokerResources = request.resources.map((resource, index) => ({ resource, index }))
    .filter(({ resource }) =>
      (resource.resourceType === kafkaConfigResourceTypes.broker ||
        resource.resourceType === kafkaConfigResourceTypes.brokerLogger) && resource.resourceName.length > 0);
  if (namedBrokerResources.length === 0) {
    return null;
  }

  type DescribeConfigResult = KafkaDescribeConfigsResponse['results'][number];
  const results: (DescribeConfigResult | undefined)[] = new Array<DescribeConfigResult | undefined>(request.resources.length).fill(undefined);
  let throttleTimeMs = 0;
  const nonBrokerResources = request.resources.map((resource, index) => ({ resource, index }))
    .filter(({ resource }) =>
      (resource.resourceType !== kafkaConfigResourceTypes.broker &&
        resource.resourceType !== kafkaConfigResourceTypes.brokerLogger) || resource.resourceName.length === 0);
  if (nonBrokerResources.length > 0) {
    const nonBrokerRequest: KafkaDescribeConfigsRequest = {
      ...request,
      resources: nonBrokerResources.map(({ resource }) => resource),
    };
    const result = await transport.requestAdminBrokerWithVersion(describeConfigsApiKey, {
      minimum: describeConfigsMinVersion,
      maximum: describeConfigsMaxVersion,
    }, (apiVersion) => encodeDescribeConfigsRequest(apiVersion, nonBrokerRequest));
    const decoded = decodeDescribeConfigsResponse(result.apiVersion, result.response.body);
    throttleTimeMs = Math.max(throttleTimeMs, decoded.throttleTimeMs);
    decoded.results.forEach((config, index) => {
      const requestIndex = nonBrokerResources[index]?.index;
      if (requestIndex !== undefined) {
        results[requestIndex] = config;
      }
    });
  }

  const metadataResponse = await transport.requestBootstrapBroker(
    transport.metadataApiKey,
    { minimum: 1, maximum: 1 },
    transport.metadataRequestBody([], 1),
  );
  const metadata = decodeMetadataResponseV1(metadataResponse.body);
  const brokersById = new Map(metadata.brokers.map((broker) => [broker.nodeId, broker]));
  const resourcesByBroker = new Map<number, {
    readonly broker: KafkaBroker;
    readonly resources: { readonly resource: KafkaDescribeConfigsRequest['resources'][number]; readonly index: number }[];
  }>();
  for (const { resource, index } of namedBrokerResources) {
    if (!/^\d+$/.test(resource.resourceName)) {
      results[index] = {
        errorCode: 42,
        errorMessage: `Broker ID '${resource.resourceName}' is invalid.`,
        resourceType: resource.resourceType,
        resourceName: resource.resourceName,
        configs: [],
      };
      continue;
    }
    const brokerId = Number(resource.resourceName);
    if (!Number.isSafeInteger(brokerId) || brokerId > 0x7fff_ffff) {
      results[index] = {
        errorCode: 42,
        errorMessage: `Broker ID '${resource.resourceName}' is invalid.`,
        resourceType: resource.resourceType,
        resourceName: resource.resourceName,
        configs: [],
      };
      continue;
    }
    const broker = brokersById.get(brokerId);
    if (!broker) {
      results[index] = {
        errorCode: 8,
        errorMessage: `Broker ${resource.resourceName} is not available.`,
        resourceType: resource.resourceType,
        resourceName: resource.resourceName,
        configs: [],
      };
      continue;
    }
    const brokerResources = resourcesByBroker.get(brokerId) ?? { broker, resources: [] };
    brokerResources.resources.push({ resource, index });
    resourcesByBroker.set(brokerId, brokerResources);
  }

  await Promise.all([...resourcesByBroker.values()].map(async ({ broker, resources: indexedResources }) => {
    const brokerRequest: KafkaDescribeConfigsRequest = {
      ...request,
      resources: indexedResources.map(({ resource }) => resource),
    };
    const result = await transport.requestBrokerWithVersion(broker, describeConfigsApiKey, {
      minimum: describeConfigsMinVersion,
      maximum: describeConfigsMaxVersion,
    }, (apiVersion) => encodeDescribeConfigsRequest(apiVersion, brokerRequest));
    const decoded = decodeDescribeConfigsResponse(result.apiVersion, result.response.body);
    throttleTimeMs = Math.max(throttleTimeMs, decoded.throttleTimeMs);
    decoded.results.forEach((config, index) => {
      const requestIndex = indexedResources[index]?.index;
      if (requestIndex !== undefined) {
        results[requestIndex] = config;
      }
    });
  }));

  return {
    throttleTimeMs,
    results: results.map((config, index) => config ?? {
      errorCode: 8,
      errorMessage: `Configuration for resource '${request.resources[index]?.resourceName ?? ''}' is not available.`,
      resourceType: request.resources[index]?.resourceType ?? 0,
      resourceName: request.resources[index]?.resourceName ?? '',
      configs: [],
    }),
  };
}

export async function incrementalAlterConfigsWithBrokerLoggers(
  transport: KafkaAdminApiTransport,
  request: KafkaIncrementalAlterConfigsRequest,
): Promise<KafkaIncrementalAlterConfigsResponse | null> {
  const namedLoggerResources = request.resources.map((resource, index) => ({ resource, index }))
    .filter(({ resource }) => resource.resourceType === kafkaConfigResourceTypes.brokerLogger &&
      resource.resourceName.length > 0);
  if (namedLoggerResources.length === 0) {
    return null;
  }

  type AlterConfigResult = KafkaIncrementalAlterConfigsResponse['responses'][number];
  const responses: (AlterConfigResult | undefined)[] = new Array<AlterConfigResult | undefined>(request.resources.length).fill(undefined);
  let throttleTimeMs = 0;
  const nonLoggerResources = request.resources.map((resource, index) => ({ resource, index }))
    .filter(({ resource }) => resource.resourceType !== kafkaConfigResourceTypes.brokerLogger ||
      resource.resourceName.length === 0);
  if (nonLoggerResources.length > 0) {
    const nonLoggerRequest: KafkaIncrementalAlterConfigsRequest = {
      ...request,
      resources: nonLoggerResources.map(({ resource }) => resource),
    };
    const result = await transport.requestAdminBrokerWithVersion(incrementalAlterConfigsApiKey, {
      minimum: incrementalAlterConfigsMinVersion,
      maximum: incrementalAlterConfigsMaxVersion,
    }, (apiVersion) => encodeIncrementalAlterConfigsRequest(apiVersion, nonLoggerRequest));
    const decoded = decodeIncrementalAlterConfigsResponse(result.apiVersion, result.response.body);
    throttleTimeMs = Math.max(throttleTimeMs, decoded.throttleTimeMs);
    decoded.responses.forEach((response, index) => {
      const requestIndex = nonLoggerResources[index]?.index;
      if (requestIndex !== undefined) {
        responses[requestIndex] = response;
      }
    });
  }

  const metadataResponse = await transport.requestBootstrapBroker(
    transport.metadataApiKey,
    { minimum: 1, maximum: 1 },
    transport.metadataRequestBody([], 1),
  );
  const metadata = decodeMetadataResponseV1(metadataResponse.body);
  const brokersById = new Map(metadata.brokers.map((broker) => [broker.nodeId, broker]));
  const resourcesByBroker = new Map<number, {
    readonly broker: KafkaBroker;
    readonly resources: { readonly resource: KafkaIncrementalAlterConfigsRequest['resources'][number]; readonly index: number }[];
  }>();
  for (const { resource, index } of namedLoggerResources) {
    if (!/^\d+$/.test(resource.resourceName)) {
      responses[index] = {
        errorCode: 42,
        errorMessage: `Broker ID '${resource.resourceName}' is invalid.`,
        resourceType: resource.resourceType,
        resourceName: resource.resourceName,
      };
      continue;
    }
    const brokerId = Number(resource.resourceName);
    if (!Number.isSafeInteger(brokerId) || brokerId > 0x7fff_ffff) {
      responses[index] = {
        errorCode: 42,
        errorMessage: `Broker ID '${resource.resourceName}' is invalid.`,
        resourceType: resource.resourceType,
        resourceName: resource.resourceName,
      };
      continue;
    }
    const broker = brokersById.get(brokerId);
    if (!broker) {
      responses[index] = {
        errorCode: 8,
        errorMessage: `Broker ${resource.resourceName} is not available.`,
        resourceType: resource.resourceType,
        resourceName: resource.resourceName,
      };
      continue;
    }
    const brokerResources = resourcesByBroker.get(brokerId) ?? { broker, resources: [] };
    brokerResources.resources.push({ resource, index });
    resourcesByBroker.set(brokerId, brokerResources);
  }

  await Promise.all([...resourcesByBroker.values()].map(async ({ broker, resources: indexedResources }) => {
    const brokerRequest: KafkaIncrementalAlterConfigsRequest = {
      ...request,
      resources: indexedResources.map(({ resource }) => resource),
    };
    const result = await transport.requestBrokerWithVersion(broker, incrementalAlterConfigsApiKey, {
      minimum: incrementalAlterConfigsMinVersion,
      maximum: incrementalAlterConfigsMaxVersion,
    }, (apiVersion) => encodeIncrementalAlterConfigsRequest(apiVersion, brokerRequest));
    const decoded = decodeIncrementalAlterConfigsResponse(result.apiVersion, result.response.body);
    throttleTimeMs = Math.max(throttleTimeMs, decoded.throttleTimeMs);
    decoded.responses.forEach((response, index) => {
      const requestIndex = indexedResources[index]?.index;
      if (requestIndex !== undefined) {
        responses[requestIndex] = response;
      }
    });
  }));

  return {
    throttleTimeMs,
    responses: responses.map((response, index) => response ?? {
      errorCode: 8,
      errorMessage: `Configuration for resource '${request.resources[index]?.resourceName ?? ''}' is not available.`,
      resourceType: request.resources[index]?.resourceType ?? 0,
      resourceName: request.resources[index]?.resourceName ?? '',
    }),
  };
}
