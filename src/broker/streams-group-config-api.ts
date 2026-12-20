import { kafkaAclOperations, kafkaAclResourceTypes } from './acl-authorizer.js';
import { kafkaConfigResourceTypes } from '../protocol/config-resources.js';
import type {
  KafkaDescribeConfigResource,
  KafkaDescribeConfigsApiContext,
  KafkaDescribeConfigsRequest,
} from './config-api-handler.js';

function failedGroupConfigResource(
  resource: KafkaDescribeConfigResource,
  errorCode: number,
  errorMessage: string,
) {
  return {
    errorCode,
    errorMessage,
    resourceType: resource.resourceType,
    resourceName: resource.resourceName,
    configs: [],
  };
}

export function describeGroupConfigResource(
  context: KafkaDescribeConfigsApiContext,
  request: KafkaDescribeConfigsRequest,
  resource: KafkaDescribeConfigResource,
  apiVersion: number,
  principal: string,
  clientHost: string,
) {
  const authorized = context.isAuthorized(
    principal, clientHost, kafkaAclResourceTypes.group, resource.resourceName, kafkaAclOperations.describeConfigs,
  );
  if (!authorized) {
    return failedGroupConfigResource(resource, context.errors.groupAuthorizationFailed,
      'The authenticated principal is not authorized to describe configuration for this group.');
  }
  if (resource.resourceName.length === 0) {
    return failedGroupConfigResource(resource, context.errors.invalidRequest,
      'Group configuration requires a non-empty group ID.');
  }
  const defaults = new Map<string, { readonly value: string; readonly configType: number; readonly documentation: string }>([
    ['share.auto.offset.reset', {
      value: 'latest', configType: 2,
      documentation: 'The strategy used to initialize a share group partition offset.',
    }],
    ['errors.deadletterqueue.topic.name', {
      value: '', configType: 7, documentation: 'The topic used for undeliverable records from this share group.',
    }],
    ['errors.deadletterqueue.copy.record.enable', {
      value: 'false', configType: 1, documentation: 'Whether dead-letter records include the original key, value, and headers.',
    }],
    ['streams.assignor.name', {
      value: context.broker.groupStreamsAssignorNames[0] ?? 'sticky', configType: 2,
      documentation: 'The Streams task assignor selected for this group.',
    }],
    ['streams.num.standby.replicas', {
      value: String(context.broker.groupStreamsNumStandbyReplicas), configType: 3,
      documentation: 'The number of standby replicas assigned for each stateful task.',
    }],
    ['streams.rack.aware.assignment.tags', {
      value: context.broker.groupStreamsRackAwareAssignmentTags.join(','), configType: 7,
      documentation: 'The client tag keys available to rack-aware standby task assignment.',
    }],
  ]);
  const overrides = context.logManager.getDynamicConfigs(kafkaConfigResourceTypes.group, resource.resourceName);
  const configs = (resource.configurationKeys ?? [...defaults.keys()]).flatMap((name) => {
    const config = defaults.get(name);
    if (!config) {
      return [];
    }
    const value = overrides.get(name) ?? config.value;
    const source = overrides.has(name) ? 7 : 5;
    return [{
      name,
      value,
      readOnly: false,
      configSource: source,
      isSensitive: false,
      synonyms: request.includeSynonyms ? [{ name, value, source }] : [],
      configType: config.configType,
      documentation: apiVersion >= 3 && request.includeDocumentation ? config.documentation : null,
    }];
  });
  return {
    errorCode: 0,
    errorMessage: null,
    resourceType: resource.resourceType,
    resourceName: resource.resourceName,
    configs,
  };
}
