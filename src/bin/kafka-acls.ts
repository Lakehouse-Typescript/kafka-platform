#!/usr/bin/env node
import { parseArgs } from './cli-arguments.js';
import { KafkaBrokerError, KafkaProtocolError } from '../errors.js';
import { KafkaClient, parseBrokerAddress } from '../client/index.js';
import { kafkaErrorNames } from '../protocol/error-codes.js';
import type { KafkaAclBinding, KafkaAclFilter } from '../protocol/acl.js';
import { kafkaAclOperations, kafkaAclPatternTypes, kafkaAclPermissions, kafkaAclResourceTypes } from '../broker/acl-authorizer.js';
import { clusterResourceName } from '../broker/security-constants.js';
import { loadKafkaCommandConnectionOptions } from './command-config.js';

const parsed = parseArgs({
  options: {
    'bootstrap-server': { type: 'string', multiple: true },
    'command-config': { type: 'string' },
    add: { type: 'boolean', default: false },
    remove: { type: 'boolean', default: false },
    list: { type: 'boolean', default: false },
    cluster: { type: 'boolean', default: false },
    topic: { type: 'string', multiple: true },
    group: { type: 'string', multiple: true },
    'transactional-id': { type: 'string', multiple: true },
    'delegation-token': { type: 'string', multiple: true },
    'user-principal': { type: 'string', multiple: true },
    'client-metrics': { type: 'string', multiple: true },
    'resource-pattern-type': { type: 'string' },
    'allow-principal': { type: 'string', multiple: true },
    'deny-principal': { type: 'string', multiple: true },
    principal: { type: 'string', multiple: true },
    'allow-host': { type: 'string', multiple: true },
    'deny-host': { type: 'string', multiple: true },
    operation: { type: 'string', multiple: true },
    producer: { type: 'boolean', default: false },
    consumer: { type: 'boolean', default: false },
    idempotent: { type: 'boolean', default: false },
    force: { type: 'boolean', default: false },
    help: { type: 'boolean', short: 'h', default: false },
  },
  allowPositionals: true,
});

type Action = 'add' | 'remove' | 'list';
type AclResource = { readonly resourceType: number; readonly resourceName: string };

const resourceTypes = new Map<string, number>([
  ['topic', kafkaAclResourceTypes.topic],
  ['group', kafkaAclResourceTypes.group],
  ['cluster', kafkaAclResourceTypes.cluster],
  ['transactional-id', kafkaAclResourceTypes.transactionalId],
  ['delegation-token', kafkaAclResourceTypes.delegationToken],
  ['user-principal', kafkaAclResourceTypes.user],
  ['client-metrics', kafkaAclResourceTypes.clientMetrics],
]);

const operationNames = new Map<string, number>([
  ['ALL', kafkaAclOperations.all],
  ['READ', kafkaAclOperations.read],
  ['WRITE', kafkaAclOperations.write],
  ['CREATE', kafkaAclOperations.create],
  ['DELETE', kafkaAclOperations.delete],
  ['ALTER', kafkaAclOperations.alter],
  ['DESCRIBE', kafkaAclOperations.describe],
  ['CLUSTERACTION', kafkaAclOperations.clusterAction],
  ['DESCRIBECONFIGS', kafkaAclOperations.describeConfigs],
  ['ALTERCONFIGS', kafkaAclOperations.alterConfigs],
  ['IDEMPOTENTWRITE', kafkaAclOperations.idempotentWrite],
  ['CREATETOKENS', kafkaAclOperations.createTokens],
  ['DESCRIBETOKENS', kafkaAclOperations.describeTokens],
  ['TWOPHASECOMMIT', kafkaAclOperations.twoPhaseCommit],
]);

const operationLabels = new Map([...operationNames].map(([name, value]) => [value, name]));

async function main(): Promise<void> {
  if (parsed.values.help) {
    showHelp();
    return;
  }
  if (parsed.positionals.length > 0) {
    throw new KafkaProtocolError('kafka-acls does not accept positional arguments');
  }
  const action = selectedAction();
  const bootstrapServers = parseBootstrapServers();
  const connectionOptions = await loadKafkaCommandConnectionOptions(parsed.values['command-config']);
  const client = new KafkaClient({
    brokers: bootstrapServers,
    ...connectionOptions,
    clientId: 'kafka-acls',
    enableMetricsPush: false,
  });
  try {
    if (action === 'list') {
      await listAcls(client);
    } else if (parsed.values.producer || parsed.values.consumer) {
      await runConvenienceRole(client, action);
    } else if (action === 'add') {
      await addAcls(client);
    } else {
      await removeAcls(client);
    }
  } finally {
    client.disconnect();
  }
}

function showHelp(): void {
  process.stdout.write(
    'Usage: kafka-acls --bootstrap-server <host:port> [options]\n\n' +
    'Example:\n' +
    '  kafka-acls --bootstrap-server localhost:9092 --list --topic orders\n\n' +
    'List, add, or remove Kafka ACLs. Resource patterns include topics, groups,\n' +
    'clusters, transactional IDs, delegation tokens, users, and client metrics.\n\n' +
    'Actions (choose one):\n' +
    '  --list                              List matching ACLs\n' +
    '  --add                               Add ACLs\n' +
    '  --remove                            Remove matching ACLs\n\n' +
    'Resources:\n' +
    '  --cluster                           Select the cluster resource\n' +
    '  --topic <name>                      Select a topic (repeatable)\n' +
    '  --group <name>                      Select a consumer group (repeatable)\n' +
    '  --transactional-id <id>              Select a transactional ID (repeatable)\n' +
    '  --delegation-token <token>           Select a delegation token (repeatable)\n' +
    '  --user-principal <principal>         Select a user resource (repeatable)\n' +
    '  --client-metrics <name>              Select a client metrics resource (repeatable)\n' +
    '  --resource-pattern-type <type>       literal, prefixed, any, or match\n\n' +
    'ACLs:\n' +
    '  --allow-principal <type:name>        Add or remove an allow ACL (repeatable)\n' +
    '  --deny-principal <type:name>         Add or remove a deny ACL (repeatable)\n' +
    '  --principal <type:name>              Filter list output (repeatable)\n' +
    '  --allow-host <host>                  Host for allow ACLs (repeatable)\n' +
    '  --deny-host <host>                   Host for deny ACLs (repeatable)\n' +
    '  --operation <operation>              Read, Write, Create, Delete, Alter, Describe,\n' +
    '                                       ClusterAction, DescribeConfigs, AlterConfigs,\n' +
    '                                       IdempotentWrite, CreateTokens, DescribeTokens,\n' +
    '                                       TwoPhaseCommit, or All (repeatable)\n' +
    '  --producer                           Producer ACL shortcut\n' +
    '  --consumer                           Consumer ACL shortcut\n' +
    '  --idempotent                         Include cluster IdempotentWrite with --producer\n' +
    '  --force                              Apply removals without prompting\n' +
    '  --command-config <path>              Kafka client TLS and SASL properties\n' +
    '  --version                            Print the installed version\n' +
    '  -h, --help                           Show this help\n',
  );
}

function selectedAction(): Action {
  const selected = (['add', 'remove', 'list'] as const).filter((action) => parsed.values[action]);
  if (selected.length !== 1) {
    throw new KafkaProtocolError('Choose exactly one of --add, --remove, or --list');
  }
  return selected[0]!;
}

function parseBootstrapServers(): string[] {
  const values = parsed.values['bootstrap-server'] ?? [];
  const addresses = values.flatMap((value) => value.split(',').map((address) => address.trim()));
  if (addresses.length === 0 || addresses.some((address) => address.length === 0)) {
    throw new KafkaProtocolError('kafka-acls requires at least one --bootstrap-server address');
  }
  const normalized = new Set<string>();
  for (const address of addresses) {
    const parsedAddress = parseBrokerAddress(address);
    const host = parsedAddress.host.includes(':') ? `[${parsedAddress.host}]` : parsedAddress.host;
    normalized.add(`${host}:${parsedAddress.port}`);
  }
  return [...normalized];
}

function parseResources(action: Action): AclResource[] {
  const resources: AclResource[] = [];
  if (parsed.values.cluster) {
    resources.push({ resourceType: kafkaAclResourceTypes.cluster, resourceName: clusterResourceName });
  }
  appendNamedResources(resources, 'topic', parsed.values.topic ?? []);
  appendNamedResources(resources, 'group', parsed.values.group ?? []);
  appendNamedResources(resources, 'transactional-id', parsed.values['transactional-id'] ?? []);
  appendNamedResources(resources, 'delegation-token', parsed.values['delegation-token'] ?? []);
  appendNamedResources(resources, 'user-principal', parsed.values['user-principal'] ?? []);
  appendNamedResources(resources, 'client-metrics', parsed.values['client-metrics'] ?? []);
  if (resources.length === 0 && action !== 'list') {
    throw new KafkaProtocolError(`--${action} requires at least one ACL resource option`);
  }
  const keys = resources.map(({ resourceType, resourceName }) => `${resourceType}\u0000${resourceName}`);
  if (new Set(keys).size !== keys.length) {
    throw new KafkaProtocolError('ACL resource selections must be unique');
  }
  return resources;
}

function appendNamedResources(resources: AclResource[], flag: string, names: readonly string[]): void {
  const resourceType = resourceTypes.get(flag)!;
  for (const resourceName of names) {
    if (resourceName.length === 0) {
      throw new KafkaProtocolError(`--${flag} values must not be empty`);
    }
    resources.push({ resourceType, resourceName });
  }
}

function parsePatternType(action: Action): number {
  const value = (parsed.values['resource-pattern-type'] ?? 'literal').toLowerCase();
  const patternTypes = new Map([
    ['any', kafkaAclPatternTypes.any],
    ['match', kafkaAclPatternTypes.match],
    ['literal', kafkaAclPatternTypes.literal],
    ['prefixed', kafkaAclPatternTypes.prefixed],
  ]);
  const patternType = patternTypes.get(value);
  if (patternType === undefined) {
    throw new KafkaProtocolError('--resource-pattern-type must be literal, prefixed, any, or match');
  }
  if (action === 'add' && patternType !== kafkaAclPatternTypes.literal &&
    patternType !== kafkaAclPatternTypes.prefixed) {
    throw new KafkaProtocolError('--add requires a literal or prefixed resource pattern');
  }
  return patternType;
}

function parseOperations(action: Action): number[] {
  const values = parsed.values.operation ?? [];
  if (values.length === 0) {
    return [action === 'add' ? kafkaAclOperations.all : kafkaAclOperations.any];
  }
  const operations = values.map((value) => {
    const key = value.toUpperCase().replace(/[-_\s]/gu, '');
    const operation = operationNames.get(key);
    if (operation === undefined) {
      throw new KafkaProtocolError(`Unsupported ACL operation '${value}'`);
    }
    return operation;
  });
  return uniqueNumbers(operations);
}

function parsePrincipal(value: string): string {
  const principal = value.includes(':') ? value : `User:${value}`;
  const separator = principal.indexOf(':');
  if (separator <= 0 || separator === principal.length - 1) {
    throw new KafkaProtocolError(`ACL principal '${value}' must use PrincipalType:name format`);
  }
  return principal;
}

function parsePrincipals(values: readonly string[]): string[] {
  return [...new Set(values.map(parsePrincipal))];
}

function parseHosts(values: readonly string[], option: string): string[] {
  const hosts = [...new Set(values)];
  if (hosts.some((host) => host.length === 0)) {
    throw new KafkaProtocolError(`${option} values must not be empty`);
  }
  return hosts;
}

async function listAcls(client: KafkaClient): Promise<void> {
  validateListOptions();
  const resources = parseResources('list');
  const patternType = parsePatternType('list');
  const principals = parsePrincipals(parsed.values.principal ?? []);
  const operations = parsed.values.operation === undefined ? [] : parseOperations('list');
  const filters: KafkaAclFilter[] = (resources.length === 0
    ? [{ resourceType: 1, resourceName: null }]
    : resources.map(({ resourceType, resourceName }) => ({ resourceType, resourceName })))
    .map((resource) => ({
      ...resource,
      patternType,
      principal: null,
      host: null,
      operation: kafkaAclOperations.any,
      permissionType: kafkaAclPermissions.any,
    }));
  const responses = await Promise.all(filters.map((filter) => client.admin.security.describeAcls(filter)));
  const acls = responses.flatMap(({ resources: described }) => described.flatMap((resource) =>
    resource.acls.map((acl) => ({
      resourceType: resource.resourceType,
      resourceName: resource.resourceName,
      patternType: resource.patternType,
      ...acl,
    }))));
  const principalSet = new Set(principals);
  const operationSet = new Set(operations);
  const filtered = acls.filter((acl) => (principalSet.size === 0 || principalSet.has(acl.principal)) &&
    (operationSet.size === 0 || operationSet.has(acl.operation)));
  const unique = uniqueAcls(filtered).sort(compareAcls);
  for (const acl of unique) {
    process.stdout.write(formatAcl(acl));
  }
  if (unique.length === 0) {
    process.stdout.write('No matching ACLs.\n');
  }
}

function validateListOptions(): void {
  if ((parsed.values['allow-principal']?.length ?? 0) > 0 || (parsed.values['deny-principal']?.length ?? 0) > 0 ||
    (parsed.values['allow-host']?.length ?? 0) > 0 || (parsed.values['deny-host']?.length ?? 0) > 0 ||
    parsed.values.producer || parsed.values.consumer || parsed.values.idempotent || parsed.values.force) {
    throw new KafkaProtocolError('--list uses --principal, --resource-pattern-type, and --operation filters');
  }
}

async function addAcls(client: KafkaClient): Promise<void> {
  validateAddRemoveOptions('add');
  const resources = parseResources('add');
  const patternType = parsePatternType('add');
  const creations = buildCreations(resources, patternType);
  if (creations.length === 0) {
    throw new KafkaProtocolError('--add requires at least one ACL principal');
  }
  const response = await client.admin.security.createAcls({ creations });
  if (response.results.length !== creations.length) {
    throw new KafkaProtocolError('Kafka returned an incomplete ACL creation response');
  }
  response.results.forEach((result, index) => {
    const errorName = kafkaErrorNames.get(result.errorCode) ?? `Kafka error ${result.errorCode}`;
    if (result.errorCode !== 0) {
      throw new KafkaBrokerError(result.errorCode,
        `Kafka could not create ACL ${index + 1}: ${result.errorMessage ?? errorName}`);
    }
  });
  process.stdout.write(`Added ${creations.length} ACL${creations.length === 1 ? '' : 's'}.\n`);
}

function buildCreations(resources: readonly AclResource[], patternType: number): KafkaAclBinding[] {
  if (parsed.values.producer || parsed.values.consumer) {
    return buildConvenienceCreations(resources, patternType);
  }
  const allowPrincipals = parsePrincipals(parsed.values['allow-principal'] ?? []);
  const denyPrincipals = parsePrincipals(parsed.values['deny-principal'] ?? []);
  if (allowPrincipals.length === 0 && denyPrincipals.length === 0) {
    throw new KafkaProtocolError('--add requires --allow-principal or --deny-principal');
  }
  const allowHosts = parseHosts(parsed.values['allow-host'] ?? [], '--allow-host');
  const denyHosts = parseHosts(parsed.values['deny-host'] ?? [], '--deny-host');
  if (allowHosts.length > 0 && allowPrincipals.length === 0) {
    throw new KafkaProtocolError('--allow-host requires --allow-principal');
  }
  if (denyHosts.length > 0 && denyPrincipals.length === 0) {
    throw new KafkaProtocolError('--deny-host requires --deny-principal');
  }
  const operations = parseOperations('add');
  const creations: KafkaAclBinding[] = [];
  appendCreations(creations, resources, patternType, allowPrincipals, allowHosts, operations,
    kafkaAclPermissions.allow);
  appendCreations(creations, resources, patternType, denyPrincipals, denyHosts, operations,
    kafkaAclPermissions.deny);
  return uniqueAcls(creations);
}

function appendCreations(
  target: KafkaAclBinding[],
  resources: readonly AclResource[],
  patternType: number,
  principals: readonly string[],
  requestedHosts: readonly string[],
  operations: readonly number[],
  permissionType: number,
): void {
  if (principals.length === 0) {
    return;
  }
  const hosts = requestedHosts.length === 0 ? ['*'] : requestedHosts;
  for (const resource of resources) {
    for (const principal of principals) {
      for (const host of hosts) {
        for (const operation of operations) {
          target.push({ ...resource, patternType, principal, host, operation, permissionType });
        }
      }
    }
  }
}

function buildConvenienceCreations(resources: readonly AclResource[], patternType: number): KafkaAclBinding[] {
  if (parsed.values.producer && parsed.values.consumer) {
    throw new KafkaProtocolError('--producer and --consumer cannot be combined');
  }
  if ((parsed.values.operation?.length ?? 0) > 0 ||
    (parsed.values['deny-principal']?.length ?? 0) > 0 ||
    (parsed.values['deny-host']?.length ?? 0) > 0) {
    throw new KafkaProtocolError('Role shortcuts use allow principals and their optional allow hosts');
  }
  if (parsed.values.idempotent && !parsed.values.producer) {
    throw new KafkaProtocolError('--idempotent requires --producer');
  }
  const principals = parsePrincipals(parsed.values['allow-principal'] ?? []);
  if (principals.length === 0) {
    throw new KafkaProtocolError('--producer and --consumer require --allow-principal');
  }
  const hosts = parseHosts(parsed.values['allow-host'] ?? [], '--allow-host');
  const creations: KafkaAclBinding[] = [];
  const roleResources = validateConvenienceResources(resources, parsed.values.consumer);
  const topics = roleResources.filter(({ resourceType }) => resourceType === kafkaAclResourceTypes.topic);
  const groups = roleResources.filter(({ resourceType }) => resourceType === kafkaAclResourceTypes.group);
  const producerOperations = [kafkaAclOperations.write, kafkaAclOperations.describe, kafkaAclOperations.create];
  const consumerTopicOperations = [kafkaAclOperations.read, kafkaAclOperations.describe];
  if (parsed.values.producer) {
    appendCreations(creations, topics, patternType, principals, hosts, producerOperations,
      kafkaAclPermissions.allow);
    if (parsed.values.idempotent) {
      appendCreations(creations, [{ resourceType: kafkaAclResourceTypes.cluster, resourceName: clusterResourceName }],
        kafkaAclPatternTypes.literal, principals, hosts, [kafkaAclOperations.idempotentWrite],
        kafkaAclPermissions.allow);
    }
  } else {
    appendCreations(creations, topics, patternType, principals, hosts, consumerTopicOperations,
      kafkaAclPermissions.allow);
    appendCreations(creations, groups, patternType, principals, hosts, [kafkaAclOperations.read],
      kafkaAclPermissions.allow);
  }
  return uniqueAcls(creations);
}

function validateConvenienceResources(resources: readonly AclResource[], consumer: boolean): AclResource[] {
  const allowedTypes = consumer
    ? new Set<number>([kafkaAclResourceTypes.topic, kafkaAclResourceTypes.group])
    : new Set<number>([kafkaAclResourceTypes.topic]);
  if (resources.some(({ resourceType }) => !allowedTypes.has(resourceType))) {
    throw new KafkaProtocolError(consumer
      ? '--consumer accepts --topic and --group resources'
      : '--producer accepts --topic resources');
  }
  const topics = resources.filter(({ resourceType }) => resourceType === kafkaAclResourceTypes.topic);
  const groups = resources.filter(({ resourceType }) => resourceType === kafkaAclResourceTypes.group);
  if (topics.length === 0 || (consumer && groups.length === 0)) {
    throw new KafkaProtocolError(consumer
      ? '--consumer requires at least one --topic and one --group'
      : '--producer requires at least one --topic');
  }
  return [...topics, ...groups];
}

async function runConvenienceRole(client: KafkaClient, action: Action): Promise<void> {
  if (action === 'list') {
    throw new KafkaProtocolError('--producer and --consumer apply to --add or --remove');
  }
  validateAddRemoveOptions(action);
  const resources = parseResources(action);
  const patternType = parsePatternType(action);
  const bindings = buildConvenienceCreations(resources, patternType);
  if (action === 'add') {
    const response = await client.admin.security.createAcls({ creations: bindings });
    if (response.results.length !== bindings.length) {
      throw new KafkaProtocolError('Kafka returned an incomplete ACL creation response');
    }
    response.results.forEach((result, index) => {
      if (result.errorCode !== 0) {
        const errorName = kafkaErrorNames.get(result.errorCode) ?? `Kafka error ${result.errorCode}`;
        throw new KafkaBrokerError(result.errorCode,
          `Kafka could not create ACL ${index + 1}: ${result.errorMessage ?? errorName}`);
      }
    });
    process.stdout.write(`Added ${bindings.length} ACL${bindings.length === 1 ? '' : 's'}.\n`);
    return;
  }
  const response = await client.admin.security.deleteAcls({ filters: bindings.map(bindingToFilter) });
  const removed = countRemovedAcls(response.filterResults);
  process.stdout.write(`Removed ${removed} ACL${removed === 1 ? '' : 's'}.\n`);
}

async function removeAcls(client: KafkaClient): Promise<void> {
  validateAddRemoveOptions('remove');
  const resources = parseResources('remove');
  const patternType = parsePatternType('remove');
  const filters = buildRemovalFilters(resources, patternType);
  const response = await client.admin.security.deleteAcls({ filters });
  const removed = countRemovedAcls(response.filterResults);
  process.stdout.write(`Removed ${removed} ACL${removed === 1 ? '' : 's'}.\n`);
}

function buildRemovalFilters(resources: readonly AclResource[], patternType: number): KafkaAclFilter[] {
  const operations = parseOperations('remove');
  const allowPrincipals = parsePrincipals(parsed.values['allow-principal'] ?? []);
  const denyPrincipals = parsePrincipals(parsed.values['deny-principal'] ?? []);
  const allowHosts = parseHosts(parsed.values['allow-host'] ?? [], '--allow-host');
  const denyHosts = parseHosts(parsed.values['deny-host'] ?? [], '--deny-host');
  const filters: KafkaAclFilter[] = [];
  appendRemovalFilters(filters, resources, patternType, operations, allowPrincipals, allowHosts,
    kafkaAclPermissions.allow);
  appendRemovalFilters(filters, resources, patternType, operations, denyPrincipals, denyHosts,
    kafkaAclPermissions.deny);
  if (filters.length === 0) {
    appendRemovalFilters(filters, resources, patternType, operations, [], [], kafkaAclPermissions.any);
  }
  return uniqueFilters(filters);
}

function appendRemovalFilters(
  target: KafkaAclFilter[],
  resources: readonly AclResource[],
  patternType: number,
  operations: readonly number[],
  principals: readonly string[],
  requestedHosts: readonly string[],
  permissionType: number,
): void {
  if (principals.length === 0 && requestedHosts.length === 0 &&
    permissionType !== kafkaAclPermissions.any) {
    return;
  }
  const principalFilters: (string | null)[] = principals.length === 0 ? [null] : [...principals];
  let hostFilters: (string | null)[];
  if (requestedHosts.length > 0) {
    hostFilters = [...requestedHosts];
  } else if (principals.length > 0) {
    hostFilters = ['*'];
  } else {
    hostFilters = [null];
  }
  for (const resource of resources) {
    for (const principal of principalFilters) {
      for (const host of hostFilters) {
        for (const operation of operations) {
          target.push({
            ...resource,
            patternType,
            principal,
            host,
            operation,
            permissionType,
          });
        }
      }
    }
  }
}

function validateAddRemoveOptions(action: 'add' | 'remove'): void {
  if ((parsed.values.principal?.length ?? 0) > 0) {
    throw new KafkaProtocolError('--principal is a list filter; use --allow-principal or --deny-principal for --add and --remove');
  }
  if (parsed.values.idempotent && !parsed.values.producer) {
    throw new KafkaProtocolError('--idempotent requires --producer');
  }
  if (parsed.values.consumer && parsed.values.idempotent) {
    throw new KafkaProtocolError('--idempotent is supported with --producer');
  }
  if (parsed.values.force && action !== 'remove') {
    throw new KafkaProtocolError('--force applies to --remove');
  }
}

function countRemovedAcls(results: readonly {
  readonly errorCode: number;
  readonly errorMessage: string | null;
  readonly matchingAcls: readonly {
    readonly errorCode: number;
    readonly errorMessage: string | null;
  }[];
}[]): number {
  let removed = 0;
  for (const result of results) {
    throwOnAclError(result.errorCode, result.errorMessage, 'remove ACLs');
    for (const match of result.matchingAcls) {
      throwOnAclError(match.errorCode, match.errorMessage, 'remove an ACL');
      removed += 1;
    }
  }
  return removed;
}

function throwOnAclError(errorCode: number, message: string | null, context: string): void {
  if (errorCode === 0) {
    return;
  }
  const errorName = kafkaErrorNames.get(errorCode) ?? `Kafka error ${errorCode}`;
  throw new KafkaBrokerError(errorCode, `Kafka could not ${context}: ${message ?? errorName}`);
}

function bindingToFilter(binding: KafkaAclBinding): KafkaAclFilter {
  return { ...binding };
}

function uniqueNumbers(values: readonly number[]): number[] {
  return [...new Set(values)];
}

function uniqueFilters(filters: readonly KafkaAclFilter[]): KafkaAclFilter[] {
  const seen = new Set<string>();
  return filters.filter((filter) => {
    const key = JSON.stringify(filter);
    if (seen.has(key)) {
      return false;
    }
    seen.add(key);
    return true;
  });
}

function uniqueAcls(acls: readonly KafkaAclBinding[]): KafkaAclBinding[] {
  const seen = new Set<string>();
  return acls.filter((acl) => {
    const key = JSON.stringify(acl);
    if (seen.has(key)) {
      return false;
    }
    seen.add(key);
    return true;
  });
}

function compareAcls(left: KafkaAclBinding, right: KafkaAclBinding): number {
  return left.resourceType - right.resourceType ||
    left.resourceName.localeCompare(right.resourceName) ||
    left.principal.localeCompare(right.principal) ||
    left.host.localeCompare(right.host) ||
    left.operation - right.operation ||
    left.permissionType - right.permissionType ||
    left.patternType - right.patternType;
}

function formatAcl(acl: KafkaAclBinding): string {
  const resourceType = [...resourceTypes].find(([, value]) => value === acl.resourceType)?.[0] ?? String(acl.resourceType);
  const patternType = patternTypeLabel(acl.patternType);
  const operation = operationLabels.get(acl.operation) ?? String(acl.operation);
  const permission = acl.permissionType === kafkaAclPermissions.allow ? 'ALLOW' : 'DENY';
  return `ResourceType=${resourceType.toUpperCase()} ResourceName=${acl.resourceName} PatternType=${patternType} Principal=${acl.principal} Host=${acl.host} Operation=${operation} PermissionType=${permission}\n`;
}

function patternTypeLabel(patternType: number): string {
  if (patternType === kafkaAclPatternTypes.literal) {
    return 'LITERAL';
  }
  if (patternType === kafkaAclPatternTypes.prefixed) {
    return 'PREFIXED';
  }
  return String(patternType);
}

void main().catch((error: unknown) => {
  process.stderr.write(`${error instanceof Error ? error.message : String(error)}\n`);
  process.exitCode = 1;
});
