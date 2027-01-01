#!/usr/bin/env node
import { readFile } from 'node:fs/promises';
import { parseArgs } from './cli-arguments.js';
import { KafkaBrokerError, KafkaProtocolError } from '../errors.js';
import { KafkaClient, parseBrokerAddress } from '../client/index.js';
import { kafkaErrorNames } from '../protocol/error-codes.js';
import { kafkaConfigResourceTypes } from '../protocol/config-resources.js';
import type { KafkaScramMechanismName } from '../protocol/scram-admin.js';
import { loadKafkaPropertiesFile } from '../storage/storage-tool.js';
import { loadKafkaCommandConnectionOptions } from './command-config.js';

const parsed = parseArgs({
  options: {
    'bootstrap-server': { type: 'string', multiple: true },
    'command-config': { type: 'string' },
    describe: { type: 'boolean', default: false },
    alter: { type: 'boolean', default: false },
    list: { type: 'boolean', default: false },
    'entity-type': { type: 'string', multiple: true },
    'entity-name': { type: 'string', multiple: true },
    'entity-default': { type: 'boolean', default: false },
    'broker-logger': { type: 'string' },
    'add-config': { type: 'string', multiple: true },
    'add-config-file': { type: 'string', multiple: true },
    'delete-config': { type: 'string', multiple: true },
    'config-operation': { type: 'string' },
    config: { type: 'string', multiple: true },
    'include-synonyms': { type: 'boolean', default: false },
    'include-documentation': { type: 'boolean', default: false },
    all: { type: 'boolean', default: false },
    'validate-only': { type: 'boolean', default: false },
    scram: { type: 'boolean', default: false },
    'password-file': { type: 'string' },
    help: { type: 'boolean', short: 'h', default: false },
  },
  allowPositionals: true,
});

type Action = 'describe' | 'alter' | 'list';
type ConfigResource = { readonly resourceType: number; readonly resourceName: string };
type ResolvedResource = ConfigResource & { readonly name: string | undefined; readonly isDefault: boolean };
type SelectedEntity = {
  readonly type: string;
  readonly name: string | undefined;
  readonly isDefault: boolean;
};
type ConfigEntry = { readonly name: string; readonly value: string };

const resourceTypes = new Map<string, number>([
  ['topic', kafkaConfigResourceTypes.topic],
  ['topics', kafkaConfigResourceTypes.topic],
  ['broker', kafkaConfigResourceTypes.broker],
  ['brokers', kafkaConfigResourceTypes.broker],
  ['broker-logger', kafkaConfigResourceTypes.brokerLogger],
  ['broker-loggers', kafkaConfigResourceTypes.brokerLogger],
  ['client-metrics', kafkaConfigResourceTypes.clientMetrics],
  ['group', kafkaConfigResourceTypes.group],
  ['groups', kafkaConfigResourceTypes.group],
]);

const quotaEntityTypes = new Map<string, string>([
  ['user', 'user'],
  ['users', 'user'],
  ['client', 'client-id'],
  ['clients', 'client-id'],
  ['ip', 'ip'],
  ['ips', 'ip'],
]);

const scramMechanisms = new Set(['SCRAM-SHA-256', 'SCRAM-SHA-512']);

const configOperations = new Map<string, number>([
  ['SET', 0],
  ['DELETE', 1],
  ['APPEND', 2],
  ['SUBTRACT', 3],
]);

async function main(): Promise<void> {
  if (parsed.values.help) {
    showHelp();
    return;
  }
  if (parsed.positionals.length > 0) {
    throw new KafkaProtocolError('kafka-configs does not accept positional arguments');
  }

  const action = selectedAction();
  const entities = parseEntities();
  const scramMode = parsed.values.scram || await isScramAlter(action, entities);
  const bootstrapServers = parseBootstrapServers();
  const connectionOptions = await loadKafkaCommandConnectionOptions(parsed.values['command-config']);
  const client = new KafkaClient({
    brokers: bootstrapServers,
    ...connectionOptions,
    clientId: 'kafka-configs',
    enableMetricsPush: false,
  });
  try {
    if (scramMode) {
      await runScram(client, action, entities);
      return;
    }
    if (isQuotaEntity(entities)) {
      await runQuotas(client, action, entities);
      return;
    }
    await runResourceConfigs(client, action, entities);
  } finally {
    client.disconnect();
  }
}

function showHelp(): void {
  process.stdout.write(
    'Usage: kafka-configs --bootstrap-server <host:port> [options]\n\n' +
    'Example:\n' +
    '  kafka-configs --bootstrap-server localhost:9092 --describe --entity-type topics --entity-name orders\n\n' +
    'List resources, describe configurations, or alter resource configs and quotas.\n\n' +
    'Actions (choose one):\n' +
    '  --list                              List configurable resources\n' +
    '  --describe                          Describe configs, quotas, or SCRAM credentials\n' +
    '  --alter                             Update or remove configs, quotas, or SCRAM credentials\n\n' +
    'Resource options:\n' +
    '  --entity-type <type>                topics, brokers, broker-loggers, groups, client-metrics\n' +
    '  --entity-name <name>                Resource name (repeat with entity types for quotas)\n' +
    '  --entity-default                    Select the default entity or broker config\n' +
    '  --broker-logger <id>                Select a broker logger resource\n' +
    '  --config <name>                     Limit describe output to these config names\n' +
    '  --add-config <name=value,...>       Set resource configs or quota values\n' +
    '  --add-config-file <path>            Read config assignments from a properties file\n' +
    '  --delete-config <name,...>          Remove resource configs, quota values, or SCRAM mechanisms\n' +
    '  --config-operation <operation>      SET, APPEND, or SUBTRACT (default: SET)\n' +
    '  --include-synonyms                  Include config synonyms in describe output\n' +
    '  --include-documentation             Include config documentation in describe output\n' +
    '  --validate-only                     Validate an alter without applying it\n' +
    '  --scram                             Select SCRAM credential management for a user\n' +
    '  --password-file <path>              Read an SCRAM password from a file\n' +
    '  --command-config <path>             Kafka client TLS and SASL properties\n' +
    '  --version                           Print the installed version\n' +
    '  -h, --help                          Show this help\n\n' +
    'Quota entity types include users, clients, and IPs. Describe SCRAM credentials\n' +
    'with --scram, --entity-type users, and optionally --entity-name <user>.\n',
  );
}

function selectedAction(): Action {
  const selected = (['describe', 'alter', 'list'] as const).filter((action) => parsed.values[action]);
  if (selected.length !== 1) {
    throw new KafkaProtocolError('Choose exactly one of --list, --describe, or --alter');
  }
  return selected[0]!;
}

function parseBootstrapServers(): string[] {
  const values = parsed.values['bootstrap-server'] ?? [];
  const addresses = values.flatMap((value) => value.split(',').map((address) => address.trim()));
  if (addresses.length === 0 || addresses.some((address) => address.length === 0)) {
    throw new KafkaProtocolError('kafka-configs requires at least one --bootstrap-server address');
  }
  const normalized = new Set<string>();
  for (const address of addresses) {
    const parsedAddress = parseBrokerAddress(address);
    const host = parsedAddress.host.includes(':') ? `[${parsedAddress.host}]` : parsedAddress.host;
    normalized.add(`${host}:${parsedAddress.port}`);
  }
  return [...normalized];
}

function parseEntities(): SelectedEntity[] {
  const types = parsed.values['entity-type'] ?? [];
  const names = parsed.values['entity-name'] ?? [];
  if (parsed.values['broker-logger'] !== undefined) {
    if (types.length > 0 || names.length > 0 || parsed.values['entity-default']) {
      throw new KafkaProtocolError('--broker-logger cannot be combined with --entity-type, --entity-name, or --entity-default');
    }
    return [{
      type: 'broker-logger',
      name: String(parseInteger(parsed.values['broker-logger']!, '--broker-logger', 0, 0x7fff_ffff)),
      isDefault: false,
    }];
  }
  if (types.length === 0) {
    if (names.length > 0 || parsed.values['entity-default']) {
      throw new KafkaProtocolError('--entity-name and --entity-default require --entity-type');
    }
    if (parsed.values.scram) {
      throw new KafkaProtocolError('--scram requires --entity-type users and --entity-name <user>');
    }
    return [];
  }
  if (types.some((type) => type.length === 0) || new Set(types).size !== types.length) {
    throw new KafkaProtocolError('--entity-type values must be non-empty and unique');
  }
  if (names.length > types.length || names.some((name) => name.length === 0)) {
    throw new KafkaProtocolError('--entity-name values must be non-empty and correspond to --entity-type values');
  }
  if (parsed.values['entity-default'] && names.length >= types.length) {
    throw new KafkaProtocolError('--entity-default requires the final --entity-type to omit --entity-name');
  }
  return types.map((type, index) => ({
    type,
    name: names[index],
    isDefault: parsed.values['entity-default'] === true && index === types.length - 1,
  }));
}

function isQuotaEntity(entities: readonly SelectedEntity[]): boolean {
  return entities.length > 0 && entities.every(({ type }) => quotaEntityTypes.has(type));
}

async function isScramAlter(action: Action, entities: readonly SelectedEntity[]): Promise<boolean> {
  if (action !== 'alter' || entities.length !== 1 || !['user', 'users'].includes(entities[0]!.type) ||
    entities[0]!.isDefault) {
    return false;
  }
  if (parsed.values['password-file'] !== undefined) {
    return true;
  }
  const assignments = await readConfigEntries();
  const deletions = parseCsvValues(parsed.values['delete-config'] ?? [], '--delete-config');
  const names = [...assignments.map(({ name }) => name), ...deletions]
    .map((name) => name.toUpperCase());
  return names.length > 0 && names.every((name) => scramMechanisms.has(name));
}

async function runResourceConfigs(client: KafkaClient, action: Action, entities: readonly SelectedEntity[]): Promise<void> {
  const selected = resolveResourceSelection(entities);
  if (action === 'list') {
    if (entities.some(({ name, isDefault }) => name !== undefined || isDefault)) {
      throw new KafkaProtocolError('--list accepts --entity-type filters, not --entity-name or --entity-default');
    }
    if (parsed.values['add-config'] !== undefined || parsed.values['add-config-file'] !== undefined ||
      parsed.values['delete-config'] !== undefined || parsed.values['config-operation'] !== undefined ||
      parsed.values.config !== undefined || parsed.values['validate-only'] || parsed.values.scram ||
      parsed.values['password-file'] !== undefined || parsed.values['include-synonyms'] ||
      parsed.values['include-documentation'] || parsed.values.all) {
      throw new KafkaProtocolError('Config changes and describe options cannot be combined with --list');
    }
    const filterTypes = selected.length === 0 ? undefined : selected.map(({ resourceType }) => resourceType);
    const response = await client.admin.configs.listConfigResources(
      filterTypes === undefined ? {} : { resourceTypes: filterTypes },
    );
    for (const resource of sortResources(response.resources)) {
      process.stdout.write(`${resourceTypeLabel(resource.resourceType)}\t${resource.resourceName}\n`);
    }
    return;
  }
  if (selected.length !== 1) {
    throw new KafkaProtocolError('--describe and --alter require exactly one resource --entity-type');
  }
  const resource = selected[0]!;
  const resourceName = resource.name ?? '';
  if (action === 'describe') {
    await describeResourceConfigs(client, resource.resourceType, resourceName, entities[0]!.isDefault);
    return;
  }
  if (resource.name === undefined && !entities[0]!.isDefault) {
    throw new KafkaProtocolError('--alter requires --entity-name; use --entity-default for the default broker config');
  }
  await alterResourceConfigs(client, resource.resourceType, resourceName);
}

function resolveResourceSelection(entities: readonly SelectedEntity[]): ResolvedResource[] {
  for (const entity of entities) {
    if (!resourceTypes.has(entity.type)) {
      throw new KafkaProtocolError(`Unsupported configuration entity type '${entity.type}'`);
    }
  }
  return entities.map((entity) => {
    const resourceType = resourceTypes.get(entity.type)!;
    if (entity.name === undefined && !entity.isDefault) {
      return { resourceType, resourceName: '', name: undefined, isDefault: false };
    }
    if (entity.isDefault && resourceType !== kafkaConfigResourceTypes.broker) {
      throw new KafkaProtocolError('--entity-default is supported for broker configs and quota entities');
    }
    return {
      resourceType,
      resourceName: entity.isDefault ? '' : entity.name!,
      name: entity.isDefault ? '' : entity.name,
      isDefault: entity.isDefault,
    };
  });
}

async function describeResourceConfigs(
  client: KafkaClient,
  resourceType: number,
  resourceName: string,
  isDefault: boolean,
): Promise<void> {
  const resources: ConfigResource[] = resourceName.length > 0 || isDefault
    ? [{ resourceType, resourceName }]
    : (await client.admin.configs.listConfigResources({ resourceTypes: [resourceType] })).resources
      .filter((resource) => resource.resourceType === resourceType)
      .map(({ resourceType: listedType, resourceName: listedName }) => ({
        resourceType: listedType,
        resourceName: listedName,
      }));
  if (resources.length === 0) {
    return;
  }
  if (parsed.values['add-config'] !== undefined || parsed.values['add-config-file'] !== undefined ||
    parsed.values['delete-config'] !== undefined || parsed.values['config-operation'] !== undefined ||
    parsed.values['validate-only'] || parsed.values['password-file'] !== undefined) {
    throw new KafkaProtocolError('Alter options cannot be combined with --describe');
  }
  const configurationKeys = parsed.values.config;
  const response = await client.admin.configs.describeConfigs({
    resources: resources.map((resource) => ({
      ...resource,
      ...(configurationKeys === undefined ? {} : { configurationKeys }),
    })),
    includeSynonyms: parsed.values['include-synonyms'] || parsed.values.all,
    includeDocumentation: parsed.values['include-documentation'],
  });
  for (const result of response.results) {
    throwOnError(result.errorCode, result.errorMessage, `describe ${resourceTypeLabel(result.resourceType)} '${result.resourceName}'`);
    const visibleConfigs = result.configs;
    const configs = visibleConfigs.map((config) =>
      `${config.name}=${config.isSensitive ? '[hidden]' : config.value ?? 'null'}`);
    process.stdout.write(`Configs for ${resourceTypeLabel(result.resourceType)} '${result.resourceName}' are ${configs.join(',')}\n`);
    if (parsed.values['include-synonyms'] || parsed.values.all) {
      for (const config of visibleConfigs) {
        for (const synonym of config.synonyms) {
          process.stdout.write(`  ${config.name} synonym ${synonym.name}=${config.isSensitive ? '[hidden]' : synonym.value ?? 'null'} (source ${synonym.source})\n`);
        }
      }
    }
    if (parsed.values['include-documentation']) {
      for (const config of visibleConfigs) {
        if (config.documentation) {
          process.stdout.write(`  ${config.name}: ${config.documentation.replace(/\s+/gu, ' ').trim()}\n`);
        }
      }
    }
  }
}

async function alterResourceConfigs(client: KafkaClient, resourceType: number, resourceName: string): Promise<void> {
  if (parsed.values['include-synonyms'] || parsed.values['include-documentation'] || parsed.values.all ||
    parsed.values.config !== undefined || parsed.values['password-file'] !== undefined) {
    throw new KafkaProtocolError('Describe options cannot be combined with --alter');
  }
  const additions = await readConfigEntries();
  const deletions = parseCsvValues(parsed.values['delete-config'] ?? [], '--delete-config');
  if (additions.length === 0 && deletions.length === 0) {
    throw new KafkaProtocolError('--alter requires --add-config, --add-config-file, or --delete-config');
  }
  const operationName = (parsed.values['config-operation'] ?? 'SET').toUpperCase();
  const operation = configOperations.get(operationName);
  if (operation === undefined) {
    throw new KafkaProtocolError('--config-operation must be SET, DELETE, APPEND, or SUBTRACT');
  }
  const configs = [
    ...additions.map(({ name, value }) => ({ name, operation, value: operation === 1 ? null : value })),
    ...deletions.map((name) => ({ name, operation: 1, value: null })),
  ];
  ensureUniqueConfigNames(configs.map(({ name }) => name));
  const response = await client.admin.configs.incrementalAlterConfigs({
    resources: [{ resourceType, resourceName, configs }],
    validateOnly: parsed.values['validate-only'],
  });
  for (const result of response.responses) {
    throwOnError(result.errorCode, result.errorMessage,
      `${parsed.values['validate-only'] ? 'validate' : 'alter'} ${resourceTypeLabel(result.resourceType)} '${result.resourceName}'`);
  }
  if (response.responses.length !== 1) {
    throw new KafkaProtocolError('Kafka did not return an alter result for the requested resource');
  }
  process.stdout.write(`${parsed.values['validate-only'] ? 'Validated' : 'Updated'} config for ${resourceTypeLabel(resourceType)} '${resourceName}'.\n`);
}

type QuotaEntity = {
  readonly entityType: string;
  readonly entityName: string | null | undefined;
};

async function runQuotas(client: KafkaClient, action: Action, entities: readonly SelectedEntity[]): Promise<void> {
  if (action === 'list') {
    throw new KafkaProtocolError('--list is available for config resources; use --describe for quota entities');
  }
  const quotaEntities = entities.map(({ type, name, isDefault }) => {
    const entityType = quotaEntityTypes.get(type)!;
    return { entityType, entityName: name ?? (isDefault ? null : undefined), isDefault };
  });
  if (action === 'describe') {
    await describeQuotas(client, quotaEntities);
    return;
  }
  await alterQuotas(client, quotaEntities);
}

async function describeQuotas(client: KafkaClient, entities: readonly QuotaEntity[]): Promise<void> {
  if (hasQuotaDescribeConflicts()) {
    throw new KafkaProtocolError('Alter options cannot be combined with --describe');
  }
  const components = entities.map(({ entityType, entityName }) => ({
    entityType,
    matchType: quotaMatchType(entityName),
    match: entityName ?? null,
  }));
  const response = await client.admin.quotas.describeClientQuotas({
    components,
    strict: components.every(({ matchType }) => matchType !== 2),
  });
  for (const entry of response.entries ?? []) {
    const label = formatQuotaEntity(entry.entity);
    const values = entry.values.map(({ key, value }) => `${key}=${value}`).join(',');
    process.stdout.write(`Configs for ${label} are ${values}\n`);
  }
}

function hasQuotaDescribeConflicts(): boolean {
  return parsed.values['add-config'] !== undefined || parsed.values['add-config-file'] !== undefined ||
    parsed.values['delete-config'] !== undefined || parsed.values['config-operation'] !== undefined ||
    parsed.values.config !== undefined || parsed.values['validate-only'] || parsed.values['password-file'] !== undefined ||
    parsed.values['include-synonyms'] || parsed.values['include-documentation'] || parsed.values.all;
}

function quotaMatchType(entityName: string | null | undefined): number {
  if (entityName === undefined) {
    return 2;
  }
  return entityName === null ? 1 : 0;
}

async function alterQuotas(client: KafkaClient, quotaEntities: readonly QuotaEntity[]): Promise<void> {
  if (quotaEntities.some(({ entityName }) => entityName === undefined)) {
    throw new KafkaProtocolError('--alter quotas requires --entity-name or --entity-default for every entity type');
  }
  if (hasQuotaAlterConflicts()) {
    throw new KafkaProtocolError('These options do not apply to quota changes');
  }
  const additions = await readConfigEntries();
  const deletions = parseCsvValues(parsed.values['delete-config'] ?? [], '--delete-config');
  if (additions.length === 0 && deletions.length === 0) {
    throw new KafkaProtocolError('--alter quotas requires --add-config or --delete-config');
  }
  ensureUniqueConfigNames([...additions.map(({ name }) => name), ...deletions]);
  const response = await client.admin.quotas.alterClientQuotas({
    entries: [{
      entity: quotaEntities.map(({ entityType, entityName }) => ({ entityType, entityName: entityName ?? null })),
      ops: [
        ...additions.map(({ name, value }) => ({ key: name, value: parseFiniteNumber(value, name), remove: false })),
        ...deletions.map((key) => ({ key, value: 0, remove: true })),
      ],
    }],
    validateOnly: parsed.values['validate-only'],
  });
  for (const result of response.entries) {
    throwOnError(result.errorCode, result.errorMessage, 'alter quota');
  }
  if (response.entries.length !== 1) {
    throw new KafkaProtocolError('Kafka did not return an alter result for the requested quota');
  }
  process.stdout.write(`${parsed.values['validate-only'] ? 'Validated' : 'Updated'} quota for ${formatQuotaEntity(quotaEntities.map(({ entityType, entityName }) => ({ entityType, entityName: entityName ?? null })))}.\n`);
}

function hasQuotaAlterConflicts(): boolean {
  return parsed.values['config-operation'] !== undefined || parsed.values.config !== undefined ||
    parsed.values['include-synonyms'] || parsed.values['include-documentation'] || parsed.values.all ||
    parsed.values.scram || parsed.values['password-file'] !== undefined;
}

async function runScram(client: KafkaClient, action: Action, entities: readonly SelectedEntity[]): Promise<void> {
  if (action === 'list') {
    throw new KafkaProtocolError('--list is available for config resources; use --describe --scram to inspect credentials');
  }
  const user = getScramUser(entities, action === 'describe');
  if (action === 'describe') {
    await describeScram(client, user);
    return;
  }
  await alterScram(client, user!);
}

function getScramUser(entities: readonly SelectedEntity[], mayOmitName: boolean): string | undefined {
  if (entities.length !== 1 || !['user', 'users'].includes(entities[0]!.type) || entities[0]!.isDefault) {
    throw new KafkaProtocolError('--scram requires --entity-type users and optionally --entity-name <user>');
  }
  const user = entities[0]!.name;
  if (!mayOmitName && user === undefined) {
    throw new KafkaProtocolError('--alter --scram requires --entity-name <user>');
  }
  return user;
}

async function describeScram(client: KafkaClient, user: string | undefined): Promise<void> {
  if (hasScramDescribeConflicts()) {
    throw new KafkaProtocolError('Alter options cannot be combined with --describe --scram');
  }
  const response = await client.admin.security.describeUserScramCredentials(user === undefined ? undefined : [user]);
  for (const result of response.results) {
    throwOnError(result.errorCode, result.errorMessage, `describe SCRAM credentials for '${result.user}'`);
    for (const credential of result.credentialInfos) {
      const mechanism = credential.mechanism === 1 ? 'SCRAM-SHA-256' : 'SCRAM-SHA-512';
      process.stdout.write(`${result.user}\t${mechanism}\t${credential.iterations}\n`);
    }
  }
}

function hasScramDescribeConflicts(): boolean {
  return parsed.values['add-config'] !== undefined || parsed.values['add-config-file'] !== undefined ||
    parsed.values['delete-config'] !== undefined || parsed.values['config-operation'] !== undefined ||
    parsed.values.config !== undefined || parsed.values['validate-only'] || parsed.values['password-file'] !== undefined ||
    parsed.values['include-synonyms'] || parsed.values['include-documentation'] || parsed.values.all;
}

async function alterScram(client: KafkaClient, user: string): Promise<void> {
  if (hasScramAlterConflicts()) {
    throw new KafkaProtocolError('These options do not apply to SCRAM credentials');
  }
  const additions = await readConfigEntries();
  const deletions = parseCsvValues(parsed.values['delete-config'] ?? [], '--delete-config');
  if (additions.length === 0 && deletions.length === 0) {
    throw new KafkaProtocolError('--alter --scram requires SCRAM mechanism assignments or --delete-config');
  }
  const passwordFromFile = parsed.values['password-file'] === undefined
    ? undefined
    : await readPasswordFile(parsed.values['password-file']);
  if (passwordFromFile !== undefined && additions.length === 0) {
    throw new KafkaProtocolError('--password-file requires at least one SCRAM mechanism assignment');
  }
  const upsertions = additions.map(({ name, value }) => parseScramUpsertion(user, name, value, passwordFromFile));
  const scramDeletions = deletions.map((mechanism) => ({ name: user, mechanism: parseScramMechanism(mechanism) }));
  const mechanisms = [...upsertions.map(({ mechanism }) => mechanism), ...scramDeletions.map(({ mechanism }) => mechanism)];
  if (new Set(mechanisms).size !== mechanisms.length) {
    throw new KafkaProtocolError('An SCRAM mechanism can be updated only once per command');
  }
  const response = await client.admin.security.alterUserScramCredentials({
    upsertions,
    deletions: scramDeletions,
  });
  for (const result of response.results) {
    throwOnError(result.errorCode, result.errorMessage, `alter SCRAM credentials for '${result.user}'`);
  }
  if (response.results.length !== 1) {
    throw new KafkaProtocolError('Kafka did not return an alter result for the requested user');
  }
  process.stdout.write(`Updated SCRAM credentials for user '${user}'.\n`);
}

function hasScramAlterConflicts(): boolean {
  return parsed.values['config-operation'] !== undefined || parsed.values.config !== undefined ||
    parsed.values['include-synonyms'] || parsed.values['include-documentation'] || parsed.values.all ||
    parsed.values['validate-only'];
}

async function readConfigEntries(): Promise<ConfigEntry[]> {
  const entries: ConfigEntry[] = [];
  for (const assignment of parsed.values['add-config'] ?? []) {
    entries.push(...parseConfigAssignments(assignment));
  }
  for (const path of parsed.values['add-config-file'] ?? []) {
    const properties = await loadKafkaPropertiesFile(path);
    entries.push(...[...properties].map(([name, value]) => ({ name, value })));
  }
  for (const entry of entries) {
    if (entry.name.length === 0) {
      throw new KafkaProtocolError('Config names must not be empty');
    }
  }
  ensureUniqueConfigNames(entries.map(({ name }) => name));
  return entries;
}

function parseConfigAssignments(value: string): ConfigEntry[] {
  const segments = splitConfigSegments(value);
  const entries: ConfigEntry[] = [];
  for (const segment of segments) {
    const separator = segment.indexOf('=');
    if (separator < 0) {
      const previous = entries.at(-1);
      if (!previous) {
        throw new KafkaProtocolError(`Invalid config assignment '${segment}'; expected name=value`);
      }
      entries[entries.length - 1] = { name: previous.name, value: `${previous.value},${segment}` };
      continue;
    }
    const name = segment.slice(0, separator).trim();
    const assignedValue = segment.slice(separator + 1).trim();
    if (name.length === 0) {
      throw new KafkaProtocolError('Config names must not be empty');
    }
    entries.push({ name, value: assignedValue });
  }
  return entries;
}

function splitConfigSegments(value: string): string[] {
  const segments: string[] = [];
  let current = '';
  let bracketDepth = 0;
  let escaping = false;
  for (const character of value) {
    if (escaping) {
      current += character === ',' || character === '\\' || character === '[' || character === ']'
        ? character
        : `\\${character}`;
      escaping = false;
    } else if (character === '\\') {
      escaping = true;
    } else if (character === '[') {
      bracketDepth += 1;
      current += character;
    } else if (character === ']') {
      bracketDepth -= 1;
      if (bracketDepth < 0) {
        throw new KafkaProtocolError(`Invalid config assignment '${value}'`);
      }
      current += character;
    } else if (character === ',' && bracketDepth === 0) {
      segments.push(current.trim());
      current = '';
    } else {
      current += character;
    }
  }
  if (escaping || bracketDepth !== 0) {
    throw new KafkaProtocolError(`Invalid config assignment '${value}'`);
  }
  segments.push(current.trim());
  if (segments.some((segment) => segment.length === 0)) {
    throw new KafkaProtocolError(`Config assignment contains an empty entry: '${value}'`);
  }
  return segments;
}

function parseCsvValues(values: readonly string[], option: string): string[] {
  const result = values.flatMap((value) => value.split(',').map((part) => part.trim()));
  if (result.some((value) => value.length === 0)) {
    throw new KafkaProtocolError(`${option} values must be non-empty`);
  }
  return [...new Set(result)];
}

function ensureUniqueConfigNames(names: readonly string[]): void {
  if (new Set(names).size !== names.length) {
    throw new KafkaProtocolError('A config name can appear only once in a command');
  }
}

function parseFiniteNumber(value: string, name: string): number {
  if (value.trim().length === 0) {
    throw new KafkaProtocolError(`Quota '${name}' must have a finite numeric value`);
  }
  const parsedValue = Number(value);
  if (!Number.isFinite(parsedValue)) {
    throw new KafkaProtocolError(`Quota '${name}' must have a finite numeric value`);
  }
  return parsedValue;
}

async function readPasswordFile(path: string): Promise<string> {
  let password: string;
  try {
    password = (await readFile(path, 'utf8')).replace(/[\r\n]+$/u, '');
  } catch (cause) {
    throw new KafkaProtocolError(`SCRAM password file ${path} could not be read`, { cause });
  }
  if (password.length === 0) {
    throw new KafkaProtocolError('SCRAM password file must contain a password');
  }
  return password;
}

function parseScramUpsertion(
  user: string,
  mechanismName: string,
  value: string,
  passwordFromFile: string | undefined,
): { readonly name: string; readonly mechanism: KafkaScramMechanismName; readonly password: string; readonly iterations?: number } {
  const mechanism = parseScramMechanism(mechanismName);
  if (!value.startsWith('[') || !value.endsWith(']')) {
    throw new KafkaProtocolError(`${mechanism} requires a bracketed password assignment`);
  }
  const parameters = parseConfigAssignments(value.slice(1, -1));
  ensureUniqueConfigNames(parameters.map(({ name }) => name));
  const options = new Map(parameters.map(({ name, value: optionValue }) => [name, optionValue]));
  if ([...options.keys()].some((key) => key !== 'password' && key !== 'iterations')) {
    throw new KafkaProtocolError(`${mechanism} supports password and iterations assignments`);
  }
  const password = options.get('password') ?? passwordFromFile;
  if (password === undefined) {
    throw new KafkaProtocolError(`${mechanism} requires password=... or --password-file`);
  }
  const iterationsValue = options.get('iterations');
  if (iterationsValue === undefined) {
    return { name: user, mechanism, password };
  }
  if (!/^\d+$/u.test(iterationsValue)) {
    throw new KafkaProtocolError(`${mechanism} iterations must be an integer`);
  }
  const iterations = Number(iterationsValue);
  if (!Number.isSafeInteger(iterations) || iterations < 4_096 || iterations > 16_384) {
    throw new KafkaProtocolError(`${mechanism} iterations must be between 4096 and 16384`);
  }
  return { name: user, mechanism, password, iterations };
}

function parseScramMechanism(value: string): KafkaScramMechanismName {
  const mechanism = value.toUpperCase();
  if (mechanism === 'SCRAM-SHA-256' || mechanism === 'SCRAM-SHA-512') {
    return mechanism;
  }
  throw new KafkaProtocolError(`Unsupported SCRAM mechanism '${value}'`);
}

function formatQuotaEntity(entity: readonly { readonly entityType: string; readonly entityName: string | null }[]): string {
  return entity.map(({ entityType, entityName }) => {
    const label = quotaEntityLabel(entityType);
    return entityName === null ? `default ${label}` : `${label} '${entityName}'`;
  }).join(', ');
}

function quotaEntityLabel(entityType: string): string {
  if (entityType === 'user') {
    return 'user-principal';
  }
  if (entityType === 'client-id') {
    return 'client-id';
  }
  return entityType;
}

function sortResources<Resource extends ConfigResource>(resources: readonly Resource[]): Resource[] {
  return [...resources].sort((left, right) => left.resourceType - right.resourceType ||
    left.resourceName.localeCompare(right.resourceName));
}

function resourceTypeLabel(resourceType: number): string {
  switch (resourceType) {
    case kafkaConfigResourceTypes.topic: return 'topic';
    case kafkaConfigResourceTypes.broker: return 'broker';
    case kafkaConfigResourceTypes.brokerLogger: return 'broker logger';
    case kafkaConfigResourceTypes.clientMetrics: return 'client metrics';
    case kafkaConfigResourceTypes.group: return 'group';
    default: return `resource type ${resourceType}`;
  }
}

function throwOnError(errorCode: number, message: string | null, context: string): void {
  if (errorCode === 0) {
    return;
  }
  const errorName = kafkaErrorNames.get(errorCode) ?? `Kafka error ${errorCode}`;
  throw new KafkaBrokerError(errorCode, `Kafka could not ${context}: ${message ?? errorName}`);
}

function parseInteger(value: string, option: string, minimum: number, maximum: number): number {
  if (!/^\d+$/u.test(value)) {
    throw new KafkaProtocolError(`${option} must be an integer`);
  }
  const parsedValue = Number(value);
  if (!Number.isSafeInteger(parsedValue) || parsedValue < minimum || parsedValue > maximum) {
    throw new KafkaProtocolError(`${option} must be between ${minimum} and ${maximum}`);
  }
  return parsedValue;
}

void main().catch((error: unknown) => {
  process.stderr.write(`${error instanceof Error ? error.message : String(error)}\n`);
  process.exitCode = 1;
});
