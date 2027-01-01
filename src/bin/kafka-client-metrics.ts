#!/usr/bin/env node
import { randomUUID } from 'node:crypto';
import { parseArgs } from './cli-arguments.js';
import { KafkaClient, parseBrokerAddress } from '../client/kafka-client.js';
import { KafkaBrokerError, KafkaProtocolError } from '../errors.js';
import { kafkaConfigResourceTypes } from '../protocol/config-resources.js';
import { kafkaPlatformVersion } from '../version.js';
import { kafkaCommandConnectionOptions, loadKafkaCommandProperties } from './command-config.js';

type Action = 'alter' | 'delete' | 'describe' | 'list';
type ConfigOperation = 0 | 1;

interface ClientMetricsOptions {
  readonly action: Action;
  readonly bootstrapServer: string;
  readonly commandConfig: string | undefined;
  readonly name: string | undefined;
  readonly generateName: boolean;
  readonly interval: string | undefined;
  readonly metrics: string | undefined;
  readonly match: string | undefined;
}

interface ClientMetricsConfig {
  readonly name: string;
  readonly value: string | null;
}

function usage(): string {
  return [
    'Usage: kafka-client-metrics --bootstrap-server HOST:PORT [options]',
    '',
    'Example:',
    '  kafka-client-metrics --bootstrap-server localhost:9092 --list',
    '',
    'List, describe, create, update, or delete client metrics resources.',
    '',
    'Actions (choose one):',
    '  --list                               List client metrics resources',
    '  --describe                           Describe client metrics resources',
    '  --alter                              Create or update a client metrics resource',
    '  --delete                             Delete a client metrics resource',
    '',
    'Options:',
    '  --name NAME                          Client metrics resource name',
    '  --generate-name                      Generate a UUID for a new resource',
    '  --interval MS                        Metrics push interval; empty resets it',
    '  --metrics PREFIX[,PREFIX...]         Telemetry metric name prefixes',
    '  --match KEY=VALUE[,KEY=VALUE...]     Client selector conditions',
    '  --command-config FILE                Kafka admin client properties',
    '  -h, --help                           Show this help',
    '  --version                            Print the installed version',
    '',
  ].join('\n');
}

function joinedValues(values: readonly string[] | undefined): string | undefined {
  if (values === undefined) {
    return undefined;
  }
  return values.flatMap((value) => value.split(',')).join(',');
}

function selectAction(values: {
  readonly alter: boolean;
  readonly delete: boolean;
  readonly describe: boolean;
  readonly list: boolean;
}): Action {
  const selectedActions = (['alter', 'delete', 'describe', 'list'] as const)
    .filter((action) => values[action]);
  if (selectedActions.length !== 1) {
    throw new KafkaProtocolError('Choose exactly one of --alter, --delete, --describe, or --list');
  }
  return selectedActions[0]!;
}

function validateBootstrapServer(bootstrapServer: string | undefined): string {
  if (!bootstrapServer) {
    throw new KafkaProtocolError('--bootstrap-server must be specified');
  }
  const brokers = bootstrapServer.split(',').map((value) => value.trim()).filter(Boolean);
  if (brokers.length === 0) {
    throw new KafkaProtocolError('--bootstrap-server must contain one or more broker addresses');
  }
  for (const broker of brokers) {
    parseBrokerAddress(broker);
  }
  return bootstrapServer;
}

function validateInterval(interval: string | undefined): void {
  if (interval === undefined || interval === '') {
    return;
  }
  if (!/^-?\d+$/u.test(interval)) {
    throw new KafkaProtocolError('--interval must be an integer or an empty value to reset it');
  }
  const parsedInterval = Number(interval);
  if (!Number.isSafeInteger(parsedInterval) || parsedInterval < -0x8000_0000 || parsedInterval > 0x7fff_ffff) {
    throw new KafkaProtocolError('--interval must be a signed 32-bit integer or an empty value to reset it');
  }
}

function validateActionOptions(
  action: Action,
  name: string | undefined,
  generateName: boolean,
  interval: string | undefined,
  metrics: string | undefined,
  match: string | undefined,
): void {
  if (action === 'alter') {
    if ((name !== undefined && generateName) || (name === undefined && !generateName)) {
      throw new KafkaProtocolError('Choose exactly one of --name or --generate-name with --alter');
    }
    validateInterval(interval);
    return;
  }
  if (generateName || interval !== undefined || metrics !== undefined || match !== undefined) {
    throw new KafkaProtocolError('--generate-name, --interval, --metrics, and --match are only valid with --alter');
  }
  if (action === 'list' && name !== undefined) {
    throw new KafkaProtocolError('--name cannot be combined with --list');
  }
  if (action === 'delete' && name === undefined) {
    throw new KafkaProtocolError('--name must be specified with --delete');
  }
}

function parseOptions(args: readonly string[]): ClientMetricsOptions | undefined {
  const parsed = parseArgs({
    args: [...args],
    allowPositionals: false,
    options: {
      'bootstrap-server': { type: 'string' },
      'command-config': { type: 'string' },
      alter: { type: 'boolean', default: false },
      delete: { type: 'boolean', default: false },
      describe: { type: 'boolean', default: false },
      list: { type: 'boolean', default: false },
      name: { type: 'string' },
      'generate-name': { type: 'boolean', default: false },
      interval: { type: 'string' },
      metrics: { type: 'string', multiple: true },
      match: { type: 'string', multiple: true },
      help: { type: 'boolean', short: 'h', default: false },
      version: { type: 'boolean', default: false },
    },
  });
  if (parsed.values.help || (args.length === 0 && !parsed.values.version)) {
    process.stdout.write(usage());
    return undefined;
  }
  if (parsed.values.version) {
    process.stdout.write(`Kafka Platform ${kafkaPlatformVersion}\n`);
    return undefined;
  }

  const action = selectAction(parsed.values);
  const bootstrapServer = validateBootstrapServer(parsed.values['bootstrap-server']);
  const name = parsed.values.name;
  const generateName = parsed.values['generate-name'];
  const interval = parsed.values.interval;
  const metrics = joinedValues(parsed.values.metrics);
  const match = joinedValues(parsed.values.match);
  validateActionOptions(action, name, generateName, interval, metrics, match);

  return {
    action,
    bootstrapServer,
    commandConfig: parsed.values['command-config'],
    name,
    generateName,
    interval,
    metrics,
    match,
  };
}

async function listClientMetricsNames(client: KafkaClient): Promise<string[]> {
  const response = await client.admin.configs.listConfigResources({
    resourceTypes: [kafkaConfigResourceTypes.clientMetrics],
  });
  if (response.errorCode !== 0) {
    throw new KafkaBrokerError(response.errorCode, 'Kafka could not list client metrics resources');
  }
  return response.resources
    .filter((resource) => resource.resourceType === kafkaConfigResourceTypes.clientMetrics)
    .map((resource) => resource.resourceName);
}

async function getClientMetricsConfig(client: KafkaClient, name: string): Promise<ClientMetricsConfig[]> {
  const response = await client.admin.configs.describeConfigs({
    resources: [{ resourceType: kafkaConfigResourceTypes.clientMetrics, resourceName: name }],
  });
  const result = response.results.find((resource) =>
    resource.resourceType === kafkaConfigResourceTypes.clientMetrics && resource.resourceName === name);
  if (!result) {
    throw new KafkaProtocolError(`Kafka did not return client metrics config for '${name}'`);
  }
  if (result.errorCode !== 0) {
    throw new KafkaBrokerError(result.errorCode, result.errorMessage ?? `Kafka could not describe client metrics resource '${name}'`);
  }
  return result.configs.map((config) => ({ name: config.name, value: config.value }));
}

async function listClientMetrics(client: KafkaClient): Promise<void> {
  const names = await listClientMetricsNames(client);
  process.stdout.write(names.join('\n') + '\n');
}

async function describeClientMetrics(client: KafkaClient, name: string | undefined): Promise<void> {
  const names = await listClientMetricsNames(client);
  if (name !== undefined && !names.includes(name)) {
    process.stdout.write(`The client metric resource ${name} doesn't exist and doesn't have dynamic config.\n`);
    return;
  }
  for (const entityName of name === undefined ? names : [name]) {
    process.stdout.write(`Client metrics configs for ${entityName} are:\n`);
    for (const config of await getClientMetricsConfig(client, entityName)) {
      process.stdout.write(`  ${config.name}=${config.value ?? 'null'}\n`);
    }
  }
}

function assertConfigResponse(
  response: Awaited<ReturnType<KafkaClient['admin']['configs']['incrementalAlterConfigs']>>,
  name: string,
  action: string,
): void {
  const results = response.responses.filter((result) =>
    result.resourceType === kafkaConfigResourceTypes.clientMetrics && result.resourceName === name);
  if (results.length !== 1) {
    throw new KafkaProtocolError(`Kafka did not return one ${action} result for client metrics resource '${name}'`);
  }
  const result = results[0]!;
  if (result.errorCode !== 0) {
    throw new KafkaBrokerError(result.errorCode, result.errorMessage ?? `Kafka could not ${action} client metrics resource '${name}'`);
  }
}

async function alterClientMetrics(client: KafkaClient, options: ClientMetricsOptions): Promise<void> {
  const name = options.generateName ? randomUUID() : options.name!;
  const configs: Array<{ readonly name: string; readonly operation: ConfigOperation; readonly value: string | null }> = [];
  for (const [configName, value] of [
    ['interval.ms', options.interval],
    ['metrics', options.metrics],
    ['match', options.match],
  ] as const) {
    if (value !== undefined) {
      configs.push({ name: configName, operation: value === '' ? 1 : 0, value: value === '' ? null : value });
    }
  }
  const response = await client.admin.configs.incrementalAlterConfigs({
    resources: [{ resourceType: kafkaConfigResourceTypes.clientMetrics, resourceName: name, configs }],
  });
  assertConfigResponse(response, name, 'alter');
  process.stdout.write(`Altered client metrics config for ${name}.\n`);
}

async function deleteClientMetrics(client: KafkaClient, name: string): Promise<void> {
  const configs = await getClientMetricsConfig(client, name);
  if (configs.length > 0) {
    const response = await client.admin.configs.incrementalAlterConfigs({
      resources: [{
        resourceType: kafkaConfigResourceTypes.clientMetrics,
        resourceName: name,
        configs: configs.map(({ name: configName }) => ({ name: configName, operation: 1, value: null })),
      }],
    });
    assertConfigResponse(response, name, 'delete');
  }
  process.stdout.write(`Deleted client metrics config for ${name}.\n`);
}

async function run(options: ClientMetricsOptions): Promise<void> {
  const properties = await loadKafkaCommandProperties(options.commandConfig);
  const brokers = options.bootstrapServer.split(',').map((value) => value.trim()).filter(Boolean);
  const connectionOptions = await kafkaCommandConnectionOptions(properties);
  const client = new KafkaClient({
    brokers,
    clientId: properties.get('client.id') ?? 'kafka-client-metrics',
    enableMetricsPush: false,
    ...connectionOptions,
  });
  try {
    switch (options.action) {
      case 'list':
        await listClientMetrics(client);
        return;
      case 'describe':
        await describeClientMetrics(client, options.name);
        return;
      case 'alter':
        await alterClientMetrics(client, options);
        return;
      case 'delete':
        await deleteClientMetrics(client, options.name!);
        return;
    }
  } finally {
    await client.disconnectAsync();
  }
}

try {
  const options = parseOptions(process.argv.slice(2));
  if (options) {
    void run(options).catch((cause: unknown) => {
      process.stderr.write(`kafka-client-metrics: ${cause instanceof Error ? cause.message : String(cause)}\n`);
      process.exitCode = 1;
    });
  }
} catch (cause) {
  process.stderr.write(`kafka-client-metrics: ${cause instanceof Error ? cause.message : String(cause)}\n`);
  process.stderr.write(usage());
  process.exitCode = 1;
}
