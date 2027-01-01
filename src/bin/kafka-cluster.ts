#!/usr/bin/env node
import { parseArgs } from './cli-arguments.js';
import { KafkaClient, parseBrokerAddress, type KafkaBrokerAddress } from '../client/index.js';
import { KafkaBrokerError, KafkaProtocolError } from '../errors.js';
import { describeClusterControllerEndpoint } from '../protocol/describe-cluster.js';
import { unsupportedVersion } from '../protocol/error-codes.js';
import { loadKafkaCommandConnectionOptions } from './command-config.js';
import { runKafkaApiVersions } from './kafka-api-versions.js';

const parsed = parseArgs({
  options: {
    'bootstrap-server': { type: 'string', multiple: true, short: 'b' },
    'bootstrap-controller': { type: 'string', multiple: true, short: 'C' },
    'command-config': { type: 'string', short: 'c' },
    config: { type: 'string' },
    id: { type: 'string', short: 'i' },
    'include-fenced-brokers': { type: 'boolean', default: false },
    help: { type: 'boolean', short: 'h', default: false },
  },
  allowPositionals: true,
});

async function main(): Promise<void> {
  const command = parsed.positionals[0];
  if (parsed.values.help || command === undefined) {
    showHelp();
    return;
  }
  if (parsed.positionals.length !== 1) {
    throw new KafkaProtocolError('kafka-cluster accepts one command');
  }
  switch (command) {
    case 'api-versions':
      await runApiVersions();
      return;
    case 'cluster-id':
      await runClusterId();
      return;
    case 'unregister':
      await runUnregister('broker');
      return;
    case 'unregister-controller':
      await runUnregister('controller');
      return;
    case 'list-endpoints':
      await runListEndpoints();
      return;
    default:
      throw new KafkaProtocolError(`Unknown kafka-cluster command ${command}`);
  }
}

function showHelp(): void {
  process.stdout.write(
    'Usage: kafka-cluster <command> [options]\n\n' +
    'Example:\n' +
    '  kafka-cluster cluster-id --bootstrap-server localhost:9092\n\n' +
    'Commands:\n' +
    '  api-versions         Display supported Kafka API versions on each node\n' +
    '  cluster-id           Display the cluster ID\n' +
    '  list-endpoints       Display broker or controller endpoints\n' +
    '  unregister           Remove an inactive broker from cluster metadata\n' +
    '  unregister-controller Remove a stopped controller from cluster metadata\n\n' +
    'Options:\n' +
    '  --bootstrap-server, -b <host:port>       Broker address (repeat or comma-separate)\n' +
    '  --bootstrap-controller, -C <host:port>   Controller address (repeat or comma-separate)\n' +
    '  --command-config, -c <path>              Kafka client connection properties\n' +
    '  --config <path>                          Deprecated alias for --command-config\n' +
    '  --id, -i <id>                            Broker or controller ID to unregister\n' +
    '  --include-fenced-brokers                 Include fenced brokers in list-endpoints\n' +
    '  --version                                Print the installed version\n' +
    '  -h, --help                               Show this help\n',
  );
}

async function runApiVersions(): Promise<void> {
  const brokerBootstraps = parseBootstrapValues(parsed.values['bootstrap-server'] ?? [], 'bootstrap-server');
  const controllerBootstraps = parseBootstrapValues(parsed.values['bootstrap-controller'] ?? [], 'bootstrap-controller');
  if ((brokerBootstraps.length === 0) === (controllerBootstraps.length === 0)) {
    throw new KafkaProtocolError('kafka-cluster api-versions requires exactly one of --bootstrap-server or --bootstrap-controller');
  }
  const controllers = controllerBootstraps.length > 0;
  const bootstrapAddresses = controllers ? controllerBootstraps : brokerBootstraps;
  await runKafkaApiVersions({
    bootstrapAddresses,
    controllers,
    commandConfig: commandConfigPath(),
  });
}

async function runClusterId(): Promise<void> {
  const bootstrap = resolveBootstrapAddresses();
  const client = await createClusterClient();
  try {
    const cluster = await client.admin.cluster.describeCluster(bootstrap.controllers
      ? { endpointType: describeClusterControllerEndpoint }
      : {});
    process.stdout.write(cluster.clusterId
      ? `Cluster ID: ${cluster.clusterId}\n`
      : 'No cluster ID found. The Kafka version is probably too old.\n');
  } finally {
    client.disconnect();
  }
}

async function runUnregister(kind: 'broker' | 'controller'): Promise<void> {
  const id = parseNodeId(parsed.values.id);
  const client = await createClusterClient();
  try {
    try {
      if (kind === 'broker') {
        await client.admin.cluster.unregisterBroker(id);
      } else {
        await client.admin.cluster.unregisterController(id);
      }
      process.stdout.write(`${kind === 'broker' ? 'Broker' : 'Controller'} ${id} is no longer registered.\n`);
    } catch (cause) {
      if (cause instanceof KafkaBrokerError && cause.errorCode === unsupportedVersion) {
        process.stdout.write(`The target cluster does not support the ${kind} unregistration API.\n`);
        return;
      }
      throw cause;
    }
  } finally {
    client.disconnect();
  }
}

async function runListEndpoints(): Promise<void> {
  const { controllers } = resolveBootstrapAddresses();
  if (controllers && (parsed.values['include-fenced-brokers'] ?? false)) {
    throw new KafkaProtocolError('--include-fenced-brokers is only supported with --bootstrap-server');
  }
  const client = await createClusterClient();
  try {
    const cluster = await client.admin.cluster.describeCluster({
      ...(controllers ? { endpointType: describeClusterControllerEndpoint } : {}),
      includeFencedBrokers: parsed.values['include-fenced-brokers'] ?? false,
    });
    const nodes = [...cluster.brokers].sort((left, right) => left.brokerId - right.brokerId);
    const headers = controllers
      ? ['ID', 'HOST', 'PORT', 'RACK', 'ENDPOINT_TYPE']
      : ['ID', 'HOST', 'PORT', 'RACK', 'STATE', 'ENDPOINT_TYPE'];
    const rows = nodes.map((node) => controllers
      ? [String(node.brokerId), node.host, String(node.port), node.rack ?? 'null', 'controller']
      : [String(node.brokerId), node.host, String(node.port), node.rack ?? 'null', node.isFenced ? 'fenced' : 'unfenced', 'broker']);
    printTable(headers, rows);
  } finally {
    client.disconnect();
  }
}

async function createClusterClient(): Promise<KafkaClient> {
  const bootstrap = resolveBootstrapAddresses();
  const connectionOptions = await loadKafkaCommandConnectionOptions(commandConfigPath());
  return new KafkaClient({
    ...(bootstrap.controllers ? { controllers: bootstrap.addresses } : { brokers: bootstrap.addresses }),
    ...connectionOptions,
    clientId: 'kafka-cluster',
    enableMetricsPush: false,
  });
}

function resolveBootstrapAddresses(): { readonly controllers: boolean; readonly addresses: readonly string[] } {
  const brokerBootstraps = parseBootstrapValues(parsed.values['bootstrap-server'] ?? [], 'bootstrap-server');
  const controllerBootstraps = parseBootstrapValues(parsed.values['bootstrap-controller'] ?? [], 'bootstrap-controller');
  if ((brokerBootstraps.length === 0) === (controllerBootstraps.length === 0)) {
    throw new KafkaProtocolError('kafka-cluster requires exactly one of --bootstrap-server or --bootstrap-controller');
  }
  return controllerBootstraps.length > 0
    ? { controllers: true, addresses: controllerBootstraps }
    : { controllers: false, addresses: brokerBootstraps };
}

function commandConfigPath(): string | undefined {
  const commandConfig = parsed.values['command-config'];
  const deprecatedConfig = parsed.values.config;
  if (commandConfig !== undefined && deprecatedConfig !== undefined) {
    throw new KafkaProtocolError('--config and --command-config cannot be specified together');
  }
  if (deprecatedConfig !== undefined) {
    process.stdout.write('Option --config is deprecated. Use --command-config instead.\n');
  }
  return commandConfig ?? deprecatedConfig;
}

function parseNodeId(value: string | undefined): number {
  if (value === undefined || !/^(0|[1-9]\d*)$/u.test(value)) {
    throw new KafkaProtocolError('Unregister commands require a non-negative --id');
  }
  const id = Number(value);
  if (!Number.isSafeInteger(id) || id > 0x7fff_ffff) {
    throw new KafkaProtocolError('--id must be a non-negative INT32');
  }
  return id;
}

function printTable(headers: readonly string[], rows: readonly (readonly string[])[]): void {
  const widths = headers.map((header, index) => Math.max(header.length, ...rows.map((row) => row[index]?.length ?? 0)));
  process.stdout.write(`${headers.map((header, index) => header.padEnd(widths[index] ?? 0)).join('  ')}\n`);
  for (const row of rows) {
    process.stdout.write(`${row.map((value, index) => value.padEnd(widths[index] ?? 0)).join('  ').trimEnd()}\n`);
  }
}

function parseBootstrapValues(values: readonly string[], optionName: string): string[] {
  const addresses = values.flatMap((value) => value.split(',').map((address) => address.trim()));
  if (addresses.some((address) => address.length === 0)) {
    throw new KafkaProtocolError(`--${optionName} contains an empty address`);
  }
  const unique = new Set<string>();
  for (const address of addresses) {
    const parsedAddress = parseBrokerAddress(address);
    unique.add(formatAddress(parsedAddress));
  }
  return [...unique];
}

function formatAddress(address: KafkaBrokerAddress): string {
  const host = address.host.includes(':') ? `[${address.host}]` : address.host;
  return `${host}:${address.port}`;
}

void main().catch((error: unknown) => {
  process.stderr.write(`${error instanceof Error ? error.message : String(error)}\n`);
  process.exitCode = 1;
});
