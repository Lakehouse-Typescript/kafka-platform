#!/usr/bin/env node
import { parseArgs } from './cli-arguments.js';
import { KafkaProtocolError } from '../errors.js';
import type { KafkaBootstrapVoter, KafkaControllerEndpoint, KafkaStaticControllerVoter } from '../storage/bootstrap-snapshot.js';
import {
  kafka44FeatureDependencies,
  kafka44FeatureLevelsForMetadataVersion,
  kafka44MetadataVersionForLevel,
  resolveKafka44MetadataVersion,
} from '../protocol/features.js';
import { formatKafkaStorage, generateKafkaUuid } from '../storage/storage-format.js';
import {
  formatKafkaStorageInfo,
  inspectKafkaStorage,
  kafkaStorageDirectoriesFromProperties,
  loadKafkaPropertiesFile,
  loadKafkaStorageToolConfig,
} from '../storage/storage-tool.js';
import { parseKafkaStaticControllerVoters } from '../storage/static-controller-voters.js';
import { parseKafkaControllerBootstrapServers } from '../storage/controller-bootstrap-servers.js';
import { normalizeKafkaUuidOptionArguments } from './uuid-option-arguments.js';

const parsed = parseArgs({
  args: normalizeKafkaUuidOptionArguments(process.argv.slice(2), 'cluster-id', 't'),
  options: {
    'cluster-id': { type: 'string', short: 't' },
    config: { type: 'string', short: 'c' },
    'node-id': { type: 'string', default: process.env.KAFKA_NODE_ID },
    'log-dir': { type: 'string', multiple: true },
    'controller-listener': { type: 'string', default: process.env.KAFKA_CONTROLLER_LISTENER },
    'controller-host': { type: 'string', default: process.env.KAFKA_CONTROLLER_HOST },
    'controller-port': { type: 'string', default: process.env.KAFKA_CONTROLLER_PORT },
    'controller-voter': { type: 'string', multiple: true },
    standalone: { type: 'boolean', short: 's', default: false },
    'initial-controllers': { type: 'string', short: 'I' },
    'no-initial-controllers': { type: 'boolean', short: 'N', default: false },
    'release-version': { type: 'string', short: 'r' },
    feature: { type: 'string', short: 'f', multiple: true },
    'ignore-formatted': { type: 'boolean', default: false },
    help: { type: 'boolean', short: 'h', default: false },
  },
  allowPositionals: true,
});

function integerOption(name: string, value: string): number {
  if (!/^-?\d+$/u.test(value)) {
    throw new KafkaProtocolError(`--${name} must be an integer`);
  }
  const parsedValue = Number(value);
  if (!Number.isSafeInteger(parsedValue)) {
    throw new KafkaProtocolError(`--${name} must be an integer`);
  }
  return parsedValue;
}

async function main(): Promise<void> {
  const command = parsed.positionals[0];
  if (parsed.values.help || command === undefined) {
    showHelp();
    return;
  }
  if (parsed.positionals.length !== 1) {
    throw new KafkaProtocolError('Kafka storage command accepts one command name');
  }
  const handler = storageCommands[command];
  if (!handler) {
    throw new KafkaProtocolError(`Kafka storage command ${command} is not supported`);
  }
  await handler();
}

function showHelp(): void {
  process.stdout.write(
    'Usage: kafka-storage <command> [options]\n\n' +
    'Example:\n' +
    '  kafka-storage random-uuid\n\n' +
    'Commands:\n' +
    '  random-uuid                  Print a random Kafka UUID\n' +
    '  info                         Inspect configured storage directories\n' +
    '  format                       Format Kafka storage directories\n' +
    '  version-mapping              Map a Kafka release to its feature levels\n' +
    '  feature-dependencies         Show the dependencies for feature levels\n\n' +
    'Info options:\n' +
    '  --config, -c <path>          Kafka properties file (required)\n\n' +
    'Format configuration:\n' +
    '  --config, -c <path>          Kafka properties file (reads process.roles, node.id, log.dirs, metadata.log.dir, controller.listener.names, and quorum settings)\n\n' +
    'Version mapping options:\n' +
    '  --release-version, -r <version>  Kafka release (default: 4.4)\n\n' +
    'Feature dependency options:\n' +
    '  --feature, -f <name=level>   Feature to inspect (repeat for multiple features)\n\n' +
    'Format options:\n' +
    '  --cluster-id, -t <id>        Cluster UUID (required)\n' +
    '  --node-id <number>           Node ID (default: 1)\n' +
    '  --log-dir <path>             Storage directory (repeat for additional directories; default: ./data/kafka)\n' +
    '  --release-version, -r <version>  Initial metadata release (default: 4.4)\n' +
    '  --feature, -f <name=level>   Override an initial feature level (repeat for features)\n' +
    '  --ignore-formatted           Keep matching formatted directories and format empty ones\n' +
    '  --controller-listener <name> Initial controller listener (default: CONTROLLER)\n' +
    '  --controller-host <host>     Initial controller host (default: 127.0.0.1)\n' +
    '  --controller-port <number>   Initial controller port (default: 9093)\n' +
    '  --controller-voter <id,uuid,host,port>  Add a fixed KRaft voter (repeat for each node)\n' +
    '                                 Use the same voter list when formatting every node\n' +
    '  --standalone, -s             Initialize a single-node dynamic quorum\n' +
    '  --initial-controllers, -I <list>  Set dynamic voters as id@host:port:directory entries\n' +
    '                                 Reuse the same list when formatting each controller\n' +
    '  --no-initial-controllers, -N Initialize dynamic metadata without initial voters\n' +
    '  --version                    Print the installed version\n' +
    '  -h, --help                   Show this help\n',
  );
}

async function runInfo(): Promise<void> {
  const configPath = parsed.values.config;
  if (!configPath) {
    throw new KafkaProtocolError('kafka-storage info requires --config');
  }
  const config = await loadKafkaStorageToolConfig(configPath);
  const info = await inspectKafkaStorage(config);
  process.stdout.write(formatKafkaStorageInfo(info));
  if (info.problems.length > 0) {
    process.exitCode = 1;
  }
}

function runVersionMapping(): void {
  const releaseVersion = parsed.values['release-version'] ?? '4.4';
  const metadataVersion = resolveKafka44MetadataVersion(releaseVersion);
  for (const [name, featureLevel] of kafka44FeatureLevelsForMetadataVersion(metadataVersion.featureLevel)) {
    const suffix = name === 'metadata.version' ? ` (${metadataVersion.version})` : '';
    process.stdout.write(`${name}=${featureLevel}${suffix}\n`);
  }
}

function runFeatureDependencies(): void {
  const featureArguments = parsed.values.feature ?? [];
  if (featureArguments.length === 0) {
    throw new KafkaProtocolError('kafka-storage feature-dependencies requires at least one --feature');
  }
  for (const featureArgument of featureArguments) {
    const { name, featureLevel } = parseFeatureArgument(featureArgument);
    process.stdout.write(formatFeatureDependencies(name, featureLevel));
  }
}

function parseFeatureArgument(featureArgument: string): { readonly name: string; readonly featureLevel: number } {
  const separator = featureArgument.indexOf('=');
  if (separator < 1) {
    throw new KafkaProtocolError(`Invalid feature format: ${featureArgument}. Expected feature=level`);
  }
  const name = featureArgument.slice(0, separator).trim();
  const levelText = featureArgument.slice(separator + 1).trim();
  if (!/^-?\d+$/u.test(levelText)) {
    throw new KafkaProtocolError(`Invalid feature level ${levelText} for feature ${name}`);
  }
  const featureLevel = Number(levelText);
  if (!Number.isSafeInteger(featureLevel) || featureLevel < -0x8000 || featureLevel > 0x7fff) {
    throw new KafkaProtocolError(`Invalid feature level ${levelText} for feature ${name}`);
  }
  return { name, featureLevel };
}

function formatFeatureDependencies(name: string, featureLevel: number): string {
  const dependencies = kafka44FeatureDependencies(name, featureLevel);
  if (name === 'metadata.version') {
    const version = kafka44MetadataVersionForLevel(featureLevel);
    return `${name}=${featureLevel} (${version.version}) has no dependencies.\n`;
  }
  if (dependencies.length === 0) {
    return `${name}=${featureLevel} has no dependencies.\n`;
  }
  return `${name}=${featureLevel} requires:\n${dependencies.map((dependency) => {
    const suffix = dependency.metadataVersion ? ` (${dependency.metadataVersion.version})` : '';
    return ` ${dependency.name}=${dependency.featureLevel}${suffix}`;
  }).join('\n')}\n`;
}

function formatMetadataVersion(): number {
  const features = (parsed.values.feature ?? []).map(parseFeatureArgument);
  const metadataVersionFeatures = features.filter(({ name }) => name === 'metadata.version');
  if (metadataVersionFeatures.length > 1) {
    throw new KafkaProtocolError('metadata.version can be specified only once');
  }
  if (metadataVersionFeatures.length > 0 && parsed.values['release-version'] !== undefined) {
    throw new KafkaProtocolError('Choose either --release-version or --feature metadata.version=...');
  }
  return metadataVersionFeatures.length > 0
    ? kafka44MetadataVersionForLevel(metadataVersionFeatures[0]!.featureLevel).featureLevel
    : resolveKafka44MetadataVersion(parsed.values['release-version'] ?? '4.4').featureLevel;
}

async function runFormat(): Promise<void> {
  const clusterId = parsed.values['cluster-id'];
  if (!clusterId) {
    throw new KafkaProtocolError('kafka-storage format requires --cluster-id');
  }
  const properties = parsed.values.config ? await loadKafkaPropertiesFile(parsed.values.config) : new Map<string, string>();
  const config = resolveStorageFormatConfig(properties, parsed.values.config !== undefined);
  const featureOverrides = (parsed.values.feature ?? [])
    .map(parseFeatureArgument)
    .filter(({ name }) => name !== 'metadata.version');
  const metadataVersion = formatMetadataVersion();
  const identity = await formatKafkaStorage({
    clusterId,
    nodeId: config.nodeId,
    logDirectory: config.logDirectory,
    logDirectories: config.logDirectories.slice(1),
    controllerEndpoint: config.controllerEndpoint,
    ...(config.staticControllerVoters === undefined
      ? {}
      : { staticControllerVoters: config.staticControllerVoters, kraftVersion: 0 }),
    ...(config.quorum.controllerVoters === undefined ? {} : { controllerVoters: config.quorum.controllerVoters }),
    metadataVersion,
    featureOverrides,
    ignoreFormatted: parsed.values['ignore-formatted'],
    noInitialControllers: config.quorum.noInitialControllers,
  });
  process.stdout.write(
    'Kafka storage format completed for ' + config.logDirectories.join(', ') + ' in cluster ' + identity.clusterId +
      ' on node ' + identity.nodeId + ' with directory ID ' + identity.directoryId + '\n',
  );
}

function resolveStorageFormatConfig(
  properties: ReadonlyMap<string, string>,
  hasConfig: boolean,
) {
  const nodeId = integerOption('node-id', parsed.values['node-id'] ?? properties.get('node.id') ?? '1');
  const propertyDirectories = !hasConfig
    ? []
    : kafkaStorageDirectoriesFromProperties(properties);
  let logDirectories = parsed.values['log-dir'];
  if (!logDirectories?.length) {
    logDirectories = !hasConfig
      ? [process.env.KAFKA_LOG_DIR ?? './data/kafka']
      : propertyDirectories;
  }
  const logDirectory = logDirectories[0];
  if (!logDirectory) {
    throw new KafkaProtocolError('kafka-storage format requires at least one --log-dir');
  }
  const configuredListenerNames = properties.get('controller.listener.names')?.split(',').map((value) => value.trim()) ?? [];
  const listenerName = parsed.values['controller-listener'] ?? configuredListenerNames[0] ?? 'CONTROLLER';
  const configuredEndpoint = configuredControllerEndpoint(properties, listenerName);
  const controllerQuorum = resolveFormatControllerQuorum(
    properties,
    nodeId,
    listenerName,
    configuredEndpoint,
    hasConfig,
  );
  const controllerEndpoint = controllerQuorum.processRoles.length === 1 &&
    controllerQuorum.processRoles[0] === 'broker'
    ? controllerQuorum.bootstrapControllerEndpoints?.[0] ??
      controllerQuorum.staticControllerVoters?.[0]?.endpoints[0] ?? configuredEndpoint
    : configuredEndpoint;
  return {
    nodeId,
    logDirectory,
    logDirectories,
    listenerName,
    controllerEndpoint,
    ...controllerQuorum,
  };
}

function resolveFormatControllerQuorum(
  properties: ReadonlyMap<string, string>,
  nodeId: number,
  listenerName: string,
  controllerEndpoint: KafkaControllerEndpoint,
  hasConfig: boolean,
) {
  const configuredVoters = properties.get('controller.quorum.voters');
  const staticControllerVoters = configuredVoters?.trim()
    ? parseKafkaStaticControllerVoters(configuredVoters, listenerName)
    : undefined;
  const processRoles = kafkaProcessRoles(properties, hasConfig);
  const bootstrapServers = properties.get('controller.quorum.bootstrap.servers');
  if (staticControllerVoters !== undefined && bootstrapServers?.trim()) {
    throw new KafkaProtocolError('Use either controller.quorum.voters or controller.quorum.bootstrap.servers');
  }
  const bootstrapControllerEndpoints = bootstrapServers?.trim()
    ? parseKafkaControllerBootstrapServers(bootstrapServers, listenerName)
    : undefined;
  if (processRoles.length === 1 && processRoles[0] === 'broker' &&
    staticControllerVoters === undefined && bootstrapControllerEndpoints === undefined) {
    throw new KafkaProtocolError(
      'A broker-only process requires controller.quorum.voters or controller.quorum.bootstrap.servers',
    );
  }
  const quorum = resolveFormatQuorumSelection(
    nodeId,
    listenerName,
    controllerEndpoint,
    staticControllerVoters,
    processRoles,
    hasConfig,
  );
  if (quorum.noInitialControllers && processRoles.includes('controller') &&
    bootstrapControllerEndpoints === undefined) {
    throw new KafkaProtocolError(
      'A controller formatted without initial voters requires controller.quorum.bootstrap.servers',
    );
  }
  return {
    ...(staticControllerVoters === undefined ? {} : { staticControllerVoters }),
    processRoles,
    ...(bootstrapControllerEndpoints === undefined ? {} : { bootstrapControllerEndpoints }),
    quorum,
  };
}

function kafkaProcessRoles(properties: ReadonlyMap<string, string>, hasConfig: boolean): string[] {
  const processRoles = properties.get('process.roles')?.split(',').map((value) => value.trim()).filter(Boolean) ?? [];
  if (hasConfig && processRoles.length === 0) {
    throw new KafkaProtocolError('Kafka storage format requires KRaft process.roles in the configuration');
  }
  if (processRoles.some((role) => role !== 'broker' && role !== 'controller') ||
    new Set(processRoles).size !== processRoles.length) {
    throw new KafkaProtocolError('Kafka configuration process.roles must contain broker, controller, or both');
  }
  return processRoles;
}

function configuredControllerEndpoint(
  properties: ReadonlyMap<string, string>,
  listenerName: string,
): KafkaControllerEndpoint {
  const listenerEndpoint = configuredListenerEndpoint(properties, listenerName);
  return {
    name: listenerName,
    host: parsed.values['controller-host'] ?? listenerEndpoint?.host ?? '127.0.0.1',
    port: parsed.values['controller-port'] === undefined
      ? listenerEndpoint?.port ?? 9093
      : integerOption('controller-port', parsed.values['controller-port']),
  };
}

function configuredListenerEndpoint(
  properties: ReadonlyMap<string, string>,
  listenerName: string,
): { readonly host: string; readonly port: number } | undefined {
  for (const key of ['advertised.listeners', 'listeners']) {
    const configuredListeners = properties.get(key);
    if (configuredListeners === undefined) {
      continue;
    }
    for (const listener of configuredListeners.split(',')) {
      const separator = listener.indexOf('://');
      if (separator < 1 || listener.slice(0, separator).trim().toUpperCase() !== listenerName.toUpperCase()) {
        continue;
      }
      return parseListenerAddress(listener.slice(separator + 3).trim(), key);
    }
  }
  return undefined;
}

function parseListenerAddress(
  address: string,
  propertyName: string,
): { readonly host: string; readonly port: number } {
  let host: string;
  let portText: string;
  if (address.startsWith('[')) {
    const closeBracket = address.indexOf(']');
    if (closeBracket < 2 || address[closeBracket + 1] !== ':') {
      throw new KafkaProtocolError(`Kafka ${propertyName} contains an invalid controller listener`);
    }
    host = address.slice(1, closeBracket);
    portText = address.slice(closeBracket + 2);
  } else {
    const separator = address.lastIndexOf(':');
    if (separator < 0) {
      throw new KafkaProtocolError(`Kafka ${propertyName} contains an invalid controller listener`);
    }
    host = address.slice(0, separator);
    portText = address.slice(separator + 1);
  }
  return {
    host: host || '127.0.0.1',
    port: integerOption('configured controller port', portText),
  };
}

function resolveFormatQuorumSelection(
  nodeId: number,
  listenerName: string,
  controllerEndpoint: KafkaControllerEndpoint,
  staticControllerVoters: readonly KafkaStaticControllerVoter[] | undefined,
  processRoles: readonly string[],
  hasConfig: boolean,
): { readonly controllerVoters?: readonly KafkaBootstrapVoter[]; readonly noInitialControllers: boolean } {
  const initialControllers = parsed.values['initial-controllers'];
  const configuredVoters = parsed.values['controller-voter'];
  const explicitNoInitialControllers = parsed.values['no-initial-controllers'];
  const hasSelection = parsed.values.standalone || initialControllers !== undefined ||
    explicitNoInitialControllers || configuredVoters !== undefined;
  const selectionCount = Number(parsed.values.standalone) + Number(initialControllers !== undefined) +
    Number(explicitNoInitialControllers) + Number(configuredVoters !== undefined);
  if (selectionCount > 1) {
    throw new KafkaProtocolError(
      'Choose only one of --standalone, --initial-controllers, --no-initial-controllers, or --controller-voter',
    );
  }
  if (staticControllerVoters !== undefined && hasSelection) {
    throw new KafkaProtocolError('Kafka storage format cannot combine controller.quorum.voters with dynamic quorum options');
  }
  const hasControllerRole = processRoles.includes('controller');
  if (hasConfig && staticControllerVoters === undefined && hasControllerRole && !hasSelection) {
    throw new KafkaProtocolError(
      'A dynamic controller configuration requires --standalone, --initial-controllers, or --no-initial-controllers',
    );
  }
  if (parsed.values.standalone && hasConfig && !hasControllerRole) {
    throw new KafkaProtocolError('--standalone requires a controller in process.roles');
  }

  const noInitialControllers = explicitNoInitialControllers;
  let controllerVoters: readonly KafkaBootstrapVoter[] | undefined;
  if (initialControllers !== undefined) {
    controllerVoters = parseInitialControllers(initialControllers, listenerName);
  } else if (parsed.values.standalone) {
    controllerVoters = [createStandaloneVoter(nodeId, controllerEndpoint)];
  } else if (noInitialControllers) {
    controllerVoters = [];
  } else if (configuredVoters !== undefined) {
    controllerVoters = parseControllerVoters(configuredVoters, listenerName);
  }
  return {
    ...(controllerVoters === undefined ? {} : { controllerVoters }),
    noInitialControllers,
  };
}

function createStandaloneVoter(nodeId: number, controllerEndpoint: KafkaControllerEndpoint): KafkaBootstrapVoter {
  return {
    nodeId,
    directoryId: generateKafkaUuid(),
    endpoints: [controllerEndpoint],
    minSupportedKRaftVersion: 0,
    maxSupportedKRaftVersion: 1,
  };
}

function parseControllerVoters(values: readonly string[], listenerName: string): KafkaBootstrapVoter[] {
  return values.map((value) => {
    const fields = value.split(',');
    if (fields.length !== 4) {
      throw new KafkaProtocolError('--controller-voter must use nodeId,directoryId,host,port');
    }
    const [voterNodeId, directoryId, host, port] = fields;
    if (directoryId === undefined || host === undefined || host.length === 0 || port === undefined) {
      throw new KafkaProtocolError('--controller-voter must use nodeId,directoryId,host,port');
    }
    return {
      nodeId: integerOption('controller-voter node ID', voterNodeId ?? ''),
      directoryId,
      endpoints: [{ name: listenerName, host, port: integerOption('controller-voter port', port) }],
      minSupportedKRaftVersion: 0,
      maxSupportedKRaftVersion: 1,
    };
  });
}

function parseInitialControllers(value: string, listenerName: string): KafkaBootstrapVoter[] {
  if (value.trim().length === 0) {
    throw new KafkaProtocolError('--initial-controllers requires at least one voter');
  }
  return value.split(',').map((entry) => {
    const at = entry.indexOf('@');
    const directorySeparator = entry.lastIndexOf(':');
    if (at < 1 || directorySeparator <= at + 1 || directorySeparator === entry.length - 1) {
      throw new KafkaProtocolError('--initial-controllers entries must use id@host:port:directory');
    }
    const nodeId = integerOption('initial controller node ID', entry.slice(0, at));
    const directoryId = entry.slice(directorySeparator + 1);
    const hostAndPort = entry.slice(at + 1, directorySeparator);
    let host: string;
    let portText: string;
    if (hostAndPort.startsWith('[')) {
      const closeBracket = hostAndPort.indexOf(']');
      if (closeBracket < 2 || hostAndPort[closeBracket + 1] !== ':') {
        throw new KafkaProtocolError('--initial-controllers entries must use id@host:port:directory');
      }
      host = hostAndPort.slice(1, closeBracket);
      portText = hostAndPort.slice(closeBracket + 2);
    } else {
      const portSeparator = hostAndPort.lastIndexOf(':');
      if (portSeparator < 1) {
        throw new KafkaProtocolError('--initial-controllers entries must use id@host:port:directory');
      }
      host = hostAndPort.slice(0, portSeparator);
      portText = hostAndPort.slice(portSeparator + 1);
    }
    if (host.length === 0 || portText.length === 0) {
      throw new KafkaProtocolError('--initial-controllers entries must use id@host:port:directory');
    }
    return {
      nodeId,
      directoryId,
      endpoints: [{ name: listenerName, host, port: integerOption('initial controller port', portText) }],
      minSupportedKRaftVersion: 0,
      maxSupportedKRaftVersion: 1,
    };
  });
}

const storageCommands: Readonly<Record<string, () => Promise<void>>> = {
  'random-uuid': async () => { process.stdout.write(`${generateKafkaUuid()}\n`); },
  info: runInfo,
  format: runFormat,
  'version-mapping': async () => { runVersionMapping(); },
  'feature-dependencies': async () => { runFeatureDependencies(); },
};

void main().catch((error: unknown) => {
  process.stderr.write(`${error instanceof Error ? error.message : String(error)}\n`);
  process.exitCode = 1;
});
