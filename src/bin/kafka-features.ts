#!/usr/bin/env node
import { parseArgs } from 'node:util';
import { KafkaClient, parseBrokerAddress } from '../client/index.js';
import { KafkaProtocolError } from '../errors.js';
import { describeClusterControllerEndpoint } from '../protocol/describe-cluster.js';
import { kafkaErrorNames } from '../protocol/error-codes.js';
import {
  kafka44FeatureDependencies,
  kafka44FeatureLevelsForMetadataVersion,
  kafka44MetadataVersionForLevel,
  kafka44MetadataVersions,
  resolveKafka44MetadataVersion,
} from '../protocol/features.js';
import { loadKafkaCommandConnectionOptions } from './command-config.js';

const parsed = parseArgs({
  options: {
    'bootstrap-server': { type: 'string', multiple: true },
    'bootstrap-controller': { type: 'string', multiple: true },
    'command-config': { type: 'string' },
    'node-id': { type: 'string' },
    feature: { type: 'string', multiple: true },
    'release-version': { type: 'string' },
    metadata: { type: 'string' },
    'dry-run': { type: 'boolean', default: false },
    unsafe: { type: 'boolean', default: false },
    help: { type: 'boolean', short: 'h', default: false },
  },
  allowPositionals: true,
});

type FeatureCommand = 'describe' | 'upgrade' | 'downgrade' | 'disable' | 'version-mapping' | 'feature-dependencies';
type UpgradeType = 1 | 2 | 3;

interface FeatureUpdate {
  readonly feature: string;
  readonly maxVersionLevel: number;
  readonly upgradeType: UpgradeType;
  readonly allowDowngrade: boolean;
}

async function main(): Promise<void> {
  if (parsed.values.help) {
    showHelp();
    return;
  }
  const command = parsed.positionals[0] as FeatureCommand | undefined;
  if (parsed.positionals.length !== 1 || !isFeatureCommand(command)) {
    throw new KafkaProtocolError('Usage: kafka-features [connection options] <describe|upgrade|downgrade|disable|version-mapping|feature-dependencies>');
  }
  validateCommandOptions(command);
  switch (command) {
    case 'version-mapping':
      printVersionMapping();
      return;
    case 'feature-dependencies':
      printFeatureDependencies();
      return;
    case 'describe':
      await describeFeatures();
      return;
    case 'upgrade':
    case 'downgrade':
    case 'disable':
      await updateFeatures(command);
      return;
  }
}

function validateCommandOptions(command: FeatureCommand): void {
  assertOptionAllowed('--node-id', parsed.values['node-id'] !== undefined, command, ['describe']);
  assertOptionAllowed('--feature', (parsed.values.feature?.length ?? 0) > 0, command,
    ['upgrade', 'downgrade', 'disable', 'feature-dependencies']);
  assertOptionAllowed('--release-version', parsed.values['release-version'] !== undefined, command,
    ['upgrade', 'downgrade', 'version-mapping']);
  assertOptionAllowed('--metadata', parsed.values.metadata !== undefined, command, ['upgrade', 'downgrade']);
  assertOptionAllowed('--dry-run', parsed.values['dry-run'] ?? false, command, ['upgrade', 'downgrade', 'disable']);
  assertOptionAllowed('--unsafe', parsed.values.unsafe ?? false, command, ['downgrade', 'disable']);
}

function assertOptionAllowed(
  option: string,
  supplied: boolean,
  command: FeatureCommand,
  allowedCommands: readonly FeatureCommand[],
): void {
  if (supplied && !allowedCommands.includes(command)) {
    throw new KafkaProtocolError(`${option} is not supported by ${command}`);
  }
}

function isFeatureCommand(command: FeatureCommand | undefined): command is FeatureCommand {
  return command === 'describe' || command === 'upgrade' || command === 'downgrade' ||
    command === 'disable' || command === 'version-mapping' || command === 'feature-dependencies';
}

function showHelp(): void {
  process.stdout.write(
    'Usage: kafka-features [connection options] <command> [options]\n\n' +
    'Commands:\n' +
    '  describe            Show supported and finalized feature levels\n' +
    '  upgrade             Upgrade one or more feature levels\n' +
    '  downgrade           Safely downgrade feature levels\n' +
    '  disable             Set selected feature levels to zero\n' +
    '  version-mapping     Map a Kafka release to feature levels\n' +
    '  feature-dependencies Show dependencies for feature levels\n\n' +
    'Connection options:\n' +
    '  --bootstrap-server <host:port>       Broker address (repeat or comma-separate)\n' +
    '  --bootstrap-controller <host:port>   Controller address (repeat or comma-separate)\n' +
    '  --command-config <path>              Kafka TLS and SASL properties\n\n' +
    'Feature options:\n' +
    '  --node-id <id>                       Node to inspect with describe\n' +
    '  --release-version <version>          Set all Kafka feature levels for a release\n' +
    '  --feature <name=level>               Set a selected feature level (repeatable)\n' +
    '  --metadata <release-version>         Deprecated metadata.version shortcut\n' +
    '  --dry-run                            Validate an update without applying it\n' +
    '  --unsafe                             Allow an unsafe downgrade\n' +
    '  -h, --help                           Show this help\n',
  );
}

async function describeFeatures(): Promise<void> {
  const bootstrap = parseBootstrapAddresses();
  const connectionOptions = await loadKafkaCommandConnectionOptions(parsed.values['command-config']);
  const endpointType = bootstrap.kind === 'controllers' ? describeClusterControllerEndpoint : undefined;
  const nodeIdText = parsed.values['node-id'];
  let client = createClient(bootstrap.addresses, bootstrap.kind, connectionOptions);
  try {
    if (nodeIdText !== undefined) {
      const nodeId = parseNodeId(nodeIdText);
      const cluster = await client.admin.cluster.describeCluster(endpointType === undefined ? {} : { endpointType });
      const node = cluster.brokers.find((broker) => broker.brokerId === nodeId);
      if (!node) {
        throw new KafkaProtocolError(`Kafka cluster has no ${bootstrap.kind === 'controllers' ? 'controller' : 'broker'} with node ID ${nodeId}`);
      }
      client.disconnect();
      client = createClient([formatAddress(node.host, node.port)], bootstrap.kind, connectionOptions);
    }
    const featureState = await client.admin.cluster.describeFeatures(
      endpointType === undefined ? {} : { endpointType },
    );
    printFeatureState(featureState);
  } finally {
    client.disconnect();
  }
}

function printFeatureState(state: Awaited<ReturnType<KafkaClient['admin']['cluster']['describeFeatures']>>): void {
  const finalized = new Map(state.finalizedFeatures.map((feature) => [feature.name, feature.maxVersionLevel]));
  const epoch = state.finalizedFeaturesEpoch < 0n ? '-' : state.finalizedFeaturesEpoch.toString();
  const rows = [...state.supportedFeatures].sort((left, right) => left.name.localeCompare(right.name));
  for (const feature of rows) {
    const finalizedLevel = finalized.get(feature.name) ?? 0;
    process.stdout.write(
      `Feature: ${feature.name.padEnd(40)}  SupportedMinVersion: ${formatFeatureLevel(feature.name, feature.minVersion).padEnd(15)}` +
      `  SupportedMaxVersion: ${formatFeatureLevel(feature.name, feature.maxVersion).padEnd(15)}` +
      `  FinalizedVersionLevel: ${formatFeatureLevel(feature.name, finalizedLevel).padEnd(15)}  Epoch: ${epoch}\n`,
    );
  }
}

function formatFeatureLevel(feature: string, level: number): string {
  if (feature !== 'metadata.version') {
    return String(level);
  }
  try {
    return kafka44MetadataVersionForLevel(level).version;
  } catch {
    return `UNKNOWN ${level}`;
  }
}

async function updateFeatures(command: 'upgrade' | 'downgrade' | 'disable'): Promise<void> {
  const updates = parseFeatureUpdates(command);
  const bootstrap = parseBootstrapAddresses();
  const connectionOptions = await loadKafkaCommandConnectionOptions(parsed.values['command-config']);
  const client = createClient(bootstrap.addresses, bootstrap.kind, connectionOptions);
  try {
    const response = await client.admin.cluster.updateFeaturesWithResults({
      timeoutMs: 30_000,
      featureUpdates: updates,
      validateOnly: parsed.values['dry-run'] ?? false,
    });
    reportFeatureUpdates(command, updates, response.results, parsed.values['dry-run'] ?? false);
  } finally {
    client.disconnect();
  }
}

function parseFeatureUpdates(command: 'upgrade' | 'downgrade' | 'disable'): FeatureUpdate[] {
  const releaseVersion = parsed.values['release-version'];
  const metadata = parsed.values.metadata;
  const featureValues = parsed.values.feature ?? [];
  const unsafe = parsed.values.unsafe ?? false;
  if (command === 'disable' && (releaseVersion !== undefined || metadata !== undefined)) {
    throw new KafkaProtocolError('disable accepts --feature values without release version options');
  }
  if (releaseVersion !== undefined && (metadata !== undefined || featureValues.length > 0)) {
    throw new KafkaProtocolError('--release-version cannot be combined with --metadata or --feature');
  }
  if (metadata !== undefined && command === 'disable') {
    throw new KafkaProtocolError('--metadata is supported by upgrade and downgrade');
  }
  if (metadata !== undefined) {
    process.stdout.write('Option --metadata is deprecated. Use --feature metadata.version=<level> instead.\n');
  }
  let upgradeType: UpgradeType = 2;
  if (command === 'upgrade') {
    upgradeType = 1;
  } else if (unsafe) {
    upgradeType = 3;
  }
  const updates = new Map<string, FeatureUpdate>();
  if (releaseVersion !== undefined) {
    if (command === 'disable') {
      throw new KafkaProtocolError('disable accepts --feature values without --release-version');
    }
    addReleaseVersionUpdates(updates, releaseVersion, command, upgradeType, unsafe);
  } else {
    if (metadata !== undefined) {
      const version = resolveKafka44MetadataVersion(metadata);
      addFeatureUpdate(updates, {
        feature: 'metadata.version',
        maxVersionLevel: version.featureLevel,
        upgradeType,
        allowDowngrade: unsafe,
      });
    }
    for (const value of featureValues) {
      if (command === 'disable') {
        addFeatureUpdate(updates, {
          feature: value.trim(),
          maxVersionLevel: 0,
          upgradeType,
          allowDowngrade: unsafe,
        });
        continue;
      }
      const { feature, level } = parseFeatureAssignment(value);
      addFeatureUpdate(updates, {
        feature,
        maxVersionLevel: level,
        upgradeType,
        allowDowngrade: unsafe,
      });
    }
  }
  if (updates.size === 0) {
    throw new KafkaProtocolError(`You must specify at least one feature to ${command}`);
  }
  return [...updates.values()].sort((left, right) => left.feature.localeCompare(right.feature));
}

function addReleaseVersionUpdates(
  updates: Map<string, FeatureUpdate>,
  releaseVersion: string,
  command: 'upgrade' | 'downgrade',
  upgradeType: UpgradeType,
  unsafe: boolean,
): void {
  const version = resolveKafka44MetadataVersion(releaseVersion);
  for (const [feature, level] of kafka44FeatureLevelsForMetadataVersion(version.featureLevel)) {
    if (command === 'upgrade' && feature !== 'metadata.version' && level === 0) {
      continue;
    }
    addFeatureUpdate(updates, {
      feature,
      maxVersionLevel: level,
      upgradeType,
      allowDowngrade: unsafe,
    });
  }
}

function addFeatureUpdate(updates: Map<string, FeatureUpdate>, update: FeatureUpdate): void {
  if (updates.has(update.feature)) {
    throw new KafkaProtocolError(`Feature ${update.feature} was specified more than once`);
  }
  if (!/^[A-Za-z0-9._-]+$/u.test(update.feature)) {
    throw new KafkaProtocolError(`Invalid Kafka feature name ${update.feature}`);
  }
  if (!Number.isSafeInteger(update.maxVersionLevel) || update.maxVersionLevel < -0x8000 ||
    update.maxVersionLevel > 0x7fff) {
    throw new KafkaProtocolError(`Feature ${update.feature} level must be an INT16`);
  }
  updates.set(update.feature, update);
}

function parseFeatureAssignment(value: string): { readonly feature: string; readonly level: number } {
  const separator = value.indexOf('=');
  if (separator < 1 || separator !== value.lastIndexOf('=')) {
    throw new KafkaProtocolError(`Feature assignment ${value} must use feature=level format`);
  }
  const feature = value.slice(0, separator).trim();
  const levelText = value.slice(separator + 1).trim();
  if (!/^-?(0|[1-9]\d*)$/u.test(levelText)) {
    throw new KafkaProtocolError(`Feature assignment ${value} has an invalid INT16 level`);
  }
  const level = Number(levelText);
  if (!Number.isSafeInteger(level) || level < -0x8000 || level > 0x7fff) {
    throw new KafkaProtocolError(`Feature assignment ${value} has an invalid INT16 level`);
  }
  return { feature, level };
}

function reportFeatureUpdates(
  command: 'upgrade' | 'downgrade' | 'disable',
  updates: readonly FeatureUpdate[],
  results: readonly { readonly feature: string; readonly errorCode: number; readonly errorMessage: string | null }[],
  dryRun: boolean,
): void {
  let failures = 0;
  for (const result of [...results].sort((left, right) => left.feature.localeCompare(right.feature))) {
    const update = updates.find((candidate) => candidate.feature === result.feature);
    if (!update) {
      continue;
    }
    if (result.errorCode !== 0) {
      const errorName = kafkaErrorNames.get(result.errorCode) ?? `Kafka error ${result.errorCode}`;
      const suffix = command === 'disable'
        ? `disable ${result.feature}`
        : `${command} ${result.feature} to ${update.maxVersionLevel}`;
      process.stderr.write(
        `${dryRun ? 'Cannot' : 'Could not'} ${suffix}. ${result.errorMessage ?? errorName}\n`,
      );
      failures += 1;
      continue;
    }
    const verb = dryRun ? 'can be' : 'was';
    const object = command === 'disable'
      ? 'disabled.'
      : `${command}d to ${update.maxVersionLevel}.`;
    process.stdout.write(`${result.feature} ${verb} ${object}\n`);
  }
  if (failures > 0) {
    process.exitCode = 1;
  }
}

function printVersionMapping(): void {
  const releaseVersion = parsed.values['release-version'] ?? kafka44MetadataVersions.at(-1)?.version;
  if (!releaseVersion) {
    throw new KafkaProtocolError('No Kafka metadata version mapping is available');
  }
  const metadataVersion = resolveKafka44MetadataVersion(releaseVersion);
  for (const [name, featureLevel] of kafka44FeatureLevelsForMetadataVersion(metadataVersion.featureLevel)) {
    const suffix = name === 'metadata.version' ? ` (${metadataVersion.version})` : '';
    process.stdout.write(`${name}=${featureLevel}${suffix}\n`);
  }
}

function printFeatureDependencies(): void {
  const features = parsed.values.feature ?? [];
  if (features.length === 0) {
    throw new KafkaProtocolError('feature-dependencies requires at least one --feature');
  }
  for (const value of features) {
    const { feature, level } = parseFeatureAssignment(value);
    const dependencies = kafka44FeatureDependencies(feature, level);
    if (dependencies.length === 0) {
      const suffix = feature === 'metadata.version'
        ? ` (${kafka44MetadataVersionForLevel(level).version})`
        : '';
      process.stdout.write(`${feature}=${level}${suffix} has no dependencies.\n`);
      continue;
    }
    process.stdout.write(`${feature}=${level} requires:\n`);
    for (const dependency of dependencies) {
      const suffix = dependency.metadataVersion ? ` (${dependency.metadataVersion.version})` : '';
      process.stdout.write(`    ${dependency.name}=${dependency.featureLevel}${suffix}\n`);
    }
  }
}

function parseBootstrapAddresses(): {
  readonly kind: 'brokers' | 'controllers';
  readonly addresses: readonly string[];
} {
  const brokerValues = parsed.values['bootstrap-server'] ?? [];
  const controllerValues = parsed.values['bootstrap-controller'] ?? [];
  if ((brokerValues.length === 0) === (controllerValues.length === 0)) {
    throw new KafkaProtocolError('kafka-features requires exactly one of --bootstrap-server or --bootstrap-controller');
  }
  const kind = controllerValues.length > 0 ? 'controllers' : 'brokers';
  const values = kind === 'controllers' ? controllerValues : brokerValues;
  const addresses = values.flatMap((value) => value.split(',').map((address) => address.trim()));
  if (addresses.some((address) => address.length === 0)) {
    throw new KafkaProtocolError(`--bootstrap-${kind === 'controllers' ? 'controller' : 'server'} contains an empty address`);
  }
  return { kind, addresses: [...new Set(addresses.map((address) => normalizeAddress(address)))] };
}

function createClient(
  addresses: readonly string[],
  kind: 'brokers' | 'controllers',
  connectionOptions: Awaited<ReturnType<typeof loadKafkaCommandConnectionOptions>>,
): KafkaClient {
  return new KafkaClient({
    ...(kind === 'controllers' ? { controllers: addresses } : { brokers: addresses }),
    ...connectionOptions,
    clientId: 'kafka-features',
    enableMetricsPush: false,
  });
}

function normalizeAddress(address: string): string {
  const parsedAddress = parseBrokerAddress(address);
  return formatAddress(parsedAddress.host, parsedAddress.port);
}

function formatAddress(host: string, port: number): string {
  return `${host.includes(':') ? `[${host}]` : host}:${port}`;
}

function parseNodeId(value: string): number {
  if (!/^(0|[1-9]\d*)$/u.test(value)) {
    throw new KafkaProtocolError('--node-id must be a non-negative integer');
  }
  const nodeId = Number(value);
  if (!Number.isSafeInteger(nodeId) || nodeId > 0x7fff_ffff) {
    throw new KafkaProtocolError('--node-id must be a non-negative INT32');
  }
  return nodeId;
}

void main().catch((error: unknown) => {
  process.stderr.write(`${error instanceof Error ? error.message : String(error)}\n`);
  process.exitCode = 1;
});
