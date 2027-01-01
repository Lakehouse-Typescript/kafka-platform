#!/usr/bin/env node
import { parseArgs } from './cli-arguments.js';
import { KafkaClient, parseBrokerAddress } from '../client/index.js';
import { KafkaBrokerError, KafkaProtocolError } from '../errors.js';
import { kafkaErrorNames, unsupportedVersion, voterNotFound } from '../protocol/error-codes.js';
import { describeClusterControllerEndpoint } from '../protocol/describe-cluster.js';
import { encodeKafkaUuid } from '../protocol/uuid.js';
import type { KafkaDescribeQuorumPartition, KafkaDescribeQuorumReplicaState, KafkaDescribeQuorumResponse } from '../protocol/describe-quorum.js';
import { loadKafkaCommandConnectionOptions } from './command-config.js';
import { loadKafkaStorageDirectoryIdentity } from '../storage/storage-format.js';
import { loadKafkaPropertiesFile } from '../storage/storage-tool.js';
import { normalizeKafkaUuidOptionArguments } from './uuid-option-arguments.js';

const parsed = parseArgs({
  args: normalizeKafkaUuidOptionArguments(process.argv.slice(2), 'controller-directory-id', 'd'),
  options: {
    'bootstrap-server': { type: 'string', multiple: true },
    'bootstrap-controller': { type: 'string', multiple: true },
    'command-config': { type: 'string' },
    status: { type: 'boolean', default: false },
    replication: { type: 'boolean', default: false },
    'human-readable': { type: 'boolean', default: false },
    'dry-run': { type: 'boolean', default: false },
    'controller-id': { type: 'string', short: 'i' },
    'controller-directory-id': { type: 'string', short: 'd' },
    unregister: { type: 'boolean', default: false },
    help: { type: 'boolean', short: 'h', default: false },
  },
  allowPositionals: true,
});

interface ControllerListener {
  readonly name: string;
  readonly host: string;
  readonly port: number;
}

async function main(): Promise<void> {
  if (parsed.values.help) {
    showHelp();
    return;
  }
  const command = parsed.positionals[0];
  if (parsed.positionals.length !== 1 ||
    (command !== 'describe' && command !== 'add-controller' && command !== 'remove-controller')) {
    throw new KafkaProtocolError('Usage: kafka-metadata-quorum [connection options] <describe|add-controller|remove-controller>');
  }
  const bootstrap = parseBootstrapAddresses(
    parsed.values['bootstrap-server'] ?? [],
    parsed.values['bootstrap-controller'] ?? [],
  );
  const commandConfigPath = parsed.values['command-config'];
  if (command === 'add-controller' && commandConfigPath === undefined) {
    throw new KafkaProtocolError('add-controller requires --command-config with the new controller properties');
  }
  const connectionOptions = await loadKafkaCommandConnectionOptions(commandConfigPath);
  const client = new KafkaClient({
    ...(bootstrap.kind === 'controllers' ? { controllers: bootstrap.addresses } : { brokers: bootstrap.addresses }),
    ...connectionOptions,
    clientId: 'kafka-metadata-quorum',
    enableMetricsPush: false,
  });
  try {
    switch (command) {
      case 'describe':
        await describeQuorum(client);
        break;
      case 'add-controller':
        await addController(client, commandConfigPath!);
        break;
      case 'remove-controller':
        await removeController(client);
        break;
    }
  } finally {
    client.disconnect();
  }
}

function showHelp(): void {
  process.stdout.write(
    'Usage: kafka-metadata-quorum [connection options] <describe|add-controller|remove-controller> [options]\n\n' +
    'Example:\n' +
    '  kafka-metadata-quorum --bootstrap-server localhost:9092 describe --status\n\n' +
    'Inspect metadata quorum state or change dynamic KRaft controller membership.\n\n' +
    'Connection options (choose one):\n' +
    '  --bootstrap-server <host:port>       Broker address (repeat or comma-separate)\n' +
    '  --bootstrap-controller <host:port>   Controller address (repeat or comma-separate)\n' +
    '  --command-config <path>              Kafka connection and controller properties\n\n' +
    'describe options:\n' +
    '  --status                             Print quorum status summary\n' +
    '  --replication                        Print voter and observer replication details\n' +
    '  --human-readable                     Show replication timestamps as elapsed time\n\n' +
    'add-controller options:\n' +
    '  --dry-run                            Validate and show the proposed controller change\n\n' +
    'remove-controller options:\n' +
    '  --controller-id, -i <id>             Controller node ID\n' +
    '  --controller-directory-id, -d <id>  Controller metadata directory UUID\n' +
    '  --dry-run                            Show the proposed change without applying it\n' +
    '  --unregister                         Unregister the controller after voter removal\n' +
    '  --version                            Print the installed version\n' +
    '  -h, --help                           Show this help\n',
  );
}

async function describeQuorum(client: KafkaClient): Promise<void> {
  const isStatus = parsed.values.status ?? false;
  const isReplication = parsed.values.replication ?? false;
  const humanReadable = parsed.values['human-readable'] ?? false;
  if (Number(isStatus) + Number(isReplication) !== 1) {
    throw new KafkaProtocolError('describe requires exactly one of --status or --replication');
  }
  if (isStatus && humanReadable) {
    throw new KafkaProtocolError('--human-readable is only supported with describe --replication');
  }
  const [cluster, quorum] = await Promise.all([
    client.admin.cluster.describeCluster(parsed.values['bootstrap-controller']?.length
      ? { endpointType: describeClusterControllerEndpoint }
      : {}),
    client.admin.cluster.describeMetadataQuorum(),
  ]);
  const partition = metadataPartition(quorum);
  if (partition.errorCode !== 0) {
    const name = kafkaErrorNames.get(partition.errorCode) ?? `Kafka error ${partition.errorCode}`;
    throw new KafkaProtocolError(`Kafka metadata quorum describe failed: ${partition.errorMessage ?? name}`);
  }
  if (isStatus) {
    printQuorumStatus(cluster.clusterId, partition, quorum);
  } else {
    printQuorumReplication(partition, humanReadable);
  }
}

function metadataPartition(quorum: KafkaDescribeQuorumResponse): KafkaDescribeQuorumPartition {
  const topic = quorum.topics.find((entry) => entry.name === '__cluster_metadata');
  const partition = topic?.partitions.find((entry) => entry.partitionIndex === 0);
  if (!partition) {
    throw new KafkaProtocolError('The Kafka cluster returned no metadata quorum partition');
  }
  return partition;
}

function printQuorumStatus(
  clusterId: string | null,
  partition: KafkaDescribeQuorumPartition,
  quorum: KafkaDescribeQuorumResponse,
): void {
  const leader = partition.currentVoters.find((voter) => voter.replicaId === partition.leaderId);
  if (!leader || partition.currentVoters.length === 0) {
    throw new KafkaProtocolError('The Kafka metadata quorum response does not contain its current leader');
  }
  const furthestBehind = partition.currentVoters.reduce((lowest, voter) =>
    voter.logEndOffset < lowest.logEndOffset ? voter : lowest);
  const maxFollowerLag = leader.logEndOffset - furthestBehind.logEndOffset;
  let maxFollowerLagTimeMs = -1n;
  if (furthestBehind === leader) {
    maxFollowerLagTimeMs = 0n;
  } else if (leader.lastCaughtUpTimestamp !== undefined && furthestBehind.lastCaughtUpTimestamp !== undefined) {
    maxFollowerLagTimeMs = leader.lastCaughtUpTimestamp - furthestBehind.lastCaughtUpTimestamp;
  }
  process.stdout.write(
    `ClusterId:              ${clusterId ?? 'null'}\n` +
    `LeaderId:               ${partition.leaderId}\n` +
    `LeaderEpoch:            ${partition.leaderEpoch}\n` +
    `HighWatermark:          ${partition.highWatermark}\n` +
    `MaxFollowerLag:         ${maxFollowerLag}\n` +
    `MaxFollowerLagTimeMs:   ${maxFollowerLagTimeMs}\n` +
    `CurrentVoters:          ${JSON.stringify(formatReplicaState(partition.currentVoters, quorum))}\n` +
    `CurrentObservers:       ${JSON.stringify(formatReplicaState(partition.observers, quorum))}\n`,
  );
}

function formatReplicaState(
  replicas: readonly KafkaDescribeQuorumReplicaState[],
  quorum: KafkaDescribeQuorumResponse,
): readonly Record<string, unknown>[] {
  const nodes = new Map((quorum.nodes ?? []).map((node) => [node.nodeId, node]));
  return replicas.map((replica) => {
    const directoryId = replica.replicaDirectoryId;
    const node = nodes.get(replica.replicaId);
    const endpoints = node?.listeners.map((listener) =>
      `${listener.name}://${formatHost(listener.host)}:${listener.port}`) ?? [];
    return {
      id: replica.replicaId,
      ...(directoryId === undefined || directoryId === 'AAAAAAAAAAAAAAAAAAAAAA' ? {} : { directoryId }),
      ...(endpoints.length === 0 ? {} : { endpoints }),
    };
  });
}

function printQuorumReplication(partition: KafkaDescribeQuorumPartition, humanReadable: boolean): void {
  const leader = partition.currentVoters.find((voter) => voter.replicaId === partition.leaderId);
  if (!leader) {
    throw new KafkaProtocolError('The Kafka metadata quorum response does not contain its current leader');
  }
  const rows: string[][] = [];
  const addRows = (replicas: readonly KafkaDescribeQuorumReplicaState[], status: string): void => {
    for (const replica of replicas) {
      rows.push([
        String(replica.replicaId),
        replica.replicaDirectoryId ?? '-',
        replica.logEndOffset.toString(),
        (leader.logEndOffset - replica.logEndOffset).toString(),
        formatTimestamp(replica.lastFetchTimestamp, humanReadable, 'last fetch'),
        formatTimestamp(replica.lastCaughtUpTimestamp, humanReadable, 'last caught up'),
        status,
      ]);
    }
  };
  addRows([leader], 'Leader');
  addRows(partition.currentVoters.filter((voter) => voter.replicaId !== partition.leaderId), 'Follower');
  addRows(partition.observers, 'Observer');
  printTable(
    ['NodeId', 'DirectoryId', 'LogEndOffset', 'Lag', 'LastFetchTimestamp', 'LastCaughtUpTimestamp', 'Status'],
    rows,
  );
}

function formatTimestamp(timestamp: bigint | undefined, humanReadable: boolean, label: string): string {
  if (timestamp === undefined || timestamp < 0n) {
    return '-1';
  }
  if (!humanReadable) {
    return timestamp.toString();
  }
  const now = BigInt(Date.now());
  if (timestamp > now) {
    throw new KafkaProtocolError(`Cannot compute elapsed time for future ${label} timestamp ${timestamp}`);
  }
  return `${now - timestamp} ms ago`;
}

function printTable(headers: readonly string[], rows: readonly (readonly string[])[]): void {
  const widths = headers.map((header, index) => Math.max(header.length, ...rows.map((row) => row[index]?.length ?? 0)));
  process.stdout.write(`${headers.map((header, index) => header.padEnd(widths[index] ?? 0)).join('  ')}\n`);
  for (const row of rows) {
    process.stdout.write(`${row.map((value, index) => value.padEnd(widths[index] ?? 0)).join('  ').trimEnd()}\n`);
  }
}

async function addController(client: KafkaClient, configPath: string): Promise<void> {
  const properties = await loadKafkaPropertiesFile(configPath);
  const controller = await readControllerConfig(properties);
  if (!(parsed.values['dry-run'] ?? false)) {
    await client.admin.cluster.addRaftVoter({
      clusterId: null,
      timeoutMs: 30_000,
      voterId: controller.nodeId,
      voterDirectoryId: controller.directoryId,
      listeners: controller.listeners,
      ackWhenCommitted: true,
    });
  }
  const endpoints = controller.listeners.map((listener) =>
    `${listener.name}://${formatHost(listener.host)}:${listener.port}`).join(', ');
  process.stdout.write(
    `${parsed.values['dry-run'] ? 'DRY RUN of adding' : 'Added'} controller ${controller.nodeId}` +
    ` with directory id ${controller.directoryId} and endpoints: ${endpoints}\n`,
  );
}

async function readControllerConfig(
  properties: ReadonlyMap<string, string>,
): Promise<{ readonly nodeId: number; readonly directoryId: string; readonly listeners: readonly ControllerListener[] }> {
  const nodeIdValue = properties.get('node.id');
  if (nodeIdValue === undefined || !/^(0|[1-9]\d*)$/u.test(nodeIdValue)) {
    throw new KafkaProtocolError('node.id is missing or invalid in the controller properties file');
  }
  const nodeId = Number(nodeIdValue);
  if (!Number.isSafeInteger(nodeId) || nodeId > 0x7fff_ffff) {
    throw new KafkaProtocolError('node.id must be a non-negative INT32');
  }
  const roles = properties.get('process.roles')?.split(',').map((role) => role.trim()) ?? [];
  if (!roles.includes('controller')) {
    throw new KafkaProtocolError("process.roles in the controller properties file must include 'controller'");
  }
  const metadataDirectory = properties.get('metadata.log.dir')?.trim() ||
    properties.get('log.dirs')?.split(',')[0]?.trim();
  if (!metadataDirectory) {
    throw new KafkaProtocolError('Neither metadata.log.dir nor log.dirs was found in the controller properties file');
  }
  const storage = await loadKafkaStorageDirectoryIdentity(metadataDirectory);
  if (storage.nodeId !== nodeId) {
    throw new KafkaProtocolError(`The controller properties node.id ${nodeId} does not match meta.properties node.id ${storage.nodeId}`);
  }
  const controllerListeners = properties.get('controller.listener.names')?.split(',')
    .map((name) => name.trim().toUpperCase()).filter(Boolean) ?? [];
  if (controllerListeners.length === 0) {
    throw new KafkaProtocolError('controller.listener.names is missing or empty in the controller properties file');
  }
  const endpoints = new Map<string, ControllerListener>();
  for (const value of [properties.get('listeners'), properties.get('advertised.listeners')]) {
    if (!value) {
      continue;
    }
    for (const listener of value.split(',')) {
      const endpoint = parseListener(listener);
      endpoints.set(endpoint.name, endpoint);
    }
  }
  const listeners = controllerListeners.map((name) => {
    const endpoint = endpoints.get(name);
    if (!endpoint) {
      throw new KafkaProtocolError(`Cannot find information about controller listener name: ${name}`);
    }
    return endpoint;
  });
  return { nodeId, directoryId: storage.directoryId, listeners };
}

function parseListener(value: string): ControllerListener {
  const match = /^\s*([^:/]+):\/\/(\[[^\]]+\]|[^:]*):(\d+)\s*$/u.exec(value);
  if (!match) {
    throw new KafkaProtocolError(`Kafka listener ${value.trim()} must use NAME://host:port format`);
  }
  const name = match[1]?.trim().toUpperCase();
  const rawHost = match[2] ?? '';
  const host = rawHost.startsWith('[') ? rawHost.slice(1, -1) : rawHost;
  const port = Number(match[3]);
  if (!name || !Number.isSafeInteger(port) || port < 1 || port > 0xffff) {
    throw new KafkaProtocolError(`Kafka listener ${value.trim()} has an invalid name or port`);
  }
  return { name, host: host || 'localhost', port };
}

async function removeController(client: KafkaClient): Promise<void> {
  const controllerId = parseControllerId(parsed.values['controller-id']);
  const directoryId = parsed.values['controller-directory-id'];
  if (!directoryId) {
    throw new KafkaProtocolError('remove-controller requires --controller-directory-id');
  }
  encodeKafkaUuid(directoryId, 'Kafka controller directory ID');
  const dryRun = parsed.values['dry-run'] ?? false;
  const unregister = parsed.values.unregister ?? false;
  if (!dryRun) {
    try {
      await client.admin.cluster.removeRaftVoter({
        clusterId: null,
        voterId: controllerId,
        voterDirectoryId: directoryId,
      });
    } catch (cause) {
      if (unregister && cause instanceof KafkaBrokerError &&
        (cause.errorCode === unsupportedVersion || cause.errorCode === voterNotFound)) {
        throw new KafkaProtocolError(
          `Failed to remove KRaft voter ${controllerId}: ${cause.message}. ` +
          `To unregister the controller from the cluster, run kafka-cluster unregister-controller --id ${controllerId}.`,
          { cause },
        );
      }
      throw cause;
    }
  }
  process.stdout.write(
    `${dryRun ? 'DRY RUN of removing' : 'Removed'} KRaft controller ${controllerId} with directory id ${directoryId}\n`,
  );
  if (unregister) {
    if (!dryRun) {
      await client.admin.cluster.unregisterController(controllerId);
    }
    process.stdout.write(`${dryRun ? 'DRY RUN of unregistering' : 'Unregistered'} KRaft controller ${controllerId}\n`);
  }
}

function parseControllerId(value: string | undefined): number {
  if (value === undefined || !/^(0|[1-9]\d*)$/u.test(value)) {
    throw new KafkaProtocolError('remove-controller requires a non-negative --controller-id');
  }
  const controllerId = Number(value);
  if (!Number.isSafeInteger(controllerId) || controllerId > 0x7fff_ffff) {
    throw new KafkaProtocolError('--controller-id must be a non-negative INT32');
  }
  return controllerId;
}

function parseBootstrapAddresses(
  brokerValues: readonly string[],
  controllerValues: readonly string[],
): { readonly kind: 'brokers' | 'controllers'; readonly addresses: readonly string[] } {
  if ((brokerValues.length === 0) === (controllerValues.length === 0)) {
    throw new KafkaProtocolError('kafka-metadata-quorum requires exactly one of --bootstrap-server or --bootstrap-controller');
  }
  const kind = controllerValues.length > 0 ? 'controllers' : 'brokers';
  const values = kind === 'controllers' ? controllerValues : brokerValues;
  const addresses = values.flatMap((value) => value.split(',').map((address) => address.trim()));
  if (addresses.some((address) => address.length === 0)) {
    throw new KafkaProtocolError(`--bootstrap-${kind === 'controllers' ? 'controller' : 'server'} contains an empty address`);
  }
  return {
    kind,
    addresses: [...new Set(addresses.map((address) => {
      const parsedAddress = parseBrokerAddress(address);
      return `${formatHost(parsedAddress.host)}:${parsedAddress.port}`;
    }))],
  };
}

function formatHost(host: string): string {
  return host.includes(':') ? `[${host}]` : host;
}

void main().catch((error: unknown) => {
  process.stderr.write(`${error instanceof Error ? error.message : String(error)}\n`);
  process.exitCode = 1;
});
