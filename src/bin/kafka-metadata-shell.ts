#!/usr/bin/env node
import { createInterface } from 'node:readline';
import { parseArgs } from 'node:util';
import type { KafkaBrokerRegistrationRecord, KafkaMetadataRecord, KafkaPartitionRecord, KafkaTopicRecord } from '../protocol/metadata-record.js';
import { KafkaProtocolError } from '../errors.js';
import { decodeKafkaMetadataSnapshotFile, type KafkaMetadataSnapshot } from '../storage/metadata-snapshot.js';

const parsed = parseArgs({
  options: {
    snapshot: { type: 'string' },
    help: { type: 'boolean', short: 'h', default: false },
  },
  allowPositionals: false,
});

interface SnapshotTreeEntry {
  readonly directories: readonly string[];
  readonly files: readonly string[];
}

class SnapshotFileTree {
  private readonly directories = new Set(['/']);
  private readonly files = new Map<string, string>();

  addDirectory(path: string): void {
    const normalized = normalizePath('/', path);
    const parts = normalized.split('/').filter(Boolean);
    let current = '';
    this.directories.add('/');
    for (const part of parts) {
      current += '/' + part;
      this.directories.add(current);
    }
  }

  addFile(path: string, contents: string): void {
    const normalized = normalizePath('/', path);
    const separator = normalized.lastIndexOf('/');
    this.addDirectory(separator === 0 ? '/' : normalized.slice(0, separator));
    this.files.set(normalized, contents);
  }

  remove(path: string): void {
    const normalized = normalizePath('/', path);
    this.files.delete(normalized);
    const prefix = normalized === '/' ? '/' : normalized + '/';
    for (const file of this.files.keys()) {
      if (file.startsWith(prefix)) {
        this.files.delete(file);
      }
    }
    for (const directory of this.directories) {
      if (directory.startsWith(prefix)) {
        this.directories.delete(directory);
      }
    }
  }

  isDirectory(path: string): boolean {
    return this.directories.has(path);
  }

  list(path: string): SnapshotTreeEntry {
    if (this.files.has(path)) {
      throw new KafkaProtocolError(`${path} is a file`);
    }
    if (!this.directories.has(path)) {
      throw new KafkaProtocolError(`No such metadata path: ${path}`);
    }
    const prefix = path === '/' ? '/' : path + '/';
    const directories = new Set<string>();
    const files = new Set<string>();
    for (const directory of this.directories) {
      const relative = childName(prefix, directory);
      if (relative !== undefined && !relative.includes('/')) {
        directories.add(relative);
      }
    }
    for (const file of this.files.keys()) {
      const relative = childName(prefix, file);
      if (relative !== undefined && !relative.includes('/')) {
        files.add(relative);
      }
    }
    return {
      directories: [...directories].sort(),
      files: [...files].sort(),
    };
  }

  cat(path: string): string {
    const contents = this.files.get(path);
    if (contents === undefined) {
      throw new KafkaProtocolError(`No metadata file at ${path}`);
    }
    return contents;
  }
}

function usage(): string {
  return [
    'Usage: kafka-metadata-shell --snapshot FILE',
    '',
    'Browse a Kafka 4.4 KRaft metadata snapshot as a read-only file tree.',
    '',
    'Commands:',
    '  ls [PATH]       List directories and files',
    '  cd PATH         Change the current directory',
    '  pwd             Print the current directory',
    '  cat PATH        Print a metadata file as JSON',
    '  tree [PATH]     Print the snapshot tree',
    '  help            Show command help',
    '  exit            Leave the metadata shell',
    '',
    'Options:',
    '  --snapshot FILE KRaft metadata snapshot file',
    '  -h, --help      Show this help',
    '',
  ].join('\n');
}

async function main(): Promise<void> {
  if (parsed.values.help) {
    process.stdout.write(usage());
    return;
  }
  const snapshotPath = parsed.values.snapshot;
  if (!snapshotPath?.trim()) {
    process.stderr.write('kafka-metadata-shell requires --snapshot FILE\n');
    process.exitCode = 1;
    return;
  }
  try {
    const { snapshot } = await decodeKafkaMetadataSnapshotFile(snapshotPath);
    const tree = buildSnapshotTree(snapshot);
    process.stdout.write(`Loaded KRaft snapshot ${snapshotPath} with ${snapshot.records.length} metadata records.\n`);
    await runShell(tree);
  } catch (cause) {
    process.stderr.write(`kafka-metadata-shell: ${errorMessage(cause)}\n`);
    process.exitCode = 1;
  }
}

function buildSnapshotTree(snapshot: KafkaMetadataSnapshot): SnapshotFileTree {
  const tree = new SnapshotFileTree();
  for (const directory of ['brokers', 'local', 'metadataQuorum', 'topicIds', 'topics', 'records']) {
    tree.addDirectory('/' + directory);
  }
  tree.addFile('/local/snapshot/data', json({
    leaderEpoch: snapshot.leaderEpoch,
    lastContainedLogTimestamp: snapshot.lastContainedLogTimestamp,
    kraftVersion: snapshot.kraftVersion,
  }));
  tree.addFile('/metadataQuorum/voters/data', json(snapshot.controllerVoters));
  for (const [name, featureLevel] of snapshot.featureLevels) {
    tree.addFile(`/metadataQuorum/featureLevels/${pathSegment(name)}/data`, json({ name, featureLevel }));
  }
  const state = projectSnapshotRecords(snapshot.records);
  for (const [topicName, topic] of state.topics) {
    tree.addFile(`/topics/${pathSegment(topicName)}/data`, json(topic.record));
    tree.addFile(`/topicIds/${pathSegment(topic.record.topicId)}/data`, json({
      topicId: topic.record.topicId,
      name: topicName,
    }));
    for (const partition of topic.partitions.values()) {
      tree.addFile(`/topics/${pathSegment(topicName)}/${partition.partitionId}/data`, json(partition));
    }
    for (const [name, value] of topic.configs) {
      tree.addFile(`/topics/${pathSegment(topicName)}/configs/${pathSegment(name)}/data`, json({ name, value }));
    }
  }
  for (const [brokerId, broker] of state.brokers) {
    tree.addFile(`/brokers/${brokerId}/data`, json(broker));
  }
  for (const [controllerId, controller] of state.controllers) {
    tree.addFile(`/local/controllers/${controllerId}/data`, json(controller));
  }
  for (const [index, record] of snapshot.records.entries()) {
    const type = record.type;
    tree.addFile(`/records/${pathSegment(type)}/${String(index).padStart(8, '0')}/data`, json(record));
    projectAuxiliaryRecord(tree, record);
  }
  return tree;
}

interface TopicSnapshotState {
  readonly record: KafkaTopicRecord;
  readonly partitions: Map<number, KafkaPartitionRecord>;
  readonly configs: Map<string, string>;
}

interface SnapshotProjection {
  readonly topics: Map<string, TopicSnapshotState>;
  readonly topicsById: Map<string, string>;
  readonly partitions: KafkaPartitionRecord[];
  readonly configs: Extract<KafkaMetadataRecord, { type: 'topic-config' }> [];
  readonly brokers: Map<number, KafkaBrokerRegistrationRecord>;
  readonly controllers: Map<number, Extract<KafkaMetadataRecord, { type: 'controller-registration' }>>;
}

function projectSnapshotRecords(records: readonly KafkaMetadataRecord[]): SnapshotProjection {
  const projection: SnapshotProjection = {
    topics: new Map(),
    topicsById: new Map(),
    partitions: [],
    configs: [],
    brokers: new Map(),
    controllers: new Map(),
  };
  for (const record of records) {
    if (record.type === 'topic') {
      projection.topics.set(record.name, { record, partitions: new Map(), configs: new Map() });
      projection.topicsById.set(record.topicId, record.name);
    } else if (record.type === 'partition') {
      projection.partitions.push(record);
    } else if (record.type === 'topic-config') {
      projection.configs.push(record);
    } else if (record.type === 'broker-registration') {
      projection.brokers.set(record.brokerId, record);
    } else if (record.type === 'broker-registration-change') {
      applyBrokerChange(projection.brokers, record);
    } else if (record.type === 'unregister-broker') {
      projection.brokers.delete(record.brokerId);
    } else if (record.type === 'controller-registration') {
      projection.controllers.set(record.controllerId, record);
    } else if (record.type === 'unregister-controller') {
      projection.controllers.delete(record.controllerId);
    }
  }
  for (const partition of projection.partitions) {
    const name = projection.topicsById.get(partition.topicId);
    const topic = name === undefined ? undefined : projection.topics.get(name);
    topic?.partitions.set(partition.partitionId, partition);
  }
  for (const config of projection.configs) {
    const topic = projection.topics.get(config.topicName);
    if (!topic) {
      continue;
    }
    if (config.value === null) {
      topic.configs.delete(config.name);
    } else {
      topic.configs.set(config.name, config.value);
    }
  }
  return projection;
}

function applyBrokerChange(
  brokers: Map<number, KafkaBrokerRegistrationRecord>,
  change: Extract<KafkaMetadataRecord, { type: 'broker-registration-change' }>,
): void {
  const current = brokers.get(change.brokerId);
  if (!current || current.brokerEpoch !== change.brokerEpoch) {
    return;
  }
  brokers.set(change.brokerId, {
    ...current,
    ...(change.fenced === undefined || change.fenced === 0 ? {} : { fenced: change.fenced === 1 }),
    ...(change.inControlledShutdown === undefined || change.inControlledShutdown === 0
      ? {}
      : { inControlledShutdown: change.inControlledShutdown === 1 }),
    ...(change.logDirs === undefined ? {} : { logDirs: change.logDirs }),
    ...(change.cordonedLogDirs === undefined || change.cordonedLogDirs === null
      ? {}
      : { cordonedLogDirs: change.cordonedLogDirs }),
  });
}

function projectAuxiliaryRecord(tree: SnapshotFileTree, record: KafkaMetadataRecord): void {
  if (record.type === 'feature-level') {
    tree.addFile(`/metadataQuorum/featureLevels/${pathSegment(record.name)}/data`, json(record));
  } else if (record.type === 'dynamic-config') {
    tree.addFile(`/records/dynamic-config/${record.resourceType}/${pathSegment(record.resourceName)}/${pathSegment(record.name)}/data`, json(record));
  } else if (record.type === 'client-metrics-config') {
    tree.addFile(`/records/client-metrics-config/${pathSegment(record.resourceName)}/${pathSegment(record.name)}/data`, json(record));
  } else if (record.type === 'access-control-entry') {
    tree.addFile(`/records/access-control-entry/${pathSegment(record.id)}/data`, json(record));
  } else if (record.type === 'delegation-token') {
    tree.addFile(`/records/delegation-token/${pathSegment(record.tokenId)}/data`, json(record));
  } else if (record.type === 'producer-ids') {
    tree.addFile(`/records/producer-ids/${record.brokerId}/data`, json(record));
  } else if (record.type === 'remote-log-segment') {
    tree.addFile(`/records/remote-log-segment/${pathSegment(record.topicId)}/${record.partition}/${pathSegment(record.segmentId)}/data`, json(record));
  }
}

async function runShell(tree: SnapshotFileTree): Promise<void> {
  const terminal = process.stdin.isTTY ?? false;
  const shell = createInterface({ input: process.stdin, output: process.stdout, terminal });
  let currentDirectory = '/';
  let exited = false;
  shell.setPrompt('>> ');
  shell.on('line', (line) => {
    if (exited) {
      return;
    }
    try {
      const result = runCommand(line, tree, currentDirectory);
      currentDirectory = result.currentDirectory;
      if (result.output.length > 0) {
        process.stdout.write(result.output);
      }
      if (!result.continueShell) {
        exited = true;
        shell.close();
        return;
      }
    } catch (cause) {
      process.stdout.write(`Error: ${errorMessage(cause)}\n`);
    }
    if (terminal) {
      shell.prompt();
    }
  });
  if (terminal) {
    shell.prompt();
  }
  await new Promise<void>((resolve) => shell.once('close', resolve));
}

function runCommand(
  line: string,
  tree: SnapshotFileTree,
  currentDirectory: string,
): { readonly currentDirectory: string; readonly output: string; readonly continueShell: boolean } {
  const [command, argument, extra] = line.trim().split(/\s+/u);
  if (command === undefined || command.length === 0) {
    return { currentDirectory, output: '', continueShell: true };
  }
  if (extra !== undefined) {
    throw new KafkaProtocolError(`${command} accepts at most one path`);
  }
  if (command === 'exit' || command === 'quit') {
    return { currentDirectory, output: '', continueShell: false };
  }
  if (command === 'help') {
    return { currentDirectory, output: usage(), continueShell: true };
  }
  if (command === 'pwd') {
    return { currentDirectory, output: currentDirectory + '\n', continueShell: true };
  }
  if (command === 'ls') {
    const target = normalizePath(currentDirectory, argument ?? '.');
    return { currentDirectory, output: formatListing(tree.list(target)), continueShell: true };
  }
  if (command === 'cd') {
    const target = normalizePath(currentDirectory, argument ?? '/');
    if (!tree.isDirectory(target)) {
      throw new KafkaProtocolError(`No such metadata directory: ${target}`);
    }
    return { currentDirectory: target, output: '', continueShell: true };
  }
  if (command === 'cat') {
    if (argument === undefined) {
      throw new KafkaProtocolError('cat requires a file path');
    }
    const target = normalizePath(currentDirectory, argument);
    return { currentDirectory, output: tree.cat(target) + '\n', continueShell: true };
  }
  if (command === 'tree') {
    const target = normalizePath(currentDirectory, argument ?? '.');
    return { currentDirectory, output: renderTree(tree, target), continueShell: true };
  }
  throw new KafkaProtocolError(`Unknown command ${command}; enter help to list available commands`);
}

function formatListing(entry: SnapshotTreeEntry): string {
  return [...entry.directories, ...entry.files].join('\n') + '\n';
}

function renderTree(tree: SnapshotFileTree, root: string): string {
  const lines = [root];
  const visit = (path: string, depth: number): void => {
    if (depth >= 4) {
      return;
    }
    const entry = tree.list(path);
    for (const child of entry.directories) {
      const childPath = path === '/' ? '/' + child : path + '/' + child;
      lines.push('  '.repeat(depth + 1) + child + '/');
      visit(childPath, depth + 1);
    }
    for (const child of entry.files) {
      lines.push('  '.repeat(depth + 1) + child);
    }
  };
  visit(root, 0);
  return lines.join('\n') + '\n';
}

function normalizePath(currentDirectory: string, path: string): string {
  const initial = path.startsWith('/') ? [] : currentDirectory.split('/').filter(Boolean);
  for (const part of path.split('/')) {
    if (part === '' || part === '.') {
      continue;
    }
    if (part === '..') {
      initial.pop();
    } else {
      initial.push(part);
    }
  }
  return '/' + initial.join('/');
}

function childName(prefix: string, path: string): string | undefined {
  if (!path.startsWith(prefix) || path === prefix) {
    return undefined;
  }
  return path.slice(prefix.length);
}

function pathSegment(value: string): string {
  return encodeURIComponent(value);
}

function json(value: unknown): string {
  return JSON.stringify(value, (_key, item: unknown) => {
    if (typeof item === 'bigint') {
      return item.toString();
    }
    if (item instanceof Uint8Array) {
      return { base64: Buffer.from(item).toString('base64') };
    }
    return item;
  }, 2);
}

function errorMessage(cause: unknown): string {
  return cause instanceof Error ? cause.message : String(cause);
}

await main();
