import { randomBytes } from 'node:crypto';
import { mkdir, open, readdir, readFile, realpath, rename, rmdir, unlink, type FileHandle } from 'node:fs/promises';
import { join } from 'node:path';
import { KafkaProtocolError } from '../errors.js';
import { resolveKafka44InitialFeatureLevels, type Kafka44FeatureOverride } from '../protocol/features.js';
import {
  decodeKafkaBootstrapSnapshot,
  encodeKafkaBootstrapSnapshot,
  kafkaNoDirectoryId,
  kafkaStaticControllerVotersAsBootstrapVoters,
  validateKafkaBootstrapVoters,
  validateKafkaStaticControllerVoters,
  type KafkaControllerEndpoint,
  type KafkaBootstrapVoter,
  type KafkaStaticControllerVoter,
} from './bootstrap-snapshot.js';

const metaPropertiesFile = 'meta.properties';

export interface KafkaStorageIdentity {
  readonly clusterId: string;
  readonly nodeId: number;
  readonly directoryId: string;
  readonly controllerEndpoint: KafkaControllerEndpoint;
  readonly controllerVoters: readonly KafkaBootstrapVoter[];
  readonly kraftVersion?: number;
}

export interface FormatKafkaStorageOptions {
  readonly logDirectory: string;
  readonly logDirectories?: readonly string[];
  readonly clusterId: string;
  readonly nodeId: number;
  readonly controllerEndpoint?: KafkaControllerEndpoint;
  readonly controllerVoters?: readonly KafkaBootstrapVoter[];
  readonly staticControllerVoters?: readonly KafkaStaticControllerVoter[];
  readonly kraftVersion?: number;
  readonly metadataVersion?: number;
  readonly featureOverrides?: readonly Kafka44FeatureOverride[];
  readonly ignoreFormatted?: boolean;
  readonly noInitialControllers?: boolean;
}

export interface KafkaStorageDirectoryIdentity {
  readonly path: string;
  readonly clusterId: string;
  readonly nodeId: number;
  readonly directoryId: string;
  readonly controllerEndpoint?: KafkaControllerEndpoint;
}

interface ParsedKafkaMetaProperties {
  readonly clusterId: string;
  readonly nodeId: number;
  readonly directoryId: string;
  readonly controllerEndpoint?: KafkaControllerEndpoint;
}

export function generateKafkaUuid(): string {
  return randomBytes(16).toString('base64url');
}

export async function formatKafkaStorage(options: FormatKafkaStorageOptions): Promise<KafkaStorageIdentity> {
  validateStorageOptions(options);
  const requestedDirectories = [options.logDirectory, ...(options.logDirectories ?? [])];
  const { kraftVersion, controllerVoters } = resolveKraftConfiguration(options);
  const metadataVersion = options.metadataVersion ?? 33;
  const featureLevels = resolveKafka44InitialFeatureLevels(
    metadataVersion,
    options.featureOverrides,
    kraftVersion,
  );
  let identity = createKafkaStorageIdentity(options, kraftVersion, controllerVoters);
  await validateAndCreateStorageDirectories(requestedDirectories);
  const resolvedDirectories = await resolveStorageDirectoriesToFormat(requestedDirectories, options);
  const directories = resolvedDirectories.directoriesToFormat;
  if (options.ignoreFormatted === true) {
    const formattedMetadataDirectory = resolvedDirectories.formattedDirectories.get(options.logDirectory);
    if (formattedMetadataDirectory !== undefined) {
      const storedIdentity = options.staticControllerVoters === undefined
        ? await loadKafkaStorageIdentity(options.logDirectory).catch(() => undefined)
        : await loadKafkaStorageIdentity(options.logDirectory, {
          staticControllerVoters: options.staticControllerVoters,
        }).catch(() => undefined);
      const fallbackVoters = identity.kraftVersion === 1 && options.controllerVoters === undefined
        ? identity.controllerVoters.map((voter) => voter.nodeId === identity.nodeId
          ? { ...voter, directoryId: formattedMetadataDirectory.directoryId }
          : voter)
        : identity.controllerVoters;
      identity = {
        ...identity,
        directoryId: formattedMetadataDirectory.directoryId,
        controllerEndpoint: storedIdentity?.controllerEndpoint ??
          formattedMetadataDirectory.controllerEndpoint ?? identity.controllerEndpoint,
        controllerVoters: storedIdentity?.controllerVoters ?? fallbackVoters,
        ...(storedIdentity?.kraftVersion === undefined ? {} : { kraftVersion: storedIdentity.kraftVersion }),
      };
    }
  }

  const usedDirectoryIds = new Set(identity.controllerVoters
    .map((voter) => voter.directoryId)
    .filter((directoryId) => directoryId !== kafkaNoDirectoryId));
  const formattedDirectoryIds = new Map<string, string>();
  for (const formattedDirectory of resolvedDirectories.formattedDirectories.values()) {
    const previousDirectory = formattedDirectoryIds.get(formattedDirectory.directoryId);
    if (previousDirectory !== undefined) {
      throw new KafkaProtocolError(
        `Kafka storage directories ${previousDirectory} and ${formattedDirectory.path} share a directory ID`,
      );
    }
    formattedDirectoryIds.set(formattedDirectory.directoryId, formattedDirectory.path);
    usedDirectoryIds.add(formattedDirectory.directoryId);
  }
  if (directories.length === 0) {
    return identity;
  }
  let snapshotPath: string | undefined;
  try {
    if (directories.includes(options.logDirectory)) {
      snapshotPath = await writeBootstrapSnapshot(options, identity, metadataVersion, featureLevels);
    }
    await writeDirectoryIdentities(directories, options.logDirectory, identity, usedDirectoryIds);
  } catch (cause) {
    await rollbackStorageFormat(directories, options.logDirectory, snapshotPath);
    throw cause;
  }
  return identity;
}

function resolveKraftConfiguration(options: FormatKafkaStorageOptions): {
  readonly kraftVersion: number;
  readonly controllerVoters: readonly KafkaBootstrapVoter[];
} {
  const kraftVersion = options.kraftVersion ?? (options.staticControllerVoters === undefined ? 1 : 0);
  if (options.staticControllerVoters !== undefined && options.controllerVoters !== undefined) {
    throw new KafkaProtocolError('Kafka storage format cannot combine static and dynamic controller voters');
  }
  if (options.noInitialControllers === true && options.controllerVoters?.length) {
    throw new KafkaProtocolError('Kafka storage format cannot combine noInitialControllers with controller voters');
  }
  if (options.noInitialControllers === true && options.staticControllerVoters !== undefined) {
    throw new KafkaProtocolError('Kafka storage format cannot use noInitialControllers with a static quorum');
  }
  if (kraftVersion === 0) {
    if (options.staticControllerVoters === undefined || options.controllerVoters !== undefined) {
      throw new KafkaProtocolError('Static KRaft format requires controller.quorum.voters');
    }
    validateKafkaStaticControllerVoters(options.staticControllerVoters);
    return {
      kraftVersion,
      controllerVoters: kafkaStaticControllerVotersAsBootstrapVoters(options.staticControllerVoters),
    };
  }
  if (kraftVersion === 1) {
    if (options.staticControllerVoters !== undefined) {
      throw new KafkaProtocolError('Dynamic KRaft format cannot include controller.quorum.voters');
    }
    const dynamicVoters = options.controllerVoters ?? [];
    if (dynamicVoters.length > 0) {
      validateKafkaBootstrapVoters(dynamicVoters);
    }
    return { kraftVersion, controllerVoters: dynamicVoters };
  }
  throw new KafkaProtocolError('Kafka storage format supports KRaft versions 0 and 1');
}

function createKafkaStorageIdentity(
  options: FormatKafkaStorageOptions,
  kraftVersion: number,
  initialVoters: readonly KafkaBootstrapVoter[],
): KafkaStorageIdentity {
  let controllerVoters = initialVoters;
  const configuredLocalVoter = controllerVoters.find((voter) => voter.nodeId === options.nodeId);
  const defaultEndpoint = options.controllerEndpoint ?? configuredLocalVoter?.endpoints[0] ?? {
    name: 'CONTROLLER',
    host: '127.0.0.1',
    port: 9093,
  };
  const defaultDirectoryId = generateKafkaUuid();
  if (kraftVersion === 1 && controllerVoters.length === 0 && options.noInitialControllers !== true) {
    controllerVoters = [{
      nodeId: options.nodeId,
      directoryId: defaultDirectoryId,
      endpoints: [defaultEndpoint],
      minSupportedKRaftVersion: 0,
      maxSupportedKRaftVersion: 1,
    }];
  }
  if (kraftVersion === 1 && controllerVoters.length > 0) {
    validateKafkaBootstrapVoters(controllerVoters);
  }
  const localVoter = controllerVoters.find((voter) => voter.nodeId === options.nodeId);
  let localDirectoryId = kraftVersion === 1 ? localVoter?.directoryId ?? defaultDirectoryId : defaultDirectoryId;
  if (!localVoter) {
    const configuredDirectoryIds = new Set(controllerVoters.map((voter) => voter.directoryId));
    while (configuredDirectoryIds.has(localDirectoryId)) {
      localDirectoryId = generateKafkaUuid();
    }
  }
  const localEndpoint = localVoter?.endpoints[0] ?? defaultEndpoint;
  if (!localEndpoint.name || !localEndpoint.host || !Number.isSafeInteger(localEndpoint.port) ||
    localEndpoint.port < 1 || localEndpoint.port > 0xffff) {
    throw new KafkaProtocolError('Kafka local controller must have a valid controller endpoint');
  }
  return {
    clusterId: options.clusterId,
    nodeId: options.nodeId,
    directoryId: localDirectoryId,
    controllerEndpoint: localEndpoint,
    controllerVoters,
    kraftVersion,
  };
}

async function validateAndCreateStorageDirectories(directories: readonly string[]): Promise<void> {
  if (directories.some((directory) => typeof directory !== 'string' || directory.length === 0)) {
    throw new KafkaProtocolError('Kafka log directories must not be empty');
  }
  const canonicalDirectories = new Set<string>();
  for (const directory of directories) {
    await mkdir(directory, { recursive: true });
    const canonicalPath = await realpath(directory);
    if (canonicalDirectories.has(canonicalPath)) {
      throw new KafkaProtocolError(`Kafka log directory ${directory} is already listed`);
    }
    canonicalDirectories.add(canonicalPath);
  }
}

async function ensureStorageDirectoriesAreEmpty(directories: readonly string[]): Promise<void> {
  for (const directory of directories) {
    const entries = await readdir(directory);
    if (entries.length === 0) {
      continue;
    }
    const reason = entries.includes(metaPropertiesFile) ? 'is already formatted' : 'must be empty before formatting';
    throw new KafkaProtocolError(`Kafka storage directory ${directory} ${reason}`);
  }
}

async function resolveStorageDirectoriesToFormat(
  directories: readonly string[],
  options: FormatKafkaStorageOptions,
): Promise<{
  readonly directoriesToFormat: string[];
  readonly formattedDirectories: ReadonlyMap<string, KafkaStorageDirectoryIdentity>;
}> {
  if (options.ignoreFormatted !== true) {
    await ensureStorageDirectoriesAreEmpty(directories);
    return { directoriesToFormat: [...directories], formattedDirectories: new Map() };
  }
  const formattedDirectories = new Map<string, KafkaStorageDirectoryIdentity>();
  const directoriesToFormat: string[] = [];
  for (const directory of directories) {
    const entries = await readdir(directory);
    if (entries.length === 0) {
      directoriesToFormat.push(directory);
      continue;
    }
    if (!entries.includes(metaPropertiesFile)) {
      throw new KafkaProtocolError(`Kafka storage directory ${directory} must be empty before formatting`);
    }
    const identity = await loadKafkaStorageDirectoryIdentity(directory);
    if (identity.clusterId !== options.clusterId) {
      throw new KafkaProtocolError(`Kafka storage directory ${directory} is formatted for a different cluster`);
    }
    if (identity.nodeId !== options.nodeId) {
      throw new KafkaProtocolError(`Kafka storage directory ${directory} is formatted for a different node`);
    }
    formattedDirectories.set(directory, identity);
  }
  return { directoriesToFormat, formattedDirectories };
}

async function writeDirectoryIdentities(
  directories: readonly string[],
  metadataDirectory: string,
  identity: KafkaStorageIdentity,
  usedDirectoryIds: Set<string>,
): Promise<void> {
  for (const directory of directories) {
    const directoryIdentity = directory === metadataDirectory
      ? identity
      : nextDirectoryIdentity(identity, usedDirectoryIds);
    await writeDirectoryIdentity(directory, directoryIdentity);
  }
}

function nextDirectoryIdentity(
  identity: KafkaStorageIdentity,
  usedDirectoryIds: Set<string>,
): KafkaStorageIdentity {
  let directoryId = generateKafkaUuid();
  while (usedDirectoryIds.has(directoryId)) {
    directoryId = generateKafkaUuid();
  }
  usedDirectoryIds.add(directoryId);
  return { ...identity, directoryId };
}

async function writeDirectoryIdentity(directory: string, identity: KafkaStorageIdentity): Promise<void> {
  const metadataPath = join(directory, metaPropertiesFile);
  const file = await open(metadataPath, 'wx');
  try {
    await file.writeFile(serializeMetaProperties(identity), 'utf8');
    await file.sync();
  } catch (cause) {
    await file.close().catch(() => undefined);
    await unlink(metadataPath).catch(() => undefined);
    throw cause;
  }
  await file.close();
  await syncDirectory(directory);
}

async function rollbackStorageFormat(
  directories: readonly string[],
  logDirectory: string,
  snapshotPath: string | undefined,
): Promise<void> {
  await Promise.all(directories.map((directory) => unlink(join(directory, metaPropertiesFile)).catch(() => undefined)));
  if (snapshotPath === undefined) {
    return;
  }
  await unlink(snapshotPath).catch(() => undefined);
  await rmdir(join(logDirectory, '__cluster_metadata-0')).catch(() => undefined);
}

async function writeBootstrapSnapshot(
  options: FormatKafkaStorageOptions,
  identity: KafkaStorageIdentity,
  metadataVersion: number,
  featureLevels: ReadonlyMap<string, number>,
): Promise<string> {
  const metadataDirectory = join(options.logDirectory, '__cluster_metadata-0');
  await mkdir(metadataDirectory);
  const filename = '00000000000000000000-0000000000.checkpoint';
  const snapshotPath = join(metadataDirectory, filename);
  const temporaryPath = snapshotPath + '.' + process.pid + '.' + randomBytes(8).toString('hex') + '.tmp';
  let file: FileHandle | undefined;
  try {
    const snapshot = encodeKafkaBootstrapSnapshot({
      nodeId: identity.nodeId,
      directoryId: identity.directoryId,
      controllerEndpoint: identity.controllerEndpoint,
      ...((identity.kraftVersion ?? 1) === 1 ? { voters: identity.controllerVoters } : {}),
      kraftVersion: identity.kraftVersion ?? 1,
      metadataVersion,
      featureLevels,
    });
    file = await open(temporaryPath, 'wx');
    await file.writeFile(snapshot);
    await file.sync();
    await file.chmod(0o444);
    await file.sync();
    await file.close();
    file = undefined;
    await rename(temporaryPath, snapshotPath);
    await syncDirectory(metadataDirectory);
    return snapshotPath;
  } catch (cause) {
    await file?.close().catch(() => undefined);
    await unlink(temporaryPath).catch(() => undefined);
    await unlink(snapshotPath).catch(() => undefined);
    await rmdir(metadataDirectory).catch(() => undefined);
    throw new KafkaProtocolError('Kafka bootstrap snapshot could not be written', { cause });
  }
}

async function syncDirectory(path: string): Promise<void> {
  const directory = await open(path, 'r');
  try {
    await directory.sync();
  } finally {
    await directory.close();
  }
}

export async function loadKafkaStorageIdentity(
  logDirectory: string,
  options: { readonly staticControllerVoters?: readonly KafkaStaticControllerVoter[] } = {},
): Promise<KafkaStorageIdentity> {
  const identity = await loadKafkaStorageDirectoryIdentity(logDirectory);
  const canonicalDirectory = identity.path;
  const snapshotPath = join(
    canonicalDirectory,
    '__cluster_metadata-0',
    '00000000000000000000-0000000000.checkpoint',
  );
  let snapshot: Buffer;
  try {
    snapshot = await readFile(snapshotPath);
  } catch (cause) {
    throw new KafkaProtocolError('Kafka bootstrap snapshot at ' + snapshotPath + ' could not be read', { cause });
  }
  let controllerEndpoint: KafkaControllerEndpoint;
  let controllerVoters: readonly KafkaBootstrapVoter[];
  let kraftVersion: number;
  try {
    const bootstrap = decodeKafkaBootstrapSnapshot(snapshot, identity);
    kraftVersion = bootstrap.kraftVersion;
    if (kraftVersion === 0) {
      if (options.staticControllerVoters === undefined) {
        throw new KafkaProtocolError('Static KRaft startup requires controller.quorum.voters configuration');
      }
      validateKafkaStaticControllerVoters(options.staticControllerVoters);
      controllerVoters = kafkaStaticControllerVotersAsBootstrapVoters(options.staticControllerVoters);
    } else {
      if (options.staticControllerVoters !== undefined) {
        throw new KafkaProtocolError('Dynamic KRaft startup cannot include controller.quorum.voters');
      }
      controllerVoters = bootstrap.voters;
    }
    const localVoter = controllerVoters.find((voter) => voter.nodeId === identity.nodeId);
    const endpoint = kraftVersion === 0
      ? localVoter?.endpoints[0] ?? identity.controllerEndpoint
      : identity.controllerEndpoint ?? localVoter?.endpoints[0];
    if (!endpoint) {
      throw new KafkaProtocolError('Kafka bootstrap snapshot does not contain a controller endpoint');
    }
    controllerEndpoint = endpoint;
  } catch (cause) {
    throw new KafkaProtocolError('Kafka bootstrap snapshot at ' + snapshotPath + ' is invalid', { cause });
  }
  return {
    clusterId: identity.clusterId,
    nodeId: identity.nodeId,
    directoryId: identity.directoryId,
    controllerEndpoint,
    controllerVoters,
    kraftVersion,
  };
}

export async function loadKafkaStorageDirectoryIdentity(logDirectory: string): Promise<KafkaStorageDirectoryIdentity> {
  const metadataPath = join(logDirectory, metaPropertiesFile);
  let contents: string;
  try {
    contents = await readFile(metadataPath, 'utf8');
  } catch (cause) {
    if ((cause as NodeJS.ErrnoException).code === 'ENOENT') {
      throw new KafkaProtocolError(
        `Kafka storage directory ${logDirectory} is not formatted; run kafka-storage format before startup`,
        { cause },
      );
    }
    throw new KafkaProtocolError(`Kafka storage metadata at ${metadataPath} could not be read`, { cause });
  }
  const identity = parseMetaProperties(contents, metadataPath);
  return {
    path: await realpath(logDirectory).catch((cause: unknown) => {
      throw new KafkaProtocolError(`Kafka storage directory ${logDirectory} could not be resolved`, { cause });
    }),
    clusterId: identity.clusterId,
    nodeId: identity.nodeId,
    directoryId: identity.directoryId,
    ...(identity.controllerEndpoint === undefined ? {} : { controllerEndpoint: identity.controllerEndpoint }),
  };
}

function validateStorageOptions(options: FormatKafkaStorageOptions): void {
  if (typeof options.logDirectory !== 'string' || options.logDirectory.length === 0) {
    throw new KafkaProtocolError('Kafka storage directory must not be empty');
  }
  if (options.logDirectories !== undefined && (!Array.isArray(options.logDirectories) ||
    options.logDirectories.length > 999 || options.logDirectories.some((directory) =>
      typeof directory !== 'string' || directory.length === 0))) {
    throw new KafkaProtocolError('Kafka log directories must be a list of non-empty paths');
  }
  if ((options.ignoreFormatted !== undefined && typeof options.ignoreFormatted !== 'boolean') ||
    (options.noInitialControllers !== undefined && typeof options.noInitialControllers !== 'boolean')) {
    throw new KafkaProtocolError('Kafka storage format options must use boolean values');
  }
  if (!isKafkaUuid(options.clusterId)) {
    throw new KafkaProtocolError('Kafka cluster ID must be a 16-byte base64url UUID');
  }
  if (!Number.isSafeInteger(options.nodeId) || options.nodeId < 0 || options.nodeId > 0x7fff_ffff) {
    throw new KafkaProtocolError('Kafka node ID must be a non-negative INT32');
  }
}

function serializeMetaProperties(identity: KafkaStorageIdentity): string {
  return [
    'version=1',
    `cluster.id=${identity.clusterId}`,
    `node.id=${identity.nodeId}`,
    `directory.id=${identity.directoryId}`,
    `controller.endpoint.name=${identity.controllerEndpoint.name}`,
    `controller.endpoint.host=${identity.controllerEndpoint.host}`,
    `controller.endpoint.port=${identity.controllerEndpoint.port}`,
    '',
  ].join('\n');
}

function parseMetaProperties(contents: string, path: string): ParsedKafkaMetaProperties {
  const properties = parseMetaPropertyMap(contents, path);
  const { clusterId, nodeId, directoryId } = parseMetaPropertyIdentity(properties, path);
  const controllerEndpoint = parseMetaPropertyControllerEndpoint(properties, path);
  return {
    clusterId,
    nodeId,
    directoryId,
    ...(controllerEndpoint === undefined ? {} : { controllerEndpoint }),
  };
}

function parseMetaPropertyMap(contents: string, path: string): Map<string, string> {
  const properties = new Map<string, string>();
  for (const sourceLine of contents.split(/\r?\n/u)) {
    const line = sourceLine.trim();
    if (line.length === 0 || line.startsWith('#') || line.startsWith('!')) {
      continue;
    }
    const separator = line.search(/[=:]/u);
    if (separator < 1) {
      throw new KafkaProtocolError(`Kafka storage metadata at ${path} contains an invalid property`);
    }
    const key = line.slice(0, separator).trim();
    const value = line.slice(separator + 1).trim();
    if (properties.has(key)) {
      throw new KafkaProtocolError(`Kafka storage metadata at ${path} repeats property ${key}`);
    }
    properties.set(key, value);
  }
  return properties;
}

function parseMetaPropertyIdentity(
  properties: ReadonlyMap<string, string>,
  path: string,
): Pick<ParsedKafkaMetaProperties, 'clusterId' | 'nodeId' | 'directoryId'> {
  const version = properties.get('version');
  const clusterId = properties.get('cluster.id');
  const nodeIdText = properties.get('node.id');
  const directoryId = properties.get('directory.id');
  if (version !== '1') {
    throw new KafkaProtocolError(`Kafka storage metadata at ${path} must use meta.properties version 1`);
  }
  if (!clusterId || !isKafkaUuid(clusterId)) {
    throw new KafkaProtocolError(`Kafka storage metadata at ${path} has an invalid cluster ID`);
  }
  if (!directoryId || !isKafkaUuid(directoryId)) {
    throw new KafkaProtocolError(`Kafka storage metadata at ${path} has an invalid directory ID`);
  }
  const nodeId = parseMetaPropertyNodeId(nodeIdText, path);
  return { clusterId, nodeId, directoryId };
}

function parseMetaPropertyNodeId(nodeIdText: string | undefined, path: string): number {
  if (!nodeIdText || !/^(0|[1-9]\d*)$/u.test(nodeIdText)) {
    throw new KafkaProtocolError(`Kafka storage metadata at ${path} has an invalid node ID`);
  }
  const nodeId = Number(nodeIdText);
  if (!Number.isSafeInteger(nodeId) || nodeId > 0x7fff_ffff) {
    throw new KafkaProtocolError(`Kafka storage metadata at ${path} has an invalid node ID`);
  }
  return nodeId;
}

function parseMetaPropertyControllerEndpoint(
  properties: ReadonlyMap<string, string>,
  path: string,
): KafkaControllerEndpoint | undefined {
  const endpointName = properties.get('controller.endpoint.name');
  const endpointHost = properties.get('controller.endpoint.host');
  const endpointPortText = properties.get('controller.endpoint.port');
  const endpointFields = [endpointName, endpointHost, endpointPortText];
  const endpointFieldCount = endpointFields.filter((value) => value !== undefined).length;
  if (endpointFieldCount !== 0 && endpointFieldCount !== endpointFields.length) {
    throw new KafkaProtocolError(`Kafka storage metadata at ${path} has an incomplete controller endpoint`);
  }
  let controllerEndpoint: KafkaControllerEndpoint | undefined;
  if (endpointName !== undefined && endpointHost !== undefined && endpointPortText !== undefined) {
    const port = Number(endpointPortText);
    if (endpointName.length === 0 || endpointHost.length === 0 || !/^(0|[1-9]\d*)$/u.test(endpointPortText) ||
      !Number.isSafeInteger(port) || port < 1 || port > 0xffff) {
      throw new KafkaProtocolError(`Kafka storage metadata at ${path} has an invalid controller endpoint`);
    }
    controllerEndpoint = { name: endpointName, host: endpointHost, port };
  }
  return controllerEndpoint;
}

function isKafkaUuid(value: string): boolean {
  const bytes = Buffer.from(value, 'base64url');
  return bytes.byteLength === 16 && bytes.toString('base64url') === value;
}
