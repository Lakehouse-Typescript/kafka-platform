import { readFile, stat } from 'node:fs/promises';
import { KafkaProtocolError } from '../errors.js';
import { loadKafkaStorageDirectoryIdentity, type KafkaStorageDirectoryIdentity } from './storage-format.js';

export interface KafkaStorageToolConfig {
  readonly directories: readonly string[];
  readonly processRoles: readonly string[];
}

export interface KafkaStorageInfo {
  readonly directories: readonly string[];
  readonly metadata?: KafkaStorageDirectoryIdentity;
  readonly problems: readonly string[];
}

export async function loadKafkaPropertiesFile(path: string): Promise<ReadonlyMap<string, string>> {
  let contents: string;
  try {
    contents = await readFile(path, 'utf8');
  } catch (cause) {
    throw new KafkaProtocolError(`Kafka configuration at ${path} could not be read`, { cause });
  }
  return parseKafkaProperties(contents, path);
}

export async function loadKafkaStorageToolConfig(path: string): Promise<KafkaStorageToolConfig> {
  const properties = await loadKafkaPropertiesFile(path);
  const directories = kafkaStorageDirectoriesFromProperties(properties);
  return {
    directories,
    processRoles: properties.get('process.roles')?.split(',').map((role) => role.trim()).filter(Boolean) ?? [],
  };
}

export function kafkaStorageDirectoriesFromProperties(
  properties: ReadonlyMap<string, string>,
  defaultLogDirectories: readonly string[] = ['/tmp/kafka-logs'],
): string[] {
  const configuredLogDirectories = properties.get('log.dirs');
  const logDirectories = configuredLogDirectories === undefined
    ? [...defaultLogDirectories]
    : configuredLogDirectories.split(',').map((value) => value.trim());
  if (logDirectories.length === 0 || logDirectories.some((directory) => directory.length === 0)) {
    throw new KafkaProtocolError('Kafka configuration must define non-empty log.dirs entries');
  }
  const metadataDirectory = properties.get('metadata.log.dir')?.trim();
  return [...new Set([
    ...(metadataDirectory ? [metadataDirectory] : []),
    ...logDirectories,
  ])];
}

export async function inspectKafkaStorage(config: KafkaStorageToolConfig): Promise<KafkaStorageInfo> {
  const problems: string[] = [];
  const identities: KafkaStorageDirectoryIdentity[] = [];
  const directories: string[] = [];
  for (const directory of config.directories) {
    let directoryStat;
    try {
      directoryStat = await stat(directory);
    } catch (cause) {
      const code = (cause as NodeJS.ErrnoException).code;
      problems.push(code === 'ENOENT' ? `${directory} does not exist` : `Could not inspect ${directory}: ${errorMessage(cause)}`);
      continue;
    }
    if (!directoryStat.isDirectory()) {
      problems.push(`${directory} is not a directory`);
      continue;
    }
    directories.push(directory);
    try {
      identities.push(await loadKafkaStorageDirectoryIdentity(directory));
    } catch {
      problems.push(`${directory} is not formatted`);
    }
  }
  const metadata = identities[0];
  if (metadata) {
    for (const identity of identities.slice(1)) {
      if (identity.clusterId !== metadata.clusterId) {
        problems.push('Mismatched cluster IDs between storage directories.');
      } else if (identity.nodeId !== metadata.nodeId) {
        problems.push('Mismatched node IDs between storage directories.');
      }
    }
    if (config.processRoles.length === 0) {
      problems.push('The Kafka configuration file appears to be for a legacy cluster, but the directories are formatted for KRaft mode.');
    }
  }
  return {
    directories,
    ...(metadata === undefined ? {} : { metadata }),
    problems,
  };
}

export function formatKafkaStorageInfo(info: KafkaStorageInfo): string {
  const output: string[] = [];
  if (info.directories.length === 1) {
    output.push('Found log directory:');
  } else if (info.directories.length > 1) {
    output.push('Found log directories:');
  }
  for (const directory of info.directories) {
    output.push(` ${directory}`);
  }
  if (info.directories.length > 0) {
    output.push('');
  }
  const metadata = info.metadata;
  if (metadata) {
    const properties = new Map<string, string>([
      ['cluster.id', metadata.clusterId],
      ['directory.id', metadata.directoryId],
      ['node.id', String(metadata.nodeId)],
      ['version', '1'],
    ]);
    if (metadata.controllerEndpoint) {
      properties.set('controller.endpoint.host', metadata.controllerEndpoint.host);
      properties.set('controller.endpoint.name', metadata.controllerEndpoint.name);
      properties.set('controller.endpoint.port', String(metadata.controllerEndpoint.port));
    }
    output.push(`Found metadata: {${[...properties].sort(comparePropertyNames)
      .map(([key, value]) => `${key}=${value}`).join(', ')}}`);
    output.push('');
  }
  if (info.problems.length === 1) {
    output.push('Found problem:');
  } else if (info.problems.length > 1) {
    output.push('Found problems:');
  }
  for (const problem of info.problems) {
    output.push(` ${problem}`);
  }
  return output.length > 0 ? `${output.join('\n')}\n` : 'No directories specified.\n';
}

function parseKafkaProperties(contents: string, path: string): Map<string, string> {
  const properties = new Map<string, string>();
  for (const line of logicalPropertyLines(contents)) {
    const [key, value] = splitKafkaProperty(line, path);
    properties.set(key, value);
  }
  return properties;
}

function logicalPropertyLines(contents: string): string[] {
  const logicalLines: string[] = [];
  let continuedLine = '';
  for (const physicalLine of contents.split(/\r?\n/u)) {
    const line = physicalLine.trimStart();
    if (continuedLine.length === 0 && (line.length === 0 || line.startsWith('#') || line.startsWith('!'))) {
      continue;
    }
    const combined = continuedLine + line;
    const trailingBackslashes = combined.match(/\\+$/u)?.[0].length ?? 0;
    if (trailingBackslashes % 2 === 1) {
      continuedLine = combined.slice(0, -1);
    } else {
      logicalLines.push(combined);
      continuedLine = '';
    }
  }
  if (continuedLine.length > 0) {
    logicalLines.push(continuedLine);
  }
  return logicalLines;
}

function splitKafkaProperty(line: string, path: string): readonly [string, string] {
  const separator = findPropertySeparator(line);
  const keyEnd = separator < 0 ? line.length : separator;
  let valueStart = keyEnd;
  while (valueStart < line.length && /[ \t\f]/u.test(line[valueStart] ?? '')) {
    valueStart += 1;
  }
  if (line[valueStart] === '=' || line[valueStart] === ':') {
    valueStart += 1;
  }
  while (valueStart < line.length && /[ \t\f]/u.test(line[valueStart] ?? '')) {
    valueStart += 1;
  }
  const key = unescapeKafkaProperty(line.slice(0, keyEnd), path);
  if (key.length === 0) {
    throw new KafkaProtocolError(`Kafka configuration at ${path} contains an empty property name`);
  }
  return [key, unescapeKafkaProperty(line.slice(valueStart), path)];
}

function findPropertySeparator(line: string): number {
  let escaped = false;
  for (let index = 0; index < line.length; index += 1) {
    const character = line[index];
    if (escaped) {
      escaped = false;
    } else if (character === '\\') {
      escaped = true;
    } else if (character === '=' || character === ':' || character === ' ' || character === '\t' || character === '\f') {
      return index;
    }
    }
  return -1;
}

function comparePropertyNames(left: readonly [string, string], right: readonly [string, string]): number {
  if (left[0] < right[0]) {
    return -1;
  }
  return left[0] > right[0] ? 1 : 0;
}

function unescapeKafkaProperty(value: string, path: string): string {
  let output = '';
  for (let index = 0; index < value.length; index += 1) {
    const character = value[index];
    if (character !== '\\') {
      output += character;
      continue;
    }
    index += 1;
    const escaped = value[index];
    if (escaped === undefined) {
      continue;
    }
    if (escaped === 'u') {
      const digits = value.slice(index + 1, index + 5);
      if (!/^[\da-fA-F]{4}$/u.test(digits)) {
        throw new KafkaProtocolError(`Kafka configuration at ${path} contains an invalid Unicode escape`);
      }
      output += String.fromCharCode(Number.parseInt(digits, 16));
      index += 4;
    } else {
      output += ({ t: '\t', n: '\n', r: '\r', f: '\f' } as Readonly<Record<string, string>>)[escaped] ?? escaped;
    }
  }
  return output;
}

function errorMessage(error: unknown): string {
  return error instanceof Error ? error.message : String(error);
}
