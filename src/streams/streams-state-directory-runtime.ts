import { link, mkdir, readFile, rm, unlink, writeFile } from 'node:fs/promises';
import { randomUUID } from 'node:crypto';
import { dirname, join } from 'node:path';
import { KafkaProtocolError } from '../errors.js';
import { kafkaStreamsApplicationStateDirectory } from './streams-runtime-utils.js';

type KafkaStreamsLifecycleState = 'created' | 'rebalancing' | 'running' | 'stopping' | 'stopped' | 'failed';

const activeStateDirectories = new Map<string, symbol>();
const stateDirectoryCleanups = new Map<string, Promise<void>>();

function processIdFile(stateDirectory: string, applicationId: string): string {
  return join(kafkaStreamsApplicationStateDirectory(stateDirectory, applicationId), 'process-id');
}

async function readProcessId(path: string): Promise<string | undefined> {
  try {
    const value = (await readFile(path, 'utf8')).trim();
    if (!/^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i.test(value)) {
      throw new KafkaProtocolError(`Kafka Streams process identity file ${path} is invalid`);
    }
    return value;
  } catch (cause) {
    if (cause instanceof Error && 'code' in cause && cause.code === 'ENOENT') {
      return undefined;
    }
    throw cause;
  }
}

export async function initializeKafkaStreamsProcessId(
  stateDirectory: string,
  applicationId: string,
): Promise<string> {
  const path = processIdFile(stateDirectory, applicationId);
  await mkdir(dirname(path), { recursive: true });
  const existing = await readProcessId(path);
  if (existing !== undefined) {
    return existing;
  }
  const generated = randomUUID();
  const temporaryPath = `${path}.${randomUUID()}.tmp`;
  await writeFile(temporaryPath, `${generated}\n`, { encoding: 'utf8', flag: 'wx', mode: 0o600 });
  try {
    await link(temporaryPath, path);
    return generated;
  } catch (cause) {
    if (cause instanceof Error && 'code' in cause && cause.code === 'EEXIST') {
      const winner = await readProcessId(path);
      if (winner !== undefined) {
        return winner;
      }
    }
    throw cause;
  } finally {
    await unlink(temporaryPath).catch(() => undefined);
  }
}

export function claimKafkaStreamsStateDirectory(stateDirectory: string, applicationId: string, token: symbol): void {
  const path = kafkaStreamsApplicationStateDirectory(stateDirectory, applicationId);
  if (activeStateDirectories.has(path) || stateDirectoryCleanups.has(path)) {
    throw new KafkaProtocolError(`Kafka Streams state directory ${path} is already active or being cleaned`);
  }
  activeStateDirectories.set(path, token);
}

export function releaseKafkaStreamsStateDirectory(stateDirectory: string, applicationId: string, token: symbol): void {
  const path = kafkaStreamsApplicationStateDirectory(stateDirectory, applicationId);
  if (activeStateDirectories.get(path) === token) {
    activeStateDirectories.delete(path);
  }
}

export function cleanUpKafkaStreamsStateDirectory(
  stateDirectory: string,
  applicationId: string,
  state: KafkaStreamsLifecycleState,
  waitForClose: Promise<void> | undefined,
): Promise<void> {
  if (state !== 'created' && state !== 'stopped' && state !== 'failed') {
    throw new KafkaProtocolError('Kafka Streams state cleanup is available before run or after close');
  }
  const path = kafkaStreamsApplicationStateDirectory(stateDirectory, applicationId);
  if (activeStateDirectories.has(path)) {
    throw new KafkaProtocolError(`Kafka Streams state directory ${path} is in use`);
  }
  const existing = stateDirectoryCleanups.get(path);
  if (existing !== undefined) {
    return existing;
  }
  const cleanup = Promise.resolve(waitForClose)
    .then(() => rm(path, { recursive: true, force: true }))
    .finally(() => stateDirectoryCleanups.delete(path));
  stateDirectoryCleanups.set(path, cleanup);
  return cleanup;
}
