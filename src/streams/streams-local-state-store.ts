import { createHash, randomUUID } from 'node:crypto';
import { Buffer } from 'node:buffer';
import { mkdir, open, readFile, rename, unlink } from 'node:fs/promises';
import { dirname, join } from 'node:path';
import { KafkaProtocolError } from '../errors.js';
import { syncDirectory } from '../storage/filesystem.js';
import type { KafkaConsumer, KafkaConsumerPartition, KafkaConsumerRecord } from '../client/kafka-consumer.js';
import type { KafkaStreamsStateStore } from './streams-types.js';
import type { KafkaStreamsTaskId } from './streams-task-id.js';
import type { KafkaStreamsRestoreListenerRuntime } from './streams-restore-listener-runtime.js';
import type { KafkaStreamsWindowJoinStoredValue } from './streams-window-join-runtime.js';
import type { KafkaRecordHeader } from '../protocol/produce.js';
import {
  cloneKafkaRecordHeaders,
  decodeTimestampedValue,
  kafkaStreamsApplicationStateDirectory,
  offsetKey,
  stateKeyId,
  stateStoreTopicName,
} from './streams-runtime-utils.js';

const maxOffset = (1n << 63n) - 1n;
const minTimestamp = -(1n << 63n);
const checkpointOffsetDelta = 10_000n;

interface KafkaStreamsLocalStateStoreSnapshotIdentity {
  readonly applicationId: string;
  readonly stateStore: KafkaStreamsStateStore;
  readonly changelogTopic: string;
  readonly changelogTopicId: string | null;
  readonly partition: number;
}

interface KafkaStreamsLocalStateStoreSnapshotPayload {
  readonly version: 2;
  readonly headersAware: boolean;
  readonly applicationId: string;
  readonly storeName: string;
  readonly changelogTopic: string;
  readonly changelogTopicId: string | null;
  readonly partition: number;
  readonly nextOffset: string;
  readonly entries: readonly {
    readonly key: string;
    readonly value: string;
    readonly timestamp: string;
    readonly headers: readonly {
      readonly key: string;
      readonly value: string | null;
      readonly valueEncoding: 'null' | 'string' | 'base64';
    }[];
  }[];
}

export type KafkaStreamsLocalStateStoreSnapshotLoad =
  | { readonly status: 'missing' }
  | { readonly status: 'invalid'; readonly reason: string }
  | {
    readonly status: 'loaded';
    readonly nextOffset: bigint;
    readonly values: Map<string, KafkaStreamsWindowJoinStoredValue>;
  };

export interface KafkaStreamsLocalStateStoreRestoreResult {
  readonly valuesByPartition: Map<number, Map<string, KafkaStreamsWindowJoinStoredValue>>;
  readonly changelogOffsets: Map<number, bigint>;
  readonly snapshotOffsets: Map<number, bigint>;
  readonly snapshotsToRefresh: Map<number, bigint>;
}

export interface KafkaStreamsLocalStateStoreRestorePlanOptions {
  readonly consumer: KafkaConsumer;
  readonly stateDirectory: string;
  readonly applicationId: string;
  readonly stateStore: KafkaStreamsStateStore;
  readonly changelogTopicId: string | null;
  readonly partitions: readonly KafkaConsumerPartition[];
  readonly resumeState?: ReadonlyMap<number, KafkaStreamsLocalStateStoreResumePoint>;
  readonly signal: AbortSignal;
  readonly onInvalidSnapshot: (partition: number, reason: string) => void;
}

interface KafkaStreamsLocalStateStoreRestoreOptions extends KafkaStreamsLocalStateStoreRestorePlanOptions {
  readonly activeTaskPartitions?: ReadonlySet<number>;
  readonly activeTaskIds?: ReadonlyMap<number, KafkaStreamsTaskId>;
  readonly standbyTaskIds?: ReadonlyMap<number, KafkaStreamsTaskId>;
  readonly onTaskRestoreBatch?: (taskId: string, recordCount: bigint) => void;
  readonly onTaskRestoreOffsetProgress?: (taskId: string, offsetSlotsDelta: bigint) => void;
  readonly onTaskUpdateBatch?: (taskId: string, recordCount: bigint) => void;
  readonly restoreListeners?: KafkaStreamsRestoreListenerRuntime;
}

export interface KafkaStreamsLocalStateStoreResumePoint {
  readonly nextOffset: bigint;
  readonly values: Map<string, KafkaStreamsWindowJoinStoredValue>;
}

export function kafkaStreamsLocalStateStoreSnapshotPath(
  stateDirectory: string,
  applicationId: string,
  storeName: string,
  partition: number,
): string {
  const storeDirectory = encodeURIComponent(storeName).replaceAll('.', '%2E');
  return join(kafkaStreamsApplicationStateDirectory(stateDirectory, applicationId), 'state-stores', storeDirectory, `${partition}.json`);
}

export async function restoreKafkaStreamsLocalStateStorePartitions(
  options: KafkaStreamsLocalStateStoreRestoreOptions,
  restorePlan?: KafkaStreamsLocalStateStoreRestorePlan,
): Promise<KafkaStreamsLocalStateStoreRestoreResult> {
  const prepared = restorePlan ?? await prepareKafkaStreamsLocalStateStoreRestore(options);
  await applyKafkaStreamsLocalStateStoreChangelog(prepared, options);
  const changelogOffsets = new Map<number, bigint>();
  const snapshotsToRefresh = new Map<number, bigint>();
  for (const partition of options.partitions) {
    const nextOffset = prepared.targets.get(offsetKey(partition.topic, partition.partition)) ?? 0n;
    changelogOffsets.set(partition.partition, nextOffset);
    const snapshotOffset = prepared.snapshotOffsets.get(partition.partition);
    if (snapshotOffset === undefined || snapshotOffset < nextOffset) {
      snapshotsToRefresh.set(partition.partition, nextOffset);
    }
  }
  return {
    valuesByPartition: prepared.valuesByPartition,
    changelogOffsets,
    snapshotOffsets: prepared.snapshotOffsets,
    snapshotsToRefresh,
  };
}

export async function restoreKafkaStreamsStateStore(options: {
  readonly consumer: KafkaConsumer | undefined;
  readonly stateDirectory: string;
  readonly applicationId: string;
  readonly stateStores: readonly KafkaStreamsStateStore[];
  readonly topicIds: ReadonlyMap<string, string | null>;
  readonly stateValues: Map<string, Map<number, Map<string, KafkaStreamsWindowJoinStoredValue>>>;
  readonly stateStoreChangelogOffsets: Map<string, Map<number, bigint>>;
  readonly stateStoreSnapshotOffsets: Map<string, Map<number, bigint>>;
  readonly stateStore: KafkaStreamsStateStore;
  readonly partitions: readonly KafkaConsumerPartition[];
  readonly resumeState?: ReadonlyMap<number, KafkaStreamsLocalStateStoreResumePoint>;
  readonly restorePlan?: KafkaStreamsLocalStateStoreRestorePlan;
  readonly activeTaskPartitions?: ReadonlySet<number>;
  readonly activeTaskIds?: ReadonlyMap<number, KafkaStreamsTaskId>;
  readonly standbyTaskIds?: ReadonlyMap<number, KafkaStreamsTaskId>;
  readonly onTaskRestoreBatch?: (taskId: string, recordCount: bigint) => void;
  readonly onTaskRestoreOffsetProgress?: (taskId: string, offsetSlotsDelta: bigint) => void;
  readonly onTaskUpdateBatch?: (taskId: string, recordCount: bigint) => void;
  readonly restoreListeners?: KafkaStreamsRestoreListenerRuntime;
  readonly signal: AbortSignal;
  readonly onSnapshotError: (cause: unknown) => void;
  readonly onInvalidSnapshot: (partition: number, reason: string) => void;
}): Promise<void> {
  const consumer = options.consumer;
  if (consumer === undefined) {
    throw new KafkaProtocolError('Kafka Streams state restore consumer is not available');
  }
  const restored = await restoreKafkaStreamsLocalStateStorePartitions({
    consumer,
    stateDirectory: options.stateDirectory,
    applicationId: options.applicationId,
    stateStore: options.stateStore,
    changelogTopicId: options.topicIds.get(options.stateStore.name) ?? null,
    partitions: options.partitions,
    ...(options.resumeState === undefined ? {} : { resumeState: options.resumeState }),
    ...(options.activeTaskPartitions === undefined ? {} : { activeTaskPartitions: options.activeTaskPartitions }),
    ...(options.activeTaskIds === undefined ? {} : { activeTaskIds: options.activeTaskIds }),
    ...(options.standbyTaskIds === undefined ? {} : { standbyTaskIds: options.standbyTaskIds }),
    ...(options.onTaskRestoreBatch === undefined ? {} : { onTaskRestoreBatch: options.onTaskRestoreBatch }),
    ...(options.onTaskRestoreOffsetProgress === undefined
      ? {}
      : { onTaskRestoreOffsetProgress: options.onTaskRestoreOffsetProgress }),
    ...(options.onTaskUpdateBatch === undefined ? {} : { onTaskUpdateBatch: options.onTaskUpdateBatch }),
    ...(options.restoreListeners === undefined ? {} : { restoreListeners: options.restoreListeners }),
    signal: options.signal,
    onInvalidSnapshot: options.onInvalidSnapshot,
  }, options.restorePlan);
  const valuesByPartition = new Map<number, Map<string, KafkaStreamsWindowJoinStoredValue>>();
  for (const [partition, values] of options.stateValues.get(options.stateStore.name) ?? []) {
    valuesByPartition.set(partition, new Map(values));
  }
  for (const [partition, values] of restored.valuesByPartition) {
    valuesByPartition.set(partition, values);
  }
  options.stateValues.set(options.stateStore.name, valuesByPartition);
  const changelogOffsets = new Map(options.stateStoreChangelogOffsets.get(options.stateStore.name) ?? []);
  for (const [partition, offset] of restored.changelogOffsets) {
    changelogOffsets.set(partition, offset);
  }
  options.stateStoreChangelogOffsets.set(options.stateStore.name, changelogOffsets);
  const snapshotOffsets = new Map(options.stateStoreSnapshotOffsets.get(options.stateStore.name) ?? []);
  for (const [partition, offset] of restored.snapshotOffsets) {
    snapshotOffsets.set(partition, offset);
  }
  options.stateStoreSnapshotOffsets.set(options.stateStore.name, snapshotOffsets);
  if (restored.snapshotsToRefresh.size === 0) {
    return;
  }
  try {
    await persistCommittedKafkaStreamsStateStoreSnapshots({
      consumer,
      stateDirectory: options.stateDirectory,
      applicationId: options.applicationId,
      stateStores: options.stateStores,
      topicIds: options.topicIds,
      committedStateValues: new Map([[options.stateStore.name, valuesByPartition]]),
      stateStoreChangelogOffsets: options.stateStoreChangelogOffsets,
      stateStoreSnapshotOffsets: options.stateStoreSnapshotOffsets,
      committedOffsets: new Map([[options.stateStore.name, restored.snapshotsToRefresh]]),
      force: true,
      exactOffsets: true,
    });
  } catch (cause) {
    options.onSnapshotError(cause);
  }
}

export async function loadKafkaStreamsLocalStateStoreSnapshot(
  path: string,
  identity: KafkaStreamsLocalStateStoreSnapshotIdentity,
): Promise<KafkaStreamsLocalStateStoreSnapshotLoad> {
  let serialized: string;
  try {
    serialized = await readFile(path, 'utf8');
  } catch (cause) {
    if (isNodeErrorCode(cause, 'ENOENT')) {
      return { status: 'missing' };
    }
    throw cause;
  }
  const payloadResult = parseSnapshotPayload(serialized);
  if (payloadResult.status === 'invalid') {
    return payloadResult;
  }
  const payload = payloadResult.payload;
  if (!matchesSnapshotIdentity(payload, identity)) {
    return { status: 'invalid', reason: 'snapshot identity or format is incompatible' };
  }
  const valuesResult = decodeSnapshotValues(payload.entries, identity.stateStore);
  if (valuesResult.status === 'invalid') {
    return valuesResult;
  }
  return {
    status: 'loaded',
    nextOffset: BigInt(payload.nextOffset),
    values: valuesResult.values,
  };
}

export async function persistCommittedKafkaStreamsStateStoreSnapshots(options: {
  readonly consumer?: KafkaConsumer | undefined;
  readonly stateDirectory: string;
  readonly applicationId: string;
  readonly stateStores: readonly KafkaStreamsStateStore[];
  readonly topicIds: ReadonlyMap<string, string | null>;
  readonly committedStateValues: ReadonlyMap<
    string,
    Map<number, Map<string, KafkaStreamsWindowJoinStoredValue>>
  >;
  readonly stateStoreChangelogOffsets: Map<string, Map<number, bigint>>;
  readonly stateStoreSnapshotOffsets: Map<string, Map<number, bigint>>;
  readonly committedOffsets: ReadonlyMap<string, ReadonlyMap<number, bigint>>;
  readonly force?: boolean;
  readonly exactOffsets?: boolean;
}): Promise<void> {
  for (const [storeName, partitionOffsets] of options.committedOffsets) {
    const stateStore = options.stateStores.find(({ name }) => name === storeName);
    if (stateStore === undefined) {
      continue;
    }
    const currentOffsets = options.stateStoreChangelogOffsets.get(storeName) ?? new Map<number, bigint>();
    const snapshotOffsets = options.stateStoreSnapshotOffsets.get(storeName) ?? new Map<number, bigint>();
    const valuesByPartition = options.committedStateValues.get(storeName);
    const partitionsToSnapshot = new Map<number, bigint>();
    for (const [partition, nextOffset] of partitionOffsets) {
      const previousOffset = currentOffsets.get(partition);
      if (!options.force && previousOffset !== undefined && nextOffset <= previousOffset) {
        continue;
      }
      if (previousOffset === undefined || nextOffset > previousOffset) {
        currentOffsets.set(partition, nextOffset);
      }
      const snapshotOffset = snapshotOffsets.get(partition);
      if (!options.force && snapshotOffset !== undefined && nextOffset - snapshotOffset <= checkpointOffsetDelta) {
        continue;
      }
      partitionsToSnapshot.set(partition, nextOffset);
    }
    if (partitionsToSnapshot.size === 0) {
      options.stateStoreChangelogOffsets.set(storeName, currentOffsets);
      options.stateStoreSnapshotOffsets.set(storeName, snapshotOffsets);
      continue;
    }
    if (options.consumer === undefined) {
      throw new KafkaProtocolError('Kafka Streams state-store snapshot consumer is not available');
    }
    const changelogTopic = stateStoreTopicName(options.applicationId, stateStore);
    const committedEndOffsetsByPartition = options.exactOffsets
      ? partitionsToSnapshot
      : new Map((await options.consumer.endOffsets(
        [...partitionsToSnapshot.keys()].map((partition) => ({ topic: changelogTopic, partition })),
      )).map(({ partition, offset }) => [partition, offset]));
    for (const [partition, producedNextOffset] of partitionsToSnapshot) {
      const nextOffset = committedEndOffsetsByPartition.get(partition);
      if (nextOffset === undefined || nextOffset < producedNextOffset) {
        throw new KafkaProtocolError(
          `Kafka Streams changelog ${changelogTopic} has not reached the committed state-store offset`,
        );
      }
      const path = kafkaStreamsLocalStateStoreSnapshotPath(
        options.stateDirectory,
        options.applicationId,
        storeName,
        partition,
      );
      await writeKafkaStreamsLocalStateStoreSnapshot(path, {
        applicationId: options.applicationId,
        stateStore,
        changelogTopic,
        changelogTopicId: options.topicIds.get(storeName) ?? null,
        partition,
      }, nextOffset, valuesByPartition?.get(partition) ?? new Map());
      currentOffsets.set(partition, nextOffset);
      snapshotOffsets.set(partition, nextOffset);
    }
    options.stateStoreChangelogOffsets.set(storeName, currentOffsets);
    options.stateStoreSnapshotOffsets.set(storeName, snapshotOffsets);
  }
}

export async function writeKafkaStreamsLocalStateStoreSnapshot(
  path: string,
  identity: KafkaStreamsLocalStateStoreSnapshotIdentity,
  nextOffset: bigint,
  values: ReadonlyMap<string, KafkaStreamsWindowJoinStoredValue>,
): Promise<void> {
  if (nextOffset < 0n || nextOffset > maxOffset) {
    throw new KafkaProtocolError('Kafka Streams changelog checkpoint must fit a non-negative INT64');
  }
  const entries: KafkaStreamsLocalStateStoreSnapshotPayload['entries'][number][] = [];
  for (const [key, stored] of values) {
    if (key.length % 2 !== 0 || !/^[0-9a-f]*$/.test(key) ||
      stored.timestamp < minTimestamp || stored.timestamp > maxOffset) {
      throw new KafkaProtocolError(`Kafka Streams state store ${identity.stateStore.name} contains invalid snapshot data`);
    }
    const encoded = identity.stateStore.valueSerde.serialize(stored.value);
    if (encoded === null) {
      throw new KafkaProtocolError(
        `Kafka Streams state store ${identity.stateStore.name} serialized a live snapshot value to null`,
      );
    }
    entries.push({
      key,
      value: Buffer.from(encoded).toString('base64'),
      timestamp: stored.timestamp.toString(),
      headers: stateStoreHeaders(identity.stateStore, stored.headers).map(serializeSnapshotHeader),
    });
  }

  const payload: KafkaStreamsLocalStateStoreSnapshotPayload = {
    version: 2,
    headersAware: identity.stateStore.headersAware === true,
    applicationId: identity.applicationId,
    storeName: identity.stateStore.name,
    changelogTopic: identity.changelogTopic,
    changelogTopicId: identity.changelogTopicId,
    partition: identity.partition,
    nextOffset: nextOffset.toString(),
    entries,
  };
  const payloadJson = JSON.stringify(payload);
  const serialized = JSON.stringify({
    payload: payloadJson,
    sha256: createHash('sha256').update(payloadJson).digest('hex'),
  });
  await mkdir(dirname(path), { recursive: true });
  const temporaryPath = `${path}.${process.pid}.${randomUUID()}.tmp`;
  let handle: Awaited<ReturnType<typeof open>> | undefined;
  try {
    handle = await open(temporaryPath, 'wx');
    await handle.writeFile(serialized, 'utf8');
    await handle.sync();
    await handle.close();
    handle = undefined;
    await rename(temporaryPath, path);
    await syncDirectory(dirname(path));
  } catch (cause) {
    if (handle !== undefined) {
      await handle.close().catch(() => undefined);
    }
    await unlink(temporaryPath).catch(() => undefined);
    throw cause;
  }
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}

function isNodeErrorCode(value: unknown, code: string): boolean {
  return typeof value === 'object' && value !== null && 'code' in value &&
    (value as { readonly code?: unknown }).code === code;
}

function isNonNegativeOffset(value: string): boolean {
  if (!/^(0|[1-9]\d*)$/.test(value)) {
    return false;
  }
  const offset = BigInt(value);
  return offset <= maxOffset;
}

function isSignedTimestamp(value: string): boolean {
  if (!/^(0|-?[1-9]\d*)$/.test(value)) {
    return false;
  }
  const timestamp = BigInt(value);
  return timestamp >= minTimestamp && timestamp <= maxOffset;
}

function isBase64(value: string): boolean {
  return /^(?:[A-Za-z0-9+/]{4})*(?:[A-Za-z0-9+/]{2}==|[A-Za-z0-9+/]{3}=)?$/.test(value) &&
    Buffer.from(value, 'base64').toString('base64') === value;
}

function parseSnapshotPayload(
  serialized: string,
): { readonly status: 'invalid'; readonly reason: string } |
  { readonly status: 'valid'; readonly payload: Record<string, unknown> } {
  let envelope: unknown;
  try {
    envelope = JSON.parse(serialized) as unknown;
  } catch {
    return { status: 'invalid', reason: 'snapshot JSON is malformed' };
  }
  if (!isRecord(envelope) || typeof envelope.payload !== 'string' || typeof envelope.sha256 !== 'string') {
    return { status: 'invalid', reason: 'snapshot envelope is malformed' };
  }
  const checksum = createHash('sha256').update(envelope.payload).digest('hex');
  if (checksum !== envelope.sha256) {
    return { status: 'invalid', reason: 'snapshot checksum does not match' };
  }
  try {
    const payload: unknown = JSON.parse(envelope.payload);
    return isRecord(payload)
      ? { status: 'valid', payload }
      : { status: 'invalid', reason: 'snapshot contents are malformed' };
  } catch {
    return { status: 'invalid', reason: 'snapshot contents are malformed' };
  }
}

function matchesSnapshotIdentity(
  payload: Record<string, unknown>,
  identity: KafkaStreamsLocalStateStoreSnapshotIdentity,
): payload is Record<string, unknown> & {
  readonly nextOffset: string;
  readonly entries: readonly unknown[];
} {
  const formatMatches = payload.version === 1
    ? identity.stateStore.headersAware !== true
    : payload.version === 2 && payload.headersAware === (identity.stateStore.headersAware === true);
  return formatMatches &&
    payload.applicationId === identity.applicationId &&
    payload.storeName === identity.stateStore.name &&
    payload.changelogTopic === identity.changelogTopic &&
    payload.changelogTopicId === identity.changelogTopicId &&
    payload.partition === identity.partition &&
    typeof payload.nextOffset === 'string' && isNonNegativeOffset(payload.nextOffset) &&
    Array.isArray(payload.entries);
}

function decodeSnapshotValues(
  entries: readonly unknown[],
  stateStore: KafkaStreamsStateStore,
): { readonly status: 'invalid'; readonly reason: string } |
  { readonly status: 'valid'; readonly values: Map<string, KafkaStreamsWindowJoinStoredValue> } {
  const values = new Map<string, KafkaStreamsWindowJoinStoredValue>();
  try {
    for (const entry of entries) {
      if (!isRecord(entry) || typeof entry.key !== 'string' ||
        entry.key.length % 2 !== 0 || !/^[0-9a-f]*$/.test(entry.key) ||
        typeof entry.value !== 'string' || !isBase64(entry.value) ||
        typeof entry.timestamp !== 'string' || !isSignedTimestamp(entry.timestamp) ||
        values.has(entry.key)) {
        return { status: 'invalid', reason: 'snapshot contains an invalid state entry' };
      }
      const decoded = stateStore.valueSerde.deserialize(Buffer.from(entry.value, 'base64'));
      if (decoded === null) {
        return { status: 'invalid', reason: 'snapshot state value decoded to null' };
      }
      const rawHeaders = entry.headers;
      if (rawHeaders !== undefined && (!Array.isArray(rawHeaders) || rawHeaders.some((header) =>
        !isRecord(header) || typeof header.key !== 'string' ||
        (header.valueEncoding === 'null' && header.value !== null) ||
        (header.valueEncoding === 'string' && typeof header.value !== 'string') ||
        (header.valueEncoding === 'base64' &&
          (typeof header.value !== 'string' || !isBase64(header.value))) ||
        (header.valueEncoding !== 'null' && header.valueEncoding !== 'string' &&
          header.valueEncoding !== 'base64')))) {
        return { status: 'invalid', reason: 'snapshot contains invalid state headers' };
      }
      if (stateStore.headersAware === true && !Array.isArray(rawHeaders)) {
        return { status: 'invalid', reason: 'snapshot is missing headers for a headers-aware store' };
      }
      const headers = ((rawHeaders ?? []) as readonly {
        readonly key: string;
        readonly value: string | null;
        readonly valueEncoding?: 'null' | 'string' | 'base64';
      }[]).map(deserializeSnapshotHeader);
      values.set(entry.key, {
        value: decoded,
        timestamp: BigInt(entry.timestamp),
        headers: cloneKafkaRecordHeaders(headers),
      });
    }
  } catch {
    return { status: 'invalid', reason: 'snapshot state value could not be decoded' };
  }
  return { status: 'valid', values };
}

export interface KafkaStreamsLocalStateStoreRestorePlan {
  readonly targets: ReadonlyMap<string, bigint>;
  readonly startOffsets: ReadonlyMap<number, bigint>;
  readonly valuesByPartition: Map<number, Map<string, KafkaStreamsWindowJoinStoredValue>>;
  readonly snapshotOffsets: Map<number, bigint>;
  readonly restoreFromBeginning: readonly KafkaConsumerPartition[];
}

interface KafkaStreamsRestoreBatch {
  endOffset: bigint;
  count: bigint;
  offsetSlots: bigint;
}

export async function prepareKafkaStreamsLocalStateStoreRestore(
  options: KafkaStreamsLocalStateStoreRestorePlanOptions,
): Promise<KafkaStreamsLocalStateStoreRestorePlan> {
  const valuesByPartition = new Map<number, Map<string, KafkaStreamsWindowJoinStoredValue>>();
  for (const { partition } of options.partitions) {
    valuesByPartition.set(partition, new Map());
  }
  const endOffsets = await options.consumer.endOffsets(options.partitions, { signal: options.signal });
  const targets = new Map(endOffsets.map(({ topic, partition, offset }) => [
    offsetKey(topic, partition),
    offset,
  ]));
  const beginningOffsets = options.partitions.length === 0
    ? []
    : await options.consumer.beginningOffsets(options.partitions, { signal: options.signal });
  const beginningOffsetsByPartition = new Map(beginningOffsets.map(({ topic, partition, offset }) => [
    offsetKey(topic, partition),
    offset,
  ]));
  const startOffsets = new Map<number, bigint>();
  const snapshotOffsets = new Map<number, bigint>();
  const restoreFromBeginning: KafkaConsumerPartition[] = [];
  for (const partition of options.partitions) {
    const target = targets.get(offsetKey(partition.topic, partition.partition)) ?? 0n;
    const resume = options.resumeState?.get(partition.partition);
    if (resume !== undefined) {
      const beginningOffset = beginningOffsetsByPartition.get(offsetKey(partition.topic, partition.partition)) ?? 0n;
      if (resume.nextOffset <= target && resume.nextOffset >= beginningOffset) {
        valuesByPartition.set(partition.partition, resume.values);
        snapshotOffsets.set(partition.partition, resume.nextOffset);
        startOffsets.set(partition.partition, resume.nextOffset);
        continue;
      }
      options.onInvalidSnapshot(
        partition.partition,
        resume.nextOffset > target
          ? 'in-memory state is ahead of the changelog end offset'
          : 'in-memory state is behind the retained changelog; rebuilding from its beginning',
      );
      restoreFromBeginning.push(partition);
      continue;
    }
    const path = kafkaStreamsLocalStateStoreSnapshotPath(
      options.stateDirectory,
      options.applicationId,
      options.stateStore.name,
      partition.partition,
    );
    const snapshot = await loadKafkaStreamsLocalStateStoreSnapshot(path, {
      applicationId: options.applicationId,
      stateStore: options.stateStore,
      changelogTopic: partition.topic,
      changelogTopicId: options.changelogTopicId,
      partition: partition.partition,
    });
    const beginningOffset = beginningOffsetsByPartition.get(offsetKey(partition.topic, partition.partition)) ?? 0n;
    if (snapshot.status === 'loaded' && snapshot.nextOffset <= target && snapshot.nextOffset >= beginningOffset) {
      valuesByPartition.set(partition.partition, snapshot.values);
      snapshotOffsets.set(partition.partition, snapshot.nextOffset);
      startOffsets.set(partition.partition, snapshot.nextOffset);
      continue;
    }
    if (snapshot.status === 'invalid' || snapshot.status === 'loaded') {
      let reason: string;
      if (snapshot.status === 'invalid') {
        reason = snapshot.reason;
      } else if (snapshot.nextOffset > target) {
        reason = 'checkpoint is ahead of the changelog end offset';
      } else if (snapshot.nextOffset < beginningOffset) {
        reason = 'checkpoint is behind the retained changelog; rebuilding from its beginning';
      } else {
        reason = 'checkpoint cannot be resumed; rebuilding from the retained changelog';
      }
      options.onInvalidSnapshot(
        partition.partition,
        reason,
      );
    }
    restoreFromBeginning.push(partition);
  }
  if (restoreFromBeginning.length > 0) {
    for (const partition of restoreFromBeginning) {
      startOffsets.set(
        partition.partition,
        beginningOffsetsByPartition.get(offsetKey(partition.topic, partition.partition)) ?? 0n,
      );
    }
  }
  return { targets, startOffsets, valuesByPartition, snapshotOffsets, restoreFromBeginning };
}

async function applyKafkaStreamsLocalStateStoreChangelog(
  prepared: KafkaStreamsLocalStateStoreRestorePlan,
  options: KafkaStreamsLocalStateStoreRestoreOptions,
): Promise<void> {
  await options.consumer.assign(options.partitions);
  const restoreFromBeginning = new Set(prepared.restoreFromBeginning.map(({ partition }) => partition));
  for (const partition of options.partitions) {
    if (restoreFromBeginning.has(partition.partition)) {
      continue;
    }
    const startOffset = prepared.startOffsets.get(partition.partition);
    if (startOffset !== undefined) {
      await options.consumer.seek(partition, startOffset);
    }
  }
  if (prepared.restoreFromBeginning.length > 0) {
    await options.consumer.seekToBeginning(prepared.restoreFromBeginning, { signal: options.signal });
  }
  const activeRestores = startKafkaStreamsLocalStateStoreListeners(prepared, options);
  const restoredNextOffsets = new Map(prepared.startOffsets);
  try {
    while (!await progressKafkaStreamsLocalStateStorePartitions(
      prepared,
      options,
      activeRestores,
      restoredNextOffsets,
    )) {
      const positionsBeforePoll = await captureKafkaStreamsLocalStateStorePositions(options);
      const records: readonly KafkaConsumerRecord[] = await options.consumer.poll({ signal: options.signal });
      const batches = applyKafkaStreamsLocalStateStoreBatch(prepared, options, records, restoredNextOffsets);
      notifyKafkaStreamsLocalStateStoreBatches(prepared, options, batches);
      updateKafkaStreamsStandbyEndOffsets(prepared, options);
      if (records.length === 0) {
        await seekKafkaStreamsLocalStateStorePastStalledPartitions(prepared, options, positionsBeforePoll);
      }
    }
  } catch (cause) {
    if (options.signal.aborted) {
      for (const partition of activeRestores.values()) {
        options.restoreListeners?.suspendRestore(partition, options.stateStore.name);
      }
    }
    throw cause;
  }
}

function startKafkaStreamsLocalStateStoreListeners(
  prepared: KafkaStreamsLocalStateStoreRestorePlan,
  options: KafkaStreamsLocalStateStoreRestoreOptions,
): Map<number, KafkaConsumerPartition> {
  const activeRestores = new Map<number, KafkaConsumerPartition>();
  for (const partition of options.partitions) {
    const target = prepared.targets.get(offsetKey(partition.topic, partition.partition)) ?? 0n;
    const startingOffset = prepared.startOffsets.get(partition.partition) ?? target;
    if (isKafkaStreamsActiveRestorePartition(options, partition.partition)) {
      options.restoreListeners?.startRestore(partition, options.stateStore.name, startingOffset, target);
      activeRestores.set(partition.partition, partition);
      continue;
    }
    const taskId = options.standbyTaskIds?.get(partition.partition);
    if (taskId !== undefined) {
      options.restoreListeners?.startStandbyUpdate(
        partition,
        options.stateStore.name,
        taskId,
        startingOffset,
        target,
      );
    }
  }
  return activeRestores;
}

async function progressKafkaStreamsLocalStateStorePartitions(
  prepared: KafkaStreamsLocalStateStoreRestorePlan,
  options: KafkaStreamsLocalStateStoreRestoreOptions,
  activeRestores: Map<number, KafkaConsumerPartition>,
  restoredNextOffsets: Map<number, bigint>,
): Promise<boolean> {
  let complete = true;
  for (const partition of options.partitions) {
    const target = prepared.targets.get(offsetKey(partition.topic, partition.partition)) ?? 0n;
    if (await options.consumer.position(partition, { signal: options.signal }) < target) {
      complete = false;
      continue;
    }
    if (activeRestores.has(partition.partition)) {
      const taskId = options.activeTaskIds?.get(partition.partition);
      const restoredNextOffset = restoredNextOffsets.get(partition.partition) ??
        prepared.startOffsets.get(partition.partition) ?? target;
      const trailingOffsetSlots = target > restoredNextOffset ? target - restoredNextOffset : 0n;
      if (taskId !== undefined && trailingOffsetSlots > 0n) {
        options.onTaskRestoreOffsetProgress?.(taskId.toString(), -trailingOffsetSlots);
      }
      restoredNextOffsets.set(partition.partition, target);
      options.restoreListeners?.finishRestore(partition, options.stateStore.name);
      activeRestores.delete(partition.partition);
    }
  }
  return complete;
}

async function captureKafkaStreamsLocalStateStorePositions(
  options: KafkaStreamsLocalStateStoreRestoreOptions,
): Promise<Map<number, bigint>> {
  const positions = new Map<number, bigint>();
  for (const partition of options.partitions) {
    positions.set(partition.partition, await options.consumer.position(partition, { signal: options.signal }));
  }
  return positions;
}

function applyKafkaStreamsLocalStateStoreBatch(
  prepared: KafkaStreamsLocalStateStoreRestorePlan,
  options: KafkaStreamsLocalStateStoreRestoreOptions,
  records: readonly KafkaConsumerRecord[],
  restoredNextOffsets: Map<number, bigint>,
): Map<number, KafkaStreamsRestoreBatch> {
  const batches = new Map<number, KafkaStreamsRestoreBatch>();
  for (const record of records) {
    const target = prepared.targets.get(offsetKey(record.topic, record.partition));
    if (target === undefined || record.offset >= target) {
      continue;
    }
    applyKafkaStreamsLocalStateStoreRecord(prepared, options.stateStore, record);
    const restoredNextOffset = record.offset + 1n;
    const previousRestoredNextOffset = restoredNextOffsets.get(record.partition) ??
      prepared.startOffsets.get(record.partition) ?? 0n;
    const offsetSlots = restoredNextOffset > previousRestoredNextOffset
      ? restoredNextOffset - previousRestoredNextOffset
      : 0n;
    if (restoredNextOffset > previousRestoredNextOffset) {
      restoredNextOffsets.set(record.partition, restoredNextOffset);
    }
    const batch = batches.get(record.partition);
    if (batch === undefined) {
      batches.set(record.partition, { endOffset: record.offset, count: 1n, offsetSlots });
    } else {
      batch.endOffset = record.offset > batch.endOffset ? record.offset : batch.endOffset;
      batch.count++;
      batch.offsetSlots += offsetSlots;
    }
  }
  return batches;
}

function applyKafkaStreamsLocalStateStoreRecord(
  prepared: KafkaStreamsLocalStateStoreRestorePlan,
  stateStore: KafkaStreamsStateStore,
  record: KafkaConsumerRecord,
): void {
  if (record.key === null) {
    throw new KafkaProtocolError(`Kafka Streams changelog ${record.topic} contains a null key`);
  }
  const partitionValues = prepared.valuesByPartition.get(record.partition)!;
  const keyId = stateKeyId(record.key);
  if (record.value === null) {
    partitionValues.delete(keyId);
    return;
  }
  const decoded = decodeTimestampedValue(record.value);
  const value = stateStore.valueSerde.deserialize(decoded.value);
  if (value === null) {
    partitionValues.delete(keyId);
    return;
  }
  partitionValues.set(keyId, {
    value,
    timestamp: decoded.timestamp,
    headers: cloneKafkaRecordHeaders(stateStoreHeaders(stateStore, record.headers)),
  });
}

function notifyKafkaStreamsLocalStateStoreBatches(
  prepared: KafkaStreamsLocalStateStoreRestorePlan,
  options: KafkaStreamsLocalStateStoreRestoreOptions,
  batches: ReadonlyMap<number, KafkaStreamsRestoreBatch>,
): void {
  const partitionsById = new Map(options.partitions.map((partition) => [partition.partition, partition]));
  for (const [partitionId, batch] of batches) {
    const partition = partitionsById.get(partitionId);
    if (partition === undefined) {
      continue;
    }
    if (isKafkaStreamsActiveRestorePartition(options, partitionId)) {
      const taskId = options.activeTaskIds?.get(partitionId);
      if (taskId !== undefined && batch.count > 0n) {
        options.onTaskRestoreBatch?.(taskId.toString(), batch.count);
      }
      if (taskId !== undefined && batch.offsetSlots > 0n) {
        options.onTaskRestoreOffsetProgress?.(taskId.toString(), -batch.offsetSlots);
      }
      options.restoreListeners?.restoreBatch(partition, options.stateStore.name, batch.endOffset, batch.count);
      continue;
    }
    const taskId = options.standbyTaskIds?.get(partitionId);
    if (taskId !== undefined) {
      if (batch.count > 0n) {
        options.onTaskUpdateBatch?.(taskId.toString(), batch.count);
      }
      options.restoreListeners?.standbyBatch(
        partition,
        options.stateStore.name,
        taskId,
        batch.endOffset,
        batch.count,
        prepared.targets.get(offsetKey(partition.topic, partition.partition)) ?? 0n,
      );
    }
  }
}

function updateKafkaStreamsStandbyEndOffsets(
  prepared: KafkaStreamsLocalStateStoreRestorePlan,
  options: KafkaStreamsLocalStateStoreRestoreOptions,
): void {
  for (const partition of options.partitions) {
    const taskId = options.standbyTaskIds?.get(partition.partition);
    if (taskId !== undefined) {
      options.restoreListeners?.updateStandbyEndOffset(
        options.stateStore.name,
        taskId,
        prepared.targets.get(offsetKey(partition.topic, partition.partition)) ?? 0n,
      );
    }
  }
}

async function seekKafkaStreamsLocalStateStorePastStalledPartitions(
  prepared: KafkaStreamsLocalStateStoreRestorePlan,
  options: KafkaStreamsLocalStateStoreRestoreOptions,
  positionsBeforePoll: ReadonlyMap<number, bigint>,
): Promise<void> {
  for (const partition of options.partitions) {
    const target = prepared.targets.get(offsetKey(partition.topic, partition.partition)) ?? 0n;
    const previousPosition = positionsBeforePoll.get(partition.partition);
    const currentPosition = await options.consumer.position(partition, { signal: options.signal });
    if (previousPosition !== undefined && currentPosition === previousPosition && currentPosition < target) {
      await options.consumer.seek(partition, target);
    }
  }
}

function isKafkaStreamsActiveRestorePartition(
  options: KafkaStreamsLocalStateStoreRestoreOptions,
  partition: number,
): boolean {
  return options.activeTaskPartitions === undefined || options.activeTaskPartitions.has(partition);
}

function stateStoreHeaders(
  stateStore: KafkaStreamsStateStore,
  headers: readonly KafkaRecordHeader[] | undefined,
): readonly KafkaRecordHeader[] {
  return stateStore.headersAware === true ? headers ?? [] : [];
}

function serializeSnapshotHeader({ key, value }: KafkaRecordHeader): {
  readonly key: string;
  readonly value: string | null;
  readonly valueEncoding: 'null' | 'string' | 'base64';
} {
  if (value === null) {
    return { key, value: null, valueEncoding: 'null' };
  }
  if (typeof value === 'string') {
    return { key, value, valueEncoding: 'string' };
  }
  return { key, value: Buffer.from(value).toString('base64'), valueEncoding: 'base64' };
}

function deserializeSnapshotHeader(header: {
  readonly key: string;
  readonly value: string | null;
  readonly valueEncoding?: 'null' | 'string' | 'base64';
}): KafkaRecordHeader {
  if (header.valueEncoding === 'null' || header.value === null) {
    return { key: header.key, value: null };
  }
  if (header.valueEncoding === 'string') {
    return { key: header.key, value: header.value };
  }
  return { key: header.key, value: Buffer.from(header.value, 'base64') };
}
