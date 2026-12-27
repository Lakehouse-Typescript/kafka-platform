import { newLeaderElected, requestTimedOut, unknownTopicId, unknownTopicOrPartition } from '../protocol/error-codes.js';
import { open, readFile, rename, unlink, type FileHandle } from 'node:fs/promises';
import { dirname } from 'node:path';
import { KafkaProtocolError } from '../errors.js';
import { kafka44FeatureCapabilityMap } from '../protocol/features.js';
import type { KafkaControllerEndpoint } from '../storage/bootstrap-snapshot.js';
import type { KafkaPartitionChangeResult } from '../storage/log-manager.js';
import type { KafkaPartitionRecord } from '../protocol/metadata-record.js';
import { encodeVoteResponse } from './protocol.js';
import { type KafkaAlterPartitionResponse } from './alter-partition-protocol.js';

export const quorumStateFilename = 'quorum-state';

export const noDirectoryId = 'AAAAAAAAAAAAAAAAAAAAAA';

export function metadataCommitResultErrorCode(status: string): number {
  switch (status) {
    case 'updated':
      return 0;
    case 'stale':
      return newLeaderElected;
    case 'timeout':
      return requestTimedOut;
    default:
      return unknownTopicOrPartition;
  }
}

export function metadataCommitResultErrorMessage(
  status: string,
  staleMessage: string,
  timeoutMessage: string,
): string | null {
  if (status === 'stale') {
    return staleMessage;
  }
  if (status === 'timeout') {
    return timeoutMessage;
  }
  if (status === 'missing') {
    return 'The topic partition no longer exists.';
  }
  return null;
}

export function brokerHeartbeatChangeFields(
  registration: { readonly fenced: boolean; readonly inControlledShutdown: boolean },
  isCaughtUp: boolean,
  wantShutDown: boolean,
  wantFence: boolean,
): { readonly fenced?: 1 | -1; readonly inControlledShutdown?: 1 | -1 } {
  const fields: { fenced?: 1 | -1; inControlledShutdown?: 1 | -1 } = {};
  if (wantShutDown) {
    if (wantFence) {
      if (!registration.fenced) {
        fields.fenced = 1;
      }
      if (registration.inControlledShutdown) {
        fields.inControlledShutdown = -1;
      }
    } else if (!registration.fenced && !registration.inControlledShutdown) {
      fields.inControlledShutdown = 1;
    }
    return fields;
  }
  if (wantFence) {
    if (!registration.fenced) {
      fields.fenced = 1;
    }
    if (registration.inControlledShutdown) {
      fields.inControlledShutdown = -1;
    }
    return fields;
  }
  if (registration.fenced && isCaughtUp) {
    fields.fenced = -1;
  }
  if (registration.inControlledShutdown) {
    fields.inControlledShutdown = -1;
  }
  return fields;
}

export const directoryAssignmentMetadataVersion = 17;

export const electionTimeoutMs = 1_000;

export const fetchTimeoutMs = 2_000;

export const requestTimeoutMs = 2_000;

export const heartbeatIntervalMs = 400;

export const partitionLeadershipCheckIntervalMs = 1_000;

export const brokerContactTimeoutMs = 3_000;

export const brokerHeartbeatRequestTimeoutMs = 1_000;

export const maxPartitionLeadershipBatchSize = 100;

export const estimatedPartitionChangeRecordBytes = 8 * 1024;

export const observerExpirationMs = 300_000;

export const maxMetadataFetchBytes = 8 * 1024 * 1024;

export const brokerSessionTimeoutMs = 9_000;

export const supportedRegistrationFeatureLevels = kafka44FeatureCapabilityMap;

export interface PersistedQuorumState {
  readonly leaderId: number;
  readonly leaderEpoch: number;
  readonly votedId: number;
  readonly votedDirectoryId: string;
  readonly data_version: 1;
}

export { RetryableMetadataSnapshotFetchError } from '../error-definitions.js';

export function encodeTopLevelVoteError(apiVersion: number, errorCode: number): Uint8Array {
  return encodeVoteResponse({ apiVersion, errorCode, topics: [] });
}

export function sameReplicaSet(left: readonly number[], right: readonly number[]): boolean {
  return left.length === right.length && left.every((replica, index) => replica === right[index]);
}

export function completePartitionReassignment(
  replicas: readonly number[],
  addingReplicas: readonly number[],
  removingReplicas: readonly number[],
  targetIsr: readonly number[],
): { readonly replicas: readonly number[]; readonly isr: readonly number[] } | undefined {
  if (addingReplicas.length === 0 && removingReplicas.length === 0) {
    return undefined;
  }
  let completedIsr = [...targetIsr];
  let completedReplicas = [...replicas];
  if (removingReplicas.length > 0) {
    completedIsr = completedIsr.filter((replica) => !removingReplicas.includes(replica));
    completedReplicas = completedReplicas.filter((replica) => !removingReplicas.includes(replica));
    if (completedIsr.length === 0 || completedReplicas.length === 0) {
      return undefined;
    }
  }
  if (!addingReplicas.every((replica) => completedIsr.includes(replica))) {
    return undefined;
  }
  if (addingReplicas.length < removingReplicas.length &&
    !completedReplicas.every((replica) => completedIsr.includes(replica))) {
    return undefined;
  }
  return { replicas: completedReplicas, isr: completedIsr };
}

export function alterPartitionResult(
  partitionIndex: number,
  errorCode: number,
  record?: KafkaPartitionRecord,
): KafkaAlterPartitionResponse['topics'][number]['partitions'][number] {
  return {
    partitionIndex,
    errorCode,
    leaderId: record?.leader ?? -1,
    leaderEpoch: record?.leaderEpoch ?? -1,
    isr: record?.isr ?? [],
    leaderRecoveryState: record?.leaderRecoveryState ?? 0,
    partitionEpoch: record?.partitionEpoch ?? -1,
  };
}

export function alterPartitionCommitResult(
  partitionIndex: number,
  result: KafkaPartitionChangeResult,
): KafkaAlterPartitionResponse['topics'][number]['partitions'][number] {
  switch (result.status) {
    case 'updated':
      return alterPartitionResult(partitionIndex, 0, result.record);
    case 'stale':
      return alterPartitionResult(partitionIndex, newLeaderElected, result.record);
    case 'missing':
      return alterPartitionResult(partitionIndex, unknownTopicId);
    case 'timeout':
      return alterPartitionResult(partitionIndex, requestTimedOut, result.record);
  }
}

export function emptyVoteTopic(
  partitionIndex: number,
  errorCode: number,
  leaderId: number,
  leaderEpoch: number,
  voteGranted = false,
) {
  return {
    name: '__cluster_metadata',
    partitions: [{
      partitionIndex,
      errorCode,
      leaderId,
      leaderEpoch,
      voteGranted,
    }],
  };
}

export function controllerNodeEndpoint(nodeId: number, endpoint: KafkaControllerEndpoint) {
  return { nodeId, host: endpoint.host, port: endpoint.port };
}

export async function readQuorumState(path: string): Promise<PersistedQuorumState | undefined> {
  let contents: string;
  try {
    contents = await readFile(path, 'utf8');
  } catch (cause) {
    if ((cause as NodeJS.ErrnoException).code === 'ENOENT') {
      return undefined;
    }
    throw new KafkaProtocolError(`Kafka quorum state at ${path} could not be read`, { cause });
  }

  let value: unknown;
  try {
    value = JSON.parse(contents);
  } catch (cause) {
    throw new KafkaProtocolError(`Kafka quorum state at ${path} contains invalid JSON`, { cause });
  }
  if (!value || typeof value !== 'object' || Array.isArray(value)) {
    throw new KafkaProtocolError(`Kafka quorum state at ${path} has an unsupported format`);
  }
  const state = value as Record<string, unknown>;
  if (state.data_version !== 1 || !isNodeId(state.leaderId, true) || !isNodeId(state.votedId, true) ||
    !Number.isSafeInteger(state.leaderEpoch) || (state.leaderEpoch as number) < 0 ||
    (state.leaderEpoch as number) > 0x7fff_ffff || typeof state.votedDirectoryId !== 'string' ||
    !isUuid(state.votedDirectoryId)) {
    throw new KafkaProtocolError(`Kafka quorum state at ${path} has invalid election fields`);
  }
  return {
    leaderId: state.leaderId,
    leaderEpoch: state.leaderEpoch as number,
    votedId: state.votedId,
    votedDirectoryId: state.votedDirectoryId,
    data_version: 1,
  };
}

export async function writeQuorumState(path: string, state: PersistedQuorumState): Promise<void> {
  const temporaryPath = path + '.tmp';
  await unlink(temporaryPath).catch((cause: unknown) => {
    if ((cause as NodeJS.ErrnoException).code !== 'ENOENT') {
      throw cause;
    }
  });
  let file: FileHandle | undefined;
  try {
    file = await open(temporaryPath, 'wx');
    await file.writeFile(JSON.stringify(state) + '\n', 'utf8');
    await file.sync();
    await file.close();
    file = undefined;
    await rename(temporaryPath, path);
    const directory = await open(dirname(path), 'r');
    try {
      await directory.sync();
    } finally {
      await directory.close();
    }
  } catch (cause) {
    await file?.close().catch(() => undefined);
    await unlink(temporaryPath).catch(() => undefined);
    throw new KafkaProtocolError(`Kafka quorum state at ${path} could not be written`, { cause });
  }
}

export function isNodeId(value: unknown, allowSentinel: boolean): value is number {
  return Number.isSafeInteger(value) && (value as number) <= 0x7fff_ffff &&
    (value as number) >= (allowSentinel ? -1 : 0);
}

export function isUuid(value: string): boolean {
  const bytes = Buffer.from(value, 'base64url');
  return bytes.byteLength === 16 && bytes.toString('base64url') === value;
}
