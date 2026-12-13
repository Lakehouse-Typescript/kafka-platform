import type {
  KafkaShareFetchPartitionResponse,
  KafkaShareFetchRequest,
} from '../protocol/share.js';
import type { KafkaShareStateRpcBatch } from '../protocol/share-state.js';
import type { KafkaTopicPartitionMetadata } from '../storage/log-manager.js';
import type { KafkaPartitionLog } from '../storage/partition-log.js';
import type { KafkaSharePartitionIdentity } from './share-state-manager.js';
import type {
  AckOutcome,
  LockedRange,
  ShareRecordLock,
  ShareSessionPartition,
} from './share-fetch-utils.js';

export interface ShareSession {
  readonly groupId: string;
  readonly memberId: string;
  readonly connectionId: string;
  readonly partitions: Map<string, ShareSessionPartition>;
  epoch: number;
}

export interface SharePartitionRuntime {
  readonly identity: KafkaSharePartitionIdentity;
  readonly locks: ShareRecordLock[];
  leaderEpoch: number;
  stateEpoch: number;
  startOffset: bigint;
  deliveryCompleteCount: number;
  stateBatches: KafkaShareStateRpcBatch[];
  nextOffset: bigint;
}

export interface SharePartitionLookup {
  readonly topicName: string;
  readonly metadata: KafkaTopicPartitionMetadata;
  readonly log: KafkaPartitionLog;
}

export interface PartitionOutcome {
  readonly response: KafkaShareFetchPartitionResponse;
  readonly acquiredCount: number;
}

export interface FetchPartitionLocation {
  readonly lookup: SharePartitionLookup;
  readonly leader: KafkaShareFetchPartitionResponse['currentLeader'];
}

export interface FetchPartitionRuntime {
  readonly runtime: SharePartitionRuntime;
  readonly fetchOffset: bigint;
  readonly acquisitionLimit: number;
}

export interface FetchPartitionRecords extends FetchPartitionRuntime, FetchPartitionLocation {
  readonly identity: KafkaSharePartitionIdentity;
  readonly memberId: string;
  readonly batchSize: number;
  readonly recordLimitMode: boolean;
  readonly fetched: Awaited<ReturnType<KafkaPartitionLog['fetch']>>;
  readonly decoded: ReturnType<typeof import('../protocol/record-batch.js').decodeRecordSetWithPosition>;
  readonly recordBatchBytes: Uint8Array[];
}

export interface PendingShareFetchAcquisition {
  readonly pendingLocks: ShareRecordLock[];
  readonly pendingAcquisitionRanges: KafkaShareFetchPartitionResponse['acquiredRecords'][number][];
  readonly archiving: KafkaShareStateRpcBatch[];
  readonly archived: KafkaShareStateRpcBatch[];
  readonly acquiredBatchIndices: Set<number>;
  acquiredCount: number;
  scanOffset: bigint;
  expectedOffset: bigint;
}

export interface FetchRangeState {
  readonly locked: boolean;
  readonly completed: boolean;
  readonly boundary: bigint;
  readonly endOffset: bigint;
  readonly deliveryCount: number | undefined;
}

export interface AcknowledgementChanges {
  readonly errorCode: number;
  readonly completions: KafkaShareStateRpcBatch[];
  readonly renewals: LockedRange[];
}

export interface KafkaShareFetchResponseBudget {
  readonly maxFirstBatchBytes: number;
  readonly reserve: () => Promise<void>;
  readonly release: () => void;
}

export interface ShareFetchRoundState {
  readonly responses: Map<string, KafkaShareFetchPartitionResponse>;
  responseReservationHeld: boolean;
}

export interface ShareFetchRoundContext {
  readonly request: KafkaShareFetchRequest;
  readonly groupId: string;
  readonly memberId: string;
  readonly signal: AbortSignal;
  readonly session: ShareSession;
  readonly isTopicAuthorized: (topicId: string) => boolean;
  readonly acknowledgeResults: ReadonlyMap<string, AckOutcome>;
  readonly responseBudget: KafkaShareFetchResponseBudget | undefined;
  readonly state: ShareFetchRoundState;
}
