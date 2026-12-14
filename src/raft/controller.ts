import { join } from 'node:path';
import type { KafkaTLSOptions } from '../network/kafka-connection.js';
import type { KafkaSASLOptions } from '../client/sasl.js';
import type { KafkaStorageIdentity } from '../storage/storage-format.js';
import type { KafkaControllerEndpoint } from '../storage/bootstrap-snapshot.js';
import { KafkaProtocolError } from '../errors.js';
import { KafkaRaftControllerRequestApi } from './controller-request-api.js';
import {
  electionTimeoutMs as defaultElectionTimeoutMs,
  fetchTimeoutMs as defaultFetchTimeoutMs,
  noDirectoryId,
  quorumStateFilename,
  readQuorumState,
  requestTimeoutMs as defaultRequestTimeoutMs,
  writeQuorumState,
  type PersistedQuorumState,
} from './controller-helpers.js';

export interface KafkaRaftControllerOptions {
  readonly logDirectory: string;
  readonly identity: KafkaStorageIdentity;
  readonly bootstrapEndpoints?: readonly KafkaControllerEndpoint[];
  readonly localControllerEndpoints?: readonly KafkaControllerEndpoint[];
  readonly autoJoinEnabled?: boolean;
  readonly autoLeaderRebalanceEnabled?: boolean;
  readonly leaderImbalanceCheckIntervalMs?: number;
  readonly electionTimeoutMs?: number;
  readonly fetchTimeoutMs?: number;
  readonly requestTimeoutMs?: number;
  readonly tls?: KafkaTLSOptions;
  readonly sasl?: KafkaSASLOptions;
}

export class KafkaRaftController extends KafkaRaftControllerRequestApi {
  private constructor(
    identity: KafkaStorageIdentity,
    initialState: PersistedQuorumState,
    quorumStatePath: string,
    bootstrapEndpoints: readonly KafkaControllerEndpoint[],
    tls: KafkaTLSOptions | undefined,
    sasl: KafkaSASLOptions | undefined,
    autoJoinEnabled: boolean,
    autoLeaderRebalanceEnabled: boolean,
    leaderImbalanceCheckIntervalMs: number,
    localControllerEndpoints: readonly KafkaControllerEndpoint[],
    electionTimeoutMs: number,
    fetchTimeoutMs: number,
    requestTimeoutMs: number,
  ) {
    super(
      identity,
      initialState,
      quorumStatePath,
      bootstrapEndpoints,
      tls,
      sasl,
      autoJoinEnabled,
      localControllerEndpoints,
      electionTimeoutMs,
      fetchTimeoutMs,
      requestTimeoutMs,
      autoLeaderRebalanceEnabled,
      leaderImbalanceCheckIntervalMs,
    );
  }

  static async open(options: KafkaRaftControllerOptions): Promise<KafkaRaftController> {
    const electionTimeoutMs = options.electionTimeoutMs ?? defaultElectionTimeoutMs;
    const fetchTimeoutMs = options.fetchTimeoutMs ?? defaultFetchTimeoutMs;
    const requestTimeoutMs = options.requestTimeoutMs ?? defaultRequestTimeoutMs;
    const autoLeaderRebalanceEnabled = options.autoLeaderRebalanceEnabled ?? true;
    const leaderImbalanceCheckIntervalMs = options.leaderImbalanceCheckIntervalMs ?? 300_000;
    if (typeof autoLeaderRebalanceEnabled !== 'boolean' || !Number.isSafeInteger(leaderImbalanceCheckIntervalMs) ||
      leaderImbalanceCheckIntervalMs < 1 || leaderImbalanceCheckIntervalMs > Number.MAX_SAFE_INTEGER - Date.now()) {
      throw new KafkaProtocolError('Kafka preferred leader rebalance settings are invalid');
    }
    for (const [name, value] of [
      ['controller.quorum.election.timeout.ms', electionTimeoutMs],
      ['controller.quorum.fetch.timeout.ms', fetchTimeoutMs],
      ['controller.quorum.request.timeout.ms', requestTimeoutMs],
    ] as const) {
      if (!Number.isSafeInteger(value) || value < 1) {
        throw new KafkaProtocolError(`${name} must be a positive safe integer`);
      }
    }
    const quorumStatePath = join(options.logDirectory, '__cluster_metadata-0', quorumStateFilename);
    const previous = await readQuorumState(quorumStatePath);
    const priorLeaderId = previous?.leaderId ?? -1;
    const quorumState: PersistedQuorumState = {
      leaderId: -1,
      leaderEpoch: previous?.leaderEpoch ?? 0,
      votedId: priorLeaderId >= 0 ? priorLeaderId : previous?.votedId ?? -1,
      votedDirectoryId: previous?.votedDirectoryId ?? noDirectoryId,
      data_version: 1,
    };
    await writeQuorumState(quorumStatePath, quorumState);
    return new KafkaRaftController(
      options.identity,
      quorumState,
      quorumStatePath,
      options.bootstrapEndpoints ?? [],
      options.tls,
      options.sasl,
      options.autoJoinEnabled ?? false,
      autoLeaderRebalanceEnabled,
      leaderImbalanceCheckIntervalMs,
      options.localControllerEndpoints ?? [],
      electionTimeoutMs,
      fetchTimeoutMs,
      requestTimeoutMs,
    );
  }
}
