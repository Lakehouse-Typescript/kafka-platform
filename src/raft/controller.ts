import { join } from 'node:path';
import type { KafkaTLSOptions } from '../network/kafka-connection.js';
import type { KafkaSASLOptions } from '../client/sasl.js';
import type { KafkaStorageIdentity } from '../storage/storage-format.js';
import type { KafkaControllerEndpoint } from '../storage/bootstrap-snapshot.js';
import { KafkaRaftControllerRequestApi } from './controller-request-api.js';
import { noDirectoryId, quorumStateFilename, readQuorumState, writeQuorumState, type PersistedQuorumState } from './controller-helpers.js';

export interface KafkaRaftControllerOptions {
  readonly logDirectory: string;
  readonly identity: KafkaStorageIdentity;
  readonly bootstrapEndpoints?: readonly KafkaControllerEndpoint[];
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
  ) {
    super(identity, initialState, quorumStatePath, bootstrapEndpoints, tls, sasl);
  }

  static async open(options: KafkaRaftControllerOptions): Promise<KafkaRaftController> {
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
    );
  }
}
