import { KafkaBrokerError, KafkaProtocolError } from '../errors.js';
import { fencedMemberEpoch, illegalGeneration, rebalanceInProgress, staleMemberEpoch, unknownMemberId } from '../protocol/error-codes.js';

export class KafkaStreamsApplicationShutdownError extends KafkaProtocolError {
  constructor() {
    super('Kafka Streams application shutdown was requested by the group');
    this.name = 'KafkaStreamsApplicationShutdownError';
  }
}

export class KafkaStreamsTaskMigrationError extends Error {
  constructor(cause: unknown) {
    super('Kafka Streams task lost its group membership during commit', { cause });
    this.name = 'KafkaStreamsTaskMigrationError';
  }
}

export function throwKafkaStreamsOffsetCommitError(cause: unknown): never {
  if (cause instanceof KafkaBrokerError &&
    [fencedMemberEpoch, illegalGeneration, rebalanceInProgress, staleMemberEpoch, unknownMemberId].includes(cause.errorCode)) {
    throw new KafkaStreamsTaskMigrationError(cause);
  }
  throw cause;
}
