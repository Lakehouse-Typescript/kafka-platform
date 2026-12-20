export { KafkaStreamsApplicationShutdownError } from '../error-definitions.js';
import { KafkaBrokerError } from '../errors.js';
import { fencedMemberEpoch, illegalGeneration, rebalanceInProgress, staleMemberEpoch, unknownMemberId } from '../protocol/error-codes.js';
import { KafkaStreamsTaskMigrationError } from '../error-definitions.js';

export { KafkaStreamsTaskMigrationError } from '../error-definitions.js';

export function throwKafkaStreamsOffsetCommitError(cause: unknown): never {
  if (cause instanceof KafkaBrokerError &&
    [fencedMemberEpoch, illegalGeneration, rebalanceInProgress, staleMemberEpoch, unknownMemberId].includes(cause.errorCode)) {
    throw new KafkaStreamsTaskMigrationError(cause);
  }
  throw cause;
}
