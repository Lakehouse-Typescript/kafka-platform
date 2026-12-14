import type { KafkaStreamsGroupHeartbeatRequest, KafkaStreamsGroupStatus } from '../protocol/streams-group.js';
import type { StreamsGroupMemberState, StreamsGroupState } from './streams-group-state.js';

const shutdownApplicationStatusCode = 4;
const missingClientTagsStatusCode = 6;

export function recordStreamsGroupShutdownRequest(
  group: StreamsGroupState,
  request: KafkaStreamsGroupHeartbeatRequest,
): void {
  if (request.shutdownApplication) {
    group.shutdownRequestMemberId = request.memberId;
  }
}

export function copyStreamsGroupShutdownRequest(
  destination: StreamsGroupState | undefined,
  source: StreamsGroupState,
): void {
  if (destination !== undefined) {
    destination.shutdownRequestMemberId = source.shutdownRequestMemberId;
  }
}

export function kafkaStreamsGroupHeartbeatStatus(options: {
  readonly apiVersion: number;
  readonly member: StreamsGroupMemberState | undefined;
  readonly shutdownRequested: boolean;
  readonly requiredRackAwareTags: () => readonly string[];
}): readonly KafkaStreamsGroupStatus[] {
  const status: KafkaStreamsGroupStatus[] = [];
  if (options.apiVersion >= 1 && options.shutdownRequested) {
    status.push({
      statusCode: shutdownApplicationStatusCode,
      statusDetail: 'A client requested the shutdown of the whole application.',
    });
  }
  if (options.apiVersion < 1 || !options.member?.metadata) {
    return status;
  }
  let requiredTags: readonly string[];
  try {
    requiredTags = options.requiredRackAwareTags();
  } catch {
    return status;
  }
  if (requiredTags.length === 0) {
    return status;
  }
  const clientTags = new Set(options.member.metadata.clientTags.flatMap(({ key }) => [key, `client.tag.${key}`]));
  const missingTags = requiredTags.filter((tag) => !clientTags.has(tag) && !clientTags.has(`client.tag.${tag}`));
  if (missingTags.length > 0) {
    status.push({
      statusCode: missingClientTagsStatusCode,
      statusDetail: `Missing required client tags for rack-aware standby assignment: [${missingTags.join(', ')}]`,
    });
  }
  return status;
}
