import { KafkaProtocolError } from '../errors.js';
import {
  decodeFindCoordinatorResponseV1,
  encodeFindCoordinatorRequestV1,
  findCoordinatorApiKey,
  type KafkaCoordinator,
} from '../protocol/consumer.js';
import {
  decodeDescribeShareGroupOffsetsResponse,
  describeShareGroupOffsetsApiKey,
  describeShareGroupOffsetsMaxVersion,
  describeShareGroupOffsetsMinVersion,
  encodeDescribeShareGroupOffsetsRequest,
  type KafkaDescribeShareGroupOffsetsRequest,
  type KafkaDescribeShareGroupOffsetsResponse,
} from '../protocol/share-offsets.js';
import type { KafkaAdminApiTransport } from './kafka-admin-api.js';

export async function describeShareGroupOffsets(
  api: KafkaAdminApiTransport,
  request: KafkaDescribeShareGroupOffsetsRequest,
): Promise<KafkaDescribeShareGroupOffsetsResponse> {
  const groupIds = request.groups.map(({ groupId }) => groupId);
  if (groupIds.some((groupId) => groupId.length === 0)) {
    throw new KafkaProtocolError('Kafka share group ID must not be empty');
  }
  if (new Set(groupIds).size !== groupIds.length) {
    throw new KafkaProtocolError('DescribeShareGroupOffsets request repeats a group ID');
  }
  if (request.groups.length === 0) {
    return { throttleTimeMs: 0, groups: [] };
  }

  const groupsByCoordinator = new Map<number, {
    readonly coordinator: KafkaCoordinator;
    readonly groups: KafkaDescribeShareGroupOffsetsRequest['groups'][number][];
  }>();
  const groupResponses = new Map<string, KafkaDescribeShareGroupOffsetsResponse['groups'][number]>();
  await Promise.all(request.groups.map(async (group) => {
    const lookupResponse = await api.requestBootstrapBroker(
      findCoordinatorApiKey,
      { minimum: 1, maximum: 1 },
      encodeFindCoordinatorRequestV1(group.groupId, 0),
    );
    const lookup = decodeFindCoordinatorResponseV1(lookupResponse.body);
    if (lookup.errorCode !== 0) {
      groupResponses.set(group.groupId, {
        groupId: group.groupId,
        topics: [],
        errorCode: lookup.errorCode,
        errorMessage: lookup.errorMessage,
      });
      return;
    }
    const coordinatorGroups = groupsByCoordinator.get(lookup.coordinator.nodeId) ?? {
      coordinator: lookup.coordinator,
      groups: [],
    };
    coordinatorGroups.groups.push(group);
    groupsByCoordinator.set(lookup.coordinator.nodeId, coordinatorGroups);
  }));

  let throttleTimeMs = 0;
  await Promise.all([...groupsByCoordinator.values()].map(async ({ coordinator, groups }) => {
    const { response, apiVersion } = await api.requestBrokerWithVersion(
      coordinator,
      describeShareGroupOffsetsApiKey,
      { minimum: describeShareGroupOffsetsMinVersion, maximum: describeShareGroupOffsetsMaxVersion },
      (version) => encodeDescribeShareGroupOffsetsRequest(version, { groups }),
    );
    const result = decodeDescribeShareGroupOffsetsResponse(apiVersion, response.body);
    throttleTimeMs = Math.max(throttleTimeMs, result.throttleTimeMs);
    for (const group of result.groups) {
      groupResponses.set(group.groupId, group);
    }
  }));

  return {
    throttleTimeMs,
    groups: request.groups.map(({ groupId }) => {
      const group = groupResponses.get(groupId);
      if (!group) {
        throw new KafkaProtocolError(`DescribeShareGroupOffsets response omitted group ${groupId}`);
      }
      return group;
    }),
  };
}
