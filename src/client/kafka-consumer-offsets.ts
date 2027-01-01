import { unknownTopicId, unstableOffsetCommit, unsupportedForMessageFormat } from '../protocol/error-codes.js';
import { KafkaBrokerError, KafkaProtocolError, KafkaTransportError } from '../errors.js';
import { performance } from 'node:perf_hooks';
import { brokerError, decodeListOffsetsResponse, decodeOffsetCommitResponse, decodeOffsetFetchResponse, encodeListOffsetsRequest, encodeOffsetCommitRequest, encodeOffsetFetchRequest, listOffsetsApiKey, offsetCommitApiKey, offsetFetchApiKey, type KafkaTopicPartitions } from '../protocol/consumer.js';
import { listOffsetsEarliestTimestamp, listOffsetsLatestTimestamp } from '../protocol/list-offsets.js';
import type { KafkaListOffsetsPartitionResponse } from '../protocol/list-offsets.js';
import type { KafkaBroker, KafkaMetadata, KafkaTopicMetadata } from '../protocol/metadata.js';
import { groupAssignment, isKafkaTransportFailure, kafkaAutoOffsetResetTimestamp, partitionKey, throwIfAborted, validateConsumerPartitionKey, waitForAbort } from './kafka-consumer-shared.js';
import type { KafkaConsumerCommittedOffset, KafkaConsumerOffset, KafkaConsumerOffsetCommit, KafkaConsumerOffsetTimestamp, KafkaConsumerOffsetTimestampQuery, KafkaConsumerPartition, KafkaConsumerPollOptions } from './kafka-consumer-shared.js';
import { KafkaConsumerGroup } from './kafka-consumer-group.js';
import { validateOffsetCommitResponse } from './offset-commit-response.js';

const retriableListOffsetsErrorCodes = new Set([3, 5, 6, 74, unknownTopicId]);

type OffsetFetchTopics = ReturnType<typeof decodeOffsetFetchResponse>['topics'];

function validateOffsetFetchTopics(
  topics: OffsetFetchTopics,
  requested: readonly KafkaTopicPartitions[],
  topicNamesById: ReadonlyMap<string, string>,
): OffsetFetchTopics {
  const remaining = new Map(requested.map(({ topic, partitions }) => [topic, new Set(partitions)]));
  const seenTopics = new Set<string>();
  const resolved: Array<{ name: string; partitions: OffsetFetchTopics[number]['partitions'] }> = [];
  for (const topic of topics) {
    const name = topic.topicId === undefined ? topic.name : topicNamesById.get(topic.topicId);
    if (name === undefined) {
      throw new KafkaProtocolError(`OffsetFetch response contains an unknown topic ID ${topic.topicId}`);
    }
    const partitions = remaining.get(name);
    if (!partitions || seenTopics.has(name)) {
      throw new KafkaProtocolError(`OffsetFetch response contains an unexpected or duplicate topic ${name}`);
    }
    seenTopics.add(name);
    for (const partition of topic.partitions) {
      if (!partitions.delete(partition.partitionIndex)) {
        throw new KafkaProtocolError(
          `OffsetFetch response contains an unexpected or duplicate ${name} partition ${partition.partitionIndex}`,
        );
      }
    }
    resolved.push({ name, partitions: topic.partitions });
  }
  for (const [name, partitions] of remaining) {
    const omitted = partitions.values().next();
    if (!omitted.done) {
      throw new KafkaProtocolError(`OffsetFetch response omitted ${name} partition ${omitted.value}`);
    }
  }
  return resolved;
}

function hasUnstableOffsets(topics: OffsetFetchTopics): boolean {
  let unstable = false;
  for (const topic of topics) {
    for (const partition of topic.partitions) {
      if (partition.errorCode === unstableOffsetCommit) {
        unstable = true;
      } else if (partition.errorCode !== 0) {
        return false;
      }
    }
  }
  return unstable;
}

interface KafkaConsumerResolvedOffsetQuery {
  readonly query: KafkaConsumerOffsetTimestampQuery;
  readonly leaderEpoch: number;
}

interface KafkaConsumerListOffsetsBrokerRequest {
  readonly broker: KafkaBroker;
  readonly queries: KafkaConsumerResolvedOffsetQuery[];
}

export abstract class KafkaConsumerOffsets extends KafkaConsumerGroup {
  async position(partition: KafkaConsumerPartition, options: KafkaConsumerPollOptions = {}): Promise<bigint> {
    this.assertOpen();
    validateConsumerPartitionKey(partition);
    return this.serializeConsumerOperation(async () => {
      throwIfAborted(options.signal);
      await this.ensureGroupAssignment(options.signal);
      const key = partitionKey(partition.topic, partition.partition);
      if (!this.currentAssignment.some((assigned) => partitionKey(assigned.topic, assigned.partition) === key)) {
        throw new KafkaProtocolError(
          `Kafka consumer cannot get position for unassigned partition ${partition.topic}-${partition.partition}`,
        );
      }
      if (!this.positions.has(key)) {
        await this.loadPositions(true, options.signal);
      }
      const offset = this.positions.get(key);
      if (offset === undefined) {
        throw new KafkaTransportError(
          `Kafka consumer could not load position for ${partition.topic} partition ${partition.partition}`,
        );
      }
      return offset;
    }, options.signal);
  }

  currentLag(partition: KafkaConsumerPartition): bigint | null {
    this.assertOpen();
    const key = validateConsumerPartitionKey(partition);
    if (!this.currentAssignment.some((assigned) => partitionKey(assigned.topic, assigned.partition) === key)) {
      throw new KafkaProtocolError(
        `Kafka consumer cannot get lag for unassigned partition ${partition.topic}-${partition.partition}`,
      );
    }
    const position = this.positions.get(key);
    if (position === undefined) {
      return null;
    }
    const endOffset = this.endOffsetsByPartition.get(key);
    if (endOffset !== undefined) {
      return endOffset - position;
    }
    if (!this.lagOffsetQueriesPending.has(key)) {
      this.lagOffsetQueriesPending.add(key);
      void this.fetchOffsetsAtTimestamp([partition], listOffsetsLatestTimestamp)
        .then((offsets) => {
          const latest = offsets.get(key)?.offset;
          if (latest !== undefined && latest >= 0n) {
            this.endOffsetsByPartition.set(key, latest);
          }
        })
        .catch(() => undefined)
        .finally(() => this.lagOffsetQueriesPending.delete(key));
    }
    return null;
  }

  async committed(
    partitions: readonly KafkaConsumerPartition[],
    options: KafkaConsumerPollOptions = {},
  ): Promise<readonly KafkaConsumerCommittedOffset[]> {
    this.assertOpen();
    this.validateOffsetQueryPartitions(partitions, 'committed offsets');
    throwIfAborted(options.signal);
    if (partitions.length === 0) {
      return [];
    }
    if (!this.hasGroupId) {
      throw new KafkaTransportError('Kafka consumer committed offset queries require groupId');
    }
    return this.serializeConsumerOperation(async () => {
      throwIfAborted(options.signal);
      if (this.subscribedTopics.length > 0 || this.subscribedTopicRegex !== null) {
        await this.ensureGroupAssignment(options.signal);
      }
      const committed = await this.fetchCommittedOffsets(partitions, true, options.signal);
      return partitions.map(({ topic, partition }) => {
        const offset = committed.get(partitionKey(topic, partition));
        if (offset === undefined) {
          throw new KafkaProtocolError(`OffsetFetch response omitted ${topic} partition ${partition}`);
        }
        return {
          topic,
          partition,
          offset: offset.offset,
          leaderEpoch: offset.offset === null ? null : offset.leaderEpoch,
          metadata: offset.offset === null ? null : offset.metadata,
        };
      });
    }, options.signal);
  }

  async beginningOffsets(
    partitions: readonly KafkaConsumerPartition[],
    options: KafkaConsumerPollOptions = {},
  ): Promise<readonly KafkaConsumerOffset[]> {
    return this.fetchOffsetsAtTimestamp(partitions, listOffsetsEarliestTimestamp, options.signal)
      .then((offsets) => partitions.map(({ topic, partition }) => {
        const offset = offsets.get(partitionKey(topic, partition))?.offset ?? 0n;
        return { topic, partition, offset: offset < 0n ? 0n : offset };
      }));
  }

  async endOffsets(
    partitions: readonly KafkaConsumerPartition[],
    options: KafkaConsumerPollOptions = {},
  ): Promise<readonly KafkaConsumerOffset[]> {
    return this.fetchOffsetsAtTimestamp(partitions, listOffsetsLatestTimestamp, options.signal)
      .then((offsets) => partitions.map(({ topic, partition }) => {
        const offset = offsets.get(partitionKey(topic, partition))?.offset ?? 0n;
        return { topic, partition, offset: offset < 0n ? 0n : offset };
      }));
  }

  async offsetsForTimes(
    queries: readonly KafkaConsumerOffsetTimestampQuery[],
    options: KafkaConsumerPollOptions = {},
  ): Promise<readonly KafkaConsumerOffsetTimestamp[]> {
    this.assertOpen();
    this.validateOffsetTimestampQueries(queries);
    throwIfAborted(options.signal);
    const offsets = await this.fetchOffsetsForQueries(queries, options.signal);
    return queries.map(({ topic, partition, timestamp: requestedTimestamp }) => {
      const result = offsets.get(partitionKey(topic, partition));
      if (!result || result.offset < 0n || result.timestamp < 0n) {
        return { topic, partition, requestedTimestamp, timestamp: null, offset: null, leaderEpoch: null };
      }
      return {
        topic,
        partition,
        requestedTimestamp,
        timestamp: result.timestamp,
        offset: result.offset,
        leaderEpoch: result.leaderEpoch === undefined || result.leaderEpoch < 0 ? null : result.leaderEpoch,
      };
    });
  }

  async seekToBeginning(
    partitions: readonly KafkaConsumerPartition[] = [],
    options: KafkaConsumerPollOptions = {},
  ): Promise<void> {
    return this.seekToTimestamp(partitions, listOffsetsEarliestTimestamp, options.signal);
  }

  async seekToEnd(
    partitions: readonly KafkaConsumerPartition[] = [],
    options: KafkaConsumerPollOptions = {},
  ): Promise<void> {
    return this.seekToTimestamp(partitions, listOffsetsLatestTimestamp, options.signal);
  }

  async assign(partitions: readonly KafkaConsumerPartition[]): Promise<void> {
    this.assertOpen();
    if (this.rebalanceCallbackDepth > 0) {
      throw new KafkaTransportError('Cannot assign partitions while a rebalance callback is running');
    }
    if (!Array.isArray(partitions)) {
      throw new KafkaProtocolError('Kafka consumer partitions must be an array');
    }
    if (partitions.length === 0) {
      return this.unsubscribe();
    }
    if (this.subscribedTopics.length > 0 || this.subscribedTopicRegex !== null) {
      throw new KafkaProtocolError('Unsubscribe before switching to manual partition assignment');
    }
    const uniquePartitions = new Map<string, KafkaConsumerPartition>();
    for (const partition of partitions) {
      const key = validateConsumerPartitionKey(partition);
      uniquePartitions.set(key, { topic: partition.topic, partition: partition.partition });
    }
    const nextAssignment = [...uniquePartitions.values()].sort((left, right) =>
      left.topic.localeCompare(right.topic) || left.partition - right.partition);
    this.manualAssignmentPendingCount += 1;
    const operation = this.pollQueue.then(async () => {
      this.assertOpen();
      if (this.subscribedTopics.length > 0 || this.subscribedTopicRegex !== null) {
        throw new KafkaProtocolError('Unsubscribe before switching to manual partition assignment');
      }
      if (this.autoCommitEnabled && this.hasGroupId && this.currentAssignment.length > 0) {
        await this.commitOffsets();
      }
      this.replaceConsumerGroupNameAssignment(nextAssignment);
      this.manualAssignmentActive = true;
      this.needsRejoin = false;
    });
    this.pollQueue = operation.then(() => undefined, () => undefined);
    try {
      await operation;
    } finally {
      this.manualAssignmentPendingCount -= 1;
    }
  }

  async commit(offsets?: readonly KafkaConsumerOffsetCommit[]): Promise<void> {
    this.assertOpen();
    if (this.lostCallbackDepth > 0) {
      throw new KafkaTransportError('Cannot commit offsets for partitions that have been lost');
    }
    if (this.rebalanceCallbackDepth === 0) {
      await this.pollQueue;
    }
    return this.commitOffsets(offsets);
  }

  protected async commitOffsetsForClose(): Promise<void> {
    if (this.positions.size === 0) {
      return;
    }
    await this.commitOffsets(undefined, undefined, true);
  }

  protected async commitOffsets(
    offsets?: readonly KafkaConsumerOffsetCommit[],
    signal?: AbortSignal,
    allowClosing = false,
  ): Promise<void> {
    this.validateConsumerCommitState(allowClosing);
    this.validateConsumerOffsetArray(offsets);
    if (offsets === undefined && this.positions.size === 0) {
      return;
    }
    const offsetsByTopic = this.groupConsumerOffsets(this.offsetsForConsumerCommit(offsets));
    if (offsetsByTopic.size === 0) {
      return;
    }
    const startedAt = performance.now();
    let failed = false;
    try {
      await this.sendConsumerOffsetCommit(offsetsByTopic, signal);
    } catch (cause) {
      failed = true;
      throw cause;
    } finally {
      this.recordCommitLatency(performance.now() - startedAt, failed);
    }
    this.lastSuccessfulCommitMs = Date.now();
  }

  protected validateConsumerCommitState(allowClosing = false): void {
    if (allowClosing) {
      if (this.closed) {
        throw new KafkaTransportError('Kafka consumer is closed');
      }
    } else {
      this.assertOpen();
    }
    if (this.lostCallbackDepth > 0) {
      throw new KafkaTransportError('Cannot commit offsets for partitions that have been lost');
    }
    if (!this.hasGroupId) {
      throw new KafkaTransportError('Kafka consumer offset commits require groupId');
    }
    if (this.manualAssignmentActive) {
      return;
    }
    if ((this.groupProtocol === 'classic' && this.generationId < 0) || this.memberId.length === 0 ||
      (this.groupProtocol === 'consumer' && this.memberEpoch <= 0)) {
      throw new KafkaTransportError('Join a Kafka consumer group before committing offsets');
    }
  }

  protected validateConsumerOffsetArray(offsets: readonly KafkaConsumerOffsetCommit[] | undefined): void {
    if (offsets !== undefined && !Array.isArray(offsets)) {
      throw new KafkaProtocolError('Kafka consumer commit offsets must be an array');
    }
  }

  protected offsetsForConsumerCommit(
    offsets: readonly KafkaConsumerOffsetCommit[] | undefined,
  ): KafkaConsumerOffsetCommit[] {
    if (offsets !== undefined) {
      return [...offsets];
    }
    return this.currentAssignment.flatMap((assignment) => {
      const key = partitionKey(assignment.topic, assignment.partition);
      const offset = this.positions.get(key);
      return offset === undefined ? [] : [{
        ...assignment,
        offset,
        leaderEpoch: this.positionLeaderEpochs.get(key) ?? -1,
      }];
    });
  }

  protected groupConsumerOffsets(offsetsToCommit: readonly KafkaConsumerOffsetCommit[]) {
    const assignedKeys = new Set(this.currentAssignment.map(({ topic, partition }) =>
      partitionKey(topic, partition)));
    const seenKeys = new Set<string>();
    const offsetsByTopic = new Map<string, Array<{
      partitionIndex: number;
      offset: bigint;
      committedLeaderEpoch: number;
      metadata?: string | null;
    }>>();
    for (const entry of offsetsToCommit) {
      const key = validateConsumerPartitionKey(entry);
      this.validateConsumerCommitEntry(entry, key, assignedKeys, seenKeys);
      const partitions = offsetsByTopic.get(entry.topic) ?? [];
      partitions.push({
        partitionIndex: entry.partition,
        offset: entry.offset,
        committedLeaderEpoch: entry.leaderEpoch ?? -1,
        ...(entry.metadata === undefined ? {} : { metadata: entry.metadata }),
      });
      offsetsByTopic.set(entry.topic, partitions);
    }
    return offsetsByTopic;
  }

  protected validateConsumerCommitEntry(
    entry: KafkaConsumerOffsetCommit,
    key: string,
    assignedKeys: ReadonlySet<string>,
    seenKeys: Set<string>,
  ): void {
    if (!assignedKeys.has(key)) {
      throw new KafkaProtocolError(
        `Kafka consumer cannot commit unassigned partition ${entry.topic}-${entry.partition}`,
      );
    }
    if (typeof entry.offset !== 'bigint' || entry.offset < 0n || entry.offset > 0x7fff_ffff_ffff_ffffn) {
      throw new KafkaProtocolError('Kafka consumer committed offsets must be non-negative INT64 values');
    }
    const leaderEpoch = entry.leaderEpoch ?? -1;
    if (!Number.isSafeInteger(leaderEpoch) || leaderEpoch < -1 || leaderEpoch > 0x7fff_ffff) {
      throw new KafkaProtocolError('Kafka consumer committed leader epoch must be -1 or a non-negative INT32');
    }
    if (entry.metadata !== undefined && entry.metadata !== null && typeof entry.metadata !== 'string') {
      throw new KafkaProtocolError('Kafka consumer committed metadata must be a string or null');
    }
    if (seenKeys.has(key)) {
      throw new KafkaProtocolError(`Kafka consumer commit contains duplicate partition ${entry.topic}-${entry.partition}`);
    }
    seenKeys.add(key);
  }

  protected async sendConsumerOffsetCommit(
    offsetsByTopic: Map<string, Array<{
      partitionIndex: number;
      offset: bigint;
      committedLeaderEpoch: number;
      metadata?: string | null;
    }>>,
    signal?: AbortSignal,
  ): Promise<void> {
    const topicNames = [...offsetsByTopic.keys()];
    const topicIds = await this.resolveTopicIds(topicNames, signal);
    const canUseTopicIds = topicNames.every((topic) => topicIds.has(topic));
    const topicNamesById = new Map([...topicIds].map(([name, topicId]) => [topicId, name]));
    const usesMemberEpoch = this.groupProtocol === 'consumer' &&
      (!this.manualAssignmentActive || this.streamsGroupMetadataActive);
    const usesUnmanagedManualAssignment = this.manualAssignmentActive && !this.streamsGroupMetadataActive;
    let minimumVersion = 7;
    if (this.groupInstanceId === null || usesUnmanagedManualAssignment) {
      minimumVersion = 2;
    }
    if (usesMemberEpoch) {
      minimumVersion = 9;
    }
    const { response, apiVersion } = await this.requestCoordinatorWithVersion(
      offsetCommitApiKey,
      {
        minimum: minimumVersion,
        maximum: canUseTopicIds ? 10 : 9,
      },
      (version) => encodeOffsetCommitRequest(version, {
        groupId: this.groupId,
        generationId: usesMemberEpoch ? this.memberEpoch : this.generationId,
        memberId: usesUnmanagedManualAssignment ? '' : this.memberId,
        groupInstanceId: usesUnmanagedManualAssignment ? null : this.groupInstanceId,
        topics: [...offsetsByTopic.entries()].map(([name, partitions]) => ({
          name,
          ...(version >= 10 ? { topicId: topicIds.get(name)! } : {}),
          partitions,
        })),
      }),
      signal,
    );
    const commitResult = decodeOffsetCommitResponse(apiVersion, response.body);
    validateOffsetCommitResponse('OffsetCommit', offsetsByTopic, commitResult.topics, topicNamesById);
    for (const topic of commitResult.topics) {
      const topicName = topic.topicId === undefined ? topic.name : topicNamesById.get(topic.topicId);
      for (const partition of topic.partitions) {
        if (partition.errorCode !== 0) {
          await this.handleCoordinatorError(partition.errorCode);
          throw brokerError(partition.errorCode, `offset commit for ${topicName} partition ${partition.partitionIndex}`);
        }
      }
    }
  }

  protected async maybeAutoCommit(signal?: AbortSignal): Promise<void> {
    if (!this.autoCommitEnabled || !this.hasGroupId || this.positions.size === 0 ||
      Date.now() - this.lastSuccessfulCommitMs < this.autoCommitIntervalMs) {
      return;
    }
    await this.commitOffsets(undefined, signal);
  }

  protected async loadPositions(
    retryUnknownTopicId = true,
    signal?: AbortSignal,
    stableOffsetDeadlineMs = Date.now() + this.sessionTimeoutMs,
    stableOffsetAttempt = 0,
  ): Promise<void> {
    if (this.currentAssignment.length === 0) {
      return;
    }
    const assignmentRevision = this.assignmentRevision;
    if (!this.hasGroupId) {
      const partitionsWithoutPosition = this.currentAssignment.filter(({ topic, partition }) =>
        !this.positions.has(partitionKey(topic, partition)));
      const resetPositions = await this.fetchResetPositions(partitionsWithoutPosition, signal);
      if (assignmentRevision !== this.assignmentRevision) {
        return;
      }
      for (const [key, offset] of resetPositions) {
        this.positions.set(key, offset);
        this.positionLeaderEpochs.set(key, -1);
      }
      return;
    }
    const coordinator = this.currentCoordinator ?? await this.findCoordinator(undefined, signal);
    if (assignmentRevision !== this.assignmentRevision) {
      return;
    }
    this.currentCoordinator = coordinator;
    const assignedByTopic = groupAssignment(this.currentAssignment);
    const topicIds = await this.resolveTopicIds(assignedByTopic.map(({ topic }) => topic), signal);
    if (assignmentRevision !== this.assignmentRevision) {
      return;
    }
    const canUseTopicIds = assignedByTopic.every(({ topic }) => topicIds.has(topic));
    const topicNamesById = new Map([...topicIds].map(([name, topicId]) => [topicId, name]));
    const usesMemberOffsetFetch = this.groupProtocol === 'consumer' &&
      (!this.manualAssignmentActive || this.streamsGroupMetadataActive);
    const { response, apiVersion } = await this.requestBrokerWithVersion(
      coordinator,
      offsetFetchApiKey,
      {
        minimum: usesMemberOffsetFetch ? 9 : 1,
        maximum: canUseTopicIds ? 10 : 9,
      },
      (version) => usesMemberOffsetFetch
        ? encodeOffsetFetchRequest(version, {
          requireStable: true,
          groups: [{
            groupId: this.groupId,
            memberId: this.memberId,
            memberEpoch: this.memberEpoch,
            topics: assignedByTopic.map((topic) => ({
              ...topic,
              ...(version >= 10 ? { topicId: topicIds.get(topic.topic)! } : {}),
            })),
          }],
        })
        : encodeOffsetFetchRequest(version, {
          groupId: this.groupId,
          requireStable: true,
          topics: assignedByTopic.map((topic) => ({
            ...topic,
            ...(version >= 10 ? { topicId: topicIds.get(topic.topic)! } : {}),
          })),
      }),
      undefined,
      signal,
    );
    const offsets = decodeOffsetFetchResponse(apiVersion, response.body);
    if (assignmentRevision !== this.assignmentRevision) {
      return;
    }
    const offsetGroup = this.offsetFetchGroup(offsets, apiVersion);
    if (offsetGroup.errorCode !== 0) {
      await this.handleCoordinatorError(offsetGroup.errorCode);
      throw brokerError(offsetGroup.errorCode, 'OffsetFetch');
    }
    const topics = validateOffsetFetchTopics(offsetGroup.topics, assignedByTopic, topicNamesById);
    if (hasUnstableOffsets(topics)) {
      if (!await this.waitForStableOffsetRetry(stableOffsetDeadlineMs, stableOffsetAttempt, signal)) {
        throw brokerError(unstableOffsetCommit, 'OffsetFetch');
      }
      if (assignmentRevision !== this.assignmentRevision) {
        return;
      }
      return this.loadPositions(retryUnknownTopicId, signal, stableOffsetDeadlineMs, stableOffsetAttempt + 1);
    }
    const committedOffsets = await this.collectCommittedOffsets(
      topics,
      apiVersion,
      assignedByTopic,
      retryUnknownTopicId,
      assignmentRevision,
      signal,
    );
    if (committedOffsets === undefined) {
      return;
    }
    const topicsWithoutCommit = this.applyCommittedPositions(committedOffsets);
    if (topicsWithoutCommit.length > 0) {
      const resetPositions = await this.fetchResetPositions(topicsWithoutCommit, signal);
      if (assignmentRevision !== this.assignmentRevision) {
        return;
      }
      for (const [key, offset] of resetPositions) {
        this.positions.set(key, offset);
        this.positionLeaderEpochs.set(key, -1);
      }
    }
  }

  protected offsetFetchGroup(
    offsets: ReturnType<typeof decodeOffsetFetchResponse>,
    apiVersion: number,
  ): {
    readonly topics: ReturnType<typeof decodeOffsetFetchResponse>['topics'];
    readonly errorCode: number;
  } {
    if (apiVersion < 8) {
      return { topics: offsets.topics, errorCode: offsets.errorCode };
    }
    const offsetGroup = offsets.groups?.find(({ groupId }) => groupId === this.groupId);
    if (!offsetGroup) {
      throw new KafkaProtocolError(`OffsetFetch response omitted group ${this.groupId}`);
    }
    return { topics: offsetGroup.topics, errorCode: offsetGroup.errorCode };
  }

  protected async collectCommittedOffsets(
    topics: OffsetFetchTopics,
    apiVersion: number,
    assignedByTopic: readonly KafkaTopicPartitions[],
    retryUnknownTopicId: boolean,
    assignmentRevision: number,
    signal?: AbortSignal,
  ): Promise<Map<string, { readonly offset: bigint; readonly leaderEpoch: number }> | undefined> {
    const committedOffsets = new Map<string, { readonly offset: bigint; readonly leaderEpoch: number }>();
    for (const topic of topics) {
      const topicName = topic.name;
      for (const partition of topic.partitions) {
        const key = partitionKey(topicName, partition.partitionIndex);
        if (partition.errorCode !== 0) {
          const didRetry = await this.handleOffsetFetchPartitionError(
            partition.errorCode,
            topicName,
            partition.partitionIndex,
            apiVersion,
            assignedByTopic,
            retryUnknownTopicId,
            assignmentRevision,
            signal,
          );
          if (didRetry) {
            return undefined;
          }
        }
        if (partition.committedOffset >= 0n) {
          committedOffsets.set(key, {
            offset: partition.committedOffset,
            leaderEpoch: partition.committedLeaderEpoch ?? -1,
          });
        }
      }
    }
    return committedOffsets;
  }

  protected async handleOffsetFetchPartitionError(
    errorCode: number,
    topicName: string,
    partitionIndex: number,
    apiVersion: number,
    assignedByTopic: readonly KafkaTopicPartitions[],
    retryUnknownTopicId: boolean,
    assignmentRevision: number,
    signal?: AbortSignal,
  ): Promise<boolean> {
    if (errorCode === unknownTopicId && apiVersion >= 10 && retryUnknownTopicId) {
      await waitForAbort(
        this.client.fetchMetadata(assignedByTopic.map(({ topic: name }) => name)),
        signal,
      );
      if (assignmentRevision !== this.assignmentRevision) {
        return true;
      }
      await this.loadPositions(false, signal);
      return true;
    }
    await this.handleCoordinatorError(errorCode);
    throw brokerError(errorCode, `OffsetFetch for ${topicName} partition ${partitionIndex}`);
  }

  protected applyCommittedPositions(
    committedOffsets: ReadonlyMap<string, { readonly offset: bigint; readonly leaderEpoch: number }>,
  ): KafkaConsumerPartition[] {
    const topicsWithoutCommit: KafkaConsumerPartition[] = [];
    for (const assignment of this.currentAssignment) {
      const key = partitionKey(assignment.topic, assignment.partition);
      if (this.positions.has(key)) {
        continue;
      }
      const committedPosition = committedOffsets.get(key);
      if (committedPosition === undefined) {
        topicsWithoutCommit.push(assignment);
        continue;
      }
      this.positions.set(key, committedPosition.offset);
      this.positionLeaderEpochs.set(key, committedPosition.leaderEpoch);
    }
    return topicsWithoutCommit;
  }

  protected async fetchResetPositions(
    partitions: readonly KafkaConsumerPartition[],
    signal?: AbortSignal,
  ): Promise<Map<string, bigint>> {
    if (partitions.length === 0) {
      return new Map();
    }
    if (this.autoOffsetReset === 'none') {
      const partition = partitions[0];
      if (partition) {
        throw new KafkaProtocolError(
          `Kafka consumer has no usable offset for ${partition.topic} partition ${partition.partition}`,
        );
      }
    }
    const resetTimestamp = kafkaAutoOffsetResetTimestamp(this.autoOffsetReset);
    const metadata = await waitForAbort(
      this.client.fetchMetadata([...new Set(partitions.map(({ topic }) => topic))]),
      signal,
    );
    const topics = new Map(metadata.topics.map((topic) => [topic.name, topic]));
    const brokers = new Map(metadata.brokers.map((broker) => [broker.nodeId, broker]));
    const resetOffsets = await Promise.all(partitions.map(async (partition) => {
      const topic = topics.get(partition.topic);
      const partitionMetadata = topic?.partitions.find(({ partitionIndex }) =>
        partitionIndex === partition.partition);
      if (!partitionMetadata || partitionMetadata.leaderId < 0) {
        throw new KafkaBrokerError(5, `Kafka topic ${partition.topic} partition ${partition.partition} has no leader`, {
          topic: partition.topic,
          partition: partition.partition,
        });
      }
      const broker = brokers.get(partitionMetadata.leaderId);
      if (!broker) {
        throw new KafkaProtocolError(`Kafka metadata has no address for leader ${partitionMetadata.leaderId}`);
      }
      const fetchOffset = async (timestamp: bigint): Promise<bigint> => {
        const { response, apiVersion } = await this.requestBrokerWithVersion(
          broker,
          listOffsetsApiKey,
          { minimum: 1, maximum: 11 },
          (version) => encodeListOffsetsRequest(version, {
            replicaId: -1,
            isolationLevel: this.isolationLevel === 'read_committed' ? 1 : 0,
            timeoutMs: 30_000,
            topics: [{
              name: partition.topic,
              partitions: [{
                partitionIndex: partition.partition,
                currentLeaderEpoch: partitionMetadata.leaderEpoch ?? -1,
                timestamp,
              }],
            }],
          }),
          undefined,
          signal,
        );
        const topicsResponse = decodeListOffsetsResponse(apiVersion, response.body).topics;
        const offsetResponse = topicsResponse.find(({ name }) => name === partition.topic)
          ?.partitions.find(({ partitionIndex }) => partitionIndex === partition.partition);
        if (!offsetResponse) {
          throw new KafkaProtocolError(
            `ListOffsets response omitted ${partition.topic} partition ${partition.partition}`,
          );
        }
        if (offsetResponse.errorCode !== 0) {
          if (offsetResponse.errorCode === unsupportedForMessageFormat &&
            this.autoOffsetReset.startsWith('by_duration:')) {
            return -1n;
          }
          throw brokerError(
            offsetResponse.errorCode,
            `ListOffsets for ${partition.topic} partition ${partition.partition}`,
          );
        }
        return offsetResponse.offset;
      };
      const foundOffset = await fetchOffset(resetTimestamp);
      const resetOffset = foundOffset < 0n && this.autoOffsetReset.startsWith('by_duration:')
        ? await fetchOffset(listOffsetsLatestTimestamp)
        : foundOffset;
      return [
        partitionKey(partition.topic, partition.partition),
        resetOffset < 0n ? 0n : resetOffset,
      ] as const;
    }));
    return new Map(resetOffsets);
  }

  protected async ensureGroupAssignment(signal?: AbortSignal): Promise<void> {
    this.assertOpen();
    await this.waitForPollTimeout();
    throwIfAborted(signal);
    if (this.manualAssignmentActive || this.rebalanceCallbackDepth > 0 ||
      (this.subscribedTopics.length === 0 && this.subscribedTopicRegex === null && this.localTopicPattern === undefined)) {
      return;
    }
    await waitForAbort(this.heartbeatTask ?? Promise.resolve(), signal);
    throwIfAborted(signal);
    await this.drainPendingRebalanceCallbacks();
    throwIfAborted(signal);
    if (this.heartbeatError) {
      const error = this.heartbeatError;
      this.heartbeatError = undefined;
      throw error;
    }
    if (this.needsRejoin) {
      if (this.groupProtocol === 'consumer') {
        await this.synchronizeConsumerGroup(signal);
      } else {
        await this.joinAndSync(signal);
      }
    }
  }

  protected async serializeConsumerOperation<Value>(
    operation: () => Promise<Value>,
    signal?: AbortSignal,
  ): Promise<Value> {
    if (this.rebalanceCallbackDepth > 0) {
      return operation();
    }
    const previous = this.pollQueue;
    const queued = waitForAbort(previous, signal).then(operation);
    // Cancellation can finish the caller's wait before the preceding operation releases the queue.
    this.pollQueue = signal
      ? Promise.allSettled([previous, queued]).then(() => undefined)
      : queued.then(() => undefined, () => undefined);
    return queued;
  }

  protected validateOffsetQueryPartitions(
    partitions: readonly KafkaConsumerPartition[],
    description: string,
  ): void {
    if (!Array.isArray(partitions)) {
      throw new KafkaProtocolError(`Kafka consumer ${description} must be an array`);
    }
    const seen = new Set<string>();
    for (const partition of partitions) {
      const key = validateConsumerPartitionKey(partition);
      if (seen.has(key)) {
        throw new KafkaProtocolError(
          `Kafka consumer ${description} contain duplicate partition ${partition.topic}-${partition.partition}`,
        );
      }
      seen.add(key);
    }
  }

  protected validateOffsetTimestampQueries(queries: readonly KafkaConsumerOffsetTimestampQuery[]): void {
    if (!Array.isArray(queries)) {
      throw new KafkaProtocolError('Kafka consumer offset timestamp queries must be an array');
    }
    const seen = new Set<string>();
    for (const query of queries) {
      const key = validateConsumerPartitionKey(query);
      if (seen.has(key)) {
        throw new KafkaProtocolError(
          `Kafka consumer offset timestamp queries contain duplicate partition ${query.topic}-${query.partition}`,
        );
      }
      seen.add(key);
      if (typeof query.timestamp !== 'bigint' || query.timestamp < 0n ||
        query.timestamp > 0x7fff_ffff_ffff_ffffn) {
        throw new KafkaProtocolError('Kafka consumer offset timestamps must be non-negative INT64 values');
      }
    }
  }

  protected async fetchOffsetsAtTimestamp(
    partitions: readonly KafkaConsumerPartition[],
    timestamp: bigint,
    signal?: AbortSignal,
  ): Promise<ReadonlyMap<string, KafkaListOffsetsPartitionResponse>> {
    this.assertOpen();
    this.validateOffsetQueryPartitions(partitions, 'offset queries');
    throwIfAborted(signal);
    if (partitions.length === 0) {
      return new Map();
    }
    return this.fetchOffsetsForQueries(
      partitions.map((partition) => ({ ...partition, timestamp })),
      signal,
    );
  }

  protected async fetchOffsetsForQueries(
    queries: readonly KafkaConsumerOffsetTimestampQuery[],
    signal?: AbortSignal,
    retryMetadata = true,
  ): Promise<ReadonlyMap<string, KafkaListOffsetsPartitionResponse>> {
    this.assertOpen();
    this.validateListOffsetQueries(queries);
    throwIfAborted(signal);
    if (queries.length === 0) {
      return new Map();
    }
    const topicNames = [...new Set(queries.map(({ topic }) => topic))];
    const metadata = await waitForAbort(this.client.fetchMetadata(topicNames), signal);
    const requestsByBroker = this.groupListOffsetQueriesByBroker(queries, metadata);
    try {
      const batches = await Promise.all([...requestsByBroker.values()].map(({ broker, queries: values }) =>
        this.fetchListOffsetsFromBroker(broker, values, signal)));
      const offsets = new Map<string, KafkaListOffsetsPartitionResponse>();
      for (const batch of batches) {
        for (const [key, offset] of batch) {
          offsets.set(key, offset);
        }
      }
      for (const query of queries) {
        if (query.timestamp !== listOffsetsLatestTimestamp) {
          continue;
        }
        const latest = offsets.get(partitionKey(query.topic, query.partition))?.offset;
        if (latest !== undefined && latest >= 0n) {
          this.endOffsetsByPartition.set(partitionKey(query.topic, query.partition), latest);
        }
      }
      return offsets;
    } catch (cause) {
      const retryableBrokerError = cause instanceof KafkaBrokerError &&
        retriableListOffsetsErrorCodes.has(cause.errorCode);
      if (!retryMetadata || (!retryableBrokerError && !isKafkaTransportFailure(cause))) {
        throw cause;
      }
      throwIfAborted(signal);
      await waitForAbort(this.client.fetchMetadata(topicNames), signal);
      return this.fetchOffsetsForQueries(queries, signal, false);
    }
  }

  protected validateListOffsetQueries(queries: readonly KafkaConsumerOffsetTimestampQuery[]): void {
    if (!Array.isArray(queries)) {
      throw new KafkaProtocolError('Kafka consumer offset queries must be an array');
    }
    const seen = new Set<string>();
    for (const query of queries) {
      const key = validateConsumerPartitionKey(query);
      if (seen.has(key)) {
        throw new KafkaProtocolError(
          `Kafka consumer offset queries contain duplicate partition ${query.topic}-${query.partition}`,
        );
      }
      seen.add(key);
      if (typeof query.timestamp !== 'bigint' ||
        (query.timestamp < 0n && query.timestamp !== listOffsetsEarliestTimestamp &&
          query.timestamp !== listOffsetsLatestTimestamp) ||
        query.timestamp > 0x7fff_ffff_ffff_ffffn) {
        throw new KafkaProtocolError('Kafka consumer offset query timestamps must be valid INT64 values');
      }
    }
  }

  protected groupListOffsetQueriesByBroker(
    queries: readonly KafkaConsumerOffsetTimestampQuery[],
    metadata: KafkaMetadata,
  ): Map<number, KafkaConsumerListOffsetsBrokerRequest> {
    const metadataTopics = new Map(metadata.topics.flatMap((topic) =>
      topic.name === null ? [] : [[topic.name, topic] as const]));
    const brokers = new Map(metadata.brokers.map((broker) => [broker.nodeId, broker]));
    const requestsByBroker = new Map<number, KafkaConsumerListOffsetsBrokerRequest>();
    for (const query of queries) {
      const partitionMetadata = this.resolveListOffsetPartitionMetadata(query, metadataTopics);
      const broker = brokers.get(partitionMetadata.leaderId);
      if (!broker) {
        throw new KafkaProtocolError(`Kafka metadata has no address for leader ${partitionMetadata.leaderId}`);
      }
      const request = requestsByBroker.get(broker.nodeId) ?? { broker, queries: [] };
      request.queries.push({ query, leaderEpoch: partitionMetadata.leaderEpoch ?? -1 });
      requestsByBroker.set(broker.nodeId, request);
    }
    return requestsByBroker;
  }

  protected resolveListOffsetPartitionMetadata(
    query: KafkaConsumerOffsetTimestampQuery,
    metadataTopics: ReadonlyMap<string, KafkaTopicMetadata>,
  ): KafkaTopicMetadata['partitions'][number] {
    const topicMetadata = metadataTopics.get(query.topic);
    if (!topicMetadata) {
      throw brokerError(3, `ListOffsets for ${query.topic} partition ${query.partition}`);
    }
    if (topicMetadata.errorCode !== 0) {
      throw brokerError(topicMetadata.errorCode, `ListOffsets for ${query.topic}`);
    }
    const partitionMetadata = topicMetadata.partitions.find(({ partitionIndex }) =>
      partitionIndex === query.partition);
    if (!partitionMetadata) {
      throw brokerError(3, `ListOffsets for ${query.topic} partition ${query.partition}`);
    }
    if (partitionMetadata.errorCode !== 0) {
      throw brokerError(partitionMetadata.errorCode, `ListOffsets for ${query.topic} partition ${query.partition}`);
    }
    if (partitionMetadata.leaderId < 0) {
      throw new KafkaBrokerError(
        5,
        `Kafka topic ${query.topic} partition ${query.partition} has no leader`,
        { topic: query.topic, partition: query.partition },
      );
    }
    return partitionMetadata;
  }

  protected async fetchListOffsetsFromBroker(
    broker: KafkaBroker,
    queries: readonly KafkaConsumerResolvedOffsetQuery[],
    signal?: AbortSignal,
  ): Promise<Map<string, KafkaListOffsetsPartitionResponse>> {
    const topicQueries = new Map<string, KafkaConsumerResolvedOffsetQuery[]>();
    for (const query of queries) {
      const partitions = topicQueries.get(query.query.topic) ?? [];
      partitions.push(query);
      topicQueries.set(query.query.topic, partitions);
    }
    const { response, apiVersion } = await this.requestBrokerWithVersion(
      broker,
      listOffsetsApiKey,
      { minimum: 1, maximum: 11 },
      (version) => encodeListOffsetsRequest(version, {
        replicaId: -1,
        isolationLevel: this.isolationLevel === 'read_committed' ? 1 : 0,
        timeoutMs: 30_000,
        topics: [...topicQueries].map(([name, partitions]) => ({
          name,
          partitions: partitions.map(({ query, leaderEpoch }) => ({
            partitionIndex: query.partition,
            timestamp: query.timestamp,
            currentLeaderEpoch: leaderEpoch,
          })),
        })),
      }),
      undefined,
      signal,
    );
    const responseTopics = decodeListOffsetsResponse(apiVersion, response.body).topics;
    return this.collectListOffsetResults(topicQueries, responseTopics);
  }

  protected collectListOffsetResults(
    topicQueries: ReadonlyMap<string, readonly KafkaConsumerResolvedOffsetQuery[]>,
    responseTopics: ReturnType<typeof decodeListOffsetsResponse>['topics'],
  ): Map<string, KafkaListOffsetsPartitionResponse> {
    const offsetsByPartition = new Map<string, KafkaListOffsetsPartitionResponse>();
    for (const [topicName, topicPartitions] of topicQueries) {
      const topicResponse = responseTopics.find(({ name }) => name === topicName);
      if (!topicResponse) {
        throw new KafkaProtocolError(`ListOffsets response omitted topic ${topicName}`);
      }
      for (const { query } of topicPartitions) {
        const partitionResponse = topicResponse.partitions.find(({ partitionIndex }) =>
          partitionIndex === query.partition);
        if (!partitionResponse) {
          throw new KafkaProtocolError(
            `ListOffsets response omitted ${topicName} partition ${query.partition}`,
          );
        }
        if (partitionResponse.errorCode !== 0) {
          throw brokerError(
            partitionResponse.errorCode,
            `ListOffsets for ${topicName} partition ${query.partition}`,
          );
        }
        offsetsByPartition.set(partitionKey(topicName, query.partition), partitionResponse);
      }
    }
    return offsetsByPartition;
  }

  protected async seekToTimestamp(
    partitions: readonly KafkaConsumerPartition[],
    timestamp: bigint,
    signal?: AbortSignal,
  ): Promise<void> {
    this.assertOpen();
    this.validateOffsetQueryPartitions(partitions, 'seek partitions');
    return this.serializeConsumerOperation(async () => {
      throwIfAborted(signal);
      await this.ensureGroupAssignment(signal);
      const targets = partitions.length === 0 ? [...this.currentAssignment] : [...partitions];
      if (targets.length === 0) {
        throw new KafkaProtocolError('Kafka consumer must have an assignment before seeking to an offset boundary');
      }
      const assignedKeys = new Set(this.currentAssignment.map(({ topic, partition }) =>
        partitionKey(topic, partition)));
      for (const partition of targets) {
        if (!assignedKeys.has(partitionKey(partition.topic, partition.partition))) {
          throw new KafkaProtocolError(
            `Kafka consumer cannot seek unassigned partition ${partition.topic}-${partition.partition}`,
          );
        }
      }
      const offsets = await this.fetchOffsetsAtTimestamp(targets, timestamp, signal);
      for (const partition of targets) {
        const result = offsets.get(partitionKey(partition.topic, partition.partition));
        if (!result) {
          throw new KafkaProtocolError(
            `ListOffsets response omitted ${partition.topic} partition ${partition.partition}`,
          );
        }
        this.setConsumerPosition(
          partition,
          result.offset < 0n ? 0n : result.offset,
          result.leaderEpoch ?? -1,
        );
      }
    }, signal);
  }

  protected async fetchCommittedOffsets(
    partitions: readonly KafkaConsumerPartition[],
    retryUnknownTopicId: boolean,
    signal?: AbortSignal,
    stableOffsetDeadlineMs = Date.now() + this.sessionTimeoutMs,
    stableOffsetAttempt = 0,
  ): Promise<Map<string, {
    readonly offset: bigint | null;
    readonly leaderEpoch: number;
    readonly metadata: string | null;
  }>> {
    const assignedByTopic = groupAssignment(partitions);
    const topicNames = assignedByTopic.map(({ topic }) => topic);
    const topicIds = await this.resolveTopicIds(topicNames, signal);
    const canUseTopicIds = assignedByTopic.every(({ topic }) => topicIds.has(topic));
    const topicNamesById = new Map([...topicIds].map(([name, topicId]) => [topicId, name]));
    const usesMemberOffsetFetch = this.groupProtocol === 'consumer' && this.memberEpoch > 0 &&
      (this.streamsGroupMetadataActive || (!this.manualAssignmentActive && this.consumerGroupJoined));
    const topicPartitions = assignedByTopic.map((topic) => ({
      ...topic,
      ...(canUseTopicIds ? { topicId: topicIds.get(topic.topic)! } : {}),
    }));
    const { response, apiVersion } = await this.requestCoordinatorWithVersion(
      offsetFetchApiKey,
      { minimum: usesMemberOffsetFetch ? 9 : 1, maximum: canUseTopicIds ? 10 : 9 },
      (version) => usesMemberOffsetFetch
        ? encodeOffsetFetchRequest(version, {
          requireStable: true,
          groups: [{
            groupId: this.groupId,
            memberId: this.memberId,
            memberEpoch: this.memberEpoch,
            topics: topicPartitions.map((topic) => ({
              ...topic,
              ...(version >= 10 ? { topicId: topicIds.get(topic.topic)! } : {}),
            })),
          }],
        })
        : encodeOffsetFetchRequest(version, {
          groupId: this.groupId,
          requireStable: true,
          topics: topicPartitions.map((topic) => ({
            ...topic,
            ...(version >= 10 ? { topicId: topicIds.get(topic.topic)! } : {}),
          })),
        }),
      signal,
    );
    const offsets = decodeOffsetFetchResponse(apiVersion, response.body);
    const offsetGroup = this.offsetFetchGroup(offsets, apiVersion);
    if (offsetGroup.errorCode !== 0) {
      await this.handleCoordinatorError(offsetGroup.errorCode);
      throw brokerError(offsetGroup.errorCode, 'OffsetFetch');
    }
    const topics = validateOffsetFetchTopics(offsetGroup.topics, assignedByTopic, topicNamesById);
    if (hasUnstableOffsets(topics)) {
      if (!await this.waitForStableOffsetRetry(stableOffsetDeadlineMs, stableOffsetAttempt, signal)) {
        throw brokerError(unstableOffsetCommit, 'OffsetFetch');
      }
      return this.fetchCommittedOffsets(partitions, retryUnknownTopicId, signal,
        stableOffsetDeadlineMs, stableOffsetAttempt + 1);
    }
    const result = new Map<string, {
      readonly offset: bigint | null;
      readonly leaderEpoch: number;
      readonly metadata: string | null;
    }>();
    for (const topic of topics) {
      const topicName = topic.name;
      for (const partition of topic.partitions) {
        if (partition.errorCode === unknownTopicId && apiVersion >= 10 && retryUnknownTopicId) {
          await waitForAbort(this.client.fetchMetadata(topicNames), signal);
          return this.fetchCommittedOffsets(partitions, false, signal, stableOffsetDeadlineMs, stableOffsetAttempt);
        }
        if (partition.errorCode !== 0) {
          await this.handleCoordinatorError(partition.errorCode);
          throw brokerError(partition.errorCode, `OffsetFetch for ${topicName} partition ${partition.partitionIndex}`);
        }
        result.set(partitionKey(topicName, partition.partitionIndex), {
          offset: partition.committedOffset < 0n ? null : partition.committedOffset,
          leaderEpoch: partition.committedLeaderEpoch ?? -1,
          metadata: partition.metadata,
        });
      }
    }
    return result;
  }

  private async waitForStableOffsetRetry(deadlineMs: number, attempt: number, signal?: AbortSignal): Promise<boolean> {
    const remainingMs = deadlineMs - Date.now();
    if (remainingMs <= 0 || this.closed || this.closing) {
      return false;
    }
    const delayMs = Math.min(50 * 2 ** Math.min(attempt, 5), 1_000, remainingMs);
    let timer: ReturnType<typeof setTimeout> | undefined;
    try {
      await waitForAbort(new Promise<void>((resolve) => { timer = setTimeout(resolve, delayMs); }), signal);
    } finally {
      if (timer !== undefined) {
        clearTimeout(timer);
      }
    }
    return Date.now() < deadlineMs && !this.closed && !this.closing;
  }
}
