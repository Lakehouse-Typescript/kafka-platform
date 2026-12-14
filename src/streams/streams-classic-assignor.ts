import { KafkaProtocolError } from '../errors.js';
import { KafkaStreamsApplicationShutdownError } from './streams-errors.js';
import type {
  KafkaConsumerClassicGroupAssignment,
  KafkaConsumerClassicGroupAssignor,
  KafkaConsumerClassicGroupAssignorContext,
  KafkaConsumerClassicGroupAssignorMember,
  KafkaConsumerPartition,
} from '../client/kafka-consumer-shared.js';
import { KafkaDecoder, KafkaEncoder } from '../protocol/codec.js';
import type { KafkaMetadata } from '../protocol/metadata.js';
import type { KafkaStreamsHostInfo } from './streams-metadata.js';
import { parseKafkaStreamsApplicationServer } from './streams-metadata.js';
import { kafkaStreamsBranchesForTopic, type KafkaStreamsPatternBranch } from './streams-pattern.js';
import type { KafkaStreamsTopology, KafkaStreamsTopologyBranch } from './streams-builder.js';
import { stateStoresForOperation } from './streams-types.js';
import type {
  KafkaStreamsSubtopologyMapping,
  KafkaStreamsTaskAssignmentMembership,
} from './streams-group-runtime.js';
import type { KafkaStreamsGroupEndpointPartitions } from '../protocol/streams-group.js';
import {
  KafkaStreamsStickyTaskAssignor,
  type KafkaStreamsGroupSpec,
} from '../broker/streams-group-assignor.js';

export const kafkaStreamsClassicAssignorName =
  'org.apache.kafka.streams.processor.internals.StreamsPartitionAssignor';

const classicAssignmentProtocolVersion = 11;
const latestOffset = -1n;
const unknownOffsetSum = -3n;
const decoder = new TextDecoder();
const utf8Encoder = new TextEncoder();

interface KafkaStreamsClassicSubscription {
  readonly version: number;
  readonly latestSupportedVersion: number;
  readonly processId: string;
  readonly errorCode: number;
  readonly previousActiveTasks: readonly string[];
  readonly previousStandbyTasks: readonly string[];
  readonly taskOffsetSums: readonly { readonly taskId: string; readonly offsetSum: bigint }[];
  readonly userEndpoint: string;
  readonly clientTags: readonly { readonly key: string; readonly value: string }[];
}

interface KafkaStreamsClassicTask {
  readonly subtopologyId: string;
  readonly partition: number;
  readonly partitions: readonly KafkaConsumerPartition[];
}

interface KafkaStreamsClassicHostAssignment {
  readonly hostInfo: KafkaStreamsHostInfo;
  readonly partitions: readonly KafkaConsumerPartition[];
}

interface KafkaStreamsClassicAssignedTask {
  readonly taskId: string;
  readonly partitions: readonly KafkaConsumerPartition[];
}

export interface KafkaStreamsClassicAssignmentInfo {
  readonly version: number;
  readonly commonlySupportedVersion: number;
  readonly activeTasks: readonly string[];
  readonly standbyTasks: readonly KafkaStreamsClassicAssignedTask[];
  readonly partitionsByHost: readonly KafkaStreamsClassicHostAssignment[];
  readonly standbyPartitionsByHost: readonly KafkaStreamsClassicHostAssignment[];
  readonly errorCode: number;
  readonly nextRebalanceMs: bigint;
}

export interface KafkaStreamsClassicAssignorOptions {
  readonly uniqueField: number;
  readonly shutdownRequested: () => boolean;
  readonly processId: () => string | undefined;
  readonly onRebalanceStart: () => void;
  readonly previousActiveTasks: () => readonly string[];
  readonly previousStandbyTasks: () => readonly string[];
  readonly previousStandbyTaskOffsetSums: () => ReadonlyMap<string, bigint>;
  readonly numStandbyReplicas: number;
  readonly clientTags: readonly { readonly key: string; readonly value: string }[];
  readonly rackAwareAssignmentTags: readonly string[];
  readonly applicationServer: KafkaStreamsHostInfo | null;
  readonly topology: KafkaStreamsTopology;
  readonly mapping: KafkaStreamsSubtopologyMapping;
  readonly topicPatternBranches: readonly KafkaStreamsPatternBranch[];
  readonly internalPhysicalTopicNames: ReadonlySet<string>;
  readonly physicalTopicName: (topicName: string) => string;
}

export function createKafkaStreamsClassicGroupAssignor(
  options: KafkaStreamsClassicAssignorOptions,
): KafkaConsumerClassicGroupAssignor {
  let uniqueField = options.uniqueField;
  return {
    name: kafkaStreamsClassicAssignorName,
    subscriptionUserData: () => {
      options.onRebalanceStart();
      const userData = encodeKafkaStreamsClassicSubscription(options, uniqueField);
      uniqueField = uniqueField >= 0x7f ? -0x80 : uniqueField + 1;
      return userData;
    },
    assign: (context) => assignKafkaStreamsClassicTasks(options, context),
  };
}

export function kafkaStreamsClassicTaskIdsForAssignment(options: {
  readonly assignment: readonly KafkaConsumerPartition[];
  readonly topology: KafkaStreamsTopology;
  readonly mapping: KafkaStreamsSubtopologyMapping;
  readonly topicPatternBranches: readonly KafkaStreamsPatternBranch[];
  readonly internalPhysicalTopicNames: ReadonlySet<string>;
  readonly physicalTopicName: (topicName: string) => string;
}): ReadonlySet<string> {
  const branchesBySourceTopic = new Map<string, KafkaStreamsTopologyBranch[]>();
  for (const branch of options.topology.branches) {
    for (const topicName of branch.sourceTopics) {
      const topic = options.physicalTopicName(topicName);
      const branches = branchesBySourceTopic.get(topic) ?? [];
      branches.push(branch);
      branchesBySourceTopic.set(topic, branches);
    }
  }
  const taskIds = new Set<string>();
  for (const { topic, partition } of options.assignment) {
    for (const branch of kafkaStreamsBranchesForTopic(
      topic,
      branchesBySourceTopic,
      options.topicPatternBranches,
      options.internalPhysicalTopicNames,
    )) {
      const branchIndex = options.topology.branches.indexOf(branch);
      const subtopologyId = options.mapping.branchIds[branchIndex];
      if (subtopologyId !== undefined) {
        taskIds.add(`${subtopologyId}_${partition}`);
      }
    }
  }
  return taskIds;
}

export function decodeKafkaStreamsClassicAssignment(bytes: Uint8Array): KafkaStreamsClassicAssignmentInfo {
  const input = new KafkaDecoder(bytes);
  const version = input.readInt32();
  if (version < 1 || version > classicAssignmentProtocolVersion) {
    throw new KafkaProtocolError(`Kafka Streams classic assignment version ${version} is not supported`);
  }
  const commonlySupportedVersion = version >= 3 ? input.readInt32() : -1;
  const activeTasks = readClassicAssignmentTaskIds(input, version);
  const standbyTasks = input.readArray((task) => {
    const taskId = readClassicTaskId(task, version);
    const partitions = task.readArray((partition) => {
      const topic = readJavaUtf(partition);
      const partitionId = partition.readInt32();
      if (partitionId < 0) {
        throw new KafkaProtocolError('Kafka Streams classic standby assignment has a negative partition');
      }
      return { topic, partition: partitionId };
    }) ?? [];
    return { taskId, partitions };
  }) ?? [];
  let partitionsByHost: readonly KafkaStreamsClassicHostAssignment[] = [];
  let standbyPartitionsByHost: readonly KafkaStreamsClassicHostAssignment[] = [];
  if (version >= 2) {
    if (version >= 5) {
      const topicNamesById = new Map(input.readArray((topic) => {
        const topicId = topic.readInt32();
        const name = readJavaUtf(topic);
        return [topicId, name] as const;
      }) ?? []);
      partitionsByHost = readClassicHostAssignments(input, topicNamesById);
      if (version >= 6) {
        standbyPartitionsByHost = readClassicHostAssignments(input, topicNamesById);
      }
    } else {
      partitionsByHost = readClassicHostAssignments(input);
    }
  }
  const errorCode = version >= 4 ? input.readInt32() : 0;
  const nextRebalanceMs = version >= 7 ? input.readInt64() : 0x7fff_ffff_ffff_ffffn;
  input.expectEnd('Kafka Streams classic assignment metadata');
  return {
    version,
    commonlySupportedVersion,
    activeTasks,
    standbyTasks,
    partitionsByHost,
    standbyPartitionsByHost,
    errorCode,
    nextRebalanceMs,
  };
}

export class KafkaStreamsClassicGroupMembership implements KafkaStreamsTaskAssignmentMembership {
  private readonly currentAssignments = new Map<number, KafkaStreamsClassicAssignmentInfo>();
  private readonly previousAssignments = new Map<number, KafkaStreamsClassicAssignmentInfo>();
  private latestAssignment: KafkaStreamsClassicAssignmentInfo | undefined;

  constructor(
    private readonly topology: KafkaStreamsTopology,
    private readonly mapping: KafkaStreamsSubtopologyMapping,
  ) {}

  get activeTasks(): ReadonlySet<string> {
    return new Set([...this.currentAssignments.values()].flatMap(({ activeTasks }) => [...activeTasks]));
  }

  get standbyTasks(): ReadonlySet<string> {
    return new Set([...this.currentAssignments.values()].flatMap(({ standbyTasks }) =>
      standbyTasks.map(({ taskId }) => taskId)));
  }

  get warmupTasks(): ReadonlySet<string> {
    return new Set();
  }

  get assignedTaskIds(): ReadonlySet<string> {
    return new Set([...this.activeTasks, ...this.standbyTasks]);
  }

  get stateTaskOffsetIntervalMs(): number {
    return 1_000;
  }

  get partitionsByUserEndpoint(): readonly KafkaStreamsGroupEndpointPartitions[] {
    const assignment = this.latestAssignment ?? this.previousAssignments.values().next().value;
    if (assignment === undefined) {
      return [];
    }
    return createEndpointPartitions(assignment.partitionsByHost, assignment.standbyPartitionsByHost);
  }

  activeTasksForThread(threadIndex: number): readonly string[] {
    return this.currentAssignments.get(threadIndex)?.activeTasks ?? [];
  }

  standbyTasksForThread(threadIndex: number): readonly string[] {
    return this.currentAssignments.get(threadIndex)?.standbyTasks.map(({ taskId }) => taskId) ?? [];
  }

  previousActiveTasksForThread(threadIndex: number): readonly string[] {
    return [...new Set(this.previousAssignments.get(threadIndex)?.activeTasks ?? [])];
  }

  previousStandbyTasksForThread(threadIndex: number): readonly string[] {
    return this.previousAssignments.get(threadIndex)?.standbyTasks.map(({ taskId }) => taskId) ?? [];
  }

  updateThreadAssignment(threadIndex: number, bytes: Uint8Array | null): void {
    if (bytes === null) {
      throw new KafkaProtocolError('Kafka Streams classic assignment metadata is missing');
    }
    const assignment = decodeKafkaStreamsClassicAssignment(bytes);
    if (assignment.errorCode === 4) {
      throw new KafkaStreamsApplicationShutdownError();
    }
    if (assignment.errorCode !== 0) {
      throw new KafkaProtocolError(`Kafka Streams classic assignment returned error ${assignment.errorCode}`);
    }
    this.currentAssignments.set(threadIndex, assignment);
    this.previousAssignments.set(threadIndex, assignment);
    this.latestAssignment = assignment;
  }

  clearThreadAssignment(threadIndex: number): void {
    this.currentAssignments.delete(threadIndex);
  }

  isBranchTaskActive(branch: KafkaStreamsTopologyBranch, partition: number): boolean {
    const taskId = this.taskIdForBranch(branch, partition);
    return taskId !== undefined && this.activeTasks.has(taskId);
  }

  isBranchTaskAssigned(branch: KafkaStreamsTopologyBranch, partition: number): boolean {
    const taskId = this.taskIdForBranch(branch, partition);
    return taskId !== undefined && this.assignedTaskIds.has(taskId);
  }

  private taskIdForBranch(branch: KafkaStreamsTopologyBranch, partition: number): string | undefined {
    const branchIndex = this.topology.branches.indexOf(branch);
    const subtopologyId = this.mapping.branchIds[branchIndex];
    return subtopologyId === undefined ? undefined : classicTaskKey(String(subtopologyId), partition);
  }
}

function createEndpointPartitions(
  activeHosts: readonly KafkaStreamsClassicHostAssignment[],
  standbyHosts: readonly KafkaStreamsClassicHostAssignment[],
): readonly KafkaStreamsGroupEndpointPartitions[] {
  const assignmentsByEndpoint = new Map<string, {
    readonly hostInfo: KafkaStreamsHostInfo;
    active: readonly KafkaConsumerPartition[];
    standby: readonly KafkaConsumerPartition[];
  }>();
  for (const { hostInfo, partitions } of activeHosts) {
    assignmentsByEndpoint.set(`${hostInfo.host}\u0000${hostInfo.port}`, {
      hostInfo,
      active: partitions,
      standby: [],
    });
  }
  for (const { hostInfo, partitions } of standbyHosts) {
    const key = `${hostInfo.host}\u0000${hostInfo.port}`;
    const assignment = assignmentsByEndpoint.get(key);
    assignmentsByEndpoint.set(key, assignment === undefined
      ? { hostInfo, active: [], standby: partitions }
      : { ...assignment, standby: partitions });
  }
  return [...assignmentsByEndpoint.values()].map(({ hostInfo, active, standby }) => ({
    userEndpoint: { host: hostInfo.host, port: hostInfo.port },
    activePartitions: groupClassicPartitions(active),
    standbyPartitions: groupClassicPartitions(standby),
  }));
}

function encodeKafkaStreamsClassicSubscription(
  options: KafkaStreamsClassicAssignorOptions,
  uniqueField: number,
): Uint8Array {
  const processId = options.processId();
  if (processId === undefined) {
    throw new KafkaProtocolError('Kafka Streams process identity must be initialized before classic group join');
  }
  const processIdBytes = uuidBytes(processId);
  const activeTasks = [...new Set(options.previousActiveTasks())];
  const standbyTasks = [...new Set(options.previousStandbyTasks())].filter((taskId) => !activeTasks.includes(taskId));
  const standbyTaskOffsetSums = options.previousStandbyTaskOffsetSums();
  const endpoint = options.applicationServer === null
    ? ''
    : formatKafkaStreamsApplicationServer(options.applicationServer);
  return new KafkaEncoder()
    .writeInt32(classicAssignmentProtocolVersion)
    .writeInt32(classicAssignmentProtocolVersion)
    .writeRawBytes(processIdBytes)
    .writeBytes(utf8Encoder.encode(endpoint))
    .writeArray([
      ...activeTasks.map((taskId) => ({ taskId, offsetSum: latestOffset })),
      ...standbyTasks.map((taskId) => ({
        taskId,
        offsetSum: standbyTaskOffsetSums.get(taskId) ?? 0n,
      })),
    ], ({ taskId, offsetSum }, output) => {
      const task = parseClassicTaskId(taskId);
      output.writeInt32(task.subtopologyId)
        .writeInt32(task.partition)
        .writeInt64(offsetSum)
        .writeNullableString(null);
    })
    .writeInt8(uniqueField)
    .writeInt32(options.shutdownRequested() ? 4 : 0)
    .writeArray(options.clientTags, ({ key, value }, output) => {
      output.writeBytes(utf8Encoder.encode(key)).writeBytes(utf8Encoder.encode(value));
    })
    .toUint8Array();
}

async function assignKafkaStreamsClassicTasks(
  options: KafkaStreamsClassicAssignorOptions,
  context: KafkaConsumerClassicGroupAssignorContext,
): Promise<readonly KafkaConsumerClassicGroupAssignment[]> {
  const subscriptions = context.members.map((member) => ({
    member,
    details: decodeKafkaStreamsClassicSubscription(member.subscription.userData),
  }));
  const shutdownRequested = subscriptions.some(({ details }) => details.errorCode === 4);
  if (subscriptions.some(({ details }) => details.errorCode !== 0 && details.errorCode !== 4)) {
    throw new KafkaProtocolError('Kafka Streams classic subscription reported an unsupported error');
  }
  const tasks = createKafkaStreamsClassicTasks(options, context.metadata);
  const taskPartitions = new Map(tasks.map((task) => [classicTaskKey(task.subtopologyId, task.partition), task.partitions]));
  const previousActiveByMember = new Map(subscriptions.map(({ member, details }) => [
    member.memberId,
    details.previousActiveTasks,
  ]));
  const taskOffsetsByMember = new Map(subscriptions.map(({ member, details }) => [
    member.memberId,
    details.taskOffsetSums
      .filter(({ offsetSum }) => offsetSum >= 0n)
      .map(({ taskId, offsetSum }) => {
        const task = parseClassicTaskId(taskId);
        return { subtopologyId: String(task.subtopologyId), partition: task.partition, offset: offsetSum };
      }),
  ]));
  const metadataByMember = new Map(subscriptions.map(({ member, details }) => [member.memberId, {
    memberId: member.memberId,
    instanceId: null,
    rackId: member.subscription.rackId,
    processId: details.processId,
    clientTags: details.clientTags,
  }]));
  const groupSpec: KafkaStreamsGroupSpec = {
    memberIds: () => context.members.map(({ memberId }) => memberId),
    memberMetadata: (memberId) => {
      const metadata = metadataByMember.get(memberId);
      if (metadata === undefined) {
        throw new KafkaProtocolError(`Kafka Streams classic assignor has no metadata for member ${memberId}`);
      }
      return metadata;
    },
    memberAssignmentState: (memberId) => ({
      activeTasks: compactClassicTaskIds(previousActiveByMember.get(memberId) ?? []),
      standbyTasks: compactClassicTaskIds(subscriptions.find(({ member }) => member.memberId === memberId)?.details.previousStandbyTasks ?? []),
      taskOffsets: taskOffsetsByMember.get(memberId) ?? [],
      taskEndOffsets: [],
    }),
    configs: () => ({
      numStandbyReplicas: options.numStandbyReplicas,
      rackAwareAssignmentTags: options.rackAwareAssignmentTags,
    }),
  };
  const topologyDescriber = {
    subtopologies: () => options.mapping.groups.map(({ id }) => String(id)),
    maxNumInputPartitions: (subtopologyId: string) => Math.max(0, ...tasks
      .filter((task) => task.subtopologyId === subtopologyId)
      .map(({ partition }) => partition + 1)),
    isStateful: (subtopologyId: string) => options.mapping.groups
      .find(({ id }) => String(id) === subtopologyId)?.branchIndices.some((branchIndex) => {
        const branch = options.topology.branches[branchIndex];
        return branch?.operations.some((operation) =>
          stateStoresForOperation(operation).some(({ loggingEnabled }) => loggingEnabled !== false)) ?? false;
      }) ?? false,
  };
  const plan = new KafkaStreamsStickyTaskAssignor().assign(groupSpec, topologyDescriber);
  const activeTasksByMember = new Map<string, { readonly taskId: string; readonly partition: KafkaConsumerPartition }[]>();
  const standbyTasksByMember = new Map<string, KafkaStreamsClassicAssignedTask[]>();
  const partitionsByMember = new Map<string, Map<string, KafkaConsumerPartition>>();
  for (const member of context.members) {
    activeTasksByMember.set(member.memberId, []);
    standbyTasksByMember.set(member.memberId, []);
    partitionsByMember.set(member.memberId, new Map());
  }
  for (const [memberId, assignment] of plan.members) {
    const taskIds = activeTasksByMember.get(memberId);
    const partitions = partitionsByMember.get(memberId);
    if (taskIds === undefined || partitions === undefined) {
      throw new KafkaProtocolError(`Kafka Streams classic assignor returned an unknown member ${memberId}`);
    }
    for (const { subtopologyId, partitions: taskPartitionNumbers } of assignment.activeTasks) {
      for (const partition of taskPartitionNumbers) {
        const taskId = classicTaskKey(subtopologyId, partition);
        for (const sourcePartition of taskPartitions.get(taskId) ?? []) {
          taskIds.push({ taskId, partition: sourcePartition });
          partitions.set(`${sourcePartition.topic}\u0000${sourcePartition.partition}`, sourcePartition);
        }
      }
    }
    for (const { subtopologyId, partitions: taskPartitionNumbers } of assignment.standbyTasks) {
      const standbyTasks = standbyTasksByMember.get(memberId);
      if (standbyTasks === undefined) {
        throw new KafkaProtocolError(`Kafka Streams classic assignor returned an unknown member ${memberId}`);
      }
      for (const partition of taskPartitionNumbers) {
        const taskId = classicTaskKey(subtopologyId, partition);
        standbyTasks.push({
          taskId,
          partitions: taskPartitions.get(taskId) ?? [],
        });
      }
    }
  }
  const hostAssignments = createHostAssignments(subscriptions, plan.members, taskPartitions);
  const assignmentVersion = Math.min(classicAssignmentProtocolVersion, ...subscriptions.map(({ details }) =>
    details.version));
  const commonVersion = Math.min(classicAssignmentProtocolVersion, ...subscriptions.map(({ details }) =>
    details.latestSupportedVersion));
  if (assignmentVersion < 1 || commonVersion < assignmentVersion) {
    throw new KafkaProtocolError('Kafka Streams group members do not share an assignment protocol version');
  }
  return context.members.map(({ memberId }) => {
    const topics = groupClassicPartitions(partitionsByMember.get(memberId)?.values() ?? []);
    const activeTasks = (activeTasksByMember.get(memberId) ?? [])
      .sort((left, right) => compareClassicStrings(left.partition.topic, right.partition.topic) ||
        left.partition.partition - right.partition.partition)
      .map(({ taskId }) => taskId);
    const info = encodeKafkaStreamsClassicAssignment({
      version: assignmentVersion,
      commonlySupportedVersion: commonVersion,
      activeTasks,
      standbyTasks: standbyTasksByMember.get(memberId) ?? [],
      hostAssignments: [...hostAssignments.active.values()],
      standbyHostAssignments: [...hostAssignments.standby.values()],
      errorCode: shutdownRequested ? 4 : 0,
    });
    return { memberId, topics, userData: info };
  });
}

function createKafkaStreamsClassicTasks(
  options: KafkaStreamsClassicAssignorOptions,
  metadata: KafkaMetadata,
): readonly KafkaStreamsClassicTask[] {
  const branchesBySourceTopic = new Map<string, KafkaStreamsTopologyBranch[]>();
  for (const branch of options.topology.branches) {
    for (const topicName of branch.sourceTopics) {
      const physicalTopic = options.physicalTopicName(topicName);
      const branches = branchesBySourceTopic.get(physicalTopic) ?? [];
      branches.push(branch);
      branchesBySourceTopic.set(physicalTopic, branches);
    }
  }
  const tasks = new Map<string, Map<string, KafkaConsumerPartition>>();
  for (const topic of metadata.topics) {
    if (topic.name === null || topic.errorCode !== 0) {
      continue;
    }
    const branches = kafkaStreamsBranchesForTopic(
      topic.name,
      branchesBySourceTopic,
      options.topicPatternBranches,
      options.internalPhysicalTopicNames,
    );
    for (const branch of branches) {
      const branchIndex = options.topology.branches.indexOf(branch);
      const subtopologyId = options.mapping.branchIds[branchIndex];
      if (subtopologyId === undefined) {
        continue;
      }
      for (const { partitionIndex, errorCode } of topic.partitions) {
        if (errorCode !== 0) {
          continue;
        }
        const taskKey = classicTaskKey(String(subtopologyId), partitionIndex);
        const partitions = tasks.get(taskKey) ?? new Map<string, KafkaConsumerPartition>();
        partitions.set(`${topic.name}\u0000${partitionIndex}`, { topic: topic.name, partition: partitionIndex });
        tasks.set(taskKey, partitions);
      }
    }
  }
  return [...tasks].map(([taskKey, partitions]) => {
    const separator = taskKey.indexOf('_');
    return {
      subtopologyId: taskKey.slice(0, separator),
      partition: Number(taskKey.slice(separator + 1)),
      partitions: [...partitions.values()].sort((left, right) =>
        compareClassicStrings(left.topic, right.topic) || left.partition - right.partition),
    };
  }).sort(compareClassicTasks);
}

function createHostAssignments(
  subscriptions: readonly { readonly member: KafkaConsumerClassicGroupAssignorMember; readonly details: KafkaStreamsClassicSubscription }[],
  assignments: ReadonlyMap<string, {
    readonly activeTasks: readonly { readonly subtopologyId: string; readonly partitions: readonly number[] }[];
    readonly standbyTasks: readonly { readonly subtopologyId: string; readonly partitions: readonly number[] }[];
  }>,
  taskPartitions: ReadonlyMap<string, readonly KafkaConsumerPartition[]>,
): {
  readonly active: ReadonlyMap<string, KafkaStreamsClassicHostAssignment>;
  readonly standby: ReadonlyMap<string, KafkaStreamsClassicHostAssignment>;
} {
  const partitionsByProcess = new Map<string, Map<string, KafkaConsumerPartition>>();
  const standbyPartitionsByProcess = new Map<string, Map<string, KafkaConsumerPartition>>();
  for (const { member } of subscriptions) {
    const assignment = assignments.get(member.memberId);
    if (assignment === undefined) {
      continue;
    }
    const processId = subscriptions.find(({ member: candidate }) => candidate.memberId === member.memberId)?.details.processId;
    if (processId === undefined) {
      continue;
    }
    const partitions = partitionsByProcess.get(processId) ?? new Map<string, KafkaConsumerPartition>();
    for (const task of assignment.activeTasks) {
      for (const partition of task.partitions) {
        for (const sourcePartition of taskPartitions.get(classicTaskKey(task.subtopologyId, partition)) ?? []) {
          partitions.set(`${sourcePartition.topic}\u0000${sourcePartition.partition}`, sourcePartition);
        }
      }
    }
    partitionsByProcess.set(processId, partitions);
    const standbyPartitions = standbyPartitionsByProcess.get(processId) ?? new Map<string, KafkaConsumerPartition>();
    for (const task of assignment.standbyTasks) {
      for (const partition of task.partitions) {
        for (const sourcePartition of taskPartitions.get(classicTaskKey(task.subtopologyId, partition)) ?? []) {
          standbyPartitions.set(`${sourcePartition.topic}\u0000${sourcePartition.partition}`, sourcePartition);
        }
      }
    }
    standbyPartitionsByProcess.set(processId, standbyPartitions);
  }
  const active = new Map<string, KafkaStreamsClassicHostAssignment>();
  const standby = new Map<string, KafkaStreamsClassicHostAssignment>();
  const processIds = new Set(subscriptions.map(({ details }) => details.processId));
  for (const processId of processIds) {
    const processMembers = subscriptions.filter(({ details }) => details.processId === processId);
    const endpoint = processMembers.map(({ details }) => details.userEndpoint).find((value) => value.length > 0);
    if (endpoint === undefined) {
      continue;
    }
    const hostInfo = parseKafkaStreamsApplicationServer(endpoint);
    if (hostInfo === null) {
      continue;
    }
    const activePartitions = [...(partitionsByProcess.get(processId)?.values() ?? [])].sort((left, right) =>
      compareClassicStrings(left.topic, right.topic) || left.partition - right.partition);
    const standbyPartitions = [...(standbyPartitionsByProcess.get(processId)?.values() ?? [])].sort((left, right) =>
      compareClassicStrings(left.topic, right.topic) || left.partition - right.partition);
    if (activePartitions.length > 0) {
      active.set(processId, { hostInfo, partitions: activePartitions });
    }
    if (standbyPartitions.length > 0) {
      standby.set(processId, { hostInfo, partitions: standbyPartitions });
    }
  }
  return { active, standby };
}

function encodeKafkaStreamsClassicAssignment(options: {
  readonly version: number;
  readonly commonlySupportedVersion: number;
  readonly activeTasks: readonly string[];
  readonly standbyTasks: readonly KafkaStreamsClassicAssignedTask[];
  readonly hostAssignments: readonly KafkaStreamsClassicHostAssignment[];
  readonly standbyHostAssignments: readonly KafkaStreamsClassicHostAssignment[];
  readonly errorCode: number;
}): Uint8Array {
  const { version, commonlySupportedVersion } = options;
  const activeTasks = options.activeTasks.map(parseClassicTaskId);
  const standbyTasks = [...options.standbyTasks].sort((left, right) =>
    compareClassicTaskIds(left.taskId, right.taskId));
  const activeHosts = version >= 2 ? options.hostAssignments : [];
  const standbyHosts = version >= 6 ? options.standbyHostAssignments : [];
  const encoder = new KafkaEncoder().writeInt32(version);
  if (version >= 3) {
    encoder.writeInt32(commonlySupportedVersion);
  }
  encoder.writeArray(activeTasks, (task, output) => writeClassicTaskId(output, task, version));
  encoder.writeArray(standbyTasks, ({ taskId, partitions }, output) => {
    writeClassicTaskId(output, parseClassicTaskId(taskId), version);
    output.writeArray(partitions, (partition, partitionOutput) => {
      writeJavaUtf(partitionOutput, partition.topic);
      partitionOutput.writeInt32(partition.partition);
    });
  });
  if (version >= 2) {
    if (version >= 5) {
      const partitions = [...activeHosts, ...standbyHosts].flatMap(({ partitions }) => partitions);
      const topicIds = new Map<string, number>();
      for (const { topic } of partitions) {
        if (!topicIds.has(topic)) {
          topicIds.set(topic, topicIds.size);
        }
      }
      encoder.writeInt32(topicIds.size);
      for (const [topic, index] of topicIds) {
        encoder.writeInt32(index);
        writeJavaUtf(encoder, topic);
      }
      writeHostPartitionMap(encoder, activeHosts, topicIds);
      if (version >= 6) {
        writeHostPartitionMap(encoder, standbyHosts, topicIds);
      }
    } else {
      writeHostPartitionMap(encoder, activeHosts);
    }
  }
  if (version >= 4) {
    encoder.writeInt32(options.errorCode);
  }
  if (version >= 7) {
    encoder.writeInt64(0x7fff_ffff_ffff_ffffn);
  }
  return encoder.toUint8Array();
}

function writeHostPartitionMap(
  output: KafkaEncoder,
  assignments: readonly KafkaStreamsClassicHostAssignment[],
  topicIds?: ReadonlyMap<string, number>,
): void {
  output.writeInt32(assignments.length);
  for (const { hostInfo, partitions } of assignments) {
    writeJavaUtf(output, hostInfo.host);
    output.writeInt32(hostInfo.port).writeInt32(partitions.length);
    for (const partition of partitions) {
      if (topicIds === undefined) {
        writeJavaUtf(output, partition.topic);
        output.writeInt32(partition.partition);
      } else {
        const topicId = topicIds.get(partition.topic);
        if (topicId === undefined) {
          throw new KafkaProtocolError(`Kafka Streams assignment has no topic ID for ${partition.topic}`);
        }
        output.writeInt32(topicId).writeInt32(partition.partition);
      }
    }
  }
}

function writeClassicTaskId(
  output: KafkaEncoder,
  task: { readonly subtopologyId: number; readonly partition: number },
  version: number,
): void {
  output.writeInt32(task.subtopologyId).writeInt32(task.partition);
  if (version >= 10) {
    output.writeInt32(0);
  }
}

function decodeKafkaStreamsClassicSubscription(bytes: Uint8Array | null): KafkaStreamsClassicSubscription {
  if (bytes === null) {
    throw new KafkaProtocolError('Kafka Streams classic group subscription is missing Streams metadata');
  }
  const input = new KafkaDecoder(bytes);
  const version = input.readInt32();
  if (version < 1 || version > classicAssignmentProtocolVersion) {
    throw new KafkaProtocolError(`Kafka Streams classic subscription version ${version} is not supported`);
  }
  const latestSupportedVersion = version >= 3 ? input.readInt32() : version;
  const processId = uuidString(input.readRawBytes(16));
  const previousActiveTasks = new Set<string>();
  const previousStandbyTasks = new Set<string>();
  const taskOffsetSums = new Map<string, bigint>();
  if (version <= 6) {
    readClassicTaskIds(input, version, previousActiveTasks);
    readClassicTaskIds(input, version, previousStandbyTasks);
    for (const taskId of previousActiveTasks) {
      taskOffsetSums.set(taskId, latestOffset);
    }
    for (const taskId of previousStandbyTasks) {
      taskOffsetSums.set(taskId, unknownOffsetSum);
    }
  }
  const userEndpoint = version >= 2 ? decoder.decode(input.readBytes()) : '';
  if (version >= 7) {
    const groups = input.readArray((groupInput) => {
      const subtopologyId = groupInput.readInt32();
      if (version >= 10) {
        const partition = groupInput.readInt32();
        const offsetSum = groupInput.readInt64();
        const namedTopology = groupInput.readNullableString();
        if (namedTopology !== null && namedTopology.length > 0) {
          return { subtopologyId, partition, offsetSum, namedTopology };
        }
        return { subtopologyId, partition, offsetSum, namedTopology: null };
      }
      const partitions = groupInput.readArray((partitionInput) => ({
        partition: partitionInput.readInt32(),
        offsetSum: partitionInput.readInt64(),
      }));
      return (partitions ?? []).map((partition) => ({
        subtopologyId,
        ...partition,
        namedTopology: null,
      }));
    });
    for (const group of groups ?? []) {
      const groupEntries = Array.isArray(group) ? group : [group];
      for (const entry of groupEntries) {
        if (entry.namedTopology !== null) {
          continue;
        }
        const taskId = classicTaskKey(String(entry.subtopologyId), entry.partition);
        taskOffsetSums.set(taskId, entry.offsetSum);
        (entry.offsetSum === latestOffset ? previousActiveTasks : previousStandbyTasks).add(taskId);
      }
    }
  }
  if (version >= 8) {
    input.readInt8();
  }
  const errorCode = version >= 9 ? input.readInt32() : 0;
  const clientTags = version >= 11
    ? input.readArray((tag) => ({
      key: decoder.decode(tag.readBytes()),
      value: decoder.decode(tag.readBytes()),
    })) ?? []
    : [];
  input.expectEnd('Kafka Streams classic subscription metadata');
  return {
    version,
    latestSupportedVersion: latestSupportedVersion < 1 ? version : latestSupportedVersion,
    processId,
    errorCode,
    previousActiveTasks: [...previousActiveTasks],
    previousStandbyTasks: [...previousStandbyTasks],
    taskOffsetSums: [...taskOffsetSums].map(([taskId, offsetSum]) => ({ taskId, offsetSum })),
    userEndpoint,
    clientTags,
  };
}

function readClassicTaskIds(input: KafkaDecoder, version: number, into: Set<string>): void {
  const tasks = input.readArray((task) => {
    const subtopologyId = task.readInt32();
    const partition = task.readInt32();
    if (version >= 10) {
      const count = task.readInt32();
      task.readRawBytes(count * 2);
    }
    return classicTaskKey(String(subtopologyId), partition);
  });
  for (const taskId of tasks ?? []) {
    into.add(taskId);
  }
}

function readClassicAssignmentTaskIds(input: KafkaDecoder, version: number): readonly string[] {
  return input.readArray((task) => readClassicTaskId(task, version)) ?? [];
}

function readClassicTaskId(input: KafkaDecoder, version: number): string {
  const subtopologyId = input.readInt32();
  const partition = input.readInt32();
  if (subtopologyId < 0 || partition < 0) {
    throw new KafkaProtocolError('Kafka Streams classic assignment contains an invalid task ID');
  }
  if (version >= 10) {
    const characterCount = input.readInt32();
    if (characterCount < 0 || characterCount > Math.floor(input.remaining / 2)) {
      throw new KafkaProtocolError('Kafka Streams classic assignment has an invalid named topology ID');
    }
    const bytes = input.readRawBytes(characterCount * 2);
    if (bytes.some((byte) => byte !== 0)) {
      throw new KafkaProtocolError('Kafka Streams named topology assignments are not supported');
    }
  }
  return classicTaskKey(String(subtopologyId), partition);
}

function readClassicHostAssignments(
  input: KafkaDecoder,
  topicNamesById?: ReadonlyMap<number, string>,
): readonly KafkaStreamsClassicHostAssignment[] {
  return input.readArray((host) => {
    const hostName = readJavaUtf(host);
    const port = host.readInt32();
    if (port < 0 || port > 0xffff) {
      throw new KafkaProtocolError('Kafka Streams classic assignment contains an invalid host port');
    }
    const partitions = host.readArray((partition) => {
      const topic = topicNamesById === undefined
        ? readJavaUtf(partition)
        : topicNamesById.get(partition.readInt32());
      if (topic === undefined) {
        throw new KafkaProtocolError('Kafka Streams classic assignment references an unknown topic ID');
      }
      const partitionId = partition.readInt32();
      if (partitionId < 0) {
        throw new KafkaProtocolError('Kafka Streams classic host assignment has a negative partition');
      }
      return { topic, partition: partitionId };
    }) ?? [];
    return { hostInfo: { host: hostName, port }, partitions };
  }) ?? [];
}

function readJavaUtf(input: KafkaDecoder): string {
  const byteLength = input.readUInt16();
  const bytes = input.readRawBytes(byteLength);
  let result = '';
  for (let index = 0; index < bytes.length;) {
    const first = bytes[index]!;
    if ((first & 0x80) === 0) {
      result += String.fromCharCode(first);
      index += 1;
      continue;
    }
    if ((first & 0xe0) === 0xc0) {
      const second = bytes[index + 1];
      if (second === undefined || (second & 0xc0) !== 0x80) {
        throw new KafkaProtocolError('Kafka Streams classic assignment contains invalid modified UTF-8');
      }
      result += String.fromCharCode(((first & 0x1f) << 6) | (second & 0x3f));
      index += 2;
      continue;
    }
    if ((first & 0xf0) === 0xe0) {
      const second = bytes[index + 1];
      const third = bytes[index + 2];
      if (second === undefined || third === undefined ||
        (second & 0xc0) !== 0x80 || (third & 0xc0) !== 0x80) {
        throw new KafkaProtocolError('Kafka Streams classic assignment contains invalid modified UTF-8');
      }
      result += String.fromCharCode(((first & 0x0f) << 12) | ((second & 0x3f) << 6) | (third & 0x3f));
      index += 3;
      continue;
    }
    throw new KafkaProtocolError('Kafka Streams classic assignment contains invalid modified UTF-8');
  }
  return result;
}

function writeJavaUtf(output: KafkaEncoder, value: string): void {
  const bytes: number[] = [];
  for (let index = 0; index < value.length; index += 1) {
    const unit = value.charCodeAt(index);
    if (unit >= 0x0001 && unit <= 0x007f) {
      bytes.push(unit);
    } else if (unit <= 0x07ff) {
      bytes.push(0xc0 | (unit >> 6), 0x80 | (unit & 0x3f));
    } else {
      bytes.push(0xe0 | (unit >> 12), 0x80 | ((unit >> 6) & 0x3f), 0x80 | (unit & 0x3f));
    }
  }
  if (bytes.length > 0xffff) {
    throw new KafkaProtocolError('Kafka Streams classic assignment string exceeds the Java UTF limit');
  }
  output.writeInt16(bytes.length).writeRawBytes(Uint8Array.from(bytes));
}

function uuidBytes(value: string): Uint8Array {
  const compact = value.replaceAll('-', '');
  if (!/^[0-9a-f]{32}$/i.test(compact)) {
    throw new KafkaProtocolError('Kafka Streams process identity must be a UUID');
  }
  return Uint8Array.from(Buffer.from(compact, 'hex'));
}

function uuidString(bytes: Uint8Array): string {
  const compact = Buffer.from(bytes).toString('hex');
  return `${compact.slice(0, 8)}-${compact.slice(8, 12)}-${compact.slice(12, 16)}-${compact.slice(16, 20)}-${compact.slice(20)}`;
}

function parseClassicTaskId(taskId: string): { readonly subtopologyId: number; readonly partition: number } {
  const match = /^(\d+)_(-?\d+)$/.exec(taskId);
  if (match === null) {
    throw new KafkaProtocolError(`Kafka Streams classic task ID ${taskId} is invalid`);
  }
  return { subtopologyId: Number(match[1]), partition: Number(match[2]) };
}

function classicTaskKey(subtopologyId: string, partition: number): string {
  return `${subtopologyId}_${partition}`;
}

function compactClassicTaskIds(taskIds: readonly string[]): readonly { readonly subtopologyId: string; readonly partitions: readonly number[] }[] {
  const partitionsBySubtopology = new Map<string, number[]>();
  for (const taskId of taskIds) {
    const { subtopologyId, partition } = parseClassicTaskId(taskId);
    const partitions = partitionsBySubtopology.get(String(subtopologyId)) ?? [];
    partitions.push(partition);
    partitionsBySubtopology.set(String(subtopologyId), partitions);
  }
  return [...partitionsBySubtopology].map(([subtopologyId, partitions]) => ({
    subtopologyId,
    partitions: [...new Set(partitions)].sort((left, right) => left - right),
  }));
}

function groupClassicPartitions(partitions: Iterable<KafkaConsumerPartition>): readonly { readonly topic: string; readonly partitions: readonly number[] }[] {
  const grouped = new Map<string, Set<number>>();
  for (const { topic, partition } of partitions) {
    const topicPartitions = grouped.get(topic) ?? new Set<number>();
    topicPartitions.add(partition);
    grouped.set(topic, topicPartitions);
  }
  return [...grouped].sort(([left], [right]) => compareClassicStrings(left, right)).map(([topic, topicPartitions]) => ({
    topic,
    partitions: [...topicPartitions].sort((left, right) => left - right),
  }));
}

function compareClassicTasks(left: KafkaStreamsClassicTask, right: KafkaStreamsClassicTask): number {
  return compareClassicStrings(left.subtopologyId, right.subtopologyId) || left.partition - right.partition;
}

function compareClassicTaskIds(left: string, right: string): number {
  const leftTask = parseClassicTaskId(left);
  const rightTask = parseClassicTaskId(right);
  return leftTask.subtopologyId - rightTask.subtopologyId || leftTask.partition - rightTask.partition;
}

function compareClassicStrings(left: string, right: string): number {
  if (left < right) {
    return -1;
  }
  if (left > right) {
    return 1;
  }
  return 0;
}

function formatKafkaStreamsApplicationServer(endpoint: KafkaStreamsHostInfo): string {
  return endpoint.host.includes(':')
    ? `[${endpoint.host}]:${endpoint.port}`
    : `${endpoint.host}:${endpoint.port}`;
}
