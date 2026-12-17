import { KafkaProtocolError } from '../errors.js';
import { KafkaDecoder, KafkaEncoder } from './codec.js';

export const streamsGroupHeartbeatApiKey = 88;
export const streamsGroupHeartbeatMinVersion = 0;
export const streamsGroupHeartbeatMaxVersion = 1;
export const streamsGroupDescribeApiKey = 89;
export const streamsGroupDescribeMinVersion = 0;
export const streamsGroupDescribeMaxVersion = 1;
export const streamsGroupTopologyDescriptionUpdateApiKey = 93;
export const streamsGroupTopologyDescriptionUpdateMinVersion = 0;
export const streamsGroupTopologyDescriptionUpdateMaxVersion = 0;

export interface KafkaStreamsGroupKeyValue {
  readonly key: string;
  readonly value: string;
}

export interface KafkaStreamsGroupTopicInfo {
  readonly name: string;
  readonly partitions: number;
  readonly replicationFactor: number;
  readonly topicConfigs: readonly KafkaStreamsGroupKeyValue[];
}

export interface KafkaStreamsGroupTaskIds {
  readonly subtopologyId: string;
  readonly partitions: readonly number[];
}

export interface KafkaStreamsGroupTaskOffset {
  readonly subtopologyId: string;
  readonly partition: number;
  readonly offset: bigint;
}

export interface KafkaStreamsGroupEndpoint {
  readonly host: string;
  readonly port: number;
}

export interface KafkaStreamsGroupTopicPartitions {
  readonly topic: string;
  readonly partitions: readonly number[];
}

export interface KafkaStreamsGroupEndpointPartitions {
  readonly userEndpoint: KafkaStreamsGroupEndpoint;
  readonly activePartitions: readonly KafkaStreamsGroupTopicPartitions[];
  readonly standbyPartitions: readonly KafkaStreamsGroupTopicPartitions[];
}

export interface KafkaStreamsGroupCopartitionGroup {
  readonly sourceTopics: readonly number[];
  readonly sourceTopicRegex: readonly number[];
  readonly repartitionSourceTopics: readonly number[];
}

export interface KafkaStreamsGroupSubtopology {
  readonly subtopologyId: string;
  readonly sourceTopics: readonly string[];
  readonly sourceTopicRegex: readonly string[];
  readonly stateChangelogTopics: readonly KafkaStreamsGroupTopicInfo[];
  readonly repartitionSinkTopics: readonly string[];
  readonly repartitionSourceTopics: readonly KafkaStreamsGroupTopicInfo[];
  readonly copartitionGroups: readonly KafkaStreamsGroupCopartitionGroup[];
}

export interface KafkaStreamsGroupTopology {
  readonly epoch: number;
  readonly subtopologies: readonly KafkaStreamsGroupSubtopology[];
}

export interface KafkaStreamsGroupHeartbeatRequest {
  readonly groupId: string;
  readonly memberId: string;
  readonly memberEpoch: number;
  readonly endpointInformationEpoch: number;
  readonly instanceId: string | null;
  readonly rackId: string | null;
  readonly rebalanceTimeoutMs: number;
  readonly topology: KafkaStreamsGroupTopology | null;
  readonly activeTasks: readonly KafkaStreamsGroupTaskIds[] | null;
  readonly standbyTasks: readonly KafkaStreamsGroupTaskIds[] | null;
  readonly warmupTasks: readonly KafkaStreamsGroupTaskIds[] | null;
  readonly processId: string | null;
  readonly userEndpoint: KafkaStreamsGroupEndpoint | null;
  readonly clientTags: readonly KafkaStreamsGroupKeyValue[] | null;
  readonly taskOffsets: readonly KafkaStreamsGroupTaskOffset[] | null;
  readonly taskEndOffsets: readonly KafkaStreamsGroupTaskOffset[] | null;
  readonly shutdownApplication: boolean;
}

export interface KafkaStreamsGroupStatus {
  readonly statusCode: number;
  readonly statusDetail: string;
}

export interface KafkaStreamsGroupHeartbeatResponse {
  readonly throttleTimeMs: number;
  readonly errorCode: number;
  readonly errorMessage: string | null;
  readonly memberId: string;
  readonly memberEpoch: number;
  readonly heartbeatIntervalMs: number;
  readonly acceptableRecoveryLagLegacy?: number;
  readonly taskOffsetIntervalMs: number;
  readonly acceptableRecoveryLag?: bigint;
  readonly status: readonly KafkaStreamsGroupStatus[] | null;
  readonly activeTasks: readonly KafkaStreamsGroupTaskIds[] | null;
  readonly standbyTasks: readonly KafkaStreamsGroupTaskIds[] | null;
  readonly warmupTasks: readonly KafkaStreamsGroupTaskIds[] | null;
  readonly topologyDescriptionRequired?: boolean;
  readonly endpointInformationEpoch: number;
  readonly partitionsByUserEndpoint: readonly KafkaStreamsGroupEndpointPartitions[] | null;
}

export interface KafkaStreamsGroupHeartbeatError {
  readonly throttleTimeMs?: number;
  readonly errorCode: number;
  readonly errorMessage?: string | null;
  readonly memberId?: string;
  readonly memberEpoch?: number;
  readonly heartbeatIntervalMs?: number;
  readonly acceptableRecoveryLagLegacy?: number;
  readonly taskOffsetIntervalMs?: number;
  readonly acceptableRecoveryLag?: bigint;
  readonly status?: readonly KafkaStreamsGroupStatus[] | null;
  readonly activeTasks?: readonly KafkaStreamsGroupTaskIds[] | null;
  readonly standbyTasks?: readonly KafkaStreamsGroupTaskIds[] | null;
  readonly warmupTasks?: readonly KafkaStreamsGroupTaskIds[] | null;
  readonly topologyDescriptionRequired?: boolean;
  readonly endpointInformationEpoch?: number;
  readonly partitionsByUserEndpoint?: readonly KafkaStreamsGroupEndpointPartitions[] | null;
}

export interface KafkaStreamsGroupDescribeSubtopology {
  readonly subtopologyId: string;
  readonly sourceTopics: readonly string[];
  readonly repartitionSinkTopics: readonly string[];
  readonly stateChangelogTopics: readonly KafkaStreamsGroupTopicInfo[];
  readonly repartitionSourceTopics: readonly KafkaStreamsGroupTopicInfo[];
}

export interface KafkaStreamsGroupDescribeTopology {
  readonly epoch: number;
  readonly subtopologies: readonly KafkaStreamsGroupDescribeSubtopology[] | null;
}

export interface KafkaStreamsGroupAssignment {
  readonly activeTasks: readonly KafkaStreamsGroupTaskIds[];
  readonly standbyTasks: readonly KafkaStreamsGroupTaskIds[];
  readonly warmupTasks: readonly KafkaStreamsGroupTaskIds[];
}

export interface KafkaStreamsGroupDescribeMember {
  readonly memberId: string;
  readonly memberEpoch: number;
  readonly instanceId: string | null;
  readonly rackId: string | null;
  readonly clientId: string;
  readonly clientHost: string;
  readonly topologyEpoch: number;
  readonly processId: string;
  readonly userEndpoint: KafkaStreamsGroupEndpoint | null;
  readonly clientTags: readonly KafkaStreamsGroupKeyValue[];
  readonly taskOffsets: readonly KafkaStreamsGroupTaskOffset[];
  readonly taskEndOffsets: readonly KafkaStreamsGroupTaskOffset[];
  readonly assignment: KafkaStreamsGroupAssignment;
  readonly targetAssignment: KafkaStreamsGroupAssignment;
  readonly isClassic: boolean;
}

export interface KafkaStreamsGroupTopologyDescriptionNode {
  readonly name: string;
  readonly nodeType: number;
  readonly sourceTopics: readonly string[];
  readonly sinkTopic: string | null;
  readonly stores: readonly string[];
  readonly successors: readonly string[];
}

export interface KafkaStreamsGroupTopologyDescriptionSubtopology {
  readonly subtopologyId: string;
  readonly nodes: readonly KafkaStreamsGroupTopologyDescriptionNode[];
}

export interface KafkaStreamsGroupTopologyDescriptionGlobalStore {
  readonly source: KafkaStreamsGroupTopologyDescriptionNode;
  readonly processor: KafkaStreamsGroupTopologyDescriptionNode;
}

export interface KafkaStreamsGroupTopologyDescription {
  readonly subtopologies: readonly KafkaStreamsGroupTopologyDescriptionSubtopology[];
  readonly globalStores: readonly KafkaStreamsGroupTopologyDescriptionGlobalStore[];
}

export interface KafkaStreamsGroupDescribedGroup {
  readonly errorCode: number;
  readonly errorMessage: string | null;
  readonly groupId: string;
  readonly groupState: string;
  readonly groupEpoch: number;
  readonly assignmentEpoch: number;
  readonly topology: KafkaStreamsGroupDescribeTopology | null;
  readonly members: readonly KafkaStreamsGroupDescribeMember[];
  readonly authorizedOperations: number;
  readonly topologyDescription?: KafkaStreamsGroupTopologyDescription | null;
  readonly topologyDescriptionStatus?: number;
  readonly assignorName?: string | null;
}

export interface KafkaStreamsGroupDescribeRequest {
  readonly groupIds: readonly string[];
  readonly includeAuthorizedOperations: boolean;
  readonly includeTopologyDescription?: boolean;
}

export interface KafkaStreamsGroupDescribeResponse {
  readonly throttleTimeMs: number;
  readonly groups: readonly KafkaStreamsGroupDescribedGroup[];
}

export interface KafkaStreamsGroupTopologyDescriptionUpdateRequest {
  readonly groupId: string;
  readonly memberId: string;
  readonly topologyEpoch: number;
  readonly topologyDescription: KafkaStreamsGroupTopologyDescription;
}

export interface KafkaStreamsGroupTopologyDescriptionUpdateResponse {
  readonly throttleTimeMs: number;
  readonly errorCode: number;
  readonly errorMessage: string | null;
}

function assertVersion(version: number, maximum: number, name: string): void {
  if (!Number.isSafeInteger(version) || version < 0 || version > maximum) {
    throw new KafkaProtocolError(`${name} API version ${version} is not supported`);
  }
}

function writeKeyValue(value: KafkaStreamsGroupKeyValue, output: KafkaEncoder): void {
  output.writeCompactString(value.key)
    .writeCompactString(value.value)
    .writeTaggedFields();
}

function readKeyValue(input: KafkaDecoder): KafkaStreamsGroupKeyValue {
  const value = { key: input.readCompactString(), value: input.readCompactString() };
  input.readTaggedFields();
  return value;
}

function writeTopicInfo(value: KafkaStreamsGroupTopicInfo, output: KafkaEncoder): void {
  output.writeCompactString(value.name)
    .writeInt32(value.partitions)
    .writeInt16(value.replicationFactor)
    .writeCompactArray(value.topicConfigs, writeKeyValue)
    .writeTaggedFields();
}

function readTopicInfo(input: KafkaDecoder): KafkaStreamsGroupTopicInfo {
  const value = {
    name: input.readCompactString(),
    partitions: input.readInt32(),
    replicationFactor: input.readInt16(),
    topicConfigs: input.readCompactArray(readKeyValue),
  };
  input.readTaggedFields();
  return value;
}

function writeTaskIds(value: KafkaStreamsGroupTaskIds, output: KafkaEncoder): void {
  output.writeCompactString(value.subtopologyId)
    .writeCompactArray(value.partitions, (partition, encoder) => encoder.writeInt32(partition))
    .writeTaggedFields();
}

function readTaskIds(input: KafkaDecoder): KafkaStreamsGroupTaskIds {
  const value = {
    subtopologyId: input.readCompactString(),
    partitions: input.readCompactArray((partition) => partition.readInt32()),
  };
  input.readTaggedFields();
  return value;
}

function writeTaskOffset(value: KafkaStreamsGroupTaskOffset, output: KafkaEncoder): void {
  output.writeCompactString(value.subtopologyId)
    .writeInt32(value.partition)
    .writeInt64(value.offset)
    .writeTaggedFields();
}

function readTaskOffset(input: KafkaDecoder): KafkaStreamsGroupTaskOffset {
  const value = {
    subtopologyId: input.readCompactString(),
    partition: input.readInt32(),
    offset: input.readInt64(),
  };
  input.readTaggedFields();
  return value;
}

function writeEndpoint(value: KafkaStreamsGroupEndpoint, output: KafkaEncoder): void {
  output.writeCompactString(value.host)
    .writeUInt16(value.port)
    .writeTaggedFields();
}

function readEndpoint(input: KafkaDecoder): KafkaStreamsGroupEndpoint {
  const value = { host: input.readCompactString(), port: input.readUInt16() };
  input.readTaggedFields();
  return value;
}

function writeNullableEndpoint(value: KafkaStreamsGroupEndpoint | null, output: KafkaEncoder): void {
  if (value === null) {
    output.writeInt8(-1);
  } else {
    output.writeInt8(1);
    writeEndpoint(value, output);
  }
}

function readNullableEndpoint(input: KafkaDecoder): KafkaStreamsGroupEndpoint | null {
  const present = input.readInt8();
  if (present === -1) {
    return null;
  }
  if (present !== 1) {
    throw new KafkaProtocolError('Streams group endpoint has an invalid presence value');
  }
  return readEndpoint(input);
}

function writeTopicPartitions(value: KafkaStreamsGroupTopicPartitions, output: KafkaEncoder): void {
  output.writeCompactString(value.topic)
    .writeCompactArray(value.partitions, (partition, encoder) => encoder.writeInt32(partition))
    .writeTaggedFields();
}

function readTopicPartitions(input: KafkaDecoder): KafkaStreamsGroupTopicPartitions {
  const value = {
    topic: input.readCompactString(),
    partitions: input.readCompactArray((partition) => partition.readInt32()),
  };
  input.readTaggedFields();
  return value;
}

function writeEndpointPartitions(value: KafkaStreamsGroupEndpointPartitions, output: KafkaEncoder): void {
  writeEndpoint(value.userEndpoint, output);
  output.writeCompactArray(value.activePartitions, writeTopicPartitions)
    .writeCompactArray(value.standbyPartitions, writeTopicPartitions)
    .writeTaggedFields();
}

function readEndpointPartitions(input: KafkaDecoder): KafkaStreamsGroupEndpointPartitions {
  const value = {
    userEndpoint: readEndpoint(input),
    activePartitions: input.readCompactArray(readTopicPartitions),
    standbyPartitions: input.readCompactArray(readTopicPartitions),
  };
  input.readTaggedFields();
  return value;
}

function writeCopartitionGroup(value: KafkaStreamsGroupCopartitionGroup, output: KafkaEncoder): void {
  output.writeCompactArray(value.sourceTopics, (index, encoder) => encoder.writeInt16(index))
    .writeCompactArray(value.sourceTopicRegex, (index, encoder) => encoder.writeInt16(index))
    .writeCompactArray(value.repartitionSourceTopics, (index, encoder) => encoder.writeInt16(index))
    .writeTaggedFields();
}

function readCopartitionGroup(input: KafkaDecoder): KafkaStreamsGroupCopartitionGroup {
  const value = {
    sourceTopics: input.readCompactArray((index) => index.readInt16()),
    sourceTopicRegex: input.readCompactArray((index) => index.readInt16()),
    repartitionSourceTopics: input.readCompactArray((index) => index.readInt16()),
  };
  input.readTaggedFields();
  return value;
}

function writeSubtopology(value: KafkaStreamsGroupSubtopology, output: KafkaEncoder): void {
  output.writeCompactString(value.subtopologyId)
    .writeCompactArray(value.sourceTopics, (topic, encoder) => encoder.writeCompactString(topic))
    .writeCompactArray(value.sourceTopicRegex, (topic, encoder) => encoder.writeCompactString(topic))
    .writeCompactArray(value.stateChangelogTopics, writeTopicInfo)
    .writeCompactArray(value.repartitionSinkTopics, (topic, encoder) => encoder.writeCompactString(topic))
    .writeCompactArray(value.repartitionSourceTopics, writeTopicInfo)
    .writeCompactArray(value.copartitionGroups, writeCopartitionGroup)
    .writeTaggedFields();
}

function readSubtopology(input: KafkaDecoder): KafkaStreamsGroupSubtopology {
  const value = {
    subtopologyId: input.readCompactString(),
    sourceTopics: input.readCompactArray((topic) => topic.readCompactString()),
    sourceTopicRegex: input.readCompactArray((topic) => topic.readCompactString()),
    stateChangelogTopics: input.readCompactArray(readTopicInfo),
    repartitionSinkTopics: input.readCompactArray((topic) => topic.readCompactString()),
    repartitionSourceTopics: input.readCompactArray(readTopicInfo),
    copartitionGroups: input.readCompactArray(readCopartitionGroup),
  };
  input.readTaggedFields();
  return value;
}

function writeTopology(value: KafkaStreamsGroupTopology, output: KafkaEncoder): void {
  output.writeInt32(value.epoch)
    .writeCompactArray(value.subtopologies, writeSubtopology)
    .writeTaggedFields();
}

function readTopology(input: KafkaDecoder): KafkaStreamsGroupTopology {
  const value = {
    epoch: input.readInt32(),
    subtopologies: input.readCompactArray(readSubtopology),
  };
  input.readTaggedFields();
  return value;
}

function writeNullableTopology(value: KafkaStreamsGroupTopology | null, output: KafkaEncoder): void {
  if (value === null) {
    output.writeInt8(-1);
  } else {
    output.writeInt8(1);
    writeTopology(value, output);
  }
}

function readNullableTopology(input: KafkaDecoder): KafkaStreamsGroupTopology | null {
  const present = input.readInt8();
  if (present === -1) {
    return null;
  }
  if (present !== 1) {
    throw new KafkaProtocolError('Streams group topology has an invalid presence value');
  }
  return readTopology(input);
}

function writeDescribeSubtopology(value: KafkaStreamsGroupDescribeSubtopology, output: KafkaEncoder): void {
  output.writeCompactString(value.subtopologyId)
    .writeCompactArray(value.sourceTopics, (topic, encoder) => encoder.writeCompactString(topic))
    .writeCompactArray(value.repartitionSinkTopics, (topic, encoder) => encoder.writeCompactString(topic))
    .writeCompactArray(value.stateChangelogTopics, writeTopicInfo)
    .writeCompactArray(value.repartitionSourceTopics, writeTopicInfo)
    .writeTaggedFields();
}

function readDescribeSubtopology(input: KafkaDecoder): KafkaStreamsGroupDescribeSubtopology {
  const value = {
    subtopologyId: input.readCompactString(),
    sourceTopics: input.readCompactArray((topic) => topic.readCompactString()),
    repartitionSinkTopics: input.readCompactArray((topic) => topic.readCompactString()),
    stateChangelogTopics: input.readCompactArray(readTopicInfo),
    repartitionSourceTopics: input.readCompactArray(readTopicInfo),
  };
  input.readTaggedFields();
  return value;
}

function writeNullableDescribeTopology(value: KafkaStreamsGroupDescribeTopology | null, output: KafkaEncoder): void {
  if (value === null) {
    output.writeInt8(-1);
  } else {
    output.writeInt8(1)
      .writeInt32(value.epoch)
      .writeCompactNullableArray(value.subtopologies, writeDescribeSubtopology)
      .writeTaggedFields();
  }
}

function readNullableDescribeTopology(input: KafkaDecoder): KafkaStreamsGroupDescribeTopology | null {
  const present = input.readInt8();
  if (present === -1) {
    return null;
  }
  if (present !== 1) {
    throw new KafkaProtocolError('Streams group describe topology has an invalid presence value');
  }
  const value = {
    epoch: input.readInt32(),
    subtopologies: input.readCompactArray(readDescribeSubtopology, true),
  };
  input.readTaggedFields();
  return value;
}

function writeAssignment(value: KafkaStreamsGroupAssignment, output: KafkaEncoder): void {
  output.writeCompactArray(value.activeTasks, writeTaskIds)
    .writeCompactArray(value.standbyTasks, writeTaskIds)
    .writeCompactArray(value.warmupTasks, writeTaskIds)
    .writeTaggedFields();
}

function readAssignment(input: KafkaDecoder): KafkaStreamsGroupAssignment {
  const value = {
    activeTasks: input.readCompactArray(readTaskIds),
    standbyTasks: input.readCompactArray(readTaskIds),
    warmupTasks: input.readCompactArray(readTaskIds),
  };
  input.readTaggedFields();
  return value;
}

function writeDescribeMember(value: KafkaStreamsGroupDescribeMember, output: KafkaEncoder): void {
  output.writeCompactString(value.memberId)
    .writeInt32(value.memberEpoch)
    .writeCompactNullableString(value.instanceId)
    .writeCompactNullableString(value.rackId)
    .writeCompactString(value.clientId)
    .writeCompactString(value.clientHost)
    .writeInt32(value.topologyEpoch)
    .writeCompactString(value.processId);
  writeNullableEndpoint(value.userEndpoint, output);
  output.writeCompactArray(value.clientTags, writeKeyValue)
    .writeCompactArray(value.taskOffsets, writeTaskOffset)
    .writeCompactArray(value.taskEndOffsets, writeTaskOffset);
  writeAssignment(value.assignment, output);
  writeAssignment(value.targetAssignment, output);
  output.writeBoolean(value.isClassic)
    .writeTaggedFields();
}

function readDescribeMember(input: KafkaDecoder): KafkaStreamsGroupDescribeMember {
  const memberId = input.readCompactString();
  const memberEpoch = input.readInt32();
  const instanceId = input.readCompactNullableString();
  const rackId = input.readCompactNullableString();
  const clientId = input.readCompactString();
  const clientHost = input.readCompactString();
  const topologyEpoch = input.readInt32();
  const processId = input.readCompactString();
  const userEndpoint = readNullableEndpoint(input);
  const clientTags = input.readCompactArray(readKeyValue);
  const taskOffsets = input.readCompactArray(readTaskOffset);
  const taskEndOffsets = input.readCompactArray(readTaskOffset);
  const assignment = readAssignment(input);
  const targetAssignment = readAssignment(input);
  const isClassic = input.readBoolean();
  input.readTaggedFields();
  return {
    memberId,
    memberEpoch,
    instanceId,
    rackId,
    clientId,
    clientHost,
    topologyEpoch,
    processId,
    userEndpoint,
    clientTags,
    taskOffsets,
    taskEndOffsets,
    assignment,
    targetAssignment,
    isClassic,
  };
}

function writeTopologyDescriptionNode(
  value: KafkaStreamsGroupTopologyDescriptionNode,
  output: KafkaEncoder,
): void {
  output.writeCompactString(value.name)
    .writeInt8(value.nodeType)
    .writeCompactArray(value.sourceTopics, (topic, encoder) => encoder.writeCompactString(topic))
    .writeCompactNullableString(value.sinkTopic)
    .writeCompactArray(value.stores, (store, encoder) => encoder.writeCompactString(store))
    .writeCompactArray(value.successors, (successor, encoder) => encoder.writeCompactString(successor))
    .writeTaggedFields();
}

function readTopologyDescriptionNode(input: KafkaDecoder): KafkaStreamsGroupTopologyDescriptionNode {
  const value = {
    name: input.readCompactString(),
    nodeType: input.readInt8(),
    sourceTopics: input.readCompactArray((topic) => topic.readCompactString()),
    sinkTopic: input.readCompactNullableString(),
    stores: input.readCompactArray((store) => store.readCompactString()),
    successors: input.readCompactArray((successor) => successor.readCompactString()),
  };
  input.readTaggedFields();
  return value;
}

function writeTopologyDescriptionSubtopology(
  value: KafkaStreamsGroupTopologyDescriptionSubtopology,
  output: KafkaEncoder,
): void {
  output.writeCompactString(value.subtopologyId)
    .writeCompactArray(value.nodes, writeTopologyDescriptionNode)
    .writeTaggedFields();
}

function readTopologyDescriptionSubtopology(
  input: KafkaDecoder,
): KafkaStreamsGroupTopologyDescriptionSubtopology {
  const value = {
    subtopologyId: input.readCompactString(),
    nodes: input.readCompactArray(readTopologyDescriptionNode),
  };
  input.readTaggedFields();
  return value;
}

function writeTopologyDescriptionGlobalStore(
  value: KafkaStreamsGroupTopologyDescriptionGlobalStore,
  output: KafkaEncoder,
): void {
  writeTopologyDescriptionNode(value.source, output);
  writeTopologyDescriptionNode(value.processor, output);
  output.writeTaggedFields();
}

function readTopologyDescriptionGlobalStore(
  input: KafkaDecoder,
): KafkaStreamsGroupTopologyDescriptionGlobalStore {
  const value = {
    source: readTopologyDescriptionNode(input),
    processor: readTopologyDescriptionNode(input),
  };
  input.readTaggedFields();
  return value;
}

function writeTopologyDescription(value: KafkaStreamsGroupTopologyDescription, output: KafkaEncoder): void {
  output.writeCompactArray(value.subtopologies, writeTopologyDescriptionSubtopology)
    .writeCompactArray(value.globalStores, writeTopologyDescriptionGlobalStore)
    .writeTaggedFields();
}

function readTopologyDescription(input: KafkaDecoder): KafkaStreamsGroupTopologyDescription {
  const value = {
    subtopologies: input.readCompactArray(readTopologyDescriptionSubtopology),
    globalStores: input.readCompactArray(readTopologyDescriptionGlobalStore),
  };
  input.readTaggedFields();
  return value;
}

function writeNullableTopologyDescription(
  value: KafkaStreamsGroupTopologyDescription | null,
  output: KafkaEncoder,
): void {
  if (value === null) {
    output.writeInt8(-1);
  } else {
    output.writeInt8(1);
    writeTopologyDescription(value, output);
  }
}

function readNullableTopologyDescription(input: KafkaDecoder): KafkaStreamsGroupTopologyDescription | null {
  const present = input.readInt8();
  if (present === -1) {
    return null;
  }
  if (present !== 1) {
    throw new KafkaProtocolError('Streams group topology description has an invalid presence value');
  }
  return readTopologyDescription(input);
}

function writeNullableTaskIds(
  value: readonly KafkaStreamsGroupTaskIds[] | null,
  output: KafkaEncoder,
): void {
  output.writeCompactNullableArray(value, writeTaskIds);
}

function readNullableTaskIds(input: KafkaDecoder): readonly KafkaStreamsGroupTaskIds[] | null {
  return input.readCompactArray(readTaskIds, true);
}

export function encodeStreamsGroupHeartbeatRequest(
  apiVersion: number,
  request: KafkaStreamsGroupHeartbeatRequest,
): Uint8Array {
  assertVersion(apiVersion, streamsGroupHeartbeatMaxVersion, 'StreamsGroupHeartbeat');
  const encoder = new KafkaEncoder()
    .writeCompactString(request.groupId)
    .writeCompactString(request.memberId)
    .writeInt32(request.memberEpoch)
    .writeInt32(request.endpointInformationEpoch)
    .writeCompactNullableString(request.instanceId)
    .writeCompactNullableString(request.rackId)
    .writeInt32(request.rebalanceTimeoutMs);
  writeNullableTopology(request.topology, encoder);
  writeNullableTaskIds(request.activeTasks, encoder);
  writeNullableTaskIds(request.standbyTasks, encoder);
  writeNullableTaskIds(request.warmupTasks, encoder);
  encoder.writeCompactNullableString(request.processId);
  writeNullableEndpoint(request.userEndpoint, encoder);
  encoder.writeCompactNullableArray(request.clientTags, writeKeyValue)
    .writeCompactNullableArray(request.taskOffsets, writeTaskOffset)
    .writeCompactNullableArray(request.taskEndOffsets, writeTaskOffset)
    .writeBoolean(request.shutdownApplication)
    .writeTaggedFields();
  return encoder.toUint8Array();
}

export function decodeStreamsGroupHeartbeatRequest(
  apiVersion: number,
  body: Uint8Array,
): KafkaStreamsGroupHeartbeatRequest {
  assertVersion(apiVersion, streamsGroupHeartbeatMaxVersion, 'StreamsGroupHeartbeat');
  const decoder = new KafkaDecoder(body);
  const request = {
    groupId: decoder.readCompactString(),
    memberId: decoder.readCompactString(),
    memberEpoch: decoder.readInt32(),
    endpointInformationEpoch: decoder.readInt32(),
    instanceId: decoder.readCompactNullableString(),
    rackId: decoder.readCompactNullableString(),
    rebalanceTimeoutMs: decoder.readInt32(),
    topology: readNullableTopology(decoder),
    activeTasks: readNullableTaskIds(decoder),
    standbyTasks: readNullableTaskIds(decoder),
    warmupTasks: readNullableTaskIds(decoder),
    processId: decoder.readCompactNullableString(),
    userEndpoint: readNullableEndpoint(decoder),
    clientTags: decoder.readCompactArray(readKeyValue, true),
    taskOffsets: decoder.readCompactArray(readTaskOffset, true),
    taskEndOffsets: decoder.readCompactArray(readTaskOffset, true),
    shutdownApplication: decoder.readBoolean(),
  };
  decoder.readTaggedFields();
  decoder.expectEnd(`StreamsGroupHeartbeat v${apiVersion} request`);
  if (!request.groupId || !request.memberId || request.rebalanceTimeoutMs < -1) {
    throw new KafkaProtocolError('StreamsGroupHeartbeat request contains an invalid group, member, or timeout');
  }
  return request;
}

export function encodeStreamsGroupHeartbeatResponse(
  apiVersion: number,
  response: KafkaStreamsGroupHeartbeatResponse,
): Uint8Array {
  assertVersion(apiVersion, streamsGroupHeartbeatMaxVersion, 'StreamsGroupHeartbeat');
  const encoder = new KafkaEncoder()
    .writeInt32(response.throttleTimeMs)
    .writeInt16(response.errorCode)
    .writeCompactNullableString(response.errorMessage)
    .writeCompactString(response.memberId)
    .writeInt32(response.memberEpoch)
    .writeInt32(response.heartbeatIntervalMs);
  if (apiVersion === 0) {
    if (response.acceptableRecoveryLagLegacy === undefined) {
      throw new KafkaProtocolError('StreamsGroupHeartbeat v0 requires acceptableRecoveryLagLegacy');
    }
    encoder.writeInt32(response.acceptableRecoveryLagLegacy);
  }
  encoder.writeInt32(response.taskOffsetIntervalMs);
  if (apiVersion >= 1) {
    if (response.acceptableRecoveryLag === undefined) {
      throw new KafkaProtocolError('StreamsGroupHeartbeat v1 requires acceptableRecoveryLag');
    }
    encoder.writeInt64(response.acceptableRecoveryLag);
  }
  encoder.writeCompactNullableArray(response.status, (status, output) => {
    output.writeInt8(status.statusCode)
      .writeCompactString(status.statusDetail)
      .writeTaggedFields();
  });
  writeNullableTaskIds(response.activeTasks, encoder);
  writeNullableTaskIds(response.standbyTasks, encoder);
  writeNullableTaskIds(response.warmupTasks, encoder);
  if (apiVersion >= 1) {
    encoder.writeBoolean(response.topologyDescriptionRequired ?? false);
  }
  encoder.writeInt32(response.endpointInformationEpoch)
    .writeCompactNullableArray(response.partitionsByUserEndpoint, writeEndpointPartitions)
    .writeTaggedFields();
  return encoder.toUint8Array();
}

export function decodeStreamsGroupHeartbeatResponse(
  apiVersion: number,
  body: Uint8Array,
): KafkaStreamsGroupHeartbeatResponse {
  assertVersion(apiVersion, streamsGroupHeartbeatMaxVersion, 'StreamsGroupHeartbeat');
  const decoder = new KafkaDecoder(body);
  const throttleTimeMs = decoder.readInt32();
  const errorCode = decoder.readInt16();
  const errorMessage = decoder.readCompactNullableString();
  const memberId = decoder.readCompactString();
  const memberEpoch = decoder.readInt32();
  const heartbeatIntervalMs = decoder.readInt32();
  const acceptableRecoveryLagLegacy = apiVersion === 0 ? decoder.readInt32() : undefined;
  const taskOffsetIntervalMs = decoder.readInt32();
  const acceptableRecoveryLag = apiVersion >= 1 ? decoder.readInt64() : undefined;
  const status = decoder.readCompactArray((input) => {
    const value = { statusCode: input.readInt8(), statusDetail: input.readCompactString() };
    input.readTaggedFields();
    return value;
  }, true);
  const activeTasks = readNullableTaskIds(decoder);
  const standbyTasks = readNullableTaskIds(decoder);
  const warmupTasks = readNullableTaskIds(decoder);
  const topologyDescriptionRequired = apiVersion >= 1 ? decoder.readBoolean() : undefined;
  const endpointInformationEpoch = decoder.readInt32();
  const partitionsByUserEndpoint = decoder.readCompactArray(readEndpointPartitions, true);
  decoder.readTaggedFields();
  decoder.expectEnd(`StreamsGroupHeartbeat v${apiVersion} response`);
  if (throttleTimeMs < 0 || heartbeatIntervalMs < 0 || taskOffsetIntervalMs < 0) {
    throw new KafkaProtocolError('StreamsGroupHeartbeat response contains a negative time value');
  }
  return {
    throttleTimeMs,
    errorCode,
    errorMessage,
    memberId,
    memberEpoch,
    heartbeatIntervalMs,
    ...(acceptableRecoveryLagLegacy === undefined ? {} : { acceptableRecoveryLagLegacy }),
    taskOffsetIntervalMs,
    ...(acceptableRecoveryLag === undefined ? {} : { acceptableRecoveryLag }),
    status,
    activeTasks,
    standbyTasks,
    warmupTasks,
    ...(topologyDescriptionRequired === undefined ? {} : { topologyDescriptionRequired }),
    endpointInformationEpoch,
    partitionsByUserEndpoint,
  };
}

export function encodeStreamsGroupDescribeRequest(
  apiVersion: number,
  request: KafkaStreamsGroupDescribeRequest,
): Uint8Array {
  assertVersion(apiVersion, streamsGroupDescribeMaxVersion, 'StreamsGroupDescribe');
  const encoder = new KafkaEncoder()
    .writeCompactArray(request.groupIds, (groupId, output) => output.writeCompactString(groupId))
    .writeBoolean(request.includeAuthorizedOperations);
  if (apiVersion >= 1) {
    encoder.writeBoolean(request.includeTopologyDescription ?? false);
  }
  return encoder.writeTaggedFields().toUint8Array();
}

export function decodeStreamsGroupDescribeRequest(
  apiVersion: number,
  body: Uint8Array,
): KafkaStreamsGroupDescribeRequest {
  assertVersion(apiVersion, streamsGroupDescribeMaxVersion, 'StreamsGroupDescribe');
  const decoder = new KafkaDecoder(body);
  const groupIds = decoder.readCompactArray((groupId) => groupId.readCompactString());
  const includeAuthorizedOperations = decoder.readBoolean();
  const includeTopologyDescription = apiVersion >= 1 ? decoder.readBoolean() : undefined;
  decoder.readTaggedFields();
  decoder.expectEnd(`StreamsGroupDescribe v${apiVersion} request`);
  if (groupIds.some((groupId) => groupId.length === 0)) {
    throw new KafkaProtocolError('StreamsGroupDescribe request contains an empty group ID');
  }
  return {
    groupIds,
    includeAuthorizedOperations,
    ...(includeTopologyDescription === undefined ? {} : { includeTopologyDescription }),
  };
}

export function encodeStreamsGroupDescribeResponse(
  apiVersion: number,
  response: KafkaStreamsGroupDescribeResponse,
): Uint8Array {
  assertVersion(apiVersion, streamsGroupDescribeMaxVersion, 'StreamsGroupDescribe');
  const encoder = new KafkaEncoder()
    .writeInt32(response.throttleTimeMs)
    .writeCompactArray(response.groups, (group, output) => {
      output.writeInt16(group.errorCode)
        .writeCompactNullableString(group.errorMessage)
        .writeCompactString(group.groupId)
        .writeCompactString(group.groupState)
        .writeInt32(group.groupEpoch)
        .writeInt32(group.assignmentEpoch);
      writeNullableDescribeTopology(group.topology, output);
      output.writeCompactArray(group.members, writeDescribeMember)
        .writeInt32(group.authorizedOperations);
      if (apiVersion >= 1) {
        if (group.topologyDescriptionStatus === undefined || group.assignorName === undefined) {
          throw new KafkaProtocolError('StreamsGroupDescribe v1 requires topology description status and assignor name');
        }
        writeNullableTopologyDescription(group.topologyDescription ?? null, output);
        output.writeInt8(group.topologyDescriptionStatus)
          .writeCompactNullableString(group.assignorName);
      }
      output.writeTaggedFields();
    })
    .writeTaggedFields();
  return encoder.toUint8Array();
}

export function decodeStreamsGroupDescribeResponse(
  apiVersion: number,
  body: Uint8Array,
): KafkaStreamsGroupDescribeResponse {
  assertVersion(apiVersion, streamsGroupDescribeMaxVersion, 'StreamsGroupDescribe');
  const decoder = new KafkaDecoder(body);
  const throttleTimeMs = decoder.readInt32();
  const groups = decoder.readCompactArray((input) => {
    const errorCode = input.readInt16();
    const errorMessage = input.readCompactNullableString();
    const groupId = input.readCompactString();
    const groupState = input.readCompactString();
    const groupEpoch = input.readInt32();
    const assignmentEpoch = input.readInt32();
    const topology = readNullableDescribeTopology(input);
    const members = input.readCompactArray(readDescribeMember);
    const authorizedOperations = input.readInt32();
    const topologyDescription = apiVersion >= 1 ? readNullableTopologyDescription(input) : undefined;
    const topologyDescriptionStatus = apiVersion >= 1 ? input.readInt8() : undefined;
    const assignorName = apiVersion >= 1 ? input.readCompactNullableString() : undefined;
    input.readTaggedFields();
    return {
      errorCode,
      errorMessage,
      groupId,
      groupState,
      groupEpoch,
      assignmentEpoch,
      topology,
      members,
      authorizedOperations,
      ...(topologyDescription === undefined ? {} : { topologyDescription }),
      ...(topologyDescriptionStatus === undefined ? {} : { topologyDescriptionStatus }),
      ...(assignorName === undefined ? {} : { assignorName }),
    };
  });
  decoder.readTaggedFields();
  decoder.expectEnd(`StreamsGroupDescribe v${apiVersion} response`);
  if (throttleTimeMs < 0) {
    throw new KafkaProtocolError('StreamsGroupDescribe response has a negative throttle time');
  }
  return { throttleTimeMs, groups };
}

export function encodeStreamsGroupTopologyDescriptionUpdateRequest(
  apiVersion: number,
  request: KafkaStreamsGroupTopologyDescriptionUpdateRequest,
): Uint8Array {
  assertVersion(apiVersion, streamsGroupTopologyDescriptionUpdateMaxVersion, 'StreamsGroupTopologyDescriptionUpdate');
  const encoder = new KafkaEncoder()
    .writeCompactString(request.groupId)
    .writeCompactString(request.memberId)
    .writeInt32(request.topologyEpoch);
  writeTopologyDescription(request.topologyDescription, encoder);
  return encoder.writeTaggedFields().toUint8Array();
}

export function decodeStreamsGroupTopologyDescriptionUpdateRequest(
  apiVersion: number,
  body: Uint8Array,
): KafkaStreamsGroupTopologyDescriptionUpdateRequest {
  assertVersion(apiVersion, streamsGroupTopologyDescriptionUpdateMaxVersion, 'StreamsGroupTopologyDescriptionUpdate');
  const decoder = new KafkaDecoder(body);
  const groupId = decoder.readCompactString();
  const memberId = decoder.readCompactString();
  const topologyEpoch = decoder.readInt32();
  const topologyDescription = readTopologyDescription(decoder);
  decoder.readTaggedFields();
  decoder.expectEnd(`StreamsGroupTopologyDescriptionUpdate v${apiVersion} request`);
  if (!groupId || !memberId || topologyEpoch < 0) {
    throw new KafkaProtocolError('StreamsGroupTopologyDescriptionUpdate request has invalid group, member, or epoch');
  }
  return { groupId, memberId, topologyEpoch, topologyDescription };
}

export function encodeStreamsGroupTopologyDescriptionUpdateResponse(
  apiVersion: number,
  response: KafkaStreamsGroupTopologyDescriptionUpdateResponse,
): Uint8Array {
  assertVersion(apiVersion, streamsGroupTopologyDescriptionUpdateMaxVersion, 'StreamsGroupTopologyDescriptionUpdate');
  return new KafkaEncoder()
    .writeInt32(response.throttleTimeMs)
    .writeInt16(response.errorCode)
    .writeCompactNullableString(response.errorMessage)
    .writeTaggedFields()
    .toUint8Array();
}

export function decodeStreamsGroupTopologyDescriptionUpdateResponse(
  apiVersion: number,
  body: Uint8Array,
): KafkaStreamsGroupTopologyDescriptionUpdateResponse {
  assertVersion(apiVersion, streamsGroupTopologyDescriptionUpdateMaxVersion, 'StreamsGroupTopologyDescriptionUpdate');
  const decoder = new KafkaDecoder(body);
  const response = {
    throttleTimeMs: decoder.readInt32(),
    errorCode: decoder.readInt16(),
    errorMessage: decoder.readCompactNullableString(),
  };
  decoder.readTaggedFields();
  decoder.expectEnd(`StreamsGroupTopologyDescriptionUpdate v${apiVersion} response`);
  if (response.throttleTimeMs < 0) {
    throw new KafkaProtocolError('StreamsGroupTopologyDescriptionUpdate response has a negative throttle time');
  }
  return response;
}
