import { KafkaProtocolError } from '../errors.js';

interface OffsetCommitResponseTopic {
  readonly name?: string | null;
  readonly topicId?: string;
  readonly partitions: readonly { readonly partitionIndex: number; readonly errorCode: number }[];
}

export function validateOffsetCommitResponse(
  operation: 'OffsetCommit' | 'TxnOffsetCommit',
  requested: ReadonlyMap<string, readonly { readonly partitionIndex: number }[]>,
  topics: readonly OffsetCommitResponseTopic[],
  topicNamesById: ReadonlyMap<string, string>,
): void {
  const remainingByTopic = new Map([...requested].map(([topic, partitions]) =>
    [topic, new Set(partitions.map(({ partitionIndex }) => partitionIndex))] as const));
  const returnedTopics = new Set<string>();
  for (const topic of topics) {
    const topicName = topic.topicId === undefined ? topic.name : topicNamesById.get(topic.topicId);
    if (topicName === undefined || topicName === null) {
      throw new KafkaProtocolError(`${operation} response contains an unknown topic ID ${topic.topicId}`);
    }
    const remaining = remainingByTopic.get(topicName);
    if (!remaining || returnedTopics.has(topicName)) {
      throw new KafkaProtocolError(`${operation} response contains an unexpected or duplicate topic ${topicName}`);
    }
    returnedTopics.add(topicName);
    for (const partition of topic.partitions) {
      if (!remaining.delete(partition.partitionIndex)) {
        throw new KafkaProtocolError(
          `${operation} response contains an unexpected or duplicate ${topicName} partition ${partition.partitionIndex}`,
        );
      }
    }
  }
  for (const [topic, remaining] of remainingByTopic) {
    const omitted = remaining.values().next();
    if (!omitted.done) {
      throw new KafkaProtocolError(`${operation} response omitted ${topic} partition ${omitted.value}`);
    }
  }
}
