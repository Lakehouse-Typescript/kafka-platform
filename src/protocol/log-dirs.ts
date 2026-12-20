import { KafkaProtocolError } from '../errors.js';
import { KafkaDecoder, KafkaEncoder } from './codec.js';

export const describeLogDirsApiKey = 35;
export const describeLogDirsMinVersion = 1;
export const describeLogDirsMaxVersion = 5;

export interface KafkaDescribeLogDirsRequestTopic {
  readonly name: string;
  readonly partitions: readonly number[];
}

export interface KafkaDescribeLogDirsRequest {
  readonly topics: readonly KafkaDescribeLogDirsRequestTopic[] | null;
}

export interface KafkaDescribeLogDirsPartition {
  readonly partitionIndex: number;
  readonly partitionSize: bigint;
  readonly offsetLag: bigint;
  readonly isFuture: boolean;
}

export interface KafkaDescribeLogDirsTopic {
  readonly name: string;
  readonly partitions: readonly KafkaDescribeLogDirsPartition[];
}

export interface KafkaDescribeLogDirResult {
  readonly errorCode: number;
  readonly logDir: string;
  readonly topics: readonly KafkaDescribeLogDirsTopic[];
  readonly totalBytes: bigint;
  readonly usableBytes: bigint;
  readonly isCordoned: boolean;
}

export interface KafkaDescribeLogDirsResponse {
  readonly throttleTimeMs: number;
  readonly errorCode: number;
  readonly results: readonly KafkaDescribeLogDirResult[];
}

function assertVersion(apiVersion: number): void {
  if (!Number.isInteger(apiVersion) || apiVersion < describeLogDirsMinVersion ||
    apiVersion > describeLogDirsMaxVersion) {
    throw new KafkaProtocolError(`DescribeLogDirs API version ${apiVersion} is not supported`);
  }
}

function isFlexible(apiVersion: number): boolean {
  return apiVersion >= 2;
}

export function encodeDescribeLogDirsRequest(
  apiVersion: number,
  request: KafkaDescribeLogDirsRequest,
): Uint8Array {
  assertVersion(apiVersion);
  const flexible = isFlexible(apiVersion);
  const encoder = new KafkaEncoder();
  const writeTopic = (topic: KafkaDescribeLogDirsRequestTopic, output: KafkaEncoder): void => {
    if (flexible) {
      output.writeCompactString(topic.name)
        .writeCompactArray(topic.partitions, (partition, nested) => {
          nested.writeInt32(partition);
        })
        .writeTaggedFields();
    } else {
      output.writeString(topic.name)
        .writeArray(topic.partitions, (partition, nested) => {
          nested.writeInt32(partition);
        });
    }
  };
  if (flexible) {
    encoder.writeCompactNullableArray(request.topics, writeTopic).writeTaggedFields();
  } else {
    encoder.writeNullableArray(request.topics, writeTopic);
  }
  return encoder.toUint8Array();
}

export function decodeDescribeLogDirsRequest(
  apiVersion: number,
  body: Uint8Array,
): KafkaDescribeLogDirsRequest {
  assertVersion(apiVersion);
  const flexible = isFlexible(apiVersion);
  const decoder = new KafkaDecoder(body);
  const readTopic = (input: KafkaDecoder): KafkaDescribeLogDirsRequestTopic => {
    const name = flexible ? input.readCompactString() : input.readString();
    const partitions = flexible
      ? input.readCompactArray((nested) => nested.readInt32(), true)
      : input.readArray((nested) => nested.readInt32(), true);
    if (flexible) {
      input.readTaggedFields();
    }
    if (partitions === null) {
      throw new KafkaProtocolError('DescribeLogDirs request has a null partition list');
    }
    return { name, partitions };
  };
  const topics = flexible
    ? decoder.readCompactArray(readTopic, true)
    : decoder.readArray(readTopic, true);
  if (flexible) {
    decoder.readTaggedFields();
  }
  decoder.expectEnd('DescribeLogDirs request');
  return { topics };
}

export function encodeDescribeLogDirsResponse(
  apiVersion: number,
  response: KafkaDescribeLogDirsResponse,
): Uint8Array {
  assertVersion(apiVersion);
  const flexible = isFlexible(apiVersion);
  const encoder = new KafkaEncoder().writeInt32(response.throttleTimeMs);
  if (apiVersion >= 3) {
    encoder.writeInt16(response.errorCode);
  }
  const writeTopics = (topics: readonly KafkaDescribeLogDirsTopic[], output: KafkaEncoder): void => {
    const writeTopic = (topic: KafkaDescribeLogDirsTopic, topicOutput: KafkaEncoder): void => {
      if (flexible) {
        topicOutput.writeCompactString(topic.name)
          .writeCompactArray(topic.partitions, (partition, partitionOutput) => {
            partitionOutput.writeInt32(partition.partitionIndex)
              .writeInt64(partition.partitionSize)
              .writeInt64(partition.offsetLag)
              .writeBoolean(partition.isFuture)
              .writeTaggedFields();
          })
          .writeTaggedFields();
      } else {
        topicOutput.writeString(topic.name)
          .writeArray(topic.partitions, (partition, partitionOutput) => {
            partitionOutput.writeInt32(partition.partitionIndex)
              .writeInt64(partition.partitionSize)
              .writeInt64(partition.offsetLag)
              .writeBoolean(partition.isFuture);
          });
      }
    };
    if (flexible) {
      output.writeCompactArray(topics, writeTopic);
    } else {
      output.writeArray(topics, writeTopic);
    }
  };
  const writeResult = (result: KafkaDescribeLogDirResult, output: KafkaEncoder): void => {
    output.writeInt16(result.errorCode);
    if (flexible) {
      output.writeCompactString(result.logDir);
    } else {
      output.writeString(result.logDir);
    }
    writeTopics(result.topics, output);
    if (apiVersion >= 4) {
      output.writeInt64(result.totalBytes).writeInt64(result.usableBytes);
    }
    if (apiVersion >= 5) {
      output.writeBoolean(result.isCordoned);
    }
    if (flexible) {
      output.writeTaggedFields();
    }
  };
  if (flexible) {
    encoder.writeCompactArray(response.results, writeResult).writeTaggedFields();
  } else {
    encoder.writeArray(response.results, writeResult);
  }
  return encoder.toUint8Array();
}

export function decodeDescribeLogDirsResponse(
  apiVersion: number,
  body: Uint8Array,
): KafkaDescribeLogDirsResponse {
  assertVersion(apiVersion);
  const flexible = isFlexible(apiVersion);
  const decoder = new KafkaDecoder(body);
  const throttleTimeMs = decoder.readInt32();
  const errorCode = apiVersion >= 3 ? decoder.readInt16() : 0;
  const readTopics = (input: KafkaDecoder): KafkaDescribeLogDirsTopic[] => {
    const readTopic = (topicInput: KafkaDecoder): KafkaDescribeLogDirsTopic => {
      const name = flexible ? topicInput.readCompactString() : topicInput.readString();
      const partitions = flexible
        ? topicInput.readCompactArray((partitionInput) => {
          const partition = {
            partitionIndex: partitionInput.readInt32(),
            partitionSize: partitionInput.readInt64(),
            offsetLag: partitionInput.readInt64(),
            isFuture: partitionInput.readBoolean(),
          };
          partitionInput.readTaggedFields();
          return partition;
        }, true)
        : topicInput.readArray((partitionInput) => ({
          partitionIndex: partitionInput.readInt32(),
          partitionSize: partitionInput.readInt64(),
          offsetLag: partitionInput.readInt64(),
          isFuture: partitionInput.readBoolean(),
        }), true);
      if (flexible) {
        topicInput.readTaggedFields();
      }
      if (partitions === null) {
        throw new KafkaProtocolError('DescribeLogDirs response has a null partition list');
      }
      return { name, partitions };
    };
    const topics = flexible
      ? input.readCompactArray(readTopic, true)
      : input.readArray(readTopic, true);
    if (topics === null) {
      throw new KafkaProtocolError('DescribeLogDirs response has a null topic list');
    }
    return topics;
  };
  const readResult = (input: KafkaDecoder): KafkaDescribeLogDirResult => {
    const resultErrorCode = input.readInt16();
    const logDir = flexible ? input.readCompactString() : input.readString();
    const topics = readTopics(input);
    const totalBytes = apiVersion >= 4 ? input.readInt64() : -1n;
    const usableBytes = apiVersion >= 4 ? input.readInt64() : -1n;
    const isCordoned = apiVersion >= 5 ? input.readBoolean() : false;
    if (flexible) {
      input.readTaggedFields();
    }
    return { errorCode: resultErrorCode, logDir, topics, totalBytes, usableBytes, isCordoned };
  };
  const results = flexible ? decoder.readCompactArray(readResult, true) : decoder.readArray(readResult, true);
  if (results === null) {
    throw new KafkaProtocolError('DescribeLogDirs response has a null result list');
  }
  if (flexible) {
    decoder.readTaggedFields();
  }
  decoder.expectEnd('DescribeLogDirs response');
  return { throttleTimeMs, errorCode, results };
}
