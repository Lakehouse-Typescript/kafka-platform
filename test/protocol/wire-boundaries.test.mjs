import assert from 'node:assert/strict';
import test from 'node:test';
import { KafkaProtocolError } from '../../dist/errors.js';
import { encodeCreatePartitionsRequestV1 } from '../../dist/protocol/admin.js';
import { encodeApiVersionsRequestBodyV5 } from '../../dist/protocol/api-versions.js';
import {
  decodeAssignReplicasToDirsRequest, encodeAssignReplicasToDirsRequest,
} from '../../dist/protocol/assign-replicas-to-dirs.js';
import {
  decodeBrokerRegistrationRequest, encodeBrokerRegistrationRequest,
} from '../../dist/protocol/broker-lifecycle.js';
import {
  decodeAlterClientQuotasResponse, encodeAlterClientQuotasResponse,
} from '../../dist/protocol/client-quotas.js';
import {
  decodeFindCoordinatorResponse, encodeConsumerAssignment, encodeConsumerSubscriptionV3, encodeFindCoordinatorResponse,
} from '../../dist/protocol/consumer.js';
import { encodeListOffsetsRequest } from '../../dist/protocol/list-offsets.js';
import {
  decodeOffsetCommitResponse, decodeOffsetFetchResponse, encodeOffsetCommitResponse, encodeOffsetFetchResponse,
} from '../../dist/protocol/offset.js';
import { encodeRecordBatch } from '../../dist/protocol/produce.js';
import {
  decodeAllocateProducerIdsResponse, encodeAllocateProducerIdsResponse,
} from '../../dist/protocol/producer-id.js';

const uuid = 'AQEBAQEBAQEBAQEBAQEBAQ';

test('response decoders reject negative throttle times across API versions', () => {
  const responses = [
    [encodeFindCoordinatorResponse(4, { apiVersion: 4, throttleTimeMs: 0, coordinators: [] }), decodeFindCoordinatorResponse, 4],
    [encodeOffsetCommitResponse(3, []), decodeOffsetCommitResponse, 3],
    [encodeOffsetFetchResponse(3, []), decodeOffsetFetchResponse, 3],
    ...[0, 1].map((version) => [
      encodeAlterClientQuotasResponse(version, { throttleTimeMs: 0, entries: [] }), decodeAlterClientQuotasResponse, version,
    ]),
  ];
  for (const [encoded, decode, version] of responses) {
    const body = Buffer.from(encoded);
    body.writeInt32BE(-1, 0);
    assert.throws(() => decode(version, body), KafkaProtocolError);
  }
});

test('broker identity responses and requests validate their wire fields', () => {
  const allocation = encodeAllocateProducerIdsResponse({
    throttleTimeMs: 0, errorCode: 0, producerIdStart: -1n, producerIdLen: 0,
  });
  assert.throws(() => decodeAllocateProducerIdsResponse(allocation), /invalid fields/u);

  const assignment = Buffer.from(encodeAssignReplicasToDirsRequest(0, {
    brokerId: 1, brokerEpoch: 2n, directories: [{ id: uuid, topics: [{ topicId: uuid, partitions: [{ partitionIndex: 0 }] }] }],
  }));
  assignment.writeInt32BE(-1, 0);
  assert.throws(() => decodeAssignReplicasToDirsRequest(0, assignment), /invalid broker identity/u);

  const registration = Buffer.from(encodeBrokerRegistrationRequest(3, {
    brokerId: 1, clusterId: 'cluster', incarnationId: uuid,
    listeners: [{ name: 'PLAINTEXT', host: 'localhost', port: 9092, securityProtocol: 0 }],
    features: [{ name: 'metadata.version', minSupportedVersion: 1, maxSupportedVersion: 2 }],
    rack: null, isMigratingZkBroker: false, logDirs: [uuid], previousBrokerEpoch: -1n,
  }));
  registration.writeInt32BE(-1, 0);
  assert.throws(() => decodeBrokerRegistrationRequest(3, registration), /invalid broker identity/u);
});

test('request encoders validate version-specific fields and limits', () => {
  for (const identity of [{ clusterId: '', nodeId: 1 }, { clusterId: 'cluster', nodeId: -1 }]) {
    assert.throws(() => encodeApiVersionsRequestBodyV5(identity), KafkaProtocolError);
  }
  for (const generation of [-2, 0x8000_0000, 0.5]) {
    assert.throws(() => encodeConsumerSubscriptionV3(['orders'], null, [], generation, null), KafkaProtocolError);
  }
  assert.throws(() => encodeConsumerAssignment(4, []), KafkaProtocolError);
  assert.throws(() => encodeCreatePartitionsRequestV1([
    { name: 'orders', count: 2, assignments: [{ brokerIds: [1, 1] }] },
  ], { timeoutMs: 1000 }), /invalid assignment/u);
  assert.throws(() => encodeListOffsetsRequest(4, {
    topics: [{ name: 'orders', partitions: [{ partitionIndex: 0x8000_0000, timestamp: -1n }] }],
  }), /partition index/u);
  for (const options of [
    { compression: 'unknown' }, { compressionGzipLevel: 10 }, { compressionLz4Level: 0 },
    { compressionZstdLevel: 23 },
  ]) {
    assert.throws(() => encodeRecordBatch([{ value: 'order', timestamp: 1 }], 1000, options), KafkaProtocolError);
  }
});
