import assert from 'node:assert/strict';
import test from 'node:test';
import { KafkaEncoder } from '../../dist/protocol/codec.js';
import { decodeDescribeProducersRequest, decodeDescribeProducersResponse, encodeDescribeProducersRequest, encodeDescribeProducersResponse } from '../../dist/protocol/describe-producers.js';

test('DescribeProducers v0 request and response round trip active producers', () => {
  const request = { topics: [{ name: 'orders', partitionIndexes: [0, 2] }] };
  assert.deepEqual(decodeDescribeProducersRequest(0, encodeDescribeProducersRequest(0, request)), request);
  const response = {
    throttleTimeMs: 2,
    topics: [{ name: 'orders', partitions: [{
      partitionIndex: 2, errorCode: 0, errorMessage: null,
      activeProducers: [{
        producerId: 21n, producerEpoch: 3, lastSequence: 8, lastTimestamp: 100n,
        coordinatorEpoch: 4, currentTxnStartOffset: 90n,
      }],
    }] }],
  };
  assert.deepEqual(decodeDescribeProducersResponse(0, encodeDescribeProducersResponse(0, response)), response);
  assert.throws(() => encodeDescribeProducersRequest(1, request), /not supported/);
});

test('DescribeProducers rejects null compact arrays and invalid response fields', () => {
  const nullArray = (encoder) => encoder.writeCompactNullableArray(null, () => {});
  assert.throws(() => decodeDescribeProducersRequest(0,
    nullArray(new KafkaEncoder()).writeTaggedFields().toUint8Array()), /null topic list/u);
  const nullPartitions = new KafkaEncoder()
    .writeCompactArray([{ name: 'orders' }], (topic, output) => {
      output.writeCompactString(topic.name);
      nullArray(output).writeTaggedFields();
    })
    .writeTaggedFields()
    .toUint8Array();
  assert.throws(() => decodeDescribeProducersRequest(0, nullPartitions), /null partition list/u);

  assert.throws(() => decodeDescribeProducersResponse(0,
    new KafkaEncoder().writeInt32(0).writeCompactNullableArray(null, () => {}).writeTaggedFields().toUint8Array()), /invalid throttle time or topic list/u);
  const nullProducerList = new KafkaEncoder()
    .writeInt32(0)
    .writeCompactArray([{ name: 'orders' }], (topic, output) => {
      output.writeCompactString(topic.name)
        .writeCompactArray([{ partitionIndex: 0, errorCode: 0 }], (partition, nested) => {
          nested.writeInt32(partition.partitionIndex).writeInt16(partition.errorCode)
            .writeCompactNullableString(null);
          nullArray(nested).writeTaggedFields();
        })
        .writeTaggedFields();
    })
    .writeTaggedFields()
    .toUint8Array();
  assert.throws(() => decodeDescribeProducersResponse(0, nullProducerList), /null producer list/u);
  assert.throws(() => decodeDescribeProducersResponse(0,
    new KafkaEncoder().writeInt32(-1).writeCompactArray([], () => {}).writeTaggedFields().toUint8Array()), /invalid throttle/u);
});
