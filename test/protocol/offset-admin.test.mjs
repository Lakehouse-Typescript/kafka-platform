import assert from 'node:assert/strict';
import test from 'node:test';
import { KafkaEncoder } from '../../dist/protocol/codec.js';
import {
  decodeOffsetDeleteRequestV0,
  decodeOffsetDeleteResponseV0,
} from '../../dist/protocol/offset-admin.js';

test('OffsetDelete v0 rejects null lists and negative response throttle times', () => {
  const nullTopicsRequest = new KafkaEncoder().writeString('orders-group').writeInt32(-1).toUint8Array();
  assert.throws(() => decodeOffsetDeleteRequestV0(nullTopicsRequest), /request has a null topic list/u);

  const nullPartitionsRequest = new KafkaEncoder()
    .writeString('orders-group')
    .writeArray([{ name: 'orders' }], (topic, output) => output.writeString(topic.name).writeInt32(-1))
    .toUint8Array();
  assert.throws(() => decodeOffsetDeleteRequestV0(nullPartitionsRequest), /request has a null partition list/u);

  const nullTopicsResponse = new KafkaEncoder().writeInt16(0).writeInt32(0).writeInt32(-1).toUint8Array();
  assert.throws(() => decodeOffsetDeleteResponseV0(nullTopicsResponse), /invalid top-level fields/u);
  const nullPartitionsResponse = new KafkaEncoder()
    .writeInt16(0)
    .writeInt32(0)
    .writeArray([{ name: 'orders' }], (topic, output) => output.writeString(topic.name).writeInt32(-1))
    .toUint8Array();
  assert.throws(() => decodeOffsetDeleteResponseV0(nullPartitionsResponse), /response has a null partition list/u);

  const negativeThrottleResponse = new KafkaEncoder().writeInt16(0).writeInt32(-1)
    .writeArray([], () => {}).toUint8Array();
  assert.throws(() => decodeOffsetDeleteResponseV0(negativeThrottleResponse), /invalid top-level fields/u);
});
