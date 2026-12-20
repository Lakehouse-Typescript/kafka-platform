import assert from 'node:assert/strict';
import test from 'node:test';
import { KafkaEncoder } from '../dist/protocol/codec.js';
import { decodeDescribeProducersRequest, decodeDescribeProducersResponse } from '../dist/protocol/describe-producers.js';
import { decodeElectLeadersRequest, decodeElectLeadersResponse } from '../dist/protocol/elect-leaders.js';
import {
  decodeDeleteGroupsRequest, decodeDeleteGroupsResponse, decodeDescribeGroupsRequest,
  decodeDescribeGroupsResponse, decodeListGroupsResponse,
} from '../dist/protocol/group-admin.js';
import { decodeDescribeLogDirsRequest, decodeDescribeLogDirsResponse } from '../dist/protocol/log-dirs.js';
import { decodeOffsetDeleteRequestV0, decodeOffsetDeleteResponseV0 } from '../dist/protocol/offset-admin.js';

const bytes = (build) => build(new KafkaEncoder()).toUint8Array();

test('administration responses reject null required lists', () => {
  const cases = [
    [() => decodeDeleteGroupsRequest(0, bytes((e) => e.writeInt32(-1))), /null group list/u],
    [() => decodeDeleteGroupsResponse(0, bytes((e) => e.writeInt32(0).writeInt32(-1))), /null results list/u],
    [() => decodeDescribeGroupsRequest(0, bytes((e) => e.writeInt32(-1))), /null group list/u],
    [() => decodeDescribeGroupsResponse(0, bytes((e) => e.writeInt32(-1))), /null group list/u],
    [() => decodeListGroupsResponse(0, bytes((e) => e.writeInt16(0).writeInt32(-1))), /null group list/u],
    [() => decodeOffsetDeleteRequestV0(bytes((e) => e.writeString('group').writeInt32(-1))), /null topic list/u],
    [() => decodeOffsetDeleteRequestV0(bytes((e) => e.writeString('group').writeInt32(1)
      .writeString('orders').writeInt32(-1))), /null partition list/u],
    [() => decodeOffsetDeleteResponseV0(bytes((e) => e.writeInt16(0).writeInt32(0).writeInt32(1)
      .writeString('orders').writeInt32(-1))), /null partition list/u],
    [() => decodeDescribeLogDirsRequest(1, bytes((e) => e.writeInt32(1)
      .writeString('orders').writeInt32(-1))), /null partition list/u],
    [() => decodeDescribeLogDirsResponse(1, bytes((e) => e.writeInt32(0).writeInt32(-1))), /null result list/u],
    [() => decodeDescribeLogDirsResponse(1, bytes((e) => e.writeInt32(0).writeInt32(1)
      .writeInt16(0).writeString('/logs').writeInt32(-1))), /null topic list/u],
    [() => decodeDescribeLogDirsResponse(1, bytes((e) => e.writeInt32(0).writeInt32(1)
      .writeInt16(0).writeString('/logs').writeInt32(1).writeString('orders').writeInt32(-1))), /null partition list/u],
    [() => decodeElectLeadersRequest(0, bytes((e) => e.writeInt32(1)
      .writeString('orders').writeInt32(-1))), /null partition list/u],
    [() => decodeElectLeadersResponse(0, bytes((e) => e.writeInt32(0).writeInt32(-1))), /null result list/u],
    [() => decodeElectLeadersResponse(0, bytes((e) => e.writeInt32(0).writeInt32(1)
      .writeString('orders').writeInt32(-1))), /null partition result list/u],
  ];
  for (const [decode, message] of cases) {assert.throws(decode, message);}
});

test('producer descriptions reject null compact lists at each level', () => {
  const nullList = (e) => e.writeUnsignedVarInt(0);
  const one = (e) => e.writeUnsignedVarInt(2);
  assert.throws(() => decodeDescribeProducersRequest(0, bytes((e) => nullList(e).writeTaggedFields())),
    /null topic list/u);
  assert.throws(() => decodeDescribeProducersRequest(0, bytes((e) =>
    nullList(one(e).writeCompactString('orders')).writeTaggedFields().writeTaggedFields())), /null partition list/u);
  assert.throws(() => decodeDescribeProducersResponse(0, bytes((e) =>
    nullList(one(e.writeInt32(0)).writeCompactString('orders')).writeTaggedFields().writeTaggedFields())),
  /null partition list/u);
  assert.throws(() => decodeDescribeProducersResponse(0, bytes((e) => {
    const output = one(one(e.writeInt32(0)).writeCompactString('orders'))
      .writeInt32(0).writeInt16(0).writeCompactNullableString(null);
    return nullList(output).writeTaggedFields().writeTaggedFields().writeTaggedFields();
  })), /null producer list/u);
});

test('flexible administration messages report the same required-list errors', () => {
  const empty = (e) => e.writeUnsignedVarInt(0);
  const one = (e) => e.writeUnsignedVarInt(2);
  const cases = [
    [() => decodeDeleteGroupsRequest(2, bytes((e) => empty(e).writeTaggedFields())), /null group list/u],
    [() => decodeDeleteGroupsResponse(2, bytes((e) => empty(e.writeInt32(0)).writeTaggedFields())), /null results list/u],
    [() => decodeDescribeGroupsRequest(5, bytes((e) => empty(e).writeBoolean(false).writeTaggedFields())), /null group list/u],
    [() => decodeDescribeGroupsResponse(5, bytes((e) => empty(e.writeInt32(0)).writeTaggedFields())), /null group list/u],
    [() => decodeListGroupsResponse(3, bytes((e) => empty(e.writeInt32(0).writeInt16(0)).writeTaggedFields())), /null group list/u],
    [() => decodeDescribeLogDirsRequest(2, bytes((e) =>
      empty(one(e).writeCompactString('orders')).writeTaggedFields().writeTaggedFields())), /null partition list/u],
    [() => decodeElectLeadersRequest(2, bytes((e) =>
      empty(one(e.writeInt8(0)).writeCompactString('orders')).writeTaggedFields())), /null partition list/u],
    [() => decodeElectLeadersResponse(2, bytes((e) =>
      empty(one(e.writeInt32(0).writeInt16(0)).writeCompactString('orders')))), /null partition result list/u],
    [() => decodeOffsetDeleteResponseV0(bytes((e) => e.writeInt16(0).writeInt32(0).writeInt32(-1))),
      /invalid top-level fields/u],
    [() => decodeDescribeProducersResponse(0, bytes((e) => empty(e.writeInt32(0)).writeTaggedFields())),
      /invalid throttle time or topic list/u],
  ];
  for (const [decode, message] of cases) {assert.throws(decode, message);}
});
