import assert from 'node:assert/strict';
import test from 'node:test';
import { KafkaEncoder } from '../dist/protocol/codec.js';
import * as acl from '../dist/protocol/acl.js';
import * as versions from '../dist/protocol/api-versions.js';
import * as quotas from '../dist/protocol/client-quotas.js';
import * as cluster from '../dist/protocol/describe-cluster.js';
import * as quorum from '../dist/protocol/describe-quorum.js';
import * as reassign from '../dist/protocol/partition-reassignments.js';
import * as voters from '../dist/protocol/raft-voters.js';
import * as scram from '../dist/protocol/scram-admin.js';
import * as share from '../dist/protocol/share-state-record.js';
import * as telemetry from '../dist/protocol/telemetry.js';
import * as transactions from '../dist/protocol/transaction-admin.js';
import * as features from '../dist/protocol/update-features.js';

const wire = (build) => build(new KafkaEncoder()).toUint8Array();
const nullCompact = (encoder) => encoder.writeUnsignedVarInt(0);
const oneCompact = (encoder) => encoder.writeUnsignedVarInt(2);
const emptyCompact = (encoder) => encoder.writeUnsignedVarInt(1);
const check = (decode, build, message) => assert.throws(() => decode(wire(build)), message);

test('ACL codecs identify null required lists in classic and flexible messages', () => {
  for (const version of [1, 3]) {
    const flexible = version >= 2;
    const nullList = (e) => flexible ? nullCompact(e) : e.writeInt32(-1);
    const one = (e) => flexible ? oneCompact(e) : e.writeInt32(1);
    const string = (e, value) => flexible ? e.writeCompactString(value) : e.writeString(value);
    const nullable = (e) => flexible ? e.writeCompactNullableString(null) : e.writeNullableString(null);
    const tags = (e) => flexible ? e.writeTaggedFields() : e;
    const end = (e) => tags(e);
    check((b) => acl.decodeCreateAclsRequest(version, b), (e) => end(nullList(e)), /null creation list/u);
    check((b) => acl.decodeDeleteAclsRequest(version, b), (e) => end(nullList(e)), /null filter list/u);
    check((b) => acl.decodeDescribeAclsResponse(version, b), (e) =>
      end(nullList(nullable(e.writeInt32(0).writeInt16(0)))), /invalid throttle or resource list/u);
    check((b) => acl.decodeDescribeAclsResponse(version, b), (e) => {
      const resource = string(one(nullable(e.writeInt32(0).writeInt16(0))).writeInt8(2), 'orders');
      return end(tags(nullList(resource.writeInt8(3))));
    }, /null ACL list/u);
    check((b) => acl.decodeDeleteAclsResponse(version, b), (e) =>
      end(tags(nullList(nullable(one(e.writeInt32(0)).writeInt16(0))))), /null matching ACL list/u);
  }
});

test('API version responses identify null version and feature lists', () => {
  check(versions.decodeApiVersionsBody, (e) => e.writeInt16(0).writeInt32(-1), /null API version list/u);
  for (const version of [0, 3]) {
    check((b) => versions.decodeApiVersionsResponseBody(version, b), (e) =>
      version === 0 ? e.writeInt16(0).writeInt32(-1) : nullCompact(e.writeInt16(0)), /null API version list/u);
  }
  for (const [tag, message] of [[0, /null supported feature list/u], [2, /null finalized feature list/u]]) {
    check((b) => versions.decodeApiVersionsResponseBody(3, b), (e) =>
      emptyCompact(e.writeInt16(0)).writeInt32(0).writeTaggedFields(new Map([[tag, Uint8Array.of(0)]])), message);
  }
});

test('cluster, quorum, quota and voter codecs identify null required lists', () => {
  check((b) => cluster.decodeDescribeClusterResponse(0, b), (e) =>
    nullCompact(e.writeInt32(0).writeInt16(0).writeCompactNullableString(null)
      .writeCompactString('cluster').writeInt32(1)).writeInt32(0).writeTaggedFields(), /null broker list/u);
  check((b) => quorum.decodeDescribeQuorumRequest(0, b), (e) => nullCompact(e), /DescribeQuorum topics must not be null/u);
  check((b) => quorum.decodeDescribeQuorumRequest(0, b), (e) =>
    nullCompact(oneCompact(e).writeCompactString('orders')), /DescribeQuorum partitions must not be null/u);
  for (const version of [0, 1]) {
    const nullList = (e) => version === 0 ? e.writeInt32(-1) : nullCompact(e);
    check((b) => quotas.decodeDescribeClientQuotasRequest(version, b), nullList, /quota protocol array must not be null/u);
    check((b) => quotas.decodeAlterClientQuotasRequest(version, b), nullList, /quota protocol array must not be null/u);
  }
  check((b) => voters.decodeAddRaftVoterRequest(0, b), (e) =>
    nullCompact(e.writeCompactNullableString(null).writeInt32(1000).writeInt32(1).writeRawBytes(Buffer.alloc(16, 1))),
  /Kafka voter listeners must not be null/u);
});

test('partition reassignment responses identify null partition and replica lists', () => {
  check((b) => reassign.decodeAlterPartitionReassignmentsRequest(1, b), (e) =>
    nullCompact(oneCompact(e.writeInt32(1000).writeBoolean(true)).writeCompactString('orders'))
      .writeTaggedFields().writeTaggedFields(), /topic has a null partition list/u);
  check((b) => reassign.decodeAlterPartitionReassignmentsResponse(1, b), (e) =>
    nullCompact(oneCompact(e.writeInt32(0).writeBoolean(true).writeInt16(0).writeCompactNullableString(null))
      .writeCompactString('orders')).writeTaggedFields().writeTaggedFields(), /response has a null partition list/u);
  const prefix = (e) => oneCompact(e.writeInt32(0).writeInt16(0).writeCompactNullableString(null)).writeCompactString('orders');
  check(reassign.decodeListPartitionReassignmentsResponse, (e) =>
    nullCompact(prefix(e)).writeTaggedFields().writeTaggedFields(), /response has a null partition list/u);
  for (const [position, label] of [[0, 'replicas'], [1, 'adding replicas'], [2, 'removing replicas']]) {
    check(reassign.decodeListPartitionReassignmentsResponse, (e) => {
      const partition = oneCompact(prefix(e)).writeInt32(0);
      for (let i = 0; i < position; i += 1) {emptyCompact(partition);}
      return nullCompact(partition);
    }, new RegExp(`${label} must not be null`, 'u'));
  }
});

test('SCRAM, telemetry and feature messages identify null required lists', () => {
  const scramHeader = (e) => e.writeInt32(0).writeInt16(0).writeCompactNullableString(null);
  check((b) => scram.decodeDescribeUserScramCredentialsResponse(0, b), (e) =>
    nullCompact(scramHeader(e)).writeTaggedFields(), /invalid throttle or result list/u);
  check((b) => scram.decodeDescribeUserScramCredentialsResponse(0, b), (e) =>
    nullCompact(oneCompact(scramHeader(e)).writeCompactString('user').writeInt16(0).writeCompactNullableString(null))
      .writeTaggedFields().writeTaggedFields(), /null credential list/u);
  for (const first of [true, false]) {
    check((b) => scram.decodeAlterUserScramCredentialsRequest(0, b), (e) =>
      (first ? emptyCompact(nullCompact(e)) : nullCompact(emptyCompact(e))).writeTaggedFields(), /null operation list/u);
  }
  check((b) => scram.decodeAlterUserScramCredentialsResponse(0, b), (e) =>
    nullCompact(e.writeInt32(0)).writeTaggedFields(), /invalid throttle or result list/u);
  for (const missingCompression of [true, false]) {
    check((b) => telemetry.decodeGetTelemetrySubscriptionsResponse(0, b), (e) => {
      const header = e.writeInt32(0).writeInt16(0).writeRawBytes(Buffer.alloc(16, 1)).writeInt32(1);
      (missingCompression ? nullCompact(header) : emptyCompact(header)).writeInt32(1).writeInt32(100).writeBoolean(false);
      return (missingCompression ? emptyCompact(header) : nullCompact(header)).writeTaggedFields();
    }, /invalid fields/u);
  }
  check((b) => features.decodeUpdateFeaturesRequest(1, b), (e) =>
    nullCompact(e.writeInt32(0)).writeBoolean(false).writeTaggedFields(), /invalid timeout or feature updates/u);
  check((b) => features.decodeUpdateFeaturesResponse(1, b), (e) =>
    nullCompact(scramHeader(e)).writeTaggedFields(), /invalid throttle time or results/u);
});

test('share state and transaction messages identify null required lists', () => {
  check((b) => share.decodeKafkaShareStateValue('update', b), (e) =>
    nullCompact(e.writeInt16(0).writeInt32(1).writeInt32(2).writeInt64(0n)), /share state batches are null/u);
  check(transactions.decodeDescribeTransactionsRequest, nullCompact, /transactional IDs must not be null/u);
});
