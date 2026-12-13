import assert from 'node:assert/strict';
import test from 'node:test';
import {
  decodeBeginQuorumEpochRequest,
  decodeBeginQuorumEpochResponse,
  decodeEndQuorumEpochRequest,
  decodeEndQuorumEpochResponse,
  encodeBeginQuorumEpochRequest,
  encodeBeginQuorumEpochResponse,
  encodeEndQuorumEpochRequest,
  encodeEndQuorumEpochResponse,
} from '../dist/raft/epoch-protocol.js';
import {
  decodeVoteRequest,
  decodeVoteResponse,
  encodeVoteRequest,
  encodeVoteResponse,
} from '../dist/raft/protocol.js';

const directoryId = 'AQEBAQEBAQEBAQEBAQEBAQ';
const endpoints = [{ name: 'CONTROLLER', host: 'controller.local', port: 9093 }];

test('BeginQuorumEpoch and EndQuorumEpoch round trip requests and tagged responses', () => {
  const beginRequest = {
    apiVersion: 1, clusterId: 'cluster-a', voterId: 2,
    topics: [{ name: 'orders', partitions: [{
      partitionIndex: 1, voterDirectoryId: directoryId, leaderId: 2, leaderEpoch: 7,
    }] }],
    leaderEndpoints: endpoints,
  };
  assert.deepEqual(decodeBeginQuorumEpochRequest(encodeBeginQuorumEpochRequest(beginRequest)), beginRequest);

  const endRequest = {
    apiVersion: 1, clusterId: null,
    topics: [{ name: 'orders', partitions: [{
      partitionIndex: 1, leaderId: 2, leaderEpoch: 7,
      preferredCandidates: [{ candidateId: 3, candidateDirectoryId: directoryId }],
    }] }],
    leaderEndpoints: endpoints,
  };
  assert.deepEqual(decodeEndQuorumEpochRequest(encodeEndQuorumEpochRequest(endRequest)), endRequest);

  const response = {
    apiVersion: 1,
    errorCode: 0,
    topics: [{ name: 'orders', partitions: [{
      partitionIndex: 1, errorCode: 0, leaderId: 2, leaderEpoch: 7,
    }] }],
  };
  assert.deepEqual(decodeBeginQuorumEpochResponse(encodeBeginQuorumEpochResponse(response)), response);
  const withEndpoints = { ...response, nodeEndpoints: [{ nodeId: 2, host: 'controller.local', port: 9093 }] };
  assert.deepEqual(decodeBeginQuorumEpochResponse(encodeBeginQuorumEpochResponse(withEndpoints)), withEndpoints);
  assert.deepEqual(decodeEndQuorumEpochResponse(encodeEndQuorumEpochResponse(withEndpoints)), withEndpoints);

  assert.throws(() => encodeBeginQuorumEpochRequest({
    ...beginRequest, topics: [{ name: 'orders', partitions: [{
      partitionIndex: 0, voterDirectoryId: 'bad', leaderId: 1, leaderEpoch: 1,
    }] }],
  }), /16-byte base64url UUID/u);
  assert.throws(() => encodeEndQuorumEpochRequest({
    ...endRequest, topics: [{ name: 'orders', partitions: [{
      partitionIndex: 0, leaderId: 1, leaderEpoch: 1,
      preferredCandidates: [{ candidateId: 2, candidateDirectoryId: 'bad' }],
    }] }],
  }), /16-byte base64url UUID/u);
});

test('Vote request versions normalize fields introduced in later versions', () => {
  for (const apiVersion of [0, 1, 2]) {
    const partition = {
      partitionIndex: 1, replicaEpoch: 4, replicaId: 3,
      replicaDirectoryId: apiVersion === 0 ? null : directoryId,
      voterDirectoryId: apiVersion === 0 ? null : directoryId,
      lastOffsetEpoch: 5, lastOffset: 123n, preVote: apiVersion === 2,
    };
    const request = {
      apiVersion, clusterId: apiVersion === 0 ? null : 'cluster-a', voterId: 2,
      topics: [{ name: 'orders', partitions: [partition] }],
    };
    assert.deepEqual(decodeVoteRequest(apiVersion, encodeVoteRequest(request)), {
      ...request,
      voterId: apiVersion === 0 ? -1 : request.voterId,
      topics: [{ name: 'orders', partitions: [{
        ...partition,
        preVote: apiVersion >= 2 ? partition.preVote : false,
      }] }],
    });
  }

  assert.throws(() => encodeVoteRequest({
    apiVersion: -1, clusterId: null, voterId: 0, topics: [],
  }), /version -1 is not supported/u);
  assert.throws(() => decodeVoteRequest(3, new Uint8Array()), /version 3 is not supported/u);
  const requiredIdRequest = {
    apiVersion: 1, clusterId: null, voterId: 0,
    topics: [{ name: 'orders', partitions: [{
      partitionIndex: 0, replicaEpoch: 0, replicaId: 0, replicaDirectoryId: null,
      voterDirectoryId: directoryId, lastOffsetEpoch: 0, lastOffset: 0n, preVote: false,
    }] }],
  };
  assert.throws(() => encodeVoteRequest(requiredIdRequest), /required for Vote API/u);
  assert.throws(() => encodeVoteRequest({
    ...requiredIdRequest,
    topics: [{ name: 'orders', partitions: [{
      ...requiredIdRequest.topics[0].partitions[0], replicaDirectoryId: 'bad',
    }] }],
  }), /16-byte base64url UUID/u);
});

test('Vote responses round trip optional endpoints and reject unsupported versions', () => {
  const vote = {
    partitionIndex: 1, errorCode: 0, leaderId: 2, leaderEpoch: 7, voteGranted: true,
  };
  const topicResponse = [{ name: 'orders', partitions: [vote] }];
  assert.deepEqual(decodeVoteResponse(0, encodeVoteResponse({ apiVersion: 0, errorCode: 0, topics: topicResponse })), {
    apiVersion: 0, errorCode: 0, topics: topicResponse,
  });
  assert.deepEqual(decodeVoteResponse(1, encodeVoteResponse({ apiVersion: 1, errorCode: 0, topics: topicResponse })), {
    apiVersion: 1, errorCode: 0, topics: topicResponse,
  });
  const response = {
    apiVersion: 2, errorCode: 0, topics: topicResponse,
    nodeEndpoints: [{ nodeId: 2, host: 'controller.local', port: 9093 }],
  };
  assert.deepEqual(decodeVoteResponse(2, encodeVoteResponse(response)), response);
  assert.throws(() => encodeVoteResponse({ apiVersion: 3, errorCode: 0, topics: [] }), /version 3 is not supported/u);
  assert.throws(() => decodeVoteResponse(-1, new Uint8Array()), /version -1 is not supported/u);
});
