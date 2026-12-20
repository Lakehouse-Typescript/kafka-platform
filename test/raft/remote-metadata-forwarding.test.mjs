import assert from 'node:assert/strict';
import test from 'node:test';
import { dispatchClusterManagementApiRequest } from '../../dist/broker/cluster-management-api-handler.js';
import { createKafkaRemoteLogMetadataForwarder } from '../../dist/broker/remote-log-metadata-client.js';
import { KafkaBrokerError, KafkaMetadataCommitTimeoutError, KafkaProtocolError } from '../../dist/errors.js';
import { KafkaRaftControllerBrokerApi } from '../../dist/raft/controller-broker-api.js';
import { KafkaRaftPeerClient } from '../../dist/raft/peer-client.js';
import {
  decodeRemoteLogMetadataResponse,
  remoteLogMetadataApiKey, remoteLogMetadataApiVersion,
  encodeRemoteLogMetadataRequest,
} from '../../dist/protocol/remote-log-metadata.js';
import {
  brokerNotAvailable, invalidRequest, notController, requestTimedOut, unknownServerError,
} from '../../dist/protocol/error-codes.js';

const record = {
  type: 'remote-log-segment',
  clusterId: 'AQEBAQEBAQEBAQEBAQEBAQ',
  topicId: 'AgICAgICAgICAgICAgICAg',
  segmentId: 'AwMDAwMDAwMDAwMDAwMDAw',
  partition: 0, startOffset: 0n, endOffset: 9n, maxTimestampMs: 10n,
  brokerId: 1, eventTimestampMs: 20n, segmentSizeBytes: 100,
  segmentLeaderEpochs: [{ epoch: 2, startOffset: 0n }],
  transactionIndexEmpty: true, state: 'COPY_SEGMENT_STARTED',
};
const request = { brokerEpoch: 3n, leaderEpoch: 2, record };
const endpoint = { name: 'CONTROLLER', host: 'localhost', port: 9093 };

test('remote metadata forwarding reports unavailable controllers and commit results', async (t) => {
  let response = { errorCode: 0, committedOffset: 12n };
  const calls = [];
  t.mock.method(KafkaRaftPeerClient.prototype, 'commitRemoteLogMetadata', async function (value) {
    calls.push([this.options, value]);
    return response;
  });
  let connection = {};
  const forward = createKafkaRemoteLogMetadataForwarder(() => connection);
  await assert.rejects(forward(record, 2), KafkaProtocolError);
  connection = { endpoint };
  await assert.rejects(forward(record, 2), KafkaProtocolError);
  connection = { endpoint, brokerEpoch: 3n };
  assert.equal(await forward(record, 2), 12n);
  assert.deepEqual(calls[0], [{ endpoint }, request]);
  response = { errorCode: 6, committedOffset: -1n };
  await assert.rejects(forward(record, 2), (error) => error instanceof KafkaBrokerError && error.errorCode === 6);
  response = { errorCode: 0, committedOffset: -1n };
  await assert.rejects(forward(record, 2), /no committed offset/u);
});

test('controller reports remote metadata commit outcomes', async () => {
  const controller = Object.create(KafkaRaftControllerBrokerApi.prototype);
  Object.defineProperties(controller, {
    isLeader: { value: true, writable: true },
    hasCurrentMetadataLeader: { value: true, writable: true },
  });
  const body = encodeRemoteLogMetadataRequest(request);
  const handle = async (input = body) =>
    decodeRemoteLogMetadataResponse(await controller.handleRemoteLogMetadataRequest(input, true));
  const failed = (errorCode) => ({ errorCode, committedOffset: -1n });
  controller.isLeader = false;
  assert.deepEqual(await handle(), failed(notController));
  controller.isLeader = true;
  assert.deepEqual(await handle(), failed(brokerNotAvailable));
  let failure;
  controller.logManager = {
    async commitRemoteLogMetadataFromBroker(value) {
      assert.deepEqual(value, request);
      if (failure) {throw failure;}
      return 12n;
    },
  };
  assert.deepEqual(await handle(Uint8Array.of(1)), failed(invalidRequest));
  assert.deepEqual(await handle(), { errorCode: 0, committedOffset: 12n });
  for (const [cause, code] of [
    [new KafkaBrokerError(6, 'stale leader'), 6],
    [new KafkaProtocolError('invalid record'), invalidRequest],
    [new KafkaMetadataCommitTimeoutError('orders'), requestTimedOut],
    [new Error('storage unavailable'), unknownServerError],
  ]) {
    failure = cause;
    assert.deepEqual(await handle(), failed(code));
  }
});


test('remote metadata requests dispatch only on the controller listener', async () => {
  const body = encodeRemoteLogMetadataRequest(request);
  const calls = [];
  const response = Uint8Array.of(7, 8);
  const controller = {
    async handleRemoteLogMetadataRequest(payload, authorized) {
      calls.push([payload, authorized]);
      return response;
    },
  };
  const context = {
    requireController: () => controller,
    clusterResourceName: 'kafka-cluster',
    isAuthorized: () => true,
  };
  const envelope = { apiKey: remoteLogMetadataApiKey, apiVersion: remoteLogMetadataApiVersion, body };
  const session = { principal: 'broker' };
  assert.equal(await dispatchClusterManagementApiRequest(context, envelope, 'controller', 'localhost', session), response);
  assert.deepEqual(calls, [[body, true]]);
  await assert.rejects(dispatchClusterManagementApiRequest(context, envelope, 'broker', 'localhost', session),
    /RemoteLogMetadata API version/u);
  await assert.rejects(dispatchClusterManagementApiRequest(context, { ...envelope, apiVersion: 1 },
    'controller', 'localhost', session), /RemoteLogMetadata API version/u);
  assert.equal(calls.length, 1);
});
