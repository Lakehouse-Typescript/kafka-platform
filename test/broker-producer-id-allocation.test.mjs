import assert from 'node:assert/strict';
import test from 'node:test';
import { createKafkaBrokerServerRuntime } from '../dist/broker/server-runtime.js';
import { KafkaBrokerError, KafkaProtocolError, KafkaTransportError } from '../dist/errors.js';
import { clusterAuthorizationFailed, notController } from '../dist/protocol/error-codes.js';
import { KafkaRaftPeerClient } from '../dist/raft/peer-client.js';

test('broker producer ID allocation requires a registered epoch and reports controller errors', async (t) => {
  const host = {
    nodeId: 7, controller: undefined, brokerEpochValue: undefined,
    logManager: { storageIdentity: { controllerEndpoint: { name: 'CONTROLLER' }, controllerVoters: [] } },
  };
  const runtime = createKafkaBrokerServerRuntime(host);
  await assert.rejects(runtime.allocateProducerIdRange(), /controller is not started/u);
  host.controller = { leaderEndpoint: undefined, bootstrapControllerEndpoints: [] };
  await assert.rejects(runtime.allocateProducerIdRange(), KafkaProtocolError);
  host.controller.leaderEndpoint = { host: 'controller', port: 9093 };
  await assert.rejects(runtime.allocateProducerIdRange(), KafkaProtocolError);
  host.brokerEpochValue = 42n;

  const original = KafkaRaftPeerClient.prototype.allocateProducerIds;
  t.after(() => {KafkaRaftPeerClient.prototype.allocateProducerIds = original;});
  let response = { errorCode: 16 };
  KafkaRaftPeerClient.prototype.allocateProducerIds = async function (brokerId, brokerEpoch) {
    assert.deepEqual([brokerId, brokerEpoch], [7, 42n]);
    assert.equal(this.options.endpoint, host.controller.leaderEndpoint);
    return response;
  };
  await assert.rejects(runtime.allocateProducerIdRange(),
    (error) => error instanceof KafkaBrokerError && error.errorCode === 16);
  response = { errorCode: 0, producerIdStart: 1000n, producerIdLen: 1000 };
  assert.deepEqual(await runtime.allocateProducerIdRange(), { producerIdStart: 1000n, producerIdLen: 1000 });
});

test('producer ID allocation tries other controllers after leadership and transport failures', async (t) => {
  const endpoints = ['old', 'unreachable', 'current'].map((host) => ({ name: 'CONTROLLER', host, port: 9093 }));
  const host = {
    nodeId: 7, brokerEpochValue: 42n,
    controller: { leaderEndpoint: endpoints[0], bootstrapControllerEndpoints: endpoints.slice(1) },
    logManager: { storageIdentity: { controllerEndpoint: endpoints[0], controllerVoters: [] } },
  };
  const attempts = [];
  t.mock.method(KafkaRaftPeerClient.prototype, 'allocateProducerIds', async function (brokerId, epoch) {
    assert.deepEqual([brokerId, epoch], [7, 42n]);
    const { host: address } = this.options.endpoint;
    attempts.push(address);
    if (address === 'old') { return { errorCode: notController }; }
    if (address === 'unreachable') { throw new KafkaTransportError('connection closed'); }
    return { errorCode: 0, producerIdStart: 2000n, producerIdLen: 1000 };
  });
  const runtime = createKafkaBrokerServerRuntime(host);
  assert.deepEqual(await runtime.allocateProducerIdRange(), { producerIdStart: 2000n, producerIdLen: 1000 });
  assert.deepEqual(attempts, ['old', 'unreachable', 'current']);
});

test('producer ID allocation preserves terminal controller errors', async (t) => {
  const endpoint = { name: 'CONTROLLER', host: 'controller', port: 9093 };
  const runtime = createKafkaBrokerServerRuntime({
    nodeId: 7, brokerEpochValue: 42n,
    controller: { leaderEndpoint: endpoint, bootstrapControllerEndpoints: [endpoint] },
    logManager: { storageIdentity: { controllerEndpoint: endpoint, controllerVoters: [] } },
  });
  const allocate = t.mock.method(KafkaRaftPeerClient.prototype, 'allocateProducerIds', async () => ({
    errorCode: clusterAuthorizationFailed,
  }));
  await assert.rejects(runtime.allocateProducerIdRange(),
    (error) => error instanceof KafkaBrokerError && error.errorCode === clusterAuthorizationFailed);
  assert.equal(allocate.mock.callCount(), 1);
});
