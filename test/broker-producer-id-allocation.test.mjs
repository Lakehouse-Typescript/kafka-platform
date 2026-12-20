import assert from 'node:assert/strict';
import test from 'node:test';
import { createKafkaBrokerServerRuntime } from '../dist/broker/server-runtime.js';
import { KafkaBrokerError, KafkaProtocolError } from '../dist/errors.js';
import { KafkaRaftPeerClient } from '../dist/raft/peer-client.js';

test('broker producer ID allocation requires a registered epoch and reports controller errors', async (t) => {
  const host = { nodeId: 7, controller: undefined, brokerEpochValue: undefined };
  const runtime = createKafkaBrokerServerRuntime(host);
  await assert.rejects(runtime.allocateProducerIdRange(), /controller is not started/u);
  host.controller = { leaderEndpoint: undefined };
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
