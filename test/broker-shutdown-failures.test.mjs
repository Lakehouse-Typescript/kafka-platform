import assert from 'node:assert/strict';
import { once } from 'node:events';
import { createServer } from 'node:net';
import test from 'node:test';
import { KafkaBrokerServer } from '../dist/broker/server.js';

async function listeningServer(t) {
  const server = createServer();
  server.listen(0, '127.0.0.1');
  await once(server, 'listening');
  t.after(() => new Promise((resolve) => server.close(() => resolve())));
  return server;
}

test('broker shutdown closes remaining resources after a failure', async (t) => {
  for (const failingStep of ['metrics', 'lifecycle', 'replica refresh', 'token sweep', 'replica',
    'connections', 'listener', 'request', 'authorizer', 'group', 'share fetch', 'share state',
    'transaction', 'producer ID', 'controller', 'log']) {
    await t.test(failingStep, async (t) => {
      const broker = new KafkaBrokerServer({ logDirectory: '/tmp/kafka-shutdown-fixture' });
      const brokerListener = await listeningServer(t);
      const controllerListener = await listeningServer(t);
      const failure = new Error(`${failingStep} failed`);
      const steps = [];
      const step = (name) => async () => {
        steps.push(name);
        if (name === failingStep) {throw failure;}
      };
      broker.started = true;
      broker.server = brokerListener;
      broker.brokerServers.set('BROKER', brokerListener);
      broker.controllerServers.set('CONTROLLER', controllerListener);
      if (failingStep === 'listener') {
        broker.controllerServers.set('FAILED', { listening: true, close(callback) { callback(failure); } });
      }
      broker.linuxIoMetricsReporter = { stop() { if (failingStep === 'metrics') {throw failure;} } };
      broker.runtime.stopBrokerLifecycle = step('lifecycle');
      broker.runtime.stopBrokerHeartbeats = step('heartbeats');
      broker.runtime.stopReplicaIsrRefresh = step('replica refresh');
      broker.runtime.stopDelegationTokenExpirySweep = step('token sweep');
      broker.replicaManager = { close: step('replica') };
      const closeConnections = broker.connectionManager.closeConnections.bind(broker.connectionManager);
      broker.connectionManager.closeConnections = () => {
        closeConnections();
        if (failingStep === 'connections') {throw failure;}
      };
      broker.aclAuthorizer = { close: step('authorizer') };
      broker.groupCoordinator = { close: step('group') };
      broker.shareFetchManager = { close: step('share fetch') };
      broker.shareStateManager = { close: step('share state') };
      broker.transactionManager = { close: step('transaction') };
      broker.producerIdManager = { close: step('producer ID') };
      broker.controller = { close: step('controller') };
      broker.logManager = { close: step('log') };
      const request = failingStep === 'request' ? Promise.reject(failure) : Promise.resolve();
      void request.catch(() => undefined);
      broker.connectionManager.requestTasks.add(request);

      await assert.rejects(broker.close(), (error) => error === failure);
      assert.equal(brokerListener.listening, false);
      assert.equal(controllerListener.listening, false);
      assert.equal(broker.started, false);
      assert.equal(broker.closing, false);
      assert.equal(broker.closeTask, undefined);
      assert.equal(broker.logManager, undefined);
      assert.deepEqual(steps.filter((name) => name !== 'heartbeats'),
        ['lifecycle', 'replica refresh', 'token sweep', 'replica', 'authorizer', 'group', 'share fetch',
          'share state', 'transaction', 'producer ID', 'controller', 'log']);
      if (failingStep === 'lifecycle') {assert.ok(steps.includes('heartbeats'));}
      broker.connectionManager.requestTasks.clear();
    });
  }
});
