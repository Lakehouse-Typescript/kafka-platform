import assert from 'node:assert/strict';
import test from 'node:test';
import { getBrokerLifecycleEndpoints, KafkaBrokerLifecycleManager } from '../dist/broker/broker-lifecycle-manager.js';
import { KafkaBrokerError } from '../dist/errors.js';
import {
  brokerNotAvailable, clusterAuthorizationFailed, notController, requestTimedOut, staleBrokerEpoch,
} from '../dist/protocol/error-codes.js';
import { decodeBrokerHeartbeatRequest, encodeBrokerHeartbeatResponse } from '../dist/protocol/broker-lifecycle.js';
import { KafkaRaftPeerClient } from '../dist/raft/peer-client.js';

test('broker lifecycle tries the leader and unique quorum endpoints in order', () => {
  const leader = { name: 'CONTROLLER', host: 'leader', port: 9093 };
  const bootstrap = { name: 'CONTROLLER', host: 'bootstrap', port: 9093 };
  const fallback = { name: 'OTHER', host: 'voter', port: 9094 };
  const controller = { leaderEndpoint: leader, bootstrapControllerEndpoints: [leader, bootstrap] };
  const logs = { storageIdentity: { controllerEndpoint: leader, controllerVoters: [
    { endpoints: [bootstrap] }, { endpoints: [] }, { endpoints: [fallback] },
  ] } };
  assert.deepEqual(getBrokerLifecycleEndpoints(controller, logs), [leader, bootstrap, fallback]);
});

function registrationContext() {
  return {
    nodeId: () => 2,
    address: () => ({ host: '127.0.0.1', port: 9092 }),
    brokers: () => [{ nodeId: 2 }],
    listeners: () => [],
    controllerTls: () => undefined,
    controllerSasl: () => undefined,
    isClosing: () => false,
    getControllerEndpoints: () => [{ name: 'CONTROLLER', host: '127.0.0.1', port: 9093 }],
  };
}

function registrationLogManager() {
  return {
    clusterId: 'cluster',
    getBrokerRegistration: () => undefined,
    getLogDirectoryViews: () => [{ directoryId: 'directory' }],
  };
}

test('broker registration retries timeouts with the same incarnation', async (t) => {
  const requests = [];
  t.mock.method(KafkaRaftPeerClient.prototype, 'registerBroker', async (_version, request) => {
    requests.push(request);
    if (requests.length === 1) {
      return { errorCode: requestTimedOut, brokerEpoch: -1n };
    }
    if (requests.length === 2) {
      throw new KafkaBrokerError(requestTimedOut, 'Registration timed out');
    }
    return { errorCode: 0, brokerEpoch: 42n };
  });
  const lifecycle = new KafkaBrokerLifecycleManager(registrationContext());
  assert.deepEqual(await lifecycle.registerBrokerWithController(registrationLogManager(), {}), { brokerEpoch: 42n });
  assert.equal(requests.length, 3);
  assert.ok(requests[0].incarnationId);
  assert.deepEqual(requests.map(({ incarnationId }) => incarnationId), Array(3).fill(requests[0].incarnationId));
});

test('broker registration reports terminal errors immediately', async (t) => {
  const register = t.mock.method(KafkaRaftPeerClient.prototype, 'registerBroker', async () => ({
    errorCode: clusterAuthorizationFailed,
    brokerEpoch: -1n,
  }));
  const lifecycle = new KafkaBrokerLifecycleManager(registrationContext());
  await assert.rejects(lifecycle.registerBrokerWithController(registrationLogManager(), {}),
    (error) => error instanceof KafkaBrokerError && error.errorCode === clusterAuthorizationFailed);
  assert.equal(register.mock.callCount(), 1);
});

test('controlled shutdown retries, honors stale epochs and completes after its deadline', async (t) => {
  let now = 1_000_000;
  t.mock.method(Date, 'now', () => now);
  const nativeTimeout = globalThis.setTimeout;
  const delays = [];
  t.mock.method(globalThis, 'setTimeout', (callback, delay, ...args) => {
    delays.push(delay);
    return nativeTimeout(callback, 0, ...args);
  });
  for (const mode of ['approved', 'stale', 'deadline']) {
    const calls = [];
    const fenced = [];
    let started = 0;
    const lifecycle = new KafkaBrokerLifecycleManager({ ...registrationContext(),
      onFenced: (next, previous) => fenced.push([next, previous]),
      sendHeartbeat: async (_logs, _controller, wantFence, wantShutdown) => {
        calls.push([wantFence, wantShutdown]);
        if (wantFence) {return undefined;}
        if (mode === 'stale') {throw new KafkaBrokerError(staleBrokerEpoch, 'stale epoch');}
        if (mode === 'deadline') {now += 30_001; return { shouldShutDown: false };}
        if (calls.length === 1) {return undefined;}
        if (calls.length === 2) {throw new Error('controller unavailable');}
        return { shouldShutDown: calls.length === 4 };
      },
    });
    lifecycle.brokerEpochValue = 42n;
    lifecycle.setBrokerFenced(false);
    await lifecycle.stopBrokerLifecycle({ getConfiguredBrokerIds: () => [1, 2] }, {}, true, () => {started += 1;});
    assert.equal(started, 1);
    assert.equal(lifecycle.brokerEpochValue, undefined);
    assert.equal(lifecycle.brokerFenced, true);
    assert.deepEqual(fenced, [[false, true], [true, false]]);
    assert.deepEqual(calls, [
      ...Array(mode === 'approved' ? 4 : 1).fill([false, true]), [true, true],
    ]);
  }
  assert.deepEqual(delays, [2_000, 2_000, 2_000]);
});

test('controlled shutdown reserves time for the remaining close steps', async (t) => {
  let now = 0;
  t.mock.method(Date, 'now', () => now);
  const nativeTimeout = globalThis.setTimeout;
  t.mock.method(globalThis, 'setTimeout', (callback, _delay, ...args) =>
    nativeTimeout(callback, 0, ...args));
  const requests = [];
  const lifecycle = new KafkaBrokerLifecycleManager({ ...registrationContext(),
    onFenced: () => {},
    sendHeartbeat: async (_logs, _controller, wantFence) => {
      requests.push(wantFence);
      if (!wantFence) {now += 2_500;}
      return { shouldShutDown: false };
    },
  });
  lifecycle.brokerEpochValue = 42n;
  await lifecycle.stopBrokerLifecycle({ getConfiguredBrokerIds: () => [1, 2] }, {}, true);
  assert.deepEqual(requests, [false, false, false, false, true]);
  assert.equal(now, 10_000);
});

test('a single broker can shut down without waiting for a leadership transfer', async () => {
  const requests = [];
  const lifecycle = new KafkaBrokerLifecycleManager({ ...registrationContext(), onFenced: () => {},
    sendHeartbeat: async (_logs, _controller, wantFence) => {requests.push(wantFence);},
  });
  lifecycle.brokerEpochValue = 42n;
  await lifecycle.stopBrokerLifecycle({ getConfiguredBrokerIds: () => [1] }, {}, true);
  assert.deepEqual(requests, [true]);
});

test('broker heartbeats follow controller changes and preserve terminal errors', async (t) => {
  const response = (errorCode) => ({ throttleTimeMs: 0, errorCode,
    isCaughtUp: true, isFenced: false, shouldShutDown: false });
  const endpoints = [1, 2, 3].map((nodeId) => ({ name: 'CONTROLLER', host: 'localhost', port: 9090 + nodeId }));
  const lifecycle = new KafkaBrokerLifecycleManager({ ...registrationContext(),
    getControllerEndpoints: () => endpoints,
  });
  const logs = { metadataLogHighWatermark: 12n };
  assert.equal(await lifecycle.sendBrokerHeartbeat(logs, {}), undefined);
  lifecycle.brokerEpochValue = 42n;
  const local = { isLeader: true, handleBrokerHeartbeatRequest: async (version, body) => {
    const request = decodeBrokerHeartbeatRequest(version, body);
    assert.equal(request.brokerEpoch, 42n);
    assert.equal(request.currentMetadataOffset, 12n);
    return encodeBrokerHeartbeatResponse(response(notController));
  } };
  let attempts = 0;
  const remote = t.mock.method(KafkaRaftPeerClient.prototype, 'brokerHeartbeat', async () => {
    attempts += 1;
    if (attempts === 1) {return response(brokerNotAvailable);}
    if (attempts === 2) {throw new Error('controller connection closed');}
    return response(0);
  });
  assert.deepEqual(await lifecycle.sendBrokerHeartbeat(logs, local, false), response(0));
  assert.equal(attempts, 3);
  remote.mock.restore();
  t.mock.method(KafkaRaftPeerClient.prototype, 'brokerHeartbeat', async () => response(staleBrokerEpoch));
  await assert.rejects(lifecycle.sendBrokerHeartbeat(logs, { isLeader: false }, true),
    (error) => error instanceof KafkaBrokerError && error.errorCode === staleBrokerEpoch);
  local.handleBrokerHeartbeatRequest = async () => encodeBrokerHeartbeatResponse(response(staleBrokerEpoch));
  await assert.rejects(lifecycle.sendBrokerHeartbeat(logs, local, true),
    (error) => error instanceof KafkaBrokerError && error.errorCode === staleBrokerEpoch);
});
