import assert from 'node:assert/strict';
import { performance } from 'node:perf_hooks';
import { setImmediate as nextTurn } from 'node:timers/promises';
import test from 'node:test';
import { KafkaBrokerConnectionManager } from '../dist/broker/connection-manager.js';

test('request logging and observers fail independently', async () => {
  const events = [];
  const manager = new KafkaBrokerConnectionManager({
    shouldLogRequest: () => true,
    onRequestLog(event) {events.push(['log', event]); throw new Error('logger failed');},
    async onRequest(event) {events.push(['observer', event]); throw new Error('observer failed');},
  });
  const request = {apiKey: 3, apiVersion: 1, correlationId: 7, clientId: 'client', body: Uint8Array.of(1)};
  const quota = {throttleTimeMs: 5, awaitedWaitMs: 0};
  const outcome = {succeeded: true, responseBytes: 2};
  manager.notifyRequestObserver(request, 'broker', 'PLAINTEXT', performance.now(), quota, outcome, undefined);
  await nextTurn();
  assert.deepEqual(events.map(([kind]) => kind), ['log', 'observer']);
  assert.equal(events[0][1], events[1][1]);
  assert.equal(events[0][1].requestBytes, 1);
  assert.equal(events[0][1].throttleTimeMs, 5);

  const logOnly = new KafkaBrokerConnectionManager({shouldLogRequest: () => true, onRequestLog: (event) => events.push(['log-only', event])});
  logOnly.notifyRequestObserver(request, 'broker', 'PLAINTEXT', performance.now(), quota, outcome, undefined);
  assert.equal(events.at(-1)[0], 'log-only');
});
