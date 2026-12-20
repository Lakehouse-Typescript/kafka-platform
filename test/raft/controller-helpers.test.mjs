import assert from 'node:assert/strict';
import test from 'node:test';
import { brokerHeartbeatChangeFields } from '../../dist/raft/controller-helpers.js';

test('broker heartbeat transitions clear controlled shutdown when fencing or resuming', () => {
  const stopping = { fenced: false, inControlledShutdown: true };
  const fenced = { fenced: true, inControlledShutdown: false };
  const active = { fenced: false, inControlledShutdown: false };

  assert.deepEqual(brokerHeartbeatChangeFields(active, true, true, false), { inControlledShutdown: 1 });
  assert.deepEqual(brokerHeartbeatChangeFields(stopping, true, true, true), { fenced: 1, inControlledShutdown: -1 });
  assert.deepEqual(brokerHeartbeatChangeFields(stopping, true, false, true), { fenced: 1, inControlledShutdown: -1 });
  assert.deepEqual(brokerHeartbeatChangeFields(stopping, true, false, false), { inControlledShutdown: -1 });
  assert.deepEqual(brokerHeartbeatChangeFields(fenced, false, false, false), {});
  assert.deepEqual(brokerHeartbeatChangeFields(fenced, true, false, false), { fenced: -1 });
});
