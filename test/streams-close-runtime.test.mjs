import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { closeKafkaStreamsResources } from '../dist/streams/streams-close-runtime.js';
import { claimKafkaStreamsStateDirectory, releaseKafkaStreamsStateDirectory } from '../dist/streams/streams-state-directory-runtime.js';

test('Streams closes every resource and reports the first shutdown failure', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'streams-close-'));
  t.after(() => rm(root, { recursive: true, force: true }));
  const stages = ['processor', 'global', 'restore', 'leave', 'control', 'consumer', 'client'];
  for (const failing of [[], ...stages.map((stage) => [stage]), stages]) {
    const calls = [];
    const logs = [];
    const failures = new Map(failing.map((stage) => [stage, new Error(stage)]));
    const invoke = (stage) => async (options) => {
      calls.push([stage, options]);
      if (failures.has(stage)) {throw failures.get(stage);}
    };
    const client = { disconnectAsync: invoke('client') };
    const token = Symbol();
    claimKafkaStreamsStateDirectory(root, 'app', token);
    const options = {
      processorRuntime: { close: invoke('processor') }, globalStoreRuntime: { close: invoke('global') },
      stateRestoreConsumer: { close: invoke('restore') }, groupMembership: { leave: invoke('leave') },
      controlConsumer: { close: invoke('control') }, consumers: [{ close: invoke('consumer') }],
      groupProtocol: 'classic', closeMembershipOperation: 'DEFAULT',
      transactionClients: new Map([[0, { client }]]), workerClients: [client], producerClients: [],
      globalStoreClients: new Map(), stateRestoreClient: undefined, client, clientOptions: { onLog: (event) => logs.push(event) },
      stateDirectory: root, applicationId: 'app', stateDirectoryClaimToken: token,
    };
    const closing = closeKafkaStreamsResources(options);
    const firstFailure = stages.find((stage) => stage !== 'leave' && failures.has(stage));
    if (firstFailure) {await assert.rejects(closing, (cause) => cause === failures.get(firstFailure));}
    else {await closing;}
    assert.deepEqual(calls.map(([stage]) => stage), stages);
    assert.deepEqual(calls.find(([stage]) => stage === 'control')[1], { groupMembershipOperation: 'REMAIN_IN_GROUP' });
    assert.equal(calls.find(([stage]) => stage === 'leave')[1], 'DEFAULT');
    assert.equal(logs.length, failures.has('leave') ? 1 : 0);
    if (logs.length) {assert.equal(logs[0].cause, failures.get('leave'));}
    claimKafkaStreamsStateDirectory(root, 'app', token);
    releaseKafkaStreamsStateDirectory(root, 'app', token);
  }
});
