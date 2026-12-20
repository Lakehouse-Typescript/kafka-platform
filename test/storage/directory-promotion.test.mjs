import assert from 'node:assert/strict';
import { mkdir, mkdtemp, readFile, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { KafkaLogManager } from '../../dist/storage/log-manager.js';

function fixture() {
  const events = [];
  const move = { topic: 'orders', topicId: 'topic', partition: 0, sourceDirectoryId: 'first',
    destinationDirectoryId: 'second', pathSuffix: '.future' };
  const future = {};
  const source = {
    beginRedirect() {events.push('begin');},
    async waitForPendingOperations() {events.push('drained');},
    async close() {events.push('closed');},
    finishRedirect(target) {assert.equal(target, future); events.push('redirected');},
    cancelRedirect() {events.push('cancelled');},
  };
  const manager = Object.create(KafkaLogManager.prototype);
  Object.assign(manager, {
    options: { onLog: ({ message }) => events.push(message) },
    topics: new Map([['orders', [source]]]),
    pendingDirectoryMoves: new Map([['key', move]]),
    futureLogs: new Map([['key', future]]),
    localDirectoryAssignments: new Map([['key', { directoryId: 'first' }]]),
    async syncFutureReplica() {return future;},
    replicaLogsMatch: () => true,
    async persistDirectoryState() {events.push('persisted');},
    notifyRecordsAppended() {events.push('notified');},
  });
  return { manager, move, source, future, events,
    promote: () => manager.promoteDirectoryMove('key', move, source, future) };
}

test('directory promotion cancels an incomplete redirect and keeps the move pending', async () => {
  for (const failure of ['sync', 'mismatch']) {
    const f = fixture();
    if (failure === 'sync') {f.manager.syncFutureReplica = async () => {throw new Error('sync failed');};}
    else {f.manager.replicaLogsMatch = () => false;}
    await assert.rejects(f.promote(), failure === 'sync' ? /sync failed/u : /not caught up/u);
    assert.deepEqual(f.events, ['begin', 'drained', 'cancelled']);
    assert.equal(f.manager.topics.get('orders')[0], f.source);
    assert.equal(f.manager.pendingDirectoryMoves.get('key'), f.move);
  }
});

test('directory promotion reports persistence failures and preserves the old files', async () => {
  const f = fixture();
  f.source.close = async () => {throw new Error('close failed');};
  f.manager.persistDirectoryState = async () => {throw new Error('state failed');};
  f.manager.partitionPath = () => {throw new Error('old files must be retained');};
  await f.promote();
  assert.equal(f.manager.topics.get('orders')[0], f.future);
  assert.equal(f.manager.localDirectoryAssignments.get('key').directoryId, 'second');
  assert.equal(f.manager.pendingDirectoryMoves.size, 0);
  assert.equal(f.manager.futureLogs.size, 0);
  assert.ok(f.events.some((event) => event.includes('closed with an error')));
  assert.ok(f.events.some((event) => event.includes('could not be saved')));
});

test('directory promotion removes old log files after saving the assignment', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-directory-promotion-'));
  t.after(() => rm(root, { recursive: true, force: true }));
  const oldPath = join(root, 'old');
  await writeFile(`${oldPath}.log`, 'old data');
  const f = fixture();
  f.manager.partitionPath = () => oldPath;
  await f.promote();
  assert.deepEqual(f.events, ['begin', 'drained', 'closed', 'redirected', 'notified', 'persisted']);
  await assert.rejects(readFile(`${oldPath}.log`), { code: 'ENOENT' });
});

test('directory promotion keeps the new assignment when old file cleanup fails', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-directory-cleanup-'));
  t.after(() => rm(root, { recursive: true, force: true }));
  const oldPath = join(root, 'old');
  await mkdir(`${oldPath}.log`);
  const f = fixture();
  f.manager.partitionPath = () => oldPath;
  await f.promote();
  assert.equal(f.manager.topics.get('orders')[0], f.future);
  assert.equal(f.manager.localDirectoryAssignments.get('key').directoryId, 'second');
  assert.ok(f.events.includes('persisted'));
  assert.ok(f.events.some((event) => event.includes('old log files') && event.includes('could not be removed')));
});

test('directory promotion does not resurrect a topic removed while closing its source', async () => {
  const f = fixture();
  f.source.close = async () => {
    f.events.push('closed');
    f.manager.topics.delete('orders');
  };
  await assert.rejects(f.promote(), /topic orders disappeared/u);
  assert.equal(f.manager.topics.has('orders'), false);
  assert.deepEqual(f.events, ['begin', 'drained', 'closed']);

  const stale = fixture();
  stale.manager.pendingDirectoryMoves.delete('key');
  await stale.promote();
  assert.deepEqual(stale.events, []);
});
