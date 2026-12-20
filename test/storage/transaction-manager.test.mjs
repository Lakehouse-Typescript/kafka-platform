import assert from 'node:assert/strict';
import test from 'node:test';
import { chmod, mkdir, mkdtemp, readFile, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { encodeRecordBatch } from '../../dist/protocol/produce.js';
import { encodeTransactionLogKey, transactionStatePartition } from '../../dist/protocol/transaction-state.js';
import { KafkaProduceError } from '../../dist/errors.js';
import { KafkaLogManager } from '../../dist/storage/log-manager.js';
import { KafkaProducerIdManager } from '../../dist/storage/producer-id-manager.js';
import { KafkaTransactionManager } from '../../dist/storage/transaction-manager.js';
import { formatKafkaStorage } from '../../dist/storage/storage-format.js';

const clusterId = 'AQEBAQEBAQEBAQEBAQEBAQ';

async function createFixture(t) {
  const root = await mkdtemp(join(tmpdir(), 'kafka-transaction-manager-'));
  const logDirectory = join(root, 'store');
  const transactionDirectory = join(root, 'transactions');
  await formatKafkaStorage({ logDirectory, clusterId, nodeId: 1 });
  const logManager = await KafkaLogManager.open({
    logDirectory,
    nodeId: 1,
    maxBatchBytes: 1_000_000,
    defaultPartitions: 1,
    logRetentionCheckIntervalMs: 60_000,
  });
  let nextProducerId = 10n;
  const producerIdManager = KafkaProducerIdManager.open(async () => {
    const producerIdStart = nextProducerId;
    nextProducerId += 100n;
    return { producerIdStart, producerIdLen: 100 };
  });
  let transactionManager;
  t.after(async () => {
    await transactionManager?.close();
    await producerIdManager.close();
    await logManager.close();
    await rm(root, { recursive: true, force: true });
  });
  return {
    root,
    logDirectory,
    transactionDirectory,
    logManager,
    producerIdManager,
    async openTransactionManager(options = {}, isControllerLeader = true) {
      transactionManager = await KafkaTransactionManager.open(
        transactionDirectory,
        logManager,
        producerIdManager,
        isControllerLeader,
        { writeTransactionMarkers: async () => {}, ...options },
      );
      return transactionManager;
    },
    replaceTransactionManager(manager) {
      transactionManager = manager;
    },
  };
}

function transactionalBatch(producerId, producerEpoch, isTransactional = true) {
  return encodeRecordBatch([{ key: 'key', value: 'value', timestamp: 100 }], 1_000_000, {
    producerId,
    producerEpoch,
    baseSequence: 0,
    isTransactional,
  });
}

test('transaction manager runs produce, commit, abort, fencing, and administration flows', async (t) => {
  const fixture = await createFixture(t);
  await fixture.logManager.createTopicIfAbsent('orders', 1, 100);
  const markers = [];
  const manager = await fixture.openTransactionManager({
    maxTransactionTimeoutMs: 60_000,
    writeTransactionMarkers: async (marker) => markers.push(marker),
  });

  assert.equal(manager.transactionCoordinatorError('txn-commit'), 0);
  assert.equal(manager.describeTransaction('').errorCode, 42);
  assert.deepEqual(await manager.describeTransactionAsync(''), manager.describeTransaction(''));
  assert.equal(manager.describeTransaction('absent').errorCode, 105);
  assert.equal(manager.listTransactions({
    transactionalIdPattern: '[',
  }).errorCode, 128);

  assert.equal((await manager.initProducerId('', 10_000)).errorCode, 42);
  assert.equal((await manager.initProducerId('txn-commit', 0)).errorCode, 50);
  const originalGetFeatureLevel = fixture.logManager.getFeatureLevel;
  fixture.logManager.getFeatureLevel = (featureName) => featureName === 'transaction.version'
    ? 1
    : originalGetFeatureLevel.call(fixture.logManager, featureName);
  try {
    assert.equal((await manager.initProducerId('txn-commit', 10_000, { keepPreparedTxn: true })).errorCode, 35);
  } finally {
    fixture.logManager.getFeatureLevel = originalGetFeatureLevel;
  }
  assert.equal((await manager.initProducerId('txn-commit', 10_000, { enable2Pc: true })).errorCode, 53);
  assert.equal((await manager.initProducerId('txn-commit', 10_000, { expectedProducerId: 1n })).errorCode, 42);

  const identity = await manager.initProducerId('txn-commit', 30_000);
  assert.deepEqual(identity, { errorCode: 0, producerId: 10n, producerEpoch: 0 });
  assert.equal((await manager.initProducerId('txn-commit', 30_000, {
    expectedProducerId: 11n,
    expectedProducerEpoch: 0,
  })).errorCode, 90);
  assert.equal(await manager.addPartitions('unknown', 99n, 0, []), 49);
  assert.equal(await manager.validateTransactionalOffsetCommit('txn-commit', identity.producerId, 0), 48);
  assert.equal(await manager.addPartitions('txn-commit', identity.producerId, 1, []), 90);
  assert.equal(await manager.addPartitions('txn-commit', identity.producerId, identity.producerEpoch, []), 0);
  assert.deepEqual(manager.describeTransaction('txn-commit'), {
    errorCode: 0,
    transactionalId: 'txn-commit',
    transactionState: 'Empty',
    transactionTimeoutMs: 30_000,
    transactionStartTimeMs: -1n,
    producerId: identity.producerId,
    producerEpoch: identity.producerEpoch,
    topics: [],
  });

  const ordersPartition = { topic: 'orders', partition: 0 };
  await assert.rejects(manager.appendCoordinatorGeneratedTransactionalBatch(
    'txn-commit', identity.producerId, identity.producerEpoch, 'orders', 0, [{ key: 'early', value: 'record' }],
  ), /does not match an active transaction/u);
  assert.equal(await manager.addPartitions('txn-commit', identity.producerId, 0, [ordersPartition]), 0);
  assert.equal(await manager.addPartitions('txn-commit', identity.producerId, 0, [ordersPartition]), 0);
  assert.equal(await manager.addOffsetsToTransaction('txn-commit', identity.producerId, 0, 3), 0);
  assert.equal(await manager.validateTransactionalOffsetCommit('txn-commit', identity.producerId, 0), 0);
  assert.deepEqual(manager.describeTransaction('txn-commit').topics, [
    { name: '__consumer_offsets', partitions: [3] },
    { name: 'orders', partitions: [0] },
  ]);

  await assert.rejects(manager.appendTransactional(
    'txn-commit', 'orders', 0, transactionalBatch(identity.producerId, 0, false), 0,
  ), /metadata is invalid/u);
  await assert.rejects(manager.appendTransactional(
    'txn-commit', 'orders', 0, transactionalBatch(identity.producerId + 1n, 0), 0,
  ), /does not match an active transaction/u);
  assert.equal(await manager.appendTransactional(
    'txn-commit', 'orders', 0, transactionalBatch(identity.producerId, 0), 0,
  ), 0n);
  const originalGetTopic = fixture.logManager.getTopic;
  fixture.logManager.getTopic = function getTopicWithoutOrders(name) {
    return name === 'orders' ? undefined : originalGetTopic.call(this, name);
  };
  try {
    await assert.rejects(manager.appendTransactional(
      'txn-commit', 'orders', 0, transactionalBatch(identity.producerId, 0), 0,
    ), (cause) => cause?.errorCode === 3);
    await assert.rejects(manager.appendCoordinatorGeneratedTransactionalBatch(
      'txn-commit', identity.producerId, 0, 'orders', 0, [{ key: 'missing', value: 'partition' }],
    ), (cause) => cause?.errorCode === 3);
  } finally {
    fixture.logManager.getTopic = originalGetTopic;
  }
  const originalPartitionMetadata = fixture.logManager.getTopicPartitionMetadata;
  fixture.logManager.getTopicPartitionMetadata = function withoutLeaderMetadata(name) {
    return name === 'orders' ? [] : originalPartitionMetadata.call(this, name);
  };
  try {
    await assert.rejects(manager.appendCoordinatorGeneratedTransactionalBatch(
      'txn-commit', identity.producerId, 0, 'orders', 0, [{ key: 'missing', value: 'leader' }],
    ), /has no leader metadata/u);
  } finally {
    fixture.logManager.getTopicPartitionMetadata = originalPartitionMetadata;
  }
  assert.equal(await manager.appendCoordinatorGeneratedTransactionalBatch(
    'txn-commit', identity.producerId, 0, 'orders', 0, [{ key: 'coordinator', value: 'offset' }],
  ), 1n);

  assert.deepEqual(await manager.endTransaction('txn-commit', 99n, 0, true), {
    errorCode: 49, producerId: -1n, producerEpoch: -1,
  });
  assert.deepEqual(await manager.endTransaction(
    'txn-commit', identity.producerId, identity.producerEpoch, true,
  ), { errorCode: 0, producerId: identity.producerId, producerEpoch: 0 });
  assert.equal(markers.length, 1);
  assert.equal(markers[0]?.committed, true);
  assert.deepEqual(markers[0]?.partitions, [ordersPartition, { topic: '__consumer_offsets', partition: 3 }]);
  assert.equal(manager.describeTransaction('txn-commit').transactionState, 'CompleteCommit');
  assert.equal(await manager.validateTransactionalOffsetCommit('txn-commit', identity.producerId, 0), 48);
  assert.equal((await manager.endTransaction('txn-commit', identity.producerId, 0, true)).errorCode, 0);
  assert.equal((await manager.endTransaction('txn-commit', identity.producerId, 0, false)).errorCode, 48);
  assert.equal((await manager.endTransaction('txn-commit', identity.producerId, 0, true, 5)).errorCode, 48);

  const filtered = manager.listTransactions({
    stateFilters: ['CompleteCommit', 'UnknownState'],
    producerIdFilters: [identity.producerId],
    transactionalIdPattern: '^txn-commit$',
  });
  assert.deepEqual(filtered.unknownStateFilters, ['UnknownState']);
  assert.deepEqual(filtered.transactionStates.map(({ transactionalId }) => transactionalId), ['txn-commit']);
  assert.deepEqual(manager.listTransactions({ stateFilters: ['CompleteAbort'] }).transactionStates, []);
  assert.deepEqual(manager.listTransactions({ durationFilterMs: 9_000_000_000_000n }).transactionStates, []);
  assert.deepEqual(manager.listTransactions({ producerIdFilters: [999n] }).transactionStates, []);
  assert.deepEqual(manager.listTransactions({ transactionalIdPattern: '^unmatched$' }).transactionStates, []);
  assert.equal((await manager.endTransaction('missing-transaction', identity.producerId,
    identity.producerEpoch, true)).errorCode, 49);

  const abortIdentity = await manager.initProducerId('txn-abort', 10_000);
  assert.equal(await manager.addPartitions('txn-abort', abortIdentity.producerId, 0, [ordersPartition]), 0);
  assert.equal((await manager.endTransaction('txn-abort', abortIdentity.producerId, 0, false)).errorCode, 0);
  assert.equal(markers.at(-1)?.committed, false);
  assert.equal(manager.describeTransaction('txn-abort').transactionState, 'CompleteAbort');
  assert.deepEqual(manager.listTransactions({ stateFilters: ['CompleteAbort'] })
    .transactionStates.map(({ transactionalId }) => transactionalId), ['txn-abort']);

  const emptyIdentity = await manager.initProducerId('txn-empty', 10_000);
  assert.equal((await manager.endTransaction('txn-empty', emptyIdentity.producerId, 0, true)).errorCode, 48);
  assert.equal((await manager.endTransaction('txn-empty', emptyIdentity.producerId, 0, true, 5)).errorCode, 48);
  assert.equal((await manager.endTransaction('txn-empty', emptyIdentity.producerId, 0, false, 5)).errorCode, 0);
  assert.equal(manager.describeTransaction('txn-empty').transactionState, 'CompleteAbort');

  await manager.close();
  const twoPcManager = await fixture.openTransactionManager({ transaction2PcEnabled: true });
  const twoPcIdentity = await twoPcManager.initProducerId('txn-two-pc', 0, { enable2Pc: true });
  assert.equal(twoPcIdentity.errorCode, 0);
  assert.equal(twoPcManager.describeTransaction('txn-two-pc').transactionTimeoutMs, 0x7fff_ffff);
  assert.equal((await twoPcManager.endTransaction('txn-two-pc', twoPcIdentity.producerId,
    twoPcIdentity.producerEpoch, false, 5)).errorCode, 0);

  await twoPcManager.close();
  assert.equal(await twoPcManager.close(), undefined);
  await assert.rejects(twoPcManager.initProducerId('closed', 10_000), /manager is closed/u);
});

test('transaction manager reports unavailable coordinators and validates its options', async (t) => {
  const fixture = await createFixture(t);
  const unavailable = await fixture.openTransactionManager({}, false);
  assert.equal(unavailable.transactionCoordinatorError('txn'), 15);
  assert.equal(unavailable.describeTransaction('txn').errorCode, 15);
  assert.equal(unavailable.listTransactions({}).errorCode, 15);
  assert.equal((await unavailable.initProducerId('txn', 10_000)).errorCode, 15);
  assert.equal(await unavailable.validateTransactionalOffsetCommit('txn', 1n, 0), 15);
  assert.equal(await unavailable.addPartitions('txn', 1n, 0, []), 15);
  assert.equal((await unavailable.endTransaction('txn', 1n, 0, true)).errorCode, 15);
  await assert.rejects(unavailable.appendTransactional('txn', 'orders', 0, new Uint8Array(), 0),
    /coordinator is not available/u);
  await assert.rejects(KafkaTransactionManager.open(
    fixture.transactionDirectory,
    fixture.logManager,
    fixture.producerIdManager,
    false,
    { maxTransactionTimeoutMs: 0, writeTransactionMarkers: async () => {} },
  ), /maximum transaction timeout/u);
});

test('transaction manager follows transaction-state partition leadership and reloads its new epoch', async (t) => {
  const fixture = await createFixture(t);
  await fixture.logManager.ensureTopic('__transaction_state', 50);
  const getTopicPartitionMetadata = fixture.logManager.getTopicPartitionMetadata;
  let leaderId = 1;
  let epochBump = 0;
  fixture.logManager.getTopicPartitionMetadata = function transactionMetadata(topic) {
    const metadata = getTopicPartitionMetadata.call(this, topic);
    return topic === '__transaction_state'
      ? metadata.map((partition) => ({
        ...partition,
        leaderId,
        leaderEpoch: (partition.leaderEpoch ?? 0) + epochBump,
      }))
      : metadata;
  };

  const firstBroker = await fixture.openTransactionManager({ brokerId: 1 });
  const firstIdentity = await firstBroker.initProducerId('txn-leader-change', 10_000);
  assert.equal(firstIdentity.errorCode, 0);
  assert.equal((await firstBroker.describeTransactionAsync('txn-leader-change')).errorCode, 0);

  leaderId = 2;
  epochBump += 1;
  const secondBroker = await fixture.openTransactionManager({ brokerId: 2 });
  const nextIdentity = await secondBroker.initProducerId('txn-leader-change', 10_000);
  assert.deepEqual(nextIdentity, {
    errorCode: 0,
    producerId: firstIdentity.producerId,
    producerEpoch: firstIdentity.producerEpoch + 1,
  });
  assert.equal(await firstBroker.addPartitions('txn-leader-change', firstIdentity.producerId, 0, []), 16);
  assert.deepEqual((await secondBroker.listTransactionsAsync({})).transactionStates.map(({ transactionalId }) =>
    transactionalId), ['txn-leader-change']);

  epochBump += 1;
  assert.equal((await secondBroker.describeTransactionAsync('txn-leader-change')).producerEpoch,
    nextIdentity.producerEpoch);
  await firstBroker.close();
});

test('initializing an existing transaction completes its old outcome before advancing the epoch', async (t) => {
  const fixture = await createFixture(t);
  await fixture.logManager.createTopicIfAbsent('orders', 1, 100);
  let failNextMarker = false;
  const markers = [];
  const manager = await fixture.openTransactionManager({
    writeTransactionMarkers: async (marker) => {
      markers.push(marker);
      if (failNextMarker) {
        failNextMarker = false;
        throw new KafkaProduceError(7, 'marker write failed');
      }
    },
  });

  const ongoingIdentity = await manager.initProducerId('txn-init-abort', 10_000);
  assert.equal(await manager.addPartitions('txn-init-abort', ongoingIdentity.producerId,
    ongoingIdentity.producerEpoch, [{ topic: 'orders', partition: 0 }]), 0);
  const nextIdentity = await manager.initProducerId('txn-init-abort', 10_000);
  assert.deepEqual(nextIdentity, {
    errorCode: 0,
    producerId: ongoingIdentity.producerId,
    producerEpoch: ongoingIdentity.producerEpoch + 2,
  });
  assert.equal(markers[0]?.committed, false);
  assert.equal(manager.describeTransaction('txn-init-abort').transactionState, 'Empty');

  const preparedIdentity = await manager.initProducerId('txn-init-retry', 10_000);
  assert.equal(await manager.addPartitions('txn-init-retry', preparedIdentity.producerId,
    preparedIdentity.producerEpoch, [{ topic: 'orders', partition: 0 }]), 0);
  failNextMarker = true;
  await assert.rejects(manager.initProducerId('txn-init-retry', 10_000), /marker write failed/u);
  assert.equal(manager.describeTransaction('txn-init-retry').transactionState, 'PrepareAbort');
  const retriedIdentity = await manager.initProducerId('txn-init-retry', 10_000);
  assert.deepEqual(retriedIdentity, {
    errorCode: 0,
    producerId: preparedIdentity.producerId,
    producerEpoch: preparedIdentity.producerEpoch + 2,
  });
  assert.equal(manager.describeTransaction('txn-init-retry').transactionState, 'Empty');
});

test('transaction manager migrates legacy state and retries epoch-overflow completion', async (t) => {
  const fixture = await createFixture(t);
  await mkdir(fixture.transactionDirectory, { recursive: true });
  await writeFile(join(fixture.transactionDirectory, 'transaction-state.json'), JSON.stringify({
    version: 1,
    transactions: [{
      transactionalId: 'txn-legacy',
      producerId: '17',
      producerEpoch: 0x7ffe,
      transactionTimeoutMs: 30_000,
      transactionStartTimeMs: 1,
      status: 'ongoing',
      partitions: [],
      lastOutcome: null,
      lastUpdateTimeMs: 1,
    }],
  }));
  const manager = await fixture.openTransactionManager({});
  assert.equal(manager.describeTransaction('txn-legacy').transactionState, 'Ongoing');
  await readFile(join(fixture.transactionDirectory, 'transaction-state.json.migrated'));

  const completed = await manager.endTransaction('txn-legacy', 17n, 0x7ffe, true, 5);
  assert.deepEqual(completed, { errorCode: 0, producerId: 10n, producerEpoch: 0 });
  assert.deepEqual(await manager.endTransaction('txn-legacy', 17n, 0x7ffe, true, 5), completed);
  assert.equal((await manager.endTransaction('txn-legacy', 17n, 0x7ffe, false, 5)).errorCode, 48);
  assert.equal(manager.describeTransaction('txn-legacy').transactionState, 'CompleteCommit');

  await manager.close();
  const recovered = await KafkaTransactionManager.open(
    fixture.transactionDirectory,
    fixture.logManager,
    fixture.producerIdManager,
    true,
    { writeTransactionMarkers: async () => {} },
  );
  fixture.replaceTransactionManager(recovered);
  assert.equal(recovered.describeTransaction('txn-legacy').transactionState, 'CompleteCommit');
  assert.equal(recovered.describeTransaction('txn-legacy').producerId, 10n);
});

test('legacy transaction migration preserves an existing archive', async (t) => {
  const fixture = await createFixture(t);
  await mkdir(fixture.transactionDirectory, { recursive: true });
  const statePath = join(fixture.transactionDirectory, 'transaction-state.json');
  const legacy = JSON.stringify({ version: 1, transactions: [{
    transactionalId: 'txn-legacy', producerId: '17', producerEpoch: 0,
    transactionTimeoutMs: 30_000, transactionStartTimeMs: null, status: 'empty',
    partitions: [], lastOutcome: null,
  }] });
  await writeFile(statePath, legacy);
  await writeFile(`${statePath}.migrated`, 'previous archive');
  const manager = await fixture.openTransactionManager();
  assert.equal(manager.describeTransaction('txn-legacy').producerId, 17n);
  assert.equal(await readFile(`${statePath}.migrated`, 'utf8'), 'previous archive');
  assert.equal(await readFile(statePath, 'utf8'), legacy);
});

test('legacy transaction migration reports an unwritable archive directory', async (t) => {
  if (process.platform === 'win32' || process.getuid?.() === 0) {
    t.skip('Requires POSIX permissions for an unprivileged user');
    return;
  }
  const fixture = await createFixture(t);
  await mkdir(fixture.transactionDirectory, { recursive: true });
  await writeFile(join(fixture.transactionDirectory, 'transaction-state.json'), JSON.stringify({
    version: 1, transactions: [{ transactionalId: 'txn-legacy', producerId: '17', producerEpoch: 0,
      transactionTimeoutMs: 30_000, transactionStartTimeMs: null, status: 'empty',
      partitions: [], lastOutcome: null }],
  }));
  await chmod(fixture.transactionDirectory, 0o555);
  try {
    await assert.rejects(fixture.openTransactionManager(), /legacy transaction state could not be archived/u);
  } finally {
    await chmod(fixture.transactionDirectory, 0o755);
  }
});

test('transaction manager retries prepared outcomes and expires timed-out transactions', async (t) => {
  const fixture = await createFixture(t);
  await fixture.logManager.createTopicIfAbsent('orders', 1, 100);
  let failNextMarker = false;
  const manager = await fixture.openTransactionManager({
    brokerId: 1,
    maxTransactionTimeoutMs: 1_000,
    writeTransactionMarkers: async () => {
      if (failNextMarker) {
        failNextMarker = false;
        throw new KafkaProduceError(7, 'marker write failed');
      }
    },
  });

  const commitIdentity = await manager.initProducerId('txn-prepared-commit', 500);
  assert.equal(await manager.addPartitions('txn-prepared-commit', commitIdentity.producerId,
    commitIdentity.producerEpoch, [{ topic: 'orders', partition: 0 }]), 0);
  failNextMarker = true;
  assert.equal((await manager.endTransaction('txn-prepared-commit', commitIdentity.producerId,
    commitIdentity.producerEpoch, true, 5)).errorCode, 7);
  assert.equal(manager.describeTransaction('txn-prepared-commit').transactionState, 'PrepareCommit');
  assert.equal((await manager.initProducerId('txn-prepared-commit', 500, { keepPreparedTxn: true })).errorCode, 51);
  assert.deepEqual(await manager.verifyPartitions('txn-prepared-commit', commitIdentity.producerId,
    commitIdentity.producerEpoch, [{ topic: 'orders', partition: 0 }]), [90]);
  assert.equal(await manager.addPartitions('txn-prepared-commit', commitIdentity.producerId,
    commitIdentity.producerEpoch + 1, [{ topic: 'orders', partition: 0 }]), 51);
  assert.equal((await manager.endTransaction('txn-prepared-commit', commitIdentity.producerId,
    commitIdentity.producerEpoch, false, 5)).errorCode, 48);
  assert.equal((await manager.endTransaction('txn-prepared-commit', commitIdentity.producerId,
    commitIdentity.producerEpoch + 1, false, 4)).errorCode, 51);
  const committed = await manager.endTransaction('txn-prepared-commit', commitIdentity.producerId,
    commitIdentity.producerEpoch, true, 5);
  assert.deepEqual(committed, {
    errorCode: 0,
    producerId: commitIdentity.producerId,
    producerEpoch: commitIdentity.producerEpoch + 1,
  });
  assert.equal((await manager.endTransaction('txn-prepared-commit', commitIdentity.producerId,
    commitIdentity.producerEpoch, true, 5)).errorCode, 0);
  assert.equal((await manager.endTransaction('txn-prepared-commit', commitIdentity.producerId,
    commitIdentity.producerEpoch, false, 5)).errorCode, 48);

  const abortIdentity = await manager.initProducerId('txn-prepared-abort', 500);
  assert.equal(await manager.addPartitions('txn-prepared-abort', abortIdentity.producerId,
    abortIdentity.producerEpoch, [{ topic: 'orders', partition: 0 }]), 0);
  failNextMarker = true;
  assert.equal((await manager.endTransaction('txn-prepared-abort', abortIdentity.producerId,
    abortIdentity.producerEpoch, false)).errorCode, 7);
  assert.deepEqual(await manager.verifyPartitions('txn-prepared-abort', abortIdentity.producerId,
    abortIdentity.producerEpoch, [{ topic: 'orders', partition: 0 }]), [51]);
  await manager.abortExpiredTransactions();
  assert.equal(manager.describeTransaction('txn-prepared-abort').transactionState, 'CompleteAbort');
  assert.equal((await manager.endTransaction('txn-prepared-abort', abortIdentity.producerId,
    abortIdentity.producerEpoch, false)).errorCode, 0);
  assert.equal((await manager.endTransaction('txn-prepared-abort', abortIdentity.producerId,
    abortIdentity.producerEpoch, true)).errorCode, 48);

  const expiredIdentity = await manager.initProducerId('txn-expired', 1);
  assert.equal(await manager.addPartitions('txn-expired', expiredIdentity.producerId,
    expiredIdentity.producerEpoch, [{ topic: 'orders', partition: 0 }]), 0);
  const expiredState = manager.transactions.get('txn-expired');
  assert.ok(expiredState);
  manager.transactions.set('txn-expired', { ...expiredState, transactionStartTimeMs: Date.now() - 10 });
  await manager.abortExpiredTransactions();
  assert.equal(manager.describeTransaction('txn-expired').transactionState, 'CompleteAbort');
});

test('standalone transaction coordinators expire transactions at their timeout', async (t) => {
  const fixture = await createFixture(t);
  await fixture.logManager.createTopicIfAbsent('orders', 1, 100);
  let now = Date.now();
  t.mock.method(Date, 'now', () => now);
  const markers = [];
  const manager = await fixture.openTransactionManager({
    writeTransactionMarkers: async (marker) => markers.push(marker),
  });
  const identity = await manager.initProducerId('standalone-timeout', 1_000);
  assert.equal(identity.errorCode, 0);
  assert.equal(await manager.addPartitions('standalone-timeout', identity.producerId, identity.producerEpoch,
    [{ topic: 'orders', partition: 0 }]), 0);
  now += 999;
  await manager.abortExpiredTransactions();
  assert.equal(manager.describeTransaction('standalone-timeout').transactionState, 'Ongoing');
  assert.equal(markers.length, 0);
  now += 1;
  await manager.abortExpiredTransactions();
  assert.equal(manager.describeTransaction('standalone-timeout').transactionState, 'CompleteAbort');
  assert.equal(markers.length, 1);
  assert.equal(markers[0].committed, false);

  const pending = await manager.initProducerId('standalone-recovered', 1_000);
  assert.equal(await manager.addPartitions('standalone-recovered', pending.producerId, pending.producerEpoch,
    [{ topic: 'orders', partition: 0 }]), 0);
  await manager.close();
  const recovered = await fixture.openTransactionManager({
    writeTransactionMarkers: async (marker) => markers.push(marker),
  });
  now += 1_000;
  await recovered.abortExpiredTransactions();
  assert.equal(recovered.describeTransaction('standalone-recovered').transactionState, 'CompleteAbort');
  assert.equal(markers.length, 2);
  assert.equal(markers[1].committed, false);
});

test('transaction manager handles completion retries across API versions and propagates expiry failures', async (t) => {
  const fixture = await createFixture(t);
  await fixture.logManager.createTopicIfAbsent('orders', 1, 100);
  let failNextMarker = false;
  const manager = await fixture.openTransactionManager({
    brokerId: 1,
    writeTransactionMarkers: async () => {
      if (failNextMarker) {
        failNextMarker = false;
        throw new KafkaProduceError(7, 'marker write failed');
      }
    },
  });

  const preparedIdentity = await manager.initProducerId('txn-versioned-prepare', 10_000);
  assert.equal(await manager.addPartitions('txn-versioned-prepare', preparedIdentity.producerId,
    preparedIdentity.producerEpoch, [{ topic: 'orders', partition: 0 }]), 0);
  failNextMarker = true;
  assert.equal((await manager.endTransaction('txn-versioned-prepare', preparedIdentity.producerId,
    preparedIdentity.producerEpoch, true)).errorCode, 7);
  assert.equal((await manager.endTransaction('txn-versioned-prepare', preparedIdentity.producerId,
    preparedIdentity.producerEpoch, true, 5)).errorCode, 51);
  assert.equal((await manager.endTransaction('txn-versioned-prepare', preparedIdentity.producerId,
    preparedIdentity.producerEpoch, false, 5)).errorCode, 48);
  assert.equal((await manager.endTransaction('txn-versioned-prepare', preparedIdentity.producerId,
    preparedIdentity.producerEpoch, false)).errorCode, 51);
  assert.equal((await manager.endTransaction('txn-versioned-prepare', preparedIdentity.producerId,
    preparedIdentity.producerEpoch, true)).errorCode, 0);
  assert.equal((await manager.endTransaction('txn-versioned-prepare', preparedIdentity.producerId,
    preparedIdentity.producerEpoch, true, 5)).errorCode, 48);

  const abortedIdentity = await manager.initProducerId('txn-versioned-abort', 10_000);
  assert.equal(await manager.addPartitions('txn-versioned-abort', abortedIdentity.producerId,
    abortedIdentity.producerEpoch, [{ topic: 'orders', partition: 0 }]), 0);
  assert.equal((await manager.endTransaction('txn-versioned-abort', abortedIdentity.producerId,
    abortedIdentity.producerEpoch, false, 5)).errorCode, 0);
  assert.equal((await manager.endTransaction('txn-versioned-abort', abortedIdentity.producerId,
    abortedIdentity.producerEpoch + 1, true, 5)).errorCode, 48);

  const expiredIdentity = await manager.initProducerId('txn-expiry-storage-error', 1);
  assert.equal(await manager.addPartitions('txn-expiry-storage-error', expiredIdentity.producerId,
    expiredIdentity.producerEpoch, [{ topic: 'orders', partition: 0 }]), 0);
  await new Promise((resolve) => setTimeout(resolve, 10));
  const getTopicPartitionMetadata = fixture.logManager.getTopicPartitionMetadata;
  fixture.logManager.getTopicPartitionMetadata = () => { throw new Error('transaction metadata unavailable'); };
  try {
    await assert.rejects(manager.abortExpiredTransactions(), /transaction metadata unavailable/u);
    assert.equal(manager.transactions.get('txn-expiry-storage-error')?.status, 'ongoing');
  } finally {
    fixture.logManager.getTopicPartitionMetadata = getTopicPartitionMetadata;
  }
  await manager.abortExpiredTransactions();
  assert.equal(manager.describeTransaction('txn-expiry-storage-error').transactionState, 'CompleteAbort');
});

test('transaction manager converts marker transport failures into coordinator errors and retries', async (t) => {
  const fixture = await createFixture(t);
  await fixture.logManager.createTopicIfAbsent('orders', 1, 100);
  let failMarker = true;
  const manager = await fixture.openTransactionManager({
    writeTransactionMarkers: async () => {
      if (failMarker) {
        throw new Error('marker transport unavailable');
      }
    },
  });
  const identity = await manager.initProducerId('txn-marker-transport', 10_000);
  assert.equal(await manager.addPartitions('txn-marker-transport', identity.producerId,
    identity.producerEpoch, [{ topic: 'orders', partition: 0 }]), 0);

  assert.equal((await manager.endTransaction('txn-marker-transport', identity.producerId,
    identity.producerEpoch, true)).errorCode, 15);
  assert.equal(manager.describeTransaction('txn-marker-transport').transactionState, 'PrepareCommit');
  failMarker = false;
  assert.equal((await manager.endTransaction('txn-marker-transport', identity.producerId,
    identity.producerEpoch, true)).errorCode, 0);
  assert.equal(manager.describeTransaction('txn-marker-transport').transactionState, 'CompleteCommit');
});

test('transaction manager preserves prepared identities and verifies partition membership', async (t) => {
  const fixture = await createFixture(t);
  await fixture.logManager.createTopicIfAbsent('orders', 1, 100);
  const getFeatureLevel = fixture.logManager.getFeatureLevel;
  fixture.logManager.getFeatureLevel = (name) => name === 'transaction.version'
    ? 2 : getFeatureLevel.call(fixture.logManager, name);
  const manager = await fixture.openTransactionManager({ transaction2PcEnabled: true });
  const partition = { topic: 'orders', partition: 0 };
  const other = { topic: 'orders', partition: 1 };
  const identity = await manager.initProducerId('prepared', 10_000);
  assert.deepEqual(await manager.verifyPartitions('missing', 0n, 0, [partition]), [49]);
  assert.deepEqual(await manager.verifyPartitions('prepared', identity.producerId, 1, [partition]), [90]);
  assert.deepEqual(await manager.verifyPartitions('prepared', identity.producerId, 0, [partition], 47), [47]);
  assert.equal(await manager.addPartitions('prepared', identity.producerId, 0, [partition]), 0);
  assert.deepEqual(await manager.verifyPartitions('prepared', identity.producerId, 0, [partition, other]), [0, 120]);
  assert.equal((await manager.initProducerId('prepared', 10_000, {
    keepPreparedTxn: true, expectedProducerId: identity.producerId, expectedProducerEpoch: 0,
  })).errorCode, 42);
  assert.equal((await manager.initProducerId('prepared', 10_000, { keepPreparedTxn: true, enable2Pc: true })).errorCode, 48);
  const next = await manager.initProducerId('prepared', 10_000, { keepPreparedTxn: true });
  assert.deepEqual(next, { errorCode: 0, producerId: identity.producerId, producerEpoch: 1,
    ongoingTxnProducerId: identity.producerId, ongoingTxnProducerEpoch: 0 });
  assert.equal(await manager.validateTransactionalOffsetCommit('prepared', next.producerId, next.producerEpoch), 90);
  assert.equal(await manager.validateTransactionalOffsetCommit('missing', next.producerId, next.producerEpoch), 49);
  assert.deepEqual(await manager.verifyPartitions('prepared', next.producerId, 1, [partition]), [90]);
  assert.equal(await manager.addPartitions('prepared', next.producerId, 1, [partition]), 90);
  const ended = await manager.endTransaction('prepared', next.producerId, 1, true, 5);
  assert.equal(ended.errorCode, 0);
  assert.equal(manager.describeTransaction('prepared').transactionState, 'CompleteCommit');

  const rollover = await manager.initProducerId('rollover-prepared', 10_000);
  assert.equal(await manager.addPartitions('rollover-prepared', rollover.producerId, 0, [partition]), 0);
  const state = manager.transactions.get('rollover-prepared');
  await manager.replaceState('rollover-prepared', { ...state, producerEpoch: 0x7ffe });
  const rotated = await manager.initProducerId('rollover-prepared', 10_000, { keepPreparedTxn: true });
  assert.notEqual(rotated.producerId, rollover.producerId);
  assert.equal(rotated.producerEpoch, 0);
  assert.equal(rotated.ongoingTxnProducerId, rollover.producerId);
  assert.equal(rotated.ongoingTxnProducerEpoch, 0x7ffe);
});

test('transaction listing reports refresh failures and resumes after recovery', async (t) => {
  const fixture = await createFixture(t);
  const manager = await fixture.openTransactionManager({ brokerId: 1, stateTopicPartitions: 1 });
  const identity = await manager.initProducerId('listed', 10_000);
  assert.equal(identity.errorCode, 0);
  const refresh = manager.refreshAllCoordinatorPartitions;
  let attempts = 0;
  let failure;
  manager.refreshAllCoordinatorPartitions = async function refreshPartitions() {
    attempts += 1;
    if (failure) {throw failure;}
    return refresh.call(this);
  };
  try {
    assert.equal((await manager.listTransactionsAsync({ transactionalIdPattern: '[' })).errorCode, 128);
    assert.equal(attempts, 0);
    for (const [cause, expectedCode] of [[new KafkaProduceError(16, 'coordinator changed'), 16],
      [new Error('state unavailable'), 15]]) {
      failure = cause;
      const response = await manager.listTransactionsAsync({ stateFilters: ['Empty', 'Unknown'] });
      assert.equal(response.errorCode, expectedCode);
      assert.deepEqual(response.unknownStateFilters, ['Unknown']);
      assert.deepEqual(response.transactionStates, []);
    }
    failure = undefined;
    const recovered = await manager.listTransactionsAsync({ stateFilters: ['Empty'] });
    assert.equal(recovered.errorCode, 0);
    assert.deepEqual(recovered.transactionStates.map(({ transactionalId }) => transactionalId), ['listed']);
    assert.equal(attempts, 3);
  } finally {
    manager.refreshAllCoordinatorPartitions = refresh;
  }
});

test('transaction manager rejects malformed legacy state partition entries', async (t) => {
  const fixture = await createFixture(t);
  await mkdir(fixture.transactionDirectory, { recursive: true });
  const statePath = join(fixture.transactionDirectory, 'transaction-state.json');
  for (const state of [null, [], {}, { version: 2, transactions: [] }, { version: 1, transactions: null }]) {
    await writeFile(statePath, JSON.stringify(state));
    await assert.rejects(fixture.openTransactionManager(), /legacy transaction state has invalid data/u);
  }
  const validState = {
    version: 1,
    transactions: [{
      transactionalId: 'txn-invalid-partition',
      producerId: '17',
      producerEpoch: 0,
      transactionTimeoutMs: 30_000,
      transactionStartTimeMs: null,
      status: 'empty',
      partitions: [],
      lastOutcome: null,
    }],
  };

  for (const partition of [null, {}, { topic: '', partition: 0 }, { topic: 'orders', partition: -1 }]) {
    await writeFile(statePath, JSON.stringify({
      ...validState,
      transactions: [{ ...validState.transactions[0], partitions: [partition] }],
    }));
    await assert.rejects(fixture.openTransactionManager(), /legacy transaction state has invalid data/u);
  }

  const validTransaction = {
    transactionalId: 'txn-invalid-field',
    producerId: '17',
    previousProducerId: '-1',
    nextProducerId: '18',
    nextProducerEpoch: 1,
    clientTransactionVersion: 1,
    producerEpoch: 0,
    transactionTimeoutMs: 30_000,
    transactionStartTimeMs: 1,
    status: 'ongoing',
    partitions: [],
    lastOutcome: null,
    lastUpdateTimeMs: 1,
  };
  const invalidTransactions = [
    null,
    { ...validTransaction, transactionalId: '' },
    { ...validTransaction, producerId: '-1' },
    { ...validTransaction, producerId: '9223372036854775808' },
    { ...validTransaction, previousProducerId: '01' },
    { ...validTransaction, nextProducerId: '9223372036854775808' },
    { ...validTransaction, nextProducerEpoch: -2 },
    { ...validTransaction, nextProducerEpoch: 0x8000 },
    { ...validTransaction, clientTransactionVersion: -1 },
    { ...validTransaction, clientTransactionVersion: 3 },
    { ...validTransaction, producerEpoch: -1 },
    { ...validTransaction, producerEpoch: 0x8000 },
    { ...validTransaction, transactionTimeoutMs: 0 },
    { ...validTransaction, transactionTimeoutMs: 0x8000_0000 },
    { ...validTransaction, transactionStartTimeMs: -1 },
    { ...validTransaction, status: 'unknown' },
    { ...validTransaction, status: 'empty' },
    { ...validTransaction, status: 'complete_abort' },
    { ...validTransaction, lastOutcome: 'unknown' },
    { ...validTransaction, lastUpdateTimeMs: -1 },
    { ...validTransaction, partitions: null },
    { ...validTransaction, partitions: [{ topic: 'orders', partition: 1.5 }] },
  ];
  for (const transaction of invalidTransactions) {
    await writeFile(statePath, JSON.stringify({ version: 1, transactions: [transaction] }));
    await assert.rejects(fixture.openTransactionManager(), /legacy transaction state has invalid data/u,
      `invalid legacy state was accepted: ${JSON.stringify(transaction)}`);
  }
});

test('transaction manager reports transaction state read, write, and archive filesystem failures', async (t) => {
  const unreadableFixture = await createFixture(t);
  await mkdir(unreadableFixture.transactionDirectory, { recursive: true });
  await mkdir(join(unreadableFixture.transactionDirectory, 'transaction-state.json'));
  await assert.rejects(unreadableFixture.openTransactionManager(), /legacy transaction state could not be read/u);

  const writeFixture = await createFixture(t);
  const writeManager = await writeFixture.openTransactionManager();
  const statePartitions = writeFixture.logManager.getTopic('__transaction_state');
  assert.ok(statePartitions);
  const originalAppends = statePartitions.map((partition) => partition?.append);
  for (const partition of statePartitions) {
    if (partition) {
      partition.append = async () => { throw new Error('transaction state disk is full'); };
    }
  }
  try {
    await assert.rejects(writeManager.initProducerId('txn-state-write-failure', 10_000),
      /transaction state could not be appended/u);
    assert.equal(writeManager.transactions.has('txn-state-write-failure'), false);
  } finally {
    statePartitions.forEach((partition, index) => {
      if (partition && originalAppends[index]) {
        partition.append = originalAppends[index];
      }
    });
  }

  const archiveFixture = await createFixture(t);
  await mkdir(archiveFixture.transactionDirectory, { recursive: true });
  await writeFile(join(archiveFixture.transactionDirectory, 'transaction-state.json'), JSON.stringify({
    version: 1,
    transactions: [{
      transactionalId: 'txn-legacy-archive-failure',
      producerId: '17',
      producerEpoch: 0,
      transactionTimeoutMs: 30_000,
      transactionStartTimeMs: null,
      status: 'empty',
      partitions: [],
      lastOutcome: null,
    }],
  }));
  await mkdir(join(archiveFixture.transactionDirectory, 'transaction-state.json.migrated'));
  await assert.rejects(archiveFixture.openTransactionManager(), /transaction state archive could not be checked/u);
});

test('transaction completion retries when coordinator metadata disappears after preparation', async (t) => {
  const fixture = await createFixture(t);
  await fixture.logManager.createTopicIfAbsent('orders', 1, 100);
  const markers = [];
  const manager = await fixture.openTransactionManager({
    writeTransactionMarkers: async (marker) => {markers.push(marker);},
  });
  const getTopic = fixture.logManager.getTopic;
  const getMetadata = fixture.logManager.getTopicPartitionMetadata;
  const prepare = manager.prepareTransactionCompletion;
  let unavailable;
  fixture.logManager.getTopic = function getTopicDuringCompletion(name) {
    return name === '__transaction_state' && unavailable === 'topic' ? undefined : getTopic.call(this, name);
  };
  fixture.logManager.getTopicPartitionMetadata = function getMetadataDuringCompletion(name) {
    const metadata = getMetadata.call(this, name);
    return name === '__transaction_state' && unavailable === 'epoch'
      ? metadata.map((entry) => ({ ...entry, leaderEpoch: undefined })) : metadata;
  };
  try {
    for (const failure of ['topic', 'epoch']) {
      const id = `txn-completion-${failure}`;
      const identity = await manager.initProducerId(id, 10_000);
      assert.equal(await manager.addPartitions(id, identity.producerId, identity.producerEpoch,
        [{ topic: 'orders', partition: 0 }]), 0);
      manager.prepareTransactionCompletion = async function prepareWithMetadataChange(...args) {
        const prepared = await prepare.apply(this, args);
        unavailable = failure;
        return prepared;
      };
      const result = await manager.endTransaction(id, identity.producerId, identity.producerEpoch, true);
      assert.equal(result.errorCode, 15);
      unavailable = undefined;
      assert.equal(manager.describeTransaction(id).transactionState, 'PrepareCommit');
      assert.equal(markers.some((marker) => marker.transactionalId === id), false);
      manager.prepareTransactionCompletion = prepare;
      assert.equal((await manager.endTransaction(id, identity.producerId, identity.producerEpoch, true)).errorCode, 0);
      assert.equal(manager.describeTransaction(id).transactionState, 'CompleteCommit');
      assert.equal(markers.filter((marker) => marker.transactionalId === id).length, 1);
    }
  } finally {
    unavailable = undefined;
    manager.prepareTransactionCompletion = prepare;
    fixture.logManager.getTopic = getTopic;
    fixture.logManager.getTopicPartitionMetadata = getMetadata;
  }
});

test('transaction initialization recovers when the state partition is unavailable', async (t) => {
  const fixture = await createFixture(t);
  const manager = await fixture.openTransactionManager({ stateTopicPartitions: 1 });
  const getTopic = fixture.logManager.getTopic;
  const getMetadata = fixture.logManager.getTopicPartitionMetadata;
  const refresh = manager.refreshCoordinatorState;
  let nextFailure;
  let unavailable;
  manager.refreshCoordinatorState = async function refreshBeforeMetadataChange(...args) {
    await refresh.apply(this, args);
    unavailable = nextFailure;
  };
  fixture.logManager.getTopic = function getStateTopic(name) {
    if (name === '__transaction_state' && unavailable === 'topic') {return undefined;}
    if (name === '__transaction_state' && unavailable === 'partition') {return [undefined];}
    return getTopic.call(this, name);
  };
  fixture.logManager.getTopicPartitionMetadata = function getStateMetadata(name) {
    return name === '__transaction_state' && unavailable === 'epoch' ? [] : getMetadata.call(this, name);
  };
  try {
    for (const failure of ['topic', 'partition', 'epoch']) {
      const id = `txn-initialize-${failure}`;
      nextFailure = failure;
      await assert.rejects(manager.initProducerId(id, 10_000), (error) => error.errorCode === 15);
      nextFailure = undefined;
      unavailable = undefined;
      assert.equal(manager.describeTransaction(id).errorCode, 105);
      assert.equal((await manager.initProducerId(id, 10_000)).errorCode, 0);
      assert.equal(manager.describeTransaction(id).transactionState, 'Empty');
    }
  } finally {
    manager.refreshCoordinatorState = refresh;
    fixture.logManager.getTopic = getTopic;
    fixture.logManager.getTopicPartitionMetadata = getMetadata;
  }
});

test('transaction coordinator reports unavailable metadata and changes during replication', async (t) => {
  const fixture = await createFixture(t);
  const manager = await fixture.openTransactionManager({ brokerId: 1, stateTopicPartitions: 1 });
  const getMetadata = fixture.logManager.getTopicPartitionMetadata;
  let metadataChange;
  fixture.logManager.getTopicPartitionMetadata = function changedMetadata(topic) {
    const metadata = getMetadata.call(this, topic);
    return topic === '__transaction_state' && metadataChange
      ? metadata.map((entry) => ({ ...entry, ...metadataChange })) : metadata;
  };
  try {
    for (const [change, errorCode] of [
      [{ leaderId: -1 }, 15],
      [{ leaderEpoch: undefined }, 15],
      [{ leaderId: 2 }, 16],
    ]) {
      metadataChange = change;
      assert.equal(manager.transactionCoordinatorError('txn-metadata'), errorCode);
      assert.equal((await manager.describeTransactionAsync('txn-metadata')).errorCode, errorCode);
      assert.deepEqual(await manager.verifyPartitions('txn-metadata', 1n, 0,
        [{ topic: 'orders', partition: 0 }]), [errorCode]);
    }

    metadataChange = undefined;
    const waitForHighWatermark = fixture.logManager.waitForHighWatermark;
    fixture.logManager.waitForHighWatermark = async () => false;
    try {
      await assert.rejects(manager.initProducerId('txn-timeout', 10_000), (cause) => cause?.errorCode === 7);
      assert.equal(manager.transactions.has('txn-timeout'), false);
    } finally {
      fixture.logManager.waitForHighWatermark = waitForHighWatermark;
    }

    fixture.logManager.waitForHighWatermark = async (...args) => {
      const replicated = await waitForHighWatermark.apply(fixture.logManager, args);
      metadataChange = { leaderId: 2 };
      return replicated;
    };
    try {
      await assert.rejects(manager.initProducerId('txn-changed', 10_000), (cause) => cause?.errorCode === 16);
      assert.equal(manager.transactions.has('txn-changed'), false);
    } finally {
      fixture.logManager.waitForHighWatermark = waitForHighWatermark;
      metadataChange = undefined;
    }
    assert.equal((await manager.describeTransactionAsync('txn-changed')).transactionState, 'Empty');
  } finally {
    fixture.logManager.getTopicPartitionMetadata = getMetadata;
  }
});

test('transaction coordinator applies state tombstones during incremental and full recovery', async (t) => {
  const fixture = await createFixture(t);
  const manager = await fixture.openTransactionManager({ brokerId: 1, stateTopicPartitions: 2 });
  const id = 'txn-compacted';
  assert.equal((await manager.initProducerId(id, 10_000)).errorCode, 0);
  const partitions = fixture.logManager.getTopic('__transaction_state');
  const partition = transactionStatePartition(id, partitions.length);
  const log = partitions[partition];
  const tombstone = encodeRecordBatch([{ key: encodeTransactionLogKey(id), value: null, timestamp: 100 }],
    fixture.logManager.maxBatchBytes);
  await log.append(tombstone);
  assert.equal((await manager.describeTransactionAsync(id)).errorCode, 105);
  await manager.close();

  const reopened = await fixture.openTransactionManager({ brokerId: 1, stateTopicPartitions: 2 });
  assert.equal((await reopened.describeTransactionAsync(id)).errorCode, 105);
  assert.deepEqual((await reopened.listTransactionsAsync({})).transactionStates, []);
});

test('transaction coordinator rejects corrupt state records during refresh and restart', async (t) => {
  for (const corruption of ['null key', 'wrong partition']) {
    const fixture = await createFixture(t);
    const manager = await fixture.openTransactionManager({ brokerId: 1, stateTopicPartitions: 2 });
    const id = 'txn-state-recovery';
    const partitions = fixture.logManager.getTopic('__transaction_state');
    const partition = transactionStatePartition(id, partitions.length);
    assert.equal((await manager.initProducerId(id, 10_000)).errorCode, 0);

    let wrongId = 'txn-other';
    for (let index = 0; transactionStatePartition(wrongId, partitions.length) === partition; index += 1) {
      wrongId = `txn-other-${index}`;
    }
    const key = corruption === 'null key' ? null : encodeTransactionLogKey(wrongId);
    const record = encodeRecordBatch([{ key, value: null, timestamp: 100 }], fixture.logManager.maxBatchBytes);
    await partitions[partition].append(record);

    assert.equal((await manager.describeTransactionAsync(id)).errorCode, 15, corruption);
    assert.equal((await manager.initProducerId(id, 10_000)).errorCode, 15, corruption);
    await manager.close();
    await assert.rejects(fixture.openTransactionManager({ brokerId: 1, stateTopicPartitions: 2 }),
      corruption === 'null key' ? /contains a null key/u : /stored in the wrong partition/u);
  }
});

test('transaction coordinator rejects incomplete or invalid state-log reads', async (t) => {
  const fixture = await createFixture(t);
  const manager = await fixture.openTransactionManager({ brokerId: 1, stateTopicPartitions: 1 });
  const id = 'txn-state-read';
  assert.equal((await manager.initProducerId(id, 10_000)).errorCode, 0);
  const log = fixture.logManager.getTopic('__transaction_state')[0];
  const fetch = log.fetch;
  const badSequence = encodeRecordBatch([{
    key: encodeTransactionLogKey(id), value: null, timestamp: 100,
  }], fixture.logManager.maxBatchBytes, { baseOffset: log.highWatermark + 1n });
  log.fetch = async () => ({ records: undefined });
  try {
    manager.loadedStateOffsets.set(0, 0n);
    assert.equal((await manager.describeTransactionAsync(id)).errorCode, 15);
    log.fetch = async () => ({ records: badSequence });
    assert.equal((await manager.describeTransactionAsync(id)).errorCode, 15);
    assert.equal(manager.loadedStateOffsets.get(0), 0n);
  } finally {
    log.fetch = fetch;
  }
  assert.equal((await manager.describeTransactionAsync(id)).errorCode, 0);
});
