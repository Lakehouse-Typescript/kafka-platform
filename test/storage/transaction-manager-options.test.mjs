import assert from 'node:assert/strict';
import test from 'node:test';
import { validateTransactionManagerOptions } from '../../dist/storage/transaction-manager-options.js';

test('transaction coordinator options accept INT32 boundaries and validate each setting', () => {
  validateTransactionManagerOptions({});
  validateTransactionManagerOptions({ stateTopicPartitions: 1, brokerId: 0, maxTransactionTimeoutMs: 1 });
  validateTransactionManagerOptions({ stateTopicPartitions: 0x7fff_ffff, brokerId: 0x7fff_ffff, maxTransactionTimeoutMs: 0x7fff_ffff });
  for (const value of [0, -1, 1.5, NaN, 0x8000_0000]) {
    assert.throws(() => validateTransactionManagerOptions({ stateTopicPartitions: value }), /partition count/u);
    assert.throws(() => validateTransactionManagerOptions({ maxTransactionTimeoutMs: value }), /transaction timeout/u);
  }
  for (const value of [-1, 1.5, NaN, 0x8000_0000]) {
    assert.throws(() => validateTransactionManagerOptions({ brokerId: value }), /broker ID/u);
  }
});
