import assert from 'node:assert/strict';
import test from 'node:test';
import { KafkaPreparedTxnState } from '../dist/client/prepared-txn-state.js';

test('prepared transaction identities round-trip and compare by both fields', () => {
  const empty = new KafkaPreparedTxnState();
  for (const value of [null, '']) { assert.equal(empty.equals(new KafkaPreparedTxnState(value)), true); }
  assert.equal(empty.hasTransaction(), false);
  assert.equal(empty.toString(), '');
  const state = new KafkaPreparedTxnState(0x7fff_ffff_ffff_ffffn, 0x7fff);
  assert.equal(state.hasTransaction(), true);
  assert.equal(state.equals(new KafkaPreparedTxnState(state.toString())), true);
  assert.equal(state.equals(new KafkaPreparedTxnState(state.producerId, 0)), false);
  assert.equal(state.equals(new KafkaPreparedTxnState(0n, state.producerEpoch)), false);
});

test('prepared transaction identities validate numeric and serialized bounds', () => {
  for (const [id, epoch] of [[-1n, 0], [1n << 63n, 0], [0n, -1], [0n, 0x8000], [0n, 1.5], [0n, undefined], ['1:2', 3]]) {
    assert.throws(() => new KafkaPreparedTxnState(id, epoch), /identity is invalid/u);
  }
  for (const value of ['01:2', '1:02', '-1:0', '1', '1:2:3']) {
    assert.throws(() => new KafkaPreparedTxnState(value), /state is invalid/u);
  }
  for (const value of ['9223372036854775808:0', '0:32768', '0:9007199254740992']) {
    assert.throws(() => new KafkaPreparedTxnState(value), /outside the supported range/u);
  }
});
