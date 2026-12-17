import assert from 'node:assert/strict';
import test from 'node:test';
import { parseKafkaStaticControllerVoters } from '../../dist/storage/static-controller-voters.js';

test('static controller voters parse hosts, IPv6, and listener names', () => {
  assert.deepEqual(parseKafkaStaticControllerVoters(' 1@controller-a:9093, 2@[::1]:9094 ', 'CONTROLLER'), [
    { nodeId: 1, endpoints: [{ name: 'CONTROLLER', host: 'controller-a', port: 9093 }] },
    { nodeId: 2, endpoints: [{ name: 'CONTROLLER', host: '::1', port: 9094 }] },
  ]);
  for (const [value, listener] of [
    ['1@host:1', ' '], ['', 'C'], ['1@host:1,', 'C'], ['host:1', 'C'], ['@host:1', 'C'],
    ['1@@host:1', 'C'], ['-1@host:1', 'C'], ['2147483648@host:1', 'C'],
    ['9999999999999999999999@host:1', 'C'], ['1@host:1,1@other:2', 'C'],
    ['1@[::1:9', 'C'], ['1@[]:9', 'C'], ['1@[::1]9', 'C'], ['1@::1:9', 'C'],
    ['1@host', 'C'], ['1@:9', 'C'], ['1@host:abc', 'C'], ['1@host:0', 'C'], ['1@host:65536', 'C'],
  ]) {
    assert.throws(() => parseKafkaStaticControllerVoters(value, listener), /controller|voter/u, value);
  }
});
