import assert from 'node:assert/strict';
import test from 'node:test';
import { normalizeKafkaUuidOptionArguments } from '../dist/bin/uuid-option-arguments.js';

test('UUID option normalization preserves values and positional arguments', () => {
  const id = Buffer.alloc(16, 0xf8).toString('base64url');
  const args = ['format', '--cluster-id', id, '-t', id, '--cluster-id=existing', '--', '--cluster-id', id];
  assert.deepEqual(normalizeKafkaUuidOptionArguments(args, 'cluster-id', 't'), [
    'format', `--cluster-id=${id}`, `--cluster-id=${id}`, '--cluster-id=existing', '--', '--cluster-id', id,
  ]);
  assert.equal(args[1], '--cluster-id');
});

test('UUID option normalization leaves invalid values and other options alone', () => {
  const args = ['--cluster-id', '--help', '--cluster-id', '-invalid', '--other',
    Buffer.alloc(16, 0xf8).toString('base64url'), '--cluster-id', 'AQEBAQEBAQEBAQEBAQEBAQ'];
  assert.deepEqual(normalizeKafkaUuidOptionArguments(args, 'cluster-id', 't'), args);
});
