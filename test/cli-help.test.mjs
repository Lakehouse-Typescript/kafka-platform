import assert from 'node:assert/strict';
import test from 'node:test';
import { run } from './helpers/cli-broker.mjs';

test('administrative commands document their options without a broker', { timeout: 120_000 }, async () => {
  for (const [command, option] of [
    ['kafka-acls', /--help/u],
    ['kafka-cluster', /--bootstrap-controller/u],
    ['kafka-delete-records', /--offset-json-file/u],
    ['kafka-get-offsets', /--time/u],
    ['kafka-leader-election', /--election-type/u],
  ]) {
    const result = await run(command, ['--help']);
    assert.equal(result.code, 0, result.stderr);
    assert.match(result.stdout, new RegExp(`Usage: ${command}`, 'u'));
    assert.match(result.stdout, option);
  }
});
