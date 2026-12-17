import assert from 'node:assert/strict';
import { mkdtemp, readFile, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { KafkaProtocolError } from '../dist/errors.js';
import { registerKafkaStreamsPrint } from '../dist/streams/streams-print-runtime.js';

function action(options) {
  let registered;
  registerKafkaStreamsPrint((callback) => { registered = callback; }, options);
  return registered;
}

test('Streams print appends formatted records and awaits custom mappings', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'streams-print-'));
  t.after(() => rm(root, { recursive: true, force: true }));
  const filePath = join(root, 'records.log');
  const print = action({ filePath, label: 'orders', keyValueMapper: async (key, value) => `${key}=${value}` });
  await print({ key: 'a', value: 1 }, null);
  await print({ key: 'b', value: null }, null);
  assert.equal(await readFile(filePath, 'utf8'), '[orders]: a=1\n[orders]: b=null\n');
  await assert.rejects(action({ filePath, keyValueMapper: () => 42 })({ key: 'a', value: 'b' }, null), KafkaProtocolError);
  for (const options of [null, { filePath: '' }, { label: 1 }, { keyValueMapper: 'bad' }]) {
    assert.throws(() => action(options), KafkaProtocolError);
  }
});

test('Streams print waits for stdout completion and propagates write errors', async () => {
  const write = process.stdout.write;
  const lines = [];
  const failure = new Error('write failed');
  try {
    process.stdout.write = function (line, callback) {
      if (line !== 'key, value\n') { return write.call(this, line, callback); }
      lines.push(line);
      callback();
      return true;
    };
    await action()({ key: 'key', value: 'value' }, null);
    assert.deepEqual(lines, ['key, value\n']);
    process.stdout.write = function (line, callback) {
      if (line !== 'key, value\n') { return write.call(this, line, callback); }
      callback(failure);
      return false;
    };
    await assert.rejects(action()({ key: 'key', value: 'value' }, null), (error) => error === failure);
  } finally {
    process.stdout.write = write;
  }
});
