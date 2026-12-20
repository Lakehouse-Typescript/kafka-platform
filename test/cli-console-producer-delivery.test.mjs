import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import test from 'node:test';
import { fileURLToPath } from 'node:url';

const cli = fileURLToPath(new URL('../dist/bin/kafka-console-producer.js', import.meta.url));
const fixture = new URL('./helpers/console-producer-fixture.mjs', import.meta.url).href;

function runProducer({ args = [], failure = '', input, afterFailure, records = '' }) {
  return new Promise((resolve, reject) => {
    const child = spawn(process.execPath, ['--import', fixture, cli, '--bootstrap-server', 'localhost:1',
      '--topic', 'orders', ...args], {
      env: { ...process.env, CONSOLE_PRODUCER_FAILURE: failure, CONSOLE_PRODUCER_RECORDS: records },
      timeout: 60_000,
      stdio: ['pipe', 'ignore', 'pipe', 'ipc'],
    });
    const events = [];
    let stderr = '';
    child.stderr.setEncoding('utf8').on('data', (chunk) => { stderr += chunk; });
    child.on('message', (event) => {
      events.push(event);
      if (event.event === 'failure' && afterFailure !== undefined) {
        child.stdin.end(afterFailure);
      }
    });
    child.once('error', reject);
    child.once('close', (code, signal) => signal
      ? reject(new Error(`Producer stopped with ${signal}: ${stderr}`)) : resolve({ code, stderr, events }));
    if (afterFailure === undefined) {
      child.stdin.end(input);
    } else {
      child.stdin.write(input);
    }
  });
}

test('console producer applies backpressure while deliveries are pending', { timeout: 90_000 }, async () => {
  const result = await runProducer({
    args: ['--batch-size', '4', '--max-memory-bytes', '4'], input: 'one\ntwo\nend\n',
  });
  assert.equal(result.code, 0, result.stderr);
  assert.deepEqual(result.events.filter(({ event }) => event === 'send'), [
    { event: 'send', id: 1, value: 'one' }, { event: 'send', id: 2, value: 'two' },
    { event: 'send', id: 3, value: 'end' },
  ]);
  assert.deepEqual(result.events.filter(({ event }) => event === 'delivered').map(({ id }) => id).sort(), [1, 2, 3]);
  assert.ok(result.events.findIndex(({ event, id }) => event === 'delivered' && id === 1) <
    result.events.findIndex(({ event, id }) => event === 'send' && id === 3));
  assert.deepEqual(result.events.at(-1), { event: 'disconnect' });
});

test('console producer reports delivery failures and closes its client', { timeout: 90_000 }, async () => {
  for (const options of [
    { args: ['--sync'], input: 'one\ntwo\n' },
    { input: 'one\n' },
    { input: 'one\n', afterFailure: 'two\n' },
    { args: ['--batch-size', '1', '--max-memory-bytes', '1'], input: 'one\ntwo\n' },
  ]) {
    const result = await runProducer({ ...options, failure: 'first' });
    assert.equal(result.code, 1, result.stderr);
    assert.match(result.stderr, /Kafka console producer failed: delivery failed/u);
    assert.deepEqual(result.events, [
      { event: 'send', id: 1, value: 'one' }, { event: 'failure', id: 1 }, { event: 'disconnect' },
    ]);
  }
});

test('console producer stops after a later send fails during backpressure', async () => {
  const result = await runProducer({
    args: ['--batch-size', '4', '--max-memory-bytes', '8'],
    failure: 'second-before-first', input: 'one\ntwo\ntri\nfour\n',
  });
  assert.equal(result.code, 1, result.stderr);
  assert.match(result.stderr, /delivery failed/u);
  assert.deepEqual(result.events.filter(({ event }) => event === 'send').map(({ value }) => value),
    ['one', 'two', 'tri']);
  assert.ok(result.events.findIndex(({ event, id }) => event === 'failure' && id === 2) <
    result.events.findIndex(({ event, id }) => event === 'delivered' && id === 1));
  assert.ok(result.events.some(({ event }) => event === 'disconnect'));
});

test('console producer decodes reader separators, nulls and malformed lines', { timeout: 90_000 }, async () => {
  const properties = ['parse.key=true', 'parse.headers=true', 'key.separator=\\u007c',
    'headers.delimiter=\\t', 'headers.separator=\\u002c', 'headers.key.separator=\\u003a',
    'null.marker=\\u004eULL', 'ignore.error=true'];
  const result = await runProducer({ records: 'full', args: ['--sync', '--throughput', '10000',
    ...properties.flatMap((property) => ['--reader-property', property])],
  input: 'source:web,empty:NULL\tkey|value\n\tNULL|NULL\nmissing\n:bad\tkey|value\n' });
  assert.equal(result.code, 0, result.stderr);
  assert.deepEqual(result.events.filter(({ event }) => event === 'send').map(({ message }) => message), [
    { headers: [{ key: 'source', value: 'web' }, { key: 'empty', value: null }], key: 'key', value: 'value' },
    { headers: [], key: null, value: null },
  ]);
  assert.match(result.stderr, /Skipping malformed input line 3.*headers delimiter/u);
  assert.match(result.stderr, /Skipping malformed input line 4.*name:value/u);
  assert.deepEqual(result.events.at(-1), { event: 'disconnect' });
});

test('console producer validates reader properties and compression settings', { timeout: 90_000 }, async () => {
  for (const [args, error] of [
    [['--reader-property', 'parse.key=maybe'], /must be true or false/u],
    [['--reader-property', 'key.separator='], /separators must not be empty/u],
    [['--compression-codec', 'unknown'], /compression-codec must be/u],
    [['--compression-gzip-level', 'invalid'], /supported compression level/u],
    [['--request-required-acks', '2'], /request-required-acks must be/u],
    [['--throughput=-1'], /throughput must/u],
    [['--batch-size', '9007199254740992'], /batch-size must be between/u],
    [['--request-timeout-ms', '0'], /request-timeout-ms must be between/u],
  ]) {
    const result = await runProducer({ args, input: '' });
    assert.equal(result.code, 1, result.stderr);
    assert.match(result.stderr, error);
  }
  for (const codec of ['snappy', 'lz4', 'zstd']) {
    const result = await runProducer({ args: ['--compression-codec', codec], input: '' });
    assert.equal(result.code, 0, result.stderr);
  }
});

test('console producer accepts disabled parsing and explicit compression levels', async () => {
  const result = await runProducer({
    args: ['--sync', '--reader-property', 'parse.key=false', '--compression-codec', 'gzip', '--compression-gzip-level', '3'],
    input: 'plain value\n',
  });
  assert.equal(result.code, 0, result.stderr);
  assert.deepEqual(result.events.filter(({ event }) => event === 'send').map(({ value }) => value), ['plain value']);
});
