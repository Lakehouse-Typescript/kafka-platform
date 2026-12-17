import assert from 'node:assert/strict';
import test from 'node:test';
import {
  extractListOptions, loadPerfClientSettings, parsePerfBoolean, parsePerfCompression, parsePerfFloat,
  parsePerfInteger, parsePerfPropertyEntries, PerfRequestMetrics,
} from '../dist/bin/perf-test-utils.js';
import { KafkaProtocolError } from '../dist/errors.js';

test('performance options preserve repeated properties and remaining arguments', () => {
  const result = extractListOptions([
    '--topic', 'orders', '--command-property=a=1', 'b=2', '--other', 'value',
    '--command-property', 'a=3', '--producer-props', 'c=4',
  ], ['command-property', 'producer-props']);
  assert.deepEqual(result.args, ['--topic', 'orders', '--other', 'value']);
  assert.deepEqual(result.values.get('--command-property'), ['a=1', 'b=2', 'a=3']);
  assert.deepEqual(result.values.get('--producer-props'), ['c=4']);
  assert.deepEqual([...parsePerfPropertyEntries([' a = 1 ', 'b=x=y', 'a=3'])], [['a', '3'], ['b', 'x=y']]);
  for (const args of [['--command-property'], ['--command-property='], ['--command-property', '--topic']]) {
    assert.throws(() => extractListOptions(args, ['command-property']), KafkaProtocolError);
  }
  for (const entry of ['invalid', '=value', '  =value']) {
    assert.throws(() => parsePerfPropertyEntries([entry]), KafkaProtocolError);
  }
});

test('performance option parsers handle defaults and supported values', () => {
  assert.equal(parsePerfInteger(undefined, 'count', 5), 5);
  assert.equal(parsePerfInteger('-2', 'count', 0, -2, 2), -2);
  assert.equal(parsePerfFloat('2.5', 'rate', 0), 2.5);
  assert.equal(parsePerfFloat(undefined, 'rate', -1), -1);
  assert.equal(parsePerfBoolean(undefined, 'enabled', true), true);
  assert.equal(parsePerfBoolean('TRUE', 'enabled', false), true);
  assert.equal(parsePerfBoolean('false', 'enabled', true), false);
  for (const [input, expected] of [[undefined, 'none'], ['uncompressed', 'none'], ['GZIP', 'gzip'],
    ['snappy', 'snappy'], ['lz4', 'lz4'], ['zstd', 'zstd']]) {
    assert.equal(parsePerfCompression(input), expected);
  }
  for (const value of ['1.5', 'abc', '3', '-3', '9007199254740992']) {
    assert.throws(() => parsePerfInteger(value, 'count', 0, -2, 2), KafkaProtocolError);
  }
  for (const value of ['', 'Infinity', 'abc']) {
    assert.throws(() => parsePerfFloat(value, 'rate', 0), KafkaProtocolError);
  }
  assert.throws(() => parsePerfBoolean('yes', 'enabled', false), KafkaProtocolError);
  assert.throws(() => parsePerfCompression('unknown'), KafkaProtocolError);
});

test('performance client settings apply overrides and validate limits', async () => {
  const settings = (overrides = {}) => loadPerfClientSettings({
    bootstrapServer: undefined, commandConfig: undefined, legacyConfig: undefined,
    commandProperties: ['bootstrap.servers=localhost:9092', 'client.id=example'],
    defaultClientId: 'default', ...overrides,
  });
  const { options } = await settings({ bootstrapServer: 'localhost:9093, localhost:9094',
    commandProperties: ['bootstrap.servers=localhost:9092', 'client.id=example', 'compression.type=gzip',
      'compression.gzip.level=6', 'enable.idempotence=false', 'enable.metrics.push=false', 'linger.ms=0'] });
  assert.deepEqual(options.brokers, ['localhost:9093', 'localhost:9094']);
  assert.equal(options.clientId, 'example');
  assert.equal(options.compression, 'gzip');
  assert.equal(options.compressionGzipLevel, 6);
  assert.equal(options.idempotent, false);
  assert.equal(options.enableMetricsPush, false);
  assert.equal(options.lingerMs, 0);
  await assert.rejects(settings({ commandConfig: 'a', legacyConfig: 'b' }), /Choose either/u);
  await assert.rejects(settings({ commandProperties: [] }), /bootstrap-server/u);
  await assert.rejects(settings({ bootstrapServer: ', ,' }), /one or more broker/u);
  await assert.rejects(settings({ bootstrapServer: 'invalid' }), KafkaProtocolError);
  for (const property of ['compression.gzip.level=20', 'compression.lz4.level=20',
    'compression.zstd.level=1000', 'request.timeout.ms=0', 'enable.idempotence=yes']) {
    await assert.rejects(settings({ commandProperties: ['bootstrap.servers=localhost:9092', property] }), KafkaProtocolError);
  }
});

test('performance metrics aggregate and print requests in API order', (t) => {
  let output = '';
  t.mock.method(process.stdout, 'write', (chunk) => { output += chunk; return true; });
  const metrics = new PerfRequestMetrics();
  for (const [apiKey, succeeded, durationMs] of [[999, true, 3], [0, true, 1], [0, false, 5]]) {
    metrics.observe({ apiKey, succeeded, durationMs, requestBodyBytes: 4, responseBodyBytes: succeeded ? 2 : 0 });
  }
  metrics.print();
  assert.match(output, /request-metric Produce count=2 failures=1 avg-latency-ms=3\.000 max-latency-ms=5\.000 request-bytes=8 response-bytes=2/u);
  assert.match(output, /request-metric Api999 count=1/u);
  assert.ok(output.indexOf('Produce') < output.indexOf('Api999'));
});
