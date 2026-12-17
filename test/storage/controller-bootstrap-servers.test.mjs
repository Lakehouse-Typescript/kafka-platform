import assert from 'node:assert/strict';
import test from 'node:test';
import { parseKafkaControllerBootstrapServers } from '../../dist/storage/controller-bootstrap-servers.js';

test('controller bootstrap endpoints preserve listener names and support bracketed IPv6', () => {
  assert.deepEqual(parseKafkaControllerBootstrapServers(' controller-a:9093, [::1]:19093, [2001:db8::2]:65535 ', 'CONTROLLER'), [
    { name: 'CONTROLLER', host: 'controller-a', port: 9093 },
    { name: 'CONTROLLER', host: '::1', port: 19093 },
    { name: 'CONTROLLER', host: '2001:db8::2', port: 65535 },
  ]);
  assert.deepEqual(parseKafkaControllerBootstrapServers('localhost:1', 'CONTROLLER'),
    [{ name: 'CONTROLLER', host: 'localhost', port: 1 }]);
});

test('controller bootstrap endpoints report malformed and duplicate entries', () => {
  const parse = (value) => parseKafkaControllerBootstrapServers(value, 'CONTROLLER');
  assert.throws(() => parseKafkaControllerBootstrapServers('host:9093', ' '), /listener name/u);
  for (const value of ['', ',host:9093', 'host:9093,', 'host:9093,,other:9093']) {
    assert.throws(() => parse(value), /comma-separated/u);
  }
  for (const value of ['host', ':9093', '::1:9093', '[]:9093', '[::1]9093', '[::1', 'host:', 'host:abc', '[ ]:9093']) {
    assert.throws(() => parse(value), /Invalid controller bootstrap server/u);
  }
  for (const value of ['host:0', 'host:65536', 'host:999999999999999999999']) {
    assert.throws(() => parse(value), /Invalid port/u);
  }
  assert.throws(() => parse('HOST:9093,host:9093'), /repeats a controller endpoint/u);
});
