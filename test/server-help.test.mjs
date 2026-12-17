import assert from 'node:assert/strict';
import test from 'node:test';
import { printKafkaServerHelp } from '../dist/bin/kafka-server-help.js';

test('server help documents listener, storage and group configuration', () => {
  const write = process.stdout.write;
  let output = '';
  try {
    process.stdout.write = (value) => {output += String(value); return true;};
    printKafkaServerHelp();
  } finally {
    process.stdout.write = write;
  }
  assert.match(output, /^Usage: kafka-server/mu);
  for (const option of ['--log-dir', '--port', '--controller-bind-host', '--tls-cert-file',
    '--group-streams-heartbeat-interval-ms', '--help']) {
    assert.ok(output.includes(option), option);
  }
});
