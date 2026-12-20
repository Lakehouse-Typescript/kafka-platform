import assert from 'node:assert/strict';
import test from 'node:test';
import { KafkaBrokerLoggerManager } from '../dist/broker/runtime-logger-manager.js';

test('broker logger changes validate each operation and preserve inherited levels', () => {
  const manager = new KafkaBrokerLoggerManager();
  const set = (name, value) => ({ name, value, operation: 0 });
  const remove = (name) => ({ name, value: null, operation: 1 });
  const event = (component, level, loggerName) => ({ component, level, loggerName, message: 'event', cause: undefined });

  for (const [change, kind] of [
    [{ name: 'root', operation: 2, value: 'INFO' }, 'invalidRequest'],
    [set('missing', 'INFO'), 'invalidConfig'],
    [set('root', null), 'invalidRequest'],
    [set('root', 'UNKNOWN'), 'invalidConfig'],
    [remove('root'), 'invalidRequest'],
  ]) {
    assert.equal(manager.validateChange(change)?.kind, kind);
  }

  const changes = [set('root', 'WARN'), set('kafka.server', 'DEBUG'), set('kafka.server.ReplicaManager', 'ERROR')];
  for (const change of changes) {assert.equal(manager.validateChange(change), null);}
  manager.apply(changes);
  assert.equal(manager.shouldLog(event('broker', 'debug')), true);
  assert.equal(manager.shouldLog(event('replica', 'warn')), false);
  assert.equal(manager.shouldLog(event('client', 'info')), false);
  assert.equal(manager.shouldLog(event('storage', 'debug', 'kafka.server.ReplicaManager.child')), false);

  manager.apply([remove('kafka.server.ReplicaManager')]);
  assert.equal(manager.shouldLog(event('replica', 'debug')), true);
  manager.apply([remove('kafka.server')]);
  assert.equal(manager.shouldLog(event('replica', 'debug')), false);
  assert.equal(manager.shouldLog(event('replica', 'warn')), true);
  assert.equal(manager.list().find(({ name }) => name === 'kafka.server').value, 'WARN');
});
