import assert from 'node:assert/strict';
import test from 'node:test';

test('controller quorum auto-join reads and validates the environment setting', async () => {
  const name = 'KAFKA_CONTROLLER_QUORUM_AUTO_JOIN_ENABLE';
  const previous = process.env[name];
  const load = (value) => import(new URL(`../dist/bin/controller-quorum-options.js?value=${value}`, import.meta.url));
  try {
    delete process.env[name];
    const unset = await load('unset');
    assert.equal(unset.controllerQuorumOptionDefinitions['controller-quorum-auto-join-enable'].default, undefined);
    assert.equal(unset.booleanProperty(undefined, name), undefined);
    for (const [value, expected] of [['TRUE', true], ['false', false]]) {
      process.env[name] = value;
      const options = await load(value);
      assert.equal(options.controllerQuorumOptionDefinitions['controller-quorum-auto-join-enable'].default, expected);
    }
    process.env[name] = 'yes';
    await assert.rejects(load('invalid'), /must be true or false/u);
  } finally {
    if (previous === undefined) {delete process.env[name];}
    else {process.env[name] = previous;}
  }
});
