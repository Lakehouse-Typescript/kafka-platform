import assert from 'node:assert/strict';
import test from 'node:test';
import { clientMetricsList, validateRemoteStorageTopicConfig, validateTopicConfigs } from '../dist/broker/config-topic-validation.js';

const config = (name, value) => ({ name, value });

test('topic configuration validates text, numeric boundaries and reset values', () => {
  const cases = [
    ['cleanup.policy', ['', 'delete', 'compact', 'delete,compact'], ['delete,delete', 'archive', 'delete,']],
    ['compression.type', ['producer', 'gzip', 'zstd'], ['zip']],
    ['compression.gzip.level', ['-1', '1', '9'], ['0', '10', '1.5']],
    ['compression.lz4.level', ['1', '17'], ['0', '18', 'bad']],
    ['compression.zstd.level', ['-131072', '22'], ['-131073', '23']],
    ['message.timestamp.type', ['CreateTime', 'LogAppendTime'], ['other']],
    ['remote.storage.enable', ['true', 'FALSE'], ['yes']],
    ['remote.log.copy.disable', ['true', 'false'], ['1']],
    ['remote.log.delete.on.disable', ['true'], ['invalid']],
    ['errors.deadletterqueue.group.enable', ['false'], ['invalid']],
    ['unclean.leader.election.enable', ['true'], ['invalid']],
    ['min.cleanable.dirty.ratio', ['0', '0.5', '1'], ['', 'NaN', '-0.1', '1.1']],
    ['segment.bytes', ['1048576', '2147483647'], ['1048575', '2147483648', '1e6']],
    ['segment.index.bytes', ['4', '2147483647'], ['3', '-1', '2147483648']],
    ['index.interval.bytes', ['0', '2147483647'], ['-1', '2147483648']],
    ['max.message.bytes', ['0', '2147483647'], ['-1', '2147483648', 'bad']],
    ['max.decompressed.message.bytes', ['1', '2147483639'], ['0', '2147483640', 'bad']],
    ['min.insync.replicas', ['1', '2147483647'], ['0', '2147483648', 'bad']],
    ['segment.ms', ['1', '9223372036854775807'], ['0', '9223372036854775808', '1.2']],
    ['retention.ms', ['-1', '0'], ['-2']],
    ['local.retention.ms', ['-2', '-1', '0'], ['-3']],
    ['local.retention.bytes', ['-2', '0'], ['-3']],
    ['segment.jitter.ms', ['0'], ['-1']],
    ['file.delete.delay.ms', ['0'], ['-1']],
    ['delete.retention.ms', ['0'], ['-1']],
    ['min.compaction.lag.ms', ['0'], ['-1']],
    ['max.compaction.lag.ms', ['1'], ['0']],
    ['flush.messages', ['1'], ['0']],
    ['flush.ms', ['0'], ['-1']],
    ['message.timestamp.after.max.ms', ['0'], ['-1']],
    ['message.timestamp.before.max.ms', ['0'], ['-1']],
  ];
  for (const [name, valid, invalid] of cases) {
    for (const value of [...valid, null]) {
      const result = validateTopicConfigs([config(name, value)]);
      assert.equal(result.error, null, name + '=' + value);
      assert.equal(result.values.has(name), value !== null);
    }
    for (const value of invalid) {
      assert.match(validateTopicConfigs([config(name, value)]).error, new RegExp(name.replaceAll('.', '\\.'), 'u'));
    }
  }
  assert.match(validateTopicConfigs([config('', 'x')]).error, /empty/u);
  assert.match(validateTopicConfigs([config('retention.ms', '1'), config('retention.ms', null)]).error, /more than once/u);
  assert.match(validateTopicConfigs([config('unknown', '1')]).error, /not supported/u);
});

test('remote storage validates effective retention, copy lag and cleanup policy', () => {
  const validate = (values, available = true) => validateRemoteStorageTopicConfig(new Map(Object.entries(values)), available);
  const enabled = { 'remote.storage.enable': 'true' };
  assert.equal(validate({}, false), null);
  assert.match(validate(enabled, false), /configured remote log storage/u);
  assert.match(validate({ ...enabled, 'cleanup.policy': 'delete,compact' }), /compacted/u);
  for (const [local, retention, lag] of [
    ['local.retention.ms', 'retention.ms', 'remote.copy.lag.ms'],
    ['local.retention.bytes', 'retention.bytes', 'remote.copy.lag.bytes'],
  ]) {
    assert.match(validate({ ...enabled, [local]: '11', [retention]: '10' }), /must not exceed/u);
    assert.match(validate({ ...enabled, [local]: '-1', [retention]: '10' }), /must not exceed/u);
    assert.match(validate({ ...enabled, [local]: '-2', [retention]: '10', [lag]: '11' }), /must not exceed effective/u);
    assert.equal(validate({ ...enabled, [local]: '-2', [retention]: '10', [lag]: '10' }), null);
    assert.equal(validate({ ...enabled, 'remote.log.copy.disable': 'true', [local]: '11', [retention]: '10' }), null);
  }
  assert.deepEqual(clientMetricsList(undefined, true), []);
  assert.deepEqual(clientMetricsList('', true), ['*']);
  assert.deepEqual(clientMetricsList(' a, ,b '), ['a', 'b']);
});
