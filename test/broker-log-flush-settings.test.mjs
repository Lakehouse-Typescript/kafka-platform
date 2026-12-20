import assert from 'node:assert/strict';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { createKafkaBrokerServerSettings, kafkaLogFlushManagerOptions } from '../dist/broker/server-settings.js';

const base = { logDirectory: join(tmpdir(), 'kafka-flush-settings') };

test('log flush settings preserve defaults and explicitly configured intervals', () => {
  const maximum = 0x7fff_ffff_ffff_ffffn;
  const cases = [
    [{}, { logFlushSchedulerIntervalMs: maximum }],
    [{ logFlushSchedulerIntervalMs: 500n }, { logFlushSchedulerIntervalMs: 500n }],
    [{ logFlushIntervalMessages: 10n }, { logFlushSchedulerIntervalMs: maximum, logFlushIntervalMessages: 10n }],
    [{ logFlushIntervalMs: 0n }, { logFlushSchedulerIntervalMs: maximum, logFlushIntervalMs: 0n }],
    [{ logFlushSchedulerIntervalMs: 500n, logFlushIntervalMessages: 10n, logFlushIntervalMs: 200n },
      { logFlushSchedulerIntervalMs: 500n, logFlushIntervalMessages: 10n, logFlushIntervalMs: 200n }],
  ];
  for (const [overrides, expected] of cases) {
    const options = { ...base, ...overrides };
    const settings = createKafkaBrokerServerSettings(options);
    assert.equal(settings.logFlushIntervalMs, overrides.logFlushIntervalMs ?? settings.logFlushSchedulerIntervalMs);
    assert.deepEqual(kafkaLogFlushManagerOptions(options, settings), expected);
  }
});
