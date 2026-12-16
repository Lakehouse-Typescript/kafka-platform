import assert from 'node:assert/strict';
import test from 'node:test';
import { validateRuleSet } from '../dist/schema-registry/schema/rules.js';

test('rule sets validate group modes, names and field types', () => {
  const rule = { name: 'check', type: 'CEL', kind: 'CONDITION', mode: 'WRITE' };
  assert.doesNotThrow(() => validateRuleSet({
    domainRules: [rule],
    migrationRules: [{ ...rule, name: 'upgrade', mode: 'UPGRADE' }],
  }));
  for (const [rules, message] of [
    [{ domainRules: [rule, rule] }, /duplicate name/u],
    [{ domainRules: [{ ...rule, name: '1bad' }] }, /initial character/u],
    [{ domainRules: [{ ...rule, mode: 'UPGRADE' }] }, /Domain rules/u],
    [{ migrationRules: [rule] }, /Migration rules/u],
    [{ domainRules: [{ ...rule, onFailure: 'A,B' }] }, /Multiple actions/u],
    [{ domainRules: [{ ...rule, tags: [1] }] }, /tags/u],
    [{ domainRules: [{ ...rule, params: { key: 1 } }] }, /params/u],
  ]) {
    assert.throws(() => validateRuleSet(rules), message);
  }
});
