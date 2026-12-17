import assert from 'node:assert/strict';
import test from 'node:test';
import { mergeRuleSets, normalizeRuleSet, validateRuleSet } from '../dist/schema-registry/schema/rules.js';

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

test('rule set validation reports malformed values at each level', () => {
  const rule = { name: 'check', type: 'CEL' };
  const cases = [
    [false, /Rule set must be an object/u],
    [{ enableAt: 'OTHER' }, /Invalid enableAt/u],
    [{ domainRules: {} }, /domainRules must be an array/u],
    [{ encodingRules: [null] }, /Rule must be an object/u],
    [{ domainRules: [{ type: 'CEL' }] }, /Missing rule name/u],
    [{ domainRules: [{ ...rule, name: '' }] }, /Empty rule name/u],
    [{ domainRules: [{ ...rule, name: 'a'.repeat(257) }] }, /Rule name too long/u],
    [{ domainRules: [{ ...rule, name: 'bad name' }] }, /Illegal character/u],
    [{ domainRules: [{ name: 'check' }] }, /Missing rule type/u],
    [{ domainRules: [{ ...rule, type: 1 }] }, /Rule type must be a string/u],
    [{ domainRules: [{ ...rule, kind: 'OTHER' }] }, /Invalid rule kind/u],
    [{ domainRules: [{ ...rule, mode: 'OTHER' }] }, /Invalid rule mode/u],
    [{ encodingRules: [{ ...rule, mode: 'UPGRADE' }] }, /Encoding rules/u],
    [{ domainRules: [{ ...rule, onSuccess: 1 }] }, /Rule action must be a string/u],
    [{ domainRules: [{ ...rule, doc: 1 }] }, /Rule doc must be a string/u],
    [{ domainRules: [{ ...rule, expr: false }] }, /Rule expr must be a string/u],
    [{ domainRules: [{ ...rule, disabled: 'true' }] }, /Rule disabled must be a boolean/u],
    [{ domainRules: [{ ...rule, tags: 'tag' }] }, /Rule tags/u],
    [{ domainRules: [{ ...rule, params: [] }] }, /Rule params/u],
  ];
  for (const [value, message] of cases) {
    assert.throws(() => validateRuleSet(value), (error) => {
      assert.equal(error.status, 422);
      assert.match(error.message, message);
      return true;
    });
  }
  assert.doesNotThrow(() => validateRuleSet(undefined));
  assert.doesNotThrow(() => validateRuleSet(null));
  assert.doesNotThrow(() => validateRuleSet({
    enableAt: 'CLIENT', domainRules: [{ ...rule, name: '名前_1-2', onFailure: 'A,B' }],
    migrationRules: [{ ...rule, name: 'upgrade', mode: 'UPDOWN', onSuccess: 'A,B' }],
  }));
});

test('rule sets merge by name and preserve independent groups', () => {
  const first = { name: 'first', type: 'CEL' };
  const second = { name: 'second', type: 'CEL' };
  const replacement = { ...first, type: 'JSONATA' };
  const added = { name: 'third', type: 'CEL' };
  const base = { domainRules: [first, second], migrationRules: [], enableAt: 'CLIENT' };
  const override = { domainRules: [replacement, added], encodingRules: [first], enableAt: 'SERVER' };
  assert.equal(mergeRuleSets(undefined, undefined), undefined);
  assert.deepEqual(mergeRuleSets(base, undefined), base);
  assert.deepEqual(mergeRuleSets(undefined, override), override);
  assert.deepEqual(mergeRuleSets(base, { domainRules: [] }), base);
  assert.deepEqual(mergeRuleSets(base, override), {
    domainRules: [second, replacement, added], migrationRules: [], encodingRules: [first], enableAt: 'SERVER',
  });
  assert.deepEqual(base.domainRules, [first, second]);
});

test('rule normalization sorts parameters and tags without changing the input', () => {
  const rule = { name: 'check', type: 'CEL', tags: ['z', 'a', 'z'], params: { z: 'last', a: 'first' } };
  const rules = { domainRules: [rule], encodingRules: [], enableAt: 'ALL' };
  assert.equal(normalizeRuleSet(undefined), undefined);
  assert.deepEqual(normalizeRuleSet(rules), {
    domainRules: [{ ...rule, kind: 'TRANSFORM', mode: 'WRITEREAD', tags: ['a', 'z'], params: { a: 'first', z: 'last' } }],
    encodingRules: [], enableAt: 'ALL',
  });
  assert.deepEqual(rule.tags, ['z', 'a', 'z']);
  assert.deepEqual(Object.keys(normalizeRuleSet(rules).domainRules[0].params), ['a', 'z']);
  assert.deepEqual(normalizeRuleSet({ domainRules: [{ name: 'plain', type: 'CEL' }] }), {
    domainRules: [{ name: 'plain', type: 'CEL', kind: 'TRANSFORM', mode: 'WRITEREAD' }],
  });
});
