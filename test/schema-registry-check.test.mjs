import assert from 'node:assert/strict';
import test from 'node:test';
import { logicalCheckRule } from '../dist/schema-registry/schema/logical-check.js';

const columns = new Map([
  ['age', { type: 'INT', nullable: true }],
  ['name', { type: 'VARCHAR', nullable: true }],
  ['scores', { type: 'ARRAY', nullable: false, element: { type: 'INT', nullable: true } }],
]);

const check = (sql) => logicalCheckRule(sql, 'check', 'A check', 'table', columns);

test('CHECK expressions preserve SQL null handling and metadata', () => {
  const rule = check('age >= 18');
  assert.equal(rule.name, 'check');
  assert.equal(rule.doc, 'A check');
  assert.equal(rule.expr, '!((!((!has(this.age) || dyn(this.age) == null)) && ((this.age >= 18) == false)))');
  assert.match(check('age IN (1, 2, NULL)').expr, /this\.age in \[1, 2, null\]/u);
  assert.match(check('COALESCE(age, 0) >= 0').expr, /this\.age != null/u);
});

test('CHECK expressions resolve collection, string, temporal and cast operations', () => {
  const cases = [
    ['EVERY(scores, x, x > 0)', '.all(x,'],
    ["name LIKE 'A%'", '.matches('],
    ["SUBSTRING(name FROM 1 FOR 2) = 'Al'", '.substring('],
    ["POSITION('a' IN name) > 0", '.indexOf('],
    ['CAST(age AS BIGINT) > 0', 'int(this.age)'],
    ["EXTRACT(YEAR FROM TIMESTAMP '2020-01-01 00:00:00') = 2020", '.getFullYear()'],
    ['ABS(age) > 0', 'math.abs('],
  ];
  for (const [sql, fragment] of cases) {
    assert.ok(check(sql).expr.includes(fragment), sql);
  }
});

test('CHECK expressions reject invalid types, paths and syntax', () => {
  for (const sql of [
    'age AND TRUE', 'age[0] > 0', 'scores[0] > 0', 'name + 1 > 0',
    "SUBSTRING(name FROM 0) = 'a'", 'UNKNOWN(age) = 1', 'age IN (1,', 'age',
  ]) {
    assert.throws(() => check(sql), undefined, sql);
  }
});
