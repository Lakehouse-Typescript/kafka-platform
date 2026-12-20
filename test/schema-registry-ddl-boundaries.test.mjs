import assert from 'node:assert/strict';
import test from 'node:test';
import { logicalDdlToNative } from '../dist/schema-registry/schema/logical-ddl.js';

const compile = (ddl, format = 'JSON') => logicalDdlToNative(ddl, format, 'events');

test('DDL preserves quoted identifiers, large defaults and comparison operators', () => {
  const ddl = `/* events */ TYPE ROW (
    \`customer\`\`id\` STRING DEFAULT 'customer''s',
    count BIGINT DEFAULT 9007199254740993,
    ratio DOUBLE DEFAULT -.25e+2,
    score INT CHECK (score <= 10 AND score >= 1 AND score != 4)
  ); // end`;
  const native = compile(ddl);
  assert.match(native, /"default":9007199254740993/u);
  const { properties } = JSON.parse(native);
  assert.equal(properties['customer`id'].default, "customer's");
  assert.equal(properties.ratio.default, -25);
  assert.match(properties.score['confluent:rules'][0].sql, /score <= 10 AND score >= 1 AND score != 4/u);
});

test('DDL reports malformed syntax without emitting a schema', () => {
  for (const ddl of [
    '/* unfinished',
    "TYPE ROW (value STRING DEFAULT 'unfinished)",
    'TYPE ROW (`unfinished INT)',
    'TYPE ROW (value INT CHECK (value > 0)',
    'TYPE ROW (value TIMESTAMP WITH TIME ZONE)',
    'TYPE ROW (value VARCHAR(9007199254740993))',
    'TYPE INT; STRUCT Later (id INT);',
    'TYPE INT; USING TYPE Alias FOR TYPE Item;',
    'TYPE INT; TYPE STRING;',
  ]) {
    assert.equal(compile(ddl), undefined, ddl);
  }
});

test('DDL reports invalid declaration relationships across formats', () => {
  for (const format of ['AVRO', 'JSON', 'PROTOBUF']) {
    for (const [ddl, message] of [
      ['STRUCT A (id INT); STRUCT A (id STRING); TYPE A;', /Duplicate logical type/u],
      ['STRUCT A (id INT); TYPE A.child;', /nested logical type/u],
      ['STRUCT A (id INT); USING TYPE Other FOR TYPE A; TYPE A;', /not referenced/u],
      ["USING TYPE Other FOR REF ''; TYPE Other;", /requires a URI/u],
    ]) {
      assert.throws(() => compile(ddl, format), message, `${format}: ${ddl}`);
    }
  }
  const cycle = 'STRUCT A (next B); STRUCT B (next A);';
  for (const format of ['AVRO', 'JSON']) {
    assert.throws(() => compile(cycle, format), /Cannot infer a root type/u);
  }
  assert.match(compile(cycle, 'PROTOBUF'), /message A \{[\s\S]*message B \{/u);
});
