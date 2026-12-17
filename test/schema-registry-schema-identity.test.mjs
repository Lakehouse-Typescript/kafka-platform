import assert from 'node:assert/strict';
import test from 'node:test';
import { schemaGuid } from '../dist/schema-registry/schema/identity.js';
import { isSchemaJsonInteger, parseSchemaJson, stringifySchemaJson } from '../dist/schema-registry/schema/schema-json.js';

test('schema GUIDs include normalized metadata, rules and reference versions', () => {
  const references = [{ name: 'address', subject: 'addresses', version: 1 }];
  const rule = { name: 'check', type: 'CEL', expr: 'true', tags: ['b', 'a'], params: { z: '2', a: '1' } };
  const metadata = { tags: { z: ['b', 'a'], a: ['x'] }, properties: { z: 'last', a: 'first' }, sensitive: ['b', 'a'] };
  const rules = { migrationRules: [rule], domainRules: [rule], encodingRules: [rule], enableAt: '2026-01-01' };
  const guid = schemaGuid('schema', references, metadata, rules);
  assert.match(guid, /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/u);
  assert.equal(schemaGuid('schema', references, {
    tags: { a: ['x'], z: ['a', 'b', 'a'] }, properties: { a: 'first', z: 'last' }, sensitive: ['a', 'b', 'a'],
  }, { ...rules, domainRules: [{ ...rule, tags: ['a', 'b'], params: { a: '1', z: '2' } }] }), guid);
  for (const changed of [
    schemaGuid('other', references, metadata, rules),
    schemaGuid('schema', [{ ...references[0], version: 2 }], metadata, rules),
    schemaGuid('schema', references, { ...metadata, sensitive: ['other'] }, rules),
    schemaGuid('schema', references, metadata, { ...rules, domainRules: [{ ...rule, disabled: true }] }),
    schemaGuid('schema', references, metadata, { ...rules, enableAt: '2027-01-01' }),
  ]) {assert.notEqual(changed, guid);}
});

test('schema JSON retains large integers and distinguishes fractional literals', () => {
  const parsed = parseSchemaJson('{"exact":9007199254740993,"whole":2,"fraction":2.0,"exp":1e2,"nested":[3.5]}');
  assert.equal(parsed.exact, 9007199254740993n);
  assert.equal(isSchemaJsonInteger(parsed, 'whole'), true);
  assert.equal(isSchemaJsonInteger(parsed, 'fraction'), false);
  assert.equal(isSchemaJsonInteger(parsed, 'exp'), false);
  assert.equal(isSchemaJsonInteger(parsed.nested, '0'), false);
  assert.equal(stringifySchemaJson({ exact: parsed.exact }), '{"exact":9007199254740993}');
  assert.throws(() => parseSchemaJson('{"value":1e999}'), RangeError);
});
