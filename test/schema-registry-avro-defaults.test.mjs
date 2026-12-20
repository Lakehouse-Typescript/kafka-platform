import assert from 'node:assert/strict';
import test from 'node:test';
import { AvroSchemaProvider } from '../dist/schema-registry/schema/avro.js';

const provider = new AvroSchemaProvider();
const parseDefault = (type, value) => provider.parse(JSON.stringify({ type: 'record', name: 'Outer', fields: [
  { name: 'value', type, default: value },
] }));

test('Avro validates defaults recursively in named and collection types', () => {
  const inner = { type: 'record', name: 'Inner', fields: [{ name: 'id', type: 'int' }] };
  const cases = [
    [{ type: 'enum', name: 'State', symbols: ['A', 'B'] }, 'A', 'C', /enum default/u],
    [{ type: 'fixed', name: 'Digest', size: 2 }, 'ab', 'a', /fixed default/u],
    [{ type: 'array', items: 'int' }, [1, 2], [1, 'bad'], /Outer\.value\[1\]/u],
    [{ type: 'map', values: 'boolean' }, { a: true }, { a: 1 }, /Outer\.value\.a/u],
    [inner, { id: 1 }, {}, /record default/u],
    [inner, { id: 1 }, 42, /record default/u],
    [inner, { id: 1 }, { id: 'bad' }, /Outer\.value\.id/u],
    [['null', 'int'], null, 'bad', /Invalid default/u],
  ];
  for (const [type, valid, invalid, message] of cases) {
    assert.doesNotThrow(() => parseDefault(type, valid));
    assert.throws(() => parseDefault(type, invalid), message);
  }
  const withDefault = { ...inner, fields: [{ name: 'id', type: 'int', default: 1 }] };
  assert.doesNotThrow(() => parseDefault(withDefault, {}));
});

test('Avro preserves nested schema objects in defaults and logical locations', () => {
  const type = { type: { type: 'array', items: 'long' } };
  const parsed = parseDefault(type, [1, 2]);
  const location = provider.locationTree(parsed).children[0];
  assert.equal(location.kind, 'ARRAY<SCALAR>');
  assert.equal(provider.toLogicalSchema(parsed).root.fields[0].schema.element.type, 'BIGINT');
  assert.deepEqual(JSON.parse(provider.formatSchema(parsed, 'RESOLVED')).fields[0].type, type);
  assert.throws(() => parseDefault(type, [1, 'bad']), /Outer\.value\[1\]/u);
});
