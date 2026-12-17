import assert from 'node:assert/strict';
import test from 'node:test';
import { logicalDdlToNative } from '../dist/schema-registry/schema/logical-ddl.js';

test('DDL preserves typed literals, signs, and nested check expressions', () => {
  const ddl = `STRUCT Events (
    stamp TIMESTAMP DEFAULT TIMESTAMP '2025-04-10 12:30:00',
    elapsed STRING DEFAULT INTERVAL '12' SECOND,
    bytes BINARY DEFAULT X '0A0B',
    delta INT DEFAULT +12 CHECK ((delta > 0) AND (delta < 20)) MESSAGE 'range'
  ); TYPE Events;`;
  const schema = JSON.parse(logicalDdlToNative(ddl, 'JSON', 'events'));
  const properties = schema.$defs.Events.properties;
  assert.deepEqual(['stamp', 'elapsed', 'bytes', 'delta'].map((key) => properties[key].default),
    ['2025-04-10 12:30:00', '12', '0A0B', 12]);
  assert.equal(properties.delta['confluent:rules'][0].doc, 'range');
  assert.match(properties.delta['confluent:rules'][0].sql, /\(delta > 0\) AND \(delta < 20\)/u);
  for (const invalid of ["TYPE INT DEFAULT TIMESTAMP 12", 'TYPE VARCHAR(1.5);',
    'STRUCT A (x INT CHECK ((x > 0));', 'STRUCT A (x INT DEFAULT INTERVAL \'1\');']) {
    assert.equal(logicalDdlToNative(invalid, 'JSON', 'events'), undefined, invalid);
  }
});

test('DDL resolves nested names in local and fully qualified namespaces', () => {
  const ddl = `NAMESPACE shop;
    STRUCT Parent (id INT);
    STRUCT Parent.Child (code STRING);
    STRUCT shop.Parent.Child.Inner (number BIGINT);
    STRUCT Order (child Parent.Child NOT NULL, inner Parent.Child.Inner, full shop.Parent.Child);
    TYPE Order;`;
  const schema = JSON.parse(logicalDdlToNative(ddl, 'JSON', 'orders'));
  assert.equal(schema.$ref, '#/$defs/shop.Order');
  const fields = schema.$defs['shop.Order'].properties;
  assert.equal(fields.child.$ref, '#/$defs/shop.Parent.Child');
  assert.equal(fields.inner.anyOf[0].$ref, '#/$defs/shop.Parent.Child.Inner');
  assert.equal(fields.full.anyOf[0].$ref, '#/$defs/shop.Parent.Child');
  assert.throws(() => logicalDdlToNative('NAMESPACE shop; STRUCT Parent (); STRUCT Parent.Child.Deep (); TYPE Parent;',
    'JSON', 'orders'), /no immediate parent/u);
});
