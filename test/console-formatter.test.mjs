import assert from 'node:assert/strict';
import test from 'node:test';
import {
  commandProperties, formatterKind, formatRecord, parseFormatterOptions, propertyBoolean,
} from '../dist/bin/console-formatter.js';

const properties = (values) => new Map(Object.entries(values));
const record = {
  timestamp: 123n, partition: 2, offset: 8n, leaderEpoch: 4, deliveryCount: 3,
  key: Buffer.from('key'), value: Buffer.from('value'),
  headers: [{ key: 'source', value: Buffer.from('web') }, { key: 'empty', value: null }],
};
const format = (input, values = {}) => formatRecord(input, parseFormatterOptions(properties(values))).toString();

test('console formatter prints metadata, headers and custom separators', () => {
  assert.equal(format(record), 'value\n');
  assert.equal(format(record, {
    'print.timestamp': 'true', 'print.partition': 'true', 'print.offset': 'true', 'print.delivery': 'true',
    'print.epoch': 'true', 'print.headers': 'true', 'print.key': 'true',
    'key.separator': '\\t', 'line.separator': '\\r\\n', 'headers.separator': '|',
  }), 'CreateTime:123\tPartition:2\tOffset:8\tDelivery:3\tEpoch:4\tsource:web|empty:null\tkey\tvalue\r\n');
  assert.equal(format({ ...record, timestamp: -1n, leaderEpoch: -1, deliveryCount: undefined, headers: [] }, {
    'print.timestamp': 'true', 'print.delivery': 'true', 'print.epoch': 'true',
    'print.headers': 'true', 'print.value': 'false', 'line.separator': '\\n',
  }), 'NO_TIMESTAMP\tDelivery:NOT_PRESENT\tEpoch:NOT_PRESENT\nNO_HEADERS\n');
  assert.equal(format(record, { 'print.key': 'true', 'print.value': 'false', 'key.separator': '|', 'line.separator': '!' }), 'key!');
  assert.equal(format(record, { 'print.partition': 'true', 'print.value': 'false', 'line.separator': '!' }), 'Partition:2!');
  assert.equal(format(record, { 'key.separator': '\\u003a', 'line.separator': '\\\\' }), 'value\\');
  assert.equal(format({ ...record, key: null, value: null }, {
    'print.key': 'true', 'null.literal': '<null>',
  }), '<null>\t<null>\n');
});

test('console formatter decodes supported binary values and reports invalid sizes', () => {
  const integer = Buffer.alloc(4);
  integer.writeInt32BE(-42);
  const long = Buffer.alloc(8);
  long.writeBigInt64BE(123456789n);
  const short = Buffer.alloc(2);
  short.writeInt16BE(-7);
  const float = Buffer.alloc(4);
  float.writeFloatBE(1.5);
  const double = Buffer.alloc(8);
  double.writeDoubleBE(2.5);
  const cases = [
    ['IntegerDeserializer', integer, '-42'], ['LongDeserializer', long, '123456789'],
    ['ShortDeserializer', short, '-7'], ['FloatDeserializer', float, '1.5'],
    ['DoubleDeserializer', double, '2.5'], ['BooleanDeserializer', Buffer.from([0]), 'false'],
    ['BooleanDeserializer', Buffer.from([1]), 'true'],
    ['UUIDDeserializer', Buffer.from('00112233445566778899aabbccddeeff', 'hex'), '00112233-4455-6677-8899-aabbccddeeff'],
    ['StringDeserializer', Buffer.from('text'), 'text'], ['ByteArrayDeserializer', Buffer.from('text'), 'text'],
    ['BytesDeserializer', Buffer.from('text'), 'text'],
  ];
  for (const [deserializer, bytes, expected] of cases) {
    assert.equal(format({ ...record, value: bytes }, { 'value.deserializer': deserializer }), expected + '\n');
    if (!['StringDeserializer', 'ByteArrayDeserializer', 'BytesDeserializer'].includes(deserializer)) {
      assert.throws(() => format({ ...record, value: Buffer.alloc(0) }, { 'value.deserializer': deserializer }), /requires/u);
    }
  }
  assert.throws(() => format(record, { 'value.deserializer': 'UnknownDeserializer' }), /Unsupported/u);
  assert.throws(() => format({ ...record, value: Buffer.from([2]) }, { 'value.deserializer': 'BooleanDeserializer' }), /boolean/u);
  assert.equal(format({ ...record, headers: [{ key: 'count', value: integer }] }, {
    'print.headers': 'true', 'headers.deserializer': 'IntegerDeserializer',
  }), 'count:-42\tvalue\n');
});

test('console formatter validates properties and formatter names', () => {
  assert.deepEqual([...commandProperties(['a=1', 'a=2', 'b=x=y'])], [['a', '2'], ['b', 'x=y']]);
  for (const entry of ['missing', '=value', '  =value']) {assert.throws(() => commandProperties([entry]), /property|names/u);}
  assert.equal(propertyBoolean(properties({ enabled: 'FALSE' }), 'enabled', true), false);
  assert.throws(() => propertyBoolean(properties({ enabled: 'maybe' }), 'enabled', true), /true or false/u);
  assert.equal(formatterKind(), 'default');
  assert.equal(formatterKind('org.apache.kafka.tools.consumer.LoggingMessageFormatter'), 'logging');
  assert.equal(formatterKind('NoOpMessageFormatter'), 'noop');
  assert.throws(() => formatterKind('custom'), /Custom Java/u);
});

test('console formatter preserves unknown and incomplete separator escapes', () => {
  assert.equal(format(record, {
    'print.key': 'true', 'key.separator': '\\q', 'line.separator': '\\u12',
  }), 'key\\qvalue\\u12');
});

test('console formatter handles large header lists without splitting the record', () => {
  const headers = Array(70000).fill({ key: 'x', value: null });
  assert.equal(format({ ...record, headers }, { 'print.headers': 'true' }),
    'x:null,'.repeat(headers.length - 1) + 'x:null\tvalue\n');
});
