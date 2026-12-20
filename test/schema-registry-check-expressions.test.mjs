import assert from 'node:assert/strict';
import test from 'node:test';
import { logicalCheckRule } from '../dist/schema-registry/schema/logical-check.js';
import { integerExpression, integerLiteralValue, intervalSeconds, isDecimalExpression, likeRegex,
  normalizeSqlTimestamp, validateVariantPath }
  from '../dist/schema-registry/schema/logical-check-expressions.js';

const columns = new Map(Object.entries({
  age: { type: 'INT', nullable: true }, name: { type: 'VARCHAR', nullable: true },
  flag: { type: 'BOOLEAN', nullable: false }, amount: { type: 'DECIMAL', nullable: false },
  scores: { type: 'ARRAY', nullable: false, element: { type: 'INT', nullable: true } },
  labels: { type: 'MAP', nullable: true, key: { type: 'VARCHAR', nullable: false }, value: { type: 'VARCHAR', nullable: true } },
  tags: { type: 'MULTISET', nullable: true, element: { type: 'VARCHAR', nullable: false } },
  profile: { type: 'STRUCT', nullable: true, fields: [{ name: 'city', schema: { type: 'VARCHAR', nullable: true } }] },
  created: { type: 'TIMESTAMP', nullable: true }, payload: { type: 'VARIANT', nullable: true },
}));

const check = (sql) => logicalCheckRule(sql, 'rule', 'description', 'table', columns);

test('CHECK reports collection and text type errors at the expression that caused them', () => {
  const types = new Map(columns)
    .set('numbers', { type: 'MULTISET', element: { type: 'INT' } })
    .set('number_keys', { type: 'MAP', key: { type: 'INT' }, value: { type: 'VARCHAR' } })
    .set('blob', { type: 'BINARY' });
  const cases = [
    ['EVERY(scores, x)', /expects 3 arguments/u],
    ['ANY(scores, 1, TRUE)', /simple identifier/u],
    ['ONE(age, x, TRUE)', /requires an array or multiset/u],
    ["SUBSTRING(age FROM 1) = 'a'", /requires a string or bytes/u],
    ["SUBSTRING(name FROM flag) = 'a'", /start index must be an integer/u],
    ['POSITION(blob IN name) > 0', /must have compatible types/u],
    ["POSITION('a' IN name FROM flag) > 0", /start must be an integer/u],
    ['age IN numbers', /MULTISET of INT/u],
    ['name IN number_keys', /MAP with INT keys/u],
    ['name IN scores', /Cannot compare string and number/u],
    ['number_keys[1] IS NULL', /subscript of a MAP with INT keys/u],
    ['numbers[1] IS NULL', /subscript of a MULTISET/u],
  ];
  for (const [sql, message] of cases) {
    assert.throws(() => logicalCheckRule(sql, undefined, undefined, 'table', types), message, sql);
  }
});

test('CHECK expressions translate predicates and preserve SQL null handling', () => {
  const cases = [
    ['NOT flag OR age BETWEEN 1 AND 10', 'this.age >= 1'],
    ['age BETWEEN SYMMETRIC 10 AND 1', 'this.age <= 10'],
    ['age IN (1, 2, NULL)', 'this.age in [1, 2, null]'],
    ['age IN scores', 'this.scores'], ["name IN labels", 'this.labels'], ['name IN tags', 'this.tags'],
    ['scores[1] > 0', 'this.scores[(1 - 1)]'], ["labels['city'] = 'City12'", 'this.labels["city"]'],
    ['profile.city IS NOT NULL', 'this.profile.city'], ["(profile).city LIKE 'P%'", '.matches('],
    ["name NOT LIKE 'A!_%' ESCAPE '!'", '^A_.*$'], ["name || 'x' = 'ax'", 'this.name + "x"'],
    ['(-age + 2 * 3 / 4 % 2) >= -5', 'this.age'], ['flag = TRUE', 'this.flag == true'],
    ['CASE WHEN age > 0 THEN 1 ELSE 0 END > 0', '? 1 : 0'],
    ['CASE age WHEN 1 THEN TRUE WHEN 2 THEN FALSE ELSE NULL END', 'this.age == 1'],
    ['COALESCE(age, 0) >= 0', 'this.age != null'], ['NULLIF(age, 0) IS NULL', 'this.age == 0'],
    ['GREATEST(age, 1, 2) >= LEAST(age, 3)', 'this.age'],
    ['this.age > 0', 'this.age'], ['`age` > 0', 'this.age'],
  ];
  for (const [sql, fragment] of cases) {
    const rule = check(sql);
    assert.equal(rule.sql, sql);
    assert.equal(rule.name, 'rule');
    assert.equal(rule.doc, 'description');
    assert.ok(rule.expr.includes(fragment), `${sql}: ${rule.expr}`);
  }
});

test('CHECK expressions translate text, collections, temporal and variant operations', () => {
  const cases = [
    ["TRIM(name) = 'User01'", 'trim('], ["POSITION('a' IN name) > 0", '.indexOf('],
    ["SUBSTRING(name FROM 1 FOR 2) = 'Ad'", '.substring('], ["SUBSTRING(name, 1) = 'A'", '.substring('],
    ['UPPER(name) = LOWER(name)', '.upperAscii()'], ["REPLACE(name, 'a', 'b') = 'b'", '.replace('],
    ["STARTS_WITH(name, 'A') AND IS_EMAIL(name)", '.startsWith('], ['LENGTH(scores) > 0', 'size('],
    ['EVERY(scores, x, x > 0)', '.all(x,'], ['ANY(scores, x, x IS NULL)', '.exists(x,'],
    ['ONE(scores, x, x > 1)', '.exists_one(x,'], ['EXTRACT(YEAR FROM created) > 2000', '.getFullYear()'],
    ["created >= TIMESTAMP '2020-01-01 00:00:00'", 'timestamp('],
    ["created + INTERVAL '2' DAY > CURRENT_TIMESTAMP", 'duration("172800s")'],
    ['CAST(age AS DECIMAL(10, 2)) > 0', 'decimals.round('],
    ["CAST(name AS CHARACTER VARYING(20)) = 'User01'", 'string(this.name)'],
    ["X'00ff' = X'00ff'", 'b"\\x00\\xFF"'],
    ["VARIANT_GET(payload, '$.foo[0]') IS NULL", 'variants.path('],
    ["TRY_VARIANT_GET(payload, '$.foo' RETURNING INT) > 0", 'variants.tryAs('],
    ["TYPE_OF_VARIANT(payload) = 'STRING'", 'variants.type('], ['ABS(age) + SIGN(age) > 0', 'math.abs('],
    ['ROUND(amount) >= FLOOR(amount)', 'math.round('], ['SQRT(age) > 0', 'math.sqrt('],
  ];
  for (const [sql, fragment] of cases) {assert.ok(check(sql).expr.includes(fragment), sql);}
});

test('CHECK translates text predicates, numeric rounding and timestamp fields', () => {
  const cases = [
    ...[['IS_HOSTNAME', 'isHostname'], ['IS_IPV4', 'isIpv4'], ['IS_IPV6', 'isIpv6'],
      ['IS_URI', 'isUri'], ['IS_URI_REF', 'isUriRef'], ['IS_UUID', 'isUuid']]
      .map(([name, method]) => [`${name}(name)`, `this.name.${method}()`]),
    ...[['ENDS_WITH', 'endsWith'], ['CONTAINS', 'contains'], ['MATCHES', 'matches']]
      .map(([name, method]) => [`${name}(name, 'x')`, `this.name.${method}("x")`]),
    ["TYPE_OF_VARIANT(PARSE_JSON(name)) = 'STRING'", 'variants.type(variants.parseJson(this.name))'],
    ["TO_JSON(payload) = '{}'", 'variants.toJson(this.payload)'],
    ['VARIANT_IS_NULL(payload)', 'variants.isNull(this.payload)'],
    ...[['CEIL', 'ceil'], ['CEILING', 'ceil'], ['TRUNCATE', 'trunc']]
      .map(([name, method]) => [`${name}(age) > 0`, `math.${method}(this.age)`]),
    ...[['MONTH', 'getMonth() + 1'], ['DAY', 'getDate()'], ['HOUR', 'getHours()'],
      ['MINUTE', 'getMinutes()'], ['SECOND', 'getSeconds()'], ['EPOCH', 'int(timestamp(this.created))']]
      .map(([unit, fragment]) => [`EXTRACT(${unit} FROM created) > 0`, fragment]),
  ];
  for (const [sql, fragment] of cases) {assert.ok(check(sql).expr.includes(fragment), sql);}
});

test('CHECK handles timestamp differences, interval arithmetic and LIKE wildcards', () => {
  assert.ok(check("created - TIMESTAMP '2020-01-01 00:00:00' > INTERVAL '1' DAY").expr.includes('timestamp(this.created) - timestamp('));
  assert.ok(check("INTERVAL '1' DAY + INTERVAL '2' HOUR = INTERVAL '26' HOUR").expr.includes('duration("86400s") + duration("7200s")'));
  assert.ok(check("INTERVAL '2' DAY - INTERVAL '1' HOUR = INTERVAL '47' HOUR").expr.includes('duration("172800s") - duration("3600s")'));
  assert.ok(check("name LIKE 'a_%' ESCAPE '!'").expr.includes('^a..*$'));
  assert.ok(check("TRY_VARIANT_GET(payload, '$.value' RETURNING DECIMAL(10, 2)) > 0").expr.includes('"decimal"'));
  for (const [sql, message] of [
    ['CAST(age INT) > 0', /CAST requires AS/u],
    ['CAST(age AS DECIMAL(foo, 2)) > 0', /numeric type parameter/u],
    ['CAST(age AS DECIMAL(10, )) > 0', /numeric type parameter/u],
  ]) {
    assert.throws(() => check(sql), message, sql);
  }
});

test('negated predicates preserve SQL null handling and precedence', () => {
  for (const [negated, equivalent] of [
    ['age NOT IN (1, 2, NULL)', 'NOT (age IN (1, 2, NULL))'],
    ['age NOT IN scores', 'NOT (age IN scores)'],
  ]) {
    assert.equal(check(negated).expr, check(equivalent).expr, negated);
    assert.ok(check(`${negated} AND flag`).expr.includes('this.flag'), negated);
  }
  for (const [sql, fragment] of [
    ['age NOT BETWEEN 1 AND 10', '!((this.age >= 1) && (this.age <= 10))'],
    ['age NOT BETWEEN SYMMETRIC 10 AND 1', '!(((this.age >= 10)'],
    ["name NOT LIKE 'A%'", '!(this.name.matches("^A.*$"))'],
  ]) {
    const expression = check(`${sql} AND flag`).expr;
    assert.ok(expression.includes(fragment), expression);
    assert.ok(expression.includes('dyn(this.'), expression);
  }
  assert.equal(check('age not /* comment */ in (1, 2)').expr, check('age NOT IN (1, 2)').expr);
  for (const sql of ['age NOT', 'age NOT UNKNOWN', 'age NOT IN ()', 'age NOT BETWEEN 1', "name NOT LIKE"]) {
    assert.throws(() => check(sql), undefined, sql);
  }
});

test('variant CHECK conversions accept scalar type families and validate quoted paths', () => {
  for (const [type, label] of [
    ['INT', 'int'], ['BIGINT', 'int'], ['FLOAT', 'double'], ['DOUBLE PRECISION', 'double'],
    ['DECIMAL', 'decimal'], ['STRING', 'string'], ['BOOLEAN', 'boolean'], ['BYTES', 'bytes'],
    ['TIMESTAMP', 'timestamp'], ['TIMESTAMP_LTZ', 'timestamp'],
  ]) {
    const rule = check(`TRY_VARIANT_GET(payload, '$.value' RETURNING ${type}) IS NULL`);
    assert.ok(rule.expr.includes(`"${label}"`), `${type}: ${rule.expr}`);
  }
  for (const path of ['$["a\\"b"]', "$['a\\\\b']", '$.éclair[12]']) {
    assert.doesNotThrow(() => validateVariantPath(path));
  }
  for (const path of ['$["a\\', '$["a\\nb"]', '$.name!', '$[99999999999999999999]']) {
    assert.throws(() => validateVariantPath(path), undefined, path);
  }
});

test('CHECK rejects invalid types, functions, literals and paths', () => {
  for (const sql of [
    'missing > 0', 'profile.missing = 1', 'scores[0] > 1', "scores['x'] > 1",
    "labels[1] = 'x'", "tags[1] = 'x'", 'age AND flag', 'NOT age', 'flag > FALSE',
    "age BETWEEN 'a' AND 'z'", "age IN ('x')", 'age IN name', 'name LIKE 2',
    "age LIKE 'a%'", "name LIKE 'a' ESCAPE 'xx'", 'age + name > 0',
    'CASE WHEN age THEN TRUE END', "CASE age WHEN 'x' THEN TRUE END", "CASE WHEN flag THEN 1 ELSE 'x' END = 1",
    'COALESCE(age, name) > 0', 'NULLIF(age, name) IS NULL', 'GREATEST(age, name) > 0',
    'LENGTH(age) > 0', 'EVERY(age, x, TRUE)', 'ANY(scores, x, x)', 'ABS(name) > 0', 'REPLACE(name)',
    "SUBSTRING(name FROM 0 FOR 1) = 'x'", "SUBSTRING(name FROM 1 FOR -1) = 'x'",
    'EXTRACT(YEAR FROM age) > 0', "POSITION(1 IN name) > 0", "TRY_VARIANT_GET(payload, '$.x') IS NULL",
    "VARIANT_GET(payload, '$[-1]') IS NULL", "TIMESTAMP 'not-a-date' IS NULL", "INTERVAL '1' MONTH IS NULL",
    "X'abc' = X'00'", "X'gg' = X'00'", 'UNKNOWN(age) = 0', 'age IN ()', 'age >',
  ]) {assert.throws(() => check(sql), undefined, sql);}
  assert.throws(() => logicalCheckRule('name IS NULL', undefined, undefined, 'column', columns, 'age'),
    /cannot reference field/u);
});

test('CHECK reports unresolved membership and variant path types', () => {
  for (const [sql, message] of [
    ['age IN NULL', /IN requires a resolved array, multiset, or map/u],
    ['age IN 1', /IN requires a resolved array, multiset, or map/u],
    ['flag IN (EVERY(scores, x, x > 0))', /IN requires inputs whose NULL behavior can be determined/u],
    ['VARIANT_IS_NULL(payload) IN (TRUE)', /IN requires inputs whose NULL behavior can be determined/u],
    ['VARIANT_GET(payload, 1) IS NULL', /Variant path must be a string expression/u],
    ['TRY_VARIANT_GET(payload, 1 RETURNING INT) IS NULL', /Variant path must be a string expression/u],
    ['EVERY(labels, x, TRUE)', /requires an array or multiset/u],
  ]) {
    assert.throws(() => check(sql), message, sql);
  }
});

test('SQL literal helpers handle time zones, intervals, escapes and variant paths', () => {
  assert.equal(normalizeSqlTimestamp('2024-01-02'), '2024-01-02T00:00:00Z');
  assert.equal(normalizeSqlTimestamp('2024-01-02 03:04:05+02:00'), '2024-01-02T03:04:05+02:00');
  assert.equal(intervalSeconds('-2', 'HOURS'), '-7200');
  assert.equal(intervalSeconds('+3', 'MINUTES'), '180');
  assert.throws(() => intervalSeconds('1.5', 'DAY'), /integer/u);
  assert.throws(() => intervalSeconds('1', 'WEEK'), /Unsupported/u);
  assert.throws(() => intervalSeconds('9223372036854775808', 'SECOND'), /overflows/u);
  assert.equal(likeRegex('a!_%', '!'), '^a_.*$');
  for (const path of ['$', '$.name[0]', '$["a.b"]', "$['x']"]) {assert.doesNotThrow(() => validateVariantPath(path));}
  for (const path of ['name', '$.', '$[', '$[-1]', '$[x]', '$[2147483648]', '$[1', '$["unterminated']) {
    assert.throws(() => validateVariantPath(path), undefined, path);
  }
});

test('integer and decimal classification follows resolved SQL types', () => {
  const number = (text) => ({ kind: 'literal', text, valueKind: 'number' });
  const field = (type) => ({ kind: 'identifier', path: ['value'], text: 'this.value', valueKind: 'number',
    ...(type ? { logicalType: { type } } : {}) });
  const cast = (target) => ({ kind: 'cast', target, value: number('1'), valueKind: 'number' });
  const binary = (left, right) => ({ kind: 'binary', operator: '+', left, right, valueKind: 'number' });
  const unary = (operator, value) => ({ kind: 'unary', operator, value, valueKind: 'number' });
  for (const [expression, expected] of [
    [number('12'), true], [number('1.2'), false], [number('1e2'), false],
    [number('9007199254740992'), false], [{ kind: 'literal', text: 'null', valueKind: 'null' }, undefined],
    [field('BIGINT'), true], [field('DOUBLE'), false], [field(), undefined],
    [cast('INTEGER'), true], [cast('DOUBLE PRECISION'), false], [cast('VARCHAR'), undefined],
    [unary('-', number('2')), true], [binary(number('2'), field('INT')), true],
    [binary(field(), number('2')), undefined], [binary(field(), number('2.5')), false],
    [{ kind: 'call', name: 'LENGTH', args: [], valueKind: 'number' }, true],
  ]) {assert.equal(integerExpression(expression), expected, JSON.stringify(expression));}
  assert.equal(integerLiteralValue(unary('-', unary('+', number('12')))), -12);
  for (const expression of [number('1.2'), number('9007199254740992'), field(), unary('-', field())]) {
    assert.equal(integerLiteralValue(expression), undefined);
  }
  assert.equal(isDecimalExpression(field('DECIMAL')), true);
  assert.equal(isDecimalExpression(cast('NUMERIC')), true);
  assert.equal(isDecimalExpression(field('INT')), false);
  assert.equal(isDecimalExpression(number('1')), false);
});

test('CHECK handles typed substring indexes, decimal casts and membership nulls', () => {
  for (const [sql, fragment] of [
    ['SUBSTRING(name FROM CAST(age AS INT) FOR LENGTH(name)) = \'x\'', '.substring('],
    ["SUBSTRING(name FROM (1 + 2) FOR 2) = 'ab'", '.substring('],
    ["POSITION('x' IN name FROM 2) > 0", '.indexOf('],
    ['CAST(amount AS DECIMAL(12, 2)) > 0', 'decimals.round(this.amount, 2)'],
    ['CAST(CAST(NULL AS INT) AS INT) IS NULL', '!(!(true))'],
    ["VARIANT_GET(payload, '$.x') IS NULL", 'variants.path('],
    ['age IN (age, NULL, 3)', 'this.age in [this.age, null, 3]'],
    ['age NOT IN scores', 'this.scores'],
  ]) {assert.ok(check(sql).expr.includes(fragment), sql);}
  for (const sql of [
    "SUBSTRING(name FROM CAST(age AS DOUBLE)) = 'x'", "SUBSTRING(name FROM 1 FOR -2) = 'x'",
    "POSITION('x' IN name FROM CAST(age AS DOUBLE)) > 0", 'scores[1.5] > 0',
    'CAST(amount AS INT) > 0', 'CAST(amount AS BOOLEAN) = TRUE',
  ]) {assert.throws(() => check(sql), undefined, sql);}
});

test('CHECK resolves nested fields in collection predicates and preserves their null checks', () => {
  const nestedColumns = new Map(Object.entries({
    rows: { type: 'ARRAY', nullable: false, element: { type: 'STRUCT', nullable: true, fields: [
      { name: 'address', schema: { type: 'STRUCT', nullable: true, fields: [
        { name: 'city', schema: { type: 'VARCHAR', nullable: true } },
      ] } },
      { name: 'payload', schema: { type: 'VARIANT', nullable: true } },
    ] } },
    profile: { type: 'STRUCT', nullable: false, fields: [
      { name: 'payload', schema: { type: 'VARIANT', nullable: true } },
    ] },
  }));
  const translate = (sql) => logicalCheckRule(sql, undefined, undefined, 'table', nestedColumns).expr;
  assert.match(translate("ANY(rows, x, x.address.city = 'City12')"), /x\.address\.city/u);
  assert.match(translate('ANY(rows, x, x.payload.foo.bar IS NULL)'), /dyn\(x\.payload\.foo\) == null/u);
  assert.match(translate('profile.payload.foo IS NULL'), /dyn\(this\.profile\.payload\.foo\) == null/u);
  assert.throws(() => translate("ANY(rows, x, x.address.missing = 'x')"), /Unknown CHECK field/u);
});

test('CHECK tests nulls of compound predicates and fallible JSON expressions', () => {
  for (const [sql, fragment] of [
    ['(age BETWEEN 1 AND 10) IS NULL', 'dyn(this.age) == null'],
    ["(SUBSTRING(name FROM 1 FOR 2)) IS NULL", 'dyn(this.name) == null'],
    ["(POSITION('x' IN name FROM 2)) IS NULL", 'dyn(this.name) == null'],
    ['TRY_PARSE_JSON(name) IS NULL', 'variants.tryParseJson(this.name) == null'],
    ["VARIANT_GET(payload, '$.value') IS NULL", 'variants.path(this.payload, "$.value") == null'],
    ['(created - CURRENT_TIMESTAMP) IS NULL', 'dyn(this.created) == null'],
  ]) {assert.ok(check(sql).expr.includes(fragment), sql);}
});

test('variant comparisons preserve nulls from both the value and the path', () => {
  for (const [sql, result] of [
    ['VARIANT_GET(payload, name) = 1', 'variants.path(this.payload, this.name)'],
    ["VARIANT_GET(payload, '$.value' RETURNING INT) > 0", 'variants.as('],
    ["TRY_VARIANT_GET(payload, '$.value' RETURNING INT) > 0", 'variants.tryAs('],
  ]) {
    const expression = check(sql).expr;
    assert.ok(expression.includes('dyn(this.payload) == null'), expression);
    assert.ok(expression.includes(result), expression);
    assert.ok(expression.includes('== null'), expression);
  }
  assert.match(check('VARIANT_GET(payload, name) = 1').expr, /dyn\(this\.name\) == null/u);
  for (const path of ['name', "'$.value'"]) {
    assert.equal(check('`VARIANT_GET`(payload, ' + path + ') = 1').expr,
      check(`VARIANT_GET(payload, ${path}) = 1`).expr);
  }
  assert.throws(() => check('`VARIANT_GET`(payload, age) = 1'), /path must be a string/u);
});

test('membership null checks account for null elements and empty collections', () => {
  const nullableList = check('(age IN scores) IS NULL').expr;
  assert.match(nullableList, /size\(this\.scores\) > 0/u);
  assert.match(nullableList, /this\.scores\.exists\(v, dyn\(v\) == null\)/u);
  assert.match(nullableList, /!\(\(this\.age in this\.scores\)\)/u);
  assert.equal(check('(age NOT IN scores) IS NULL').expr, nullableList);
  const literalList = check('(age IN (1, 2, NULL)) IS NULL').expr;
  assert.match(literalList, /!\(\(this\.age in \[1, 2, null\]\)\)/u);
  assert.doesNotMatch(check('(age IN (1, 2, 3)) IS NULL').expr, / in /u);
  assert.match(check('(name IN labels) IS NOT NULL').expr, /size\(this\.labels\) > 0/u);
  assert.match(check('(name IN tags) IS NULL').expr, /size\(this\.tags\) > 0/u);
  assert.match(check('(1 IN scores) IS NULL').expr, /this\.scores\.exists/u);
});

test('membership expressions can be used as boolean values', () => {
  for (const [sql, fragments] of [
    ['COALESCE(age IN (1, 2), FALSE)', ['(this.age in [1, 2])', '!= null ?']],
    ['(age NOT IN scores) = FALSE', ['!(this.age in this.scores)', 'this.scores.exists']],
    ['CASE WHEN flag THEN age IN (1, 2) ELSE age NOT IN scores END',
      ['(this.age in [1, 2])', '!(this.age in this.scores)']],
    ['NULLIF(age IN (1, 2), FALSE) IS NULL', ['(this.age in [1, 2]) == false']],
  ]) {
    const expression = check(sql).expr;
    for (const fragment of fragments) {assert.ok(expression.includes(fragment), `${sql}: ${expression}`);}
  }
});

test('CHECK preserves boolean operators used as values and literal membership', () => {
  for (const [sql, fragment] of [
    ['COALESCE(flag OR flag, FALSE)', 'this.flag || this.flag'],
    ['COALESCE(flag AND flag, FALSE)', 'this.flag && this.flag'],
    ['COALESCE(age <> 1, FALSE)', 'this.age != 1'],
    ['1 NOT IN (2, 3)', '!((1 in [2, 3]))'],
    ['1 NOT IN (NULL, 3)', '!((1 in [null, 3]))'],
  ]) {
    assert.ok(check(sql).expr.includes(fragment), sql);
  }
});

test('CHECK parses type names, quoted values and SQL comments', () => {
  for (const [sql, fragment] of [
    ['CAST(age AS DOUBLE PRECISION) > 0', 'double(this.age)'],
    ['CAST(payload AS BINARY VARYING(8)) IS NULL', 'bytes(this.payload)'],
    ["VARIANT_GET(payload, '$' RETURNING DOUBLE PRECISION) > 0", '"double"'],
    ["TRY_VARIANT_GET(payload, '$' RETURNING BINARY VARYING(8)) IS NULL", '"bytes"'],
    ["VARIANT_GET(payload, '$' RETURNING CHARACTER VARYING(20)) = 'x'", '"string"'],
    ["TRIM(BOTH name) = 'O''Brien'", "O'Brien"],
    ['age > 1e+2 -- a comment\n AND age < 200', '1e+2'],
    ['age > 0 // a comment\n AND flag', 'this.flag'],
    ['`a``b` > 1', 'this["a`b"]'],
  ]) {
    const extended = new Map(columns).set('a`b', { type: 'INT', nullable: false });
    const result = logicalCheckRule(sql, undefined, undefined, 'table', extended);
    assert.ok(result.expr.includes(fragment), sql);
  }
  for (const [sql, message] of [
    ['TRIM(LEADING name) = name', /TRIM LEADING/u],
    ['TRIM(TRAILING name) = name', /TRIM TRAILING/u],
    ["TRIM('x' FROM name) = name", /character set/u],
    ['EXTRACT(WEEK FROM created) > 0', /EXTRACT field/u],
    ['EXTRACT(YEAR created) > 0', /EXTRACT requires FROM/u],
    ["POSITION('a' name) > 0", /POSITION requires IN/u],
    ["VARIANT_GET(payload, '$' RETURNING DATE) IS NULL", /RETURNING type/u],
    ['CAST(age AS DECIMAL(2.5)) > 0', /integer type parameter/u],
    ['CAST(age AS SOMETHING) > 0', /Unsupported CAST target/u],
    ['CASE WHEN flag 1 END', /requires THEN/u], ['CASE 1 END', /requires at least/u],
    ['CASE WHEN flag THEN TRUE', /requires END/u], ['age > 1e+', /Invalid CHECK number/u],
  ]) {assert.throws(() => check(sql), message, sql);}
});

test('CHECK keeps comparison and collection types distinct', () => {
  for (const [sql, message] of [
    ['age = name', /Cannot compare number and string/u],
    ['flag < TRUE', /cannot compare boolean values/u],
    ['payload[0] IS NULL', /subscript requires a resolved array, multiset, or map/u],
    ['age IN payload', /IN requires an array, multiset, or map/u],
    ['EVERY(labels, x, TRUE)', /EVERY\(\) requires an array or multiset/u],
    ['ANY(age, x, TRUE)', /ANY\(\) requires an array or multiset/u],
    ['ONE(scores, x, age)', /ONE\(\) predicate must be boolean/u],
    ['VARIANT_GET(payload, age) IS NULL', /path must be a string expression/u],
    ['UNKNOWN(age) = 1', /Unknown function in CHECK/u],
  ]) {
    assert.throws(() => check(sql), message, sql);
  }
  assert.match(check('EVERY(scores, x, x > 0)').expr, /\.all\(x,/u);
  assert.match(check("name IN labels").expr, /this\.labels/u);
});

test('CHECK rejects ordered comparisons with resolved boolean fields on either side', () => {
  for (const sql of ['flag < flag', 'flag >= NULL', 'NULL < flag']) {
    assert.throws(() => check(sql), /cannot compare boolean values/u, sql);
  }
  assert.match(check('flag = TRUE').expr, /this\.flag/u);
  assert.match(check('NULL = flag').expr, /this\.flag/u);
});

test('CHECK reports incomplete tokens and reserved field names', () => {
  for (const [sql, message] of [
    ['age @ 1', /Unsupported CHECK character/u],
    ["name = 'unfinished", /Unterminated CHECK string literal/u],
    ['`unfinished', /Unterminated CHECK identifier/u],
    ['age > 0 /* unfinished', /Unterminated CHECK comment/u],
    ['1 = TRUE', /Cannot compare number and boolean/u],
    ['FROM IS NULL', /Reserved CHECK keyword/u],
    ['profile.FROM IS NULL', /Reserved CHECK keyword/u],
    ['profile.', /Expected an identifier/u],
  ]) {
    assert.throws(() => check(sql), message, sql);
  }
  const columnRule = logicalCheckRule('this > 0', undefined, undefined, 'column', columns, 'age');
  assert.ok(columnRule.expr.includes('this'));
  const reservedColumn = new Map(columns).set('FROM', { type: 'INT', nullable: true });
  assert.match(logicalCheckRule('`FROM` IS NULL', undefined, undefined, 'table', reservedColumn).expr, /FROM/u);
});
