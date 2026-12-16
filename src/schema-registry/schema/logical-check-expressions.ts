import { invalidSchema } from '../domain/errors.js';
import type { Expr, ValueKind } from './logical-check-parser.js';
import type { LogicalType } from './logical.js';

export function variantTypeInfo(target: string): { kind: ValueKind; label: string } | undefined {
  if (['INT', 'INTEGER', 'TINYINT', 'SMALLINT', 'BIGINT'].includes(target)) {return { kind: 'number', label: 'int' };}
  if (['FLOAT', 'REAL', 'DOUBLE', 'DOUBLE PRECISION'].includes(target)) {return { kind: 'number', label: 'double' };}
  if (['DEC', 'DECIMAL', 'NUMERIC'].includes(target)) {return { kind: 'number', label: 'decimal' };}
  if (['STRING', 'VARCHAR', 'CHAR', 'CHARACTER', 'CHARACTER VARYING'].includes(target)) {
    return { kind: 'string', label: 'string' };
  }
  if (target === 'BOOLEAN') {return { kind: 'boolean', label: 'boolean' };}
  if (['BYTES', 'BINARY', 'VARBINARY', 'BINARY VARYING'].includes(target)) {return { kind: 'bytes', label: 'bytes' };}
  if (target === 'TIMESTAMP' || target === 'TIMESTAMP_LTZ') {return { kind: 'datetime', label: 'timestamp' };}
  return undefined;
}

export function validateVariantPath(path: string): void {
  const chars = Array.from(path);
  if (chars[0] !== '$') {throw invalidSchema(`variant path must start with '$', got: ${path}`);}
  let index = 1;
  while (index < chars.length) {
    const character = chars[index]!;
    if (character === '.') {
      index += 1;
      if (index >= chars.length || !/[\p{L}_]/u.test(chars[index]!)) {
        throw invalidSchema(`expected identifier after '.' in variant path: ${path}`);
      }
      index += 1;
      while (index < chars.length && /[\p{L}\p{N}_]/u.test(chars[index]!)) {index += 1;}
      continue;
    }
    if (character !== '[') {throw invalidSchema(`unexpected character '${character}' in variant path: ${path}`);}
    index += 1;
    if (index >= chars.length) {throw invalidSchema(`unexpected end of input after '[' in variant path: ${path}`);}
    const first = chars[index]!;
    if (first === '"' || first === "'") {
      const quote = first;
      index += 1;
      index = quotedVariantKeyEnd(chars, index, quote, path);
    } else {
      if (first === '-') {throw invalidSchema(`negative indices are not supported in variant path: ${path}`);}
      const start = index;
      while (index < chars.length && /\p{N}/u.test(chars[index]!)) {index += 1;}
      const digits = chars.slice(start, index).join('');
      const numericIndex = Number(digits);
      if (!digits || !Number.isSafeInteger(numericIndex)) {
        throw invalidSchema(`expected integer index in variant path: ${path}`);
      }
      if (numericIndex > 0x7fff_ffff) {throw invalidSchema(`index out of int range in variant path: ${path}`);}
    }
    if (chars[index] !== ']') {throw invalidSchema(`expected ']' in variant path: ${path}`);}
    index += 1;
  }
}

export function validateLiteralVariantPath(expression: Expr): void {
  if (expression.kind !== 'literal' || expression.valueKind !== 'string') {return;}
  validateVariantPath(JSON.parse(expression.text) as string);
}

export function typeKind(type: LogicalType | undefined): ValueKind {
  if (!type) {return 'unknown';}
  switch (type.type) {
    case 'BOOLEAN': return 'boolean';
    case 'TINYINT': case 'SMALLINT': case 'INT': case 'BIGINT': case 'FLOAT': case 'DOUBLE': case 'DECIMAL':
      return 'number';
    case 'VARCHAR': case 'CHAR': case 'ENUM': return 'string';
    case 'BINARY': case 'VARBINARY': return 'bytes';
    case 'DATE': case 'TIME': case 'TIMESTAMP': case 'TIMESTAMP_LTZ': return 'datetime';
    case 'ARRAY': case 'MAP': case 'MULTISET': return 'collection';
    default: return 'unknown';
  }
}

export function isStringType(type: LogicalType | undefined): boolean {
  return type?.type === 'CHAR' || type?.type === 'VARCHAR';
}

export function logicalTypeOf(expression: Expr): LogicalType | undefined {
  return expression.kind === 'identifier' || expression.kind === 'select' || expression.kind === 'index'
    ? expression.logicalType : undefined;
}

export function castValueKind(target: string): ValueKind {
  if (target === 'BOOLEAN') {return 'boolean';}
  if (['TINYINT', 'SMALLINT', 'INT', 'INTEGER', 'BIGINT', 'FLOAT', 'REAL', 'DOUBLE', 'DOUBLE PRECISION',
    'DEC', 'DECIMAL', 'NUMERIC'].includes(target)) {return 'number';}
  if (['CHAR', 'CHARACTER', 'CHARACTER VARYING', 'VARCHAR', 'STRING'].includes(target)) {return 'string';}
  if (['BYTES', 'BINARY', 'BINARY VARYING', 'VARBINARY'].includes(target)) {return 'bytes';}
  return 'unknown';
}

export function callValueKind(name: string): ValueKind {
  if (['STARTS_WITH', 'ENDS_WITH', 'CONTAINS', 'MATCHES', 'IS_EMAIL', 'IS_HOSTNAME', 'IS_IPV4', 'IS_IPV6',
    'IS_URI', 'IS_URI_REF', 'IS_UUID', 'VARIANT_IS_NULL', 'EVERY', 'ANY', 'ONE'].includes(name)) {return 'boolean';}
  if (['LENGTH', 'ABS', 'SIGN', 'FLOOR', 'CEIL', 'CEILING', 'ROUND', 'TRUNCATE', 'SQRT'].includes(name)) {return 'number';}
  if (['UPPER', 'LOWER', 'REPLACE', 'TRIM', 'TO_JSON', 'TYPE_OF_VARIANT'].includes(name)) {return 'string';}
  if (name === 'CURRENT_TIMESTAMP') {return 'datetime';}
  return 'unknown';
}

export function celSelect(base: string, field: string): string {
  if (/^[A-Za-z_][A-Za-z0-9_]*$/u.test(field) &&
    !['as', 'in', 'null', 'true', 'false', 'break', 'continue', 'else', 'for', 'if', 'import', 'let', 'package', 'namespace', 'return', 'var', 'void'].includes(field)) {
    return `${base}.${field}`;
  }
  return `${base}[${JSON.stringify(field)}]`;
}

export function mergeNullTests(tests: readonly (string | undefined)[], operator: '||' | '&&'): string | undefined {
  if (tests.some((test) => test === undefined)) {return undefined;}
  const identity = operator === '||' ? 'false' : 'true';
  const values = tests.filter((test): test is string => test !== identity);
  if (values.length === 0) {return identity;}
  return values.length === 1 ? values[0] : `(${values.join(` ${operator} `)})`;
}

export function nullableFieldNullTest(selected: string): string {
  const presence = selected.includes('[') ? '' : `!has(${selected}) || `;
  return `(${presence}dyn(${selected}) == null)`;
}

export function resolveIdentifier(expression: Extract<Expr, { kind: 'identifier' }>, scope: 'column' | 'table',
  columns: ReadonlyMap<string, LogicalType>, constrainedField?: string,
  locals: ReadonlyMap<string, LogicalType> = new Map()): Expr {
  if (expression.path.length === 0) {return { ...expression, valueKind: 'unknown' };}
  const [field, ...nested] = expression.path;
  const localType = !expression.explicitThis ? locals.get(field!) : undefined;
  if (localType) {
    let valueType = localType;
    let prefix = field!;
    const nullTests: string[] = [];
    if (valueType.nullable !== false) {nullTests.push(`dyn(${prefix}) == null`);}
    for (const name of nested) {
      const selected = celSelect(prefix, name);
      if (valueType.type === 'STRUCT') {
        const child = valueType.fields?.find((entry) => entry.name === name);
        if (!child) {throw invalidSchema(`Unknown CHECK field '${[field, ...nested].join('.')}'`);}
        valueType = child.schema;
        if (valueType.nullable !== false) {nullTests.push(nullableFieldNullTest(selected));}
      } else {
        valueType = { type: 'VARIANT', nullable: true };
        nullTests.push(`dyn(${selected}) == null`);
        break;
      }
      prefix = selected;
    }
    const text = nested.reduce(celSelect, field!);
    return {
      ...expression, text, valueKind: typeKind(valueType), logicalType: valueType, local: true,
      nullTest: mergeNullTests(nullTests, '||') ?? 'false',
    };
  }
  const fieldType = columns.get(field!);
  if (!fieldType) {throw invalidSchema(`Unknown CHECK field '${field}'`);}
  if (scope === 'column' && field !== constrainedField) {
    throw invalidSchema(`Column CHECK on '${constrainedField}' cannot reference field '${field}'`);
  }
  let valueType = fieldType;
  let prefix = scope === 'column' ? 'this' : celSelect('this', field!);
  const nullTests: string[] = [];
  if (scope !== 'column' && valueType.nullable !== false) {
    const selected = celSelect('this', field!);
    nullTests.push(nullableFieldNullTest(selected));
  }
  for (const name of nested) {
    const selected = celSelect(prefix, name);
    if (valueType.type === 'STRUCT') {
      const child = valueType.fields?.find((entry) => entry.name === name);
      if (!child) {throw invalidSchema(`Unknown CHECK field '${[field, ...nested].join('.')}'`);}
      valueType = child.schema;
      if (valueType.nullable !== false) {nullTests.push(nullableFieldNullTest(selected));}
    } else {
      valueType = { type: 'VARIANT', nullable: true };
      nullTests.push(`dyn(${selected}) == null`);
      break;
    }
    prefix = selected;
  }
  const base = scope === 'column' ? 'this' : celSelect('this', field!);
  const text = nested.reduce(celSelect, base);
  return {
    ...expression, text, valueKind: typeKind(valueType), logicalType: valueType,
    nullTest: mergeNullTests(nullTests, '||') ?? 'false',
  };
}

export function escapeRegex(value: string): string {
  return value.replace(/[.*+?^${}()|[\]\\]/gu, '\\$&');
}

export function likeRegex(pattern: string, escape: string): string {
  let result = '^';
  for (let index = 0; index < pattern.length; index += 1) {
    const character = pattern[index]!;
    if (character === escape) {
      index += 1;
      if (index >= pattern.length) {throw invalidSchema('LIKE pattern ends with its ESCAPE character');}
      result += escapeRegex(pattern[index]!);
    } else if (character === '%') {result += '.*';}
    else if (character === '_') {result += '.';}
    else {result += escapeRegex(character);}
  }
  return result + '$';
}

export function normalizeSqlTimestamp(value: string): string {
  let timestamp = value.trim().replace(/\s+/u, 'T');
  if (/^\d{4}-\d{2}-\d{2}$/u.test(timestamp)) {timestamp += 'T00:00:00';}
  if (!/^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d+)?(?:Z|[+-]\d{2}:\d{2})?$/u.test(timestamp) ||
    !Number.isFinite(Date.parse(timestamp))) {
    throw invalidSchema(`Invalid TIMESTAMP literal '${value}'. Expected YYYY-MM-DD HH:MM:SS, optionally with a zone offset`);
  }
  return /(?:Z|[+-]\d{2}:\d{2})$/u.test(timestamp) ? timestamp : `${timestamp}Z`;
}

export function intervalSeconds(value: string, unit: string): string {
  const multiplier = {
    DAY: 86400n, DAYS: 86400n,
    HOUR: 3600n, HOURS: 3600n,
    MINUTE: 60n, MINUTES: 60n,
    SECOND: 1n, SECONDS: 1n,
  }[unit];
  if (multiplier === undefined) {
    if (['YEAR', 'YEARS', 'MONTH', 'MONTHS'].includes(unit)) {
      throw invalidSchema(`INTERVAL ${unit} is not supported because it has no fixed calendar length`);
    }
    throw invalidSchema(`Unsupported INTERVAL unit '${unit}'; expected DAY, HOUR, MINUTE, or SECOND`);
  }
  const trimmed = value.trim();
  if (!/^[+-]?\d+$/u.test(trimmed)) {throw invalidSchema(`INTERVAL value '${trimmed}' must be an integer`);}
  const amount = BigInt(trimmed.startsWith('+') ? trimmed.slice(1) : trimmed);
  const seconds = amount * multiplier;
  const minLong = -(1n << 63n);
  const maxLong = (1n << 63n) - 1n;
  if (seconds < minLong || seconds > maxLong) {throw invalidSchema(`INTERVAL value '${trimmed} ${unit}' overflows`);}
  return seconds.toString();
}

export function expressionNullTest(expression: Expr): string | undefined {
  switch (expression.kind) {
    case 'literal': return expression.valueKind === 'null' ? 'true' : 'false';
    case 'identifier': case 'select': case 'index': return expression.nullTest;
    case 'unary': return expressionNullTest(expression.value);
    case 'binary':
      if (expression.operator === 'AND' || expression.operator === 'OR') {
        return `(!(${predicateTruth(expression, true)}) && !(${predicateTruth(expression, false)}))`;
      }
      return mergeNullTests([expressionNullTest(expression.left), expressionNullTest(expression.right)], '||');
    case 'is-null': return 'false';
    case 'between':
      return mergeNullTests([
        expressionNullTest(expression.value), expressionNullTest(expression.low), expressionNullTest(expression.high),
      ], '||');
    case 'in': return nullMembership(expression);
    case 'like': return expressionNullTest(expression.value);
    case 'cast': return nullCast(expression);
    case 'call': return nullCall(expression);
    case 'extract': return expressionNullTest(expression.value);
    case 'substring': return mergeNullTests([
      expressionNullTest(expression.value), expressionNullTest(expression.start),
      expression.length ? expressionNullTest(expression.length) : 'false',
    ], '||');
    case 'position': return mergeNullTests([
      expressionNullTest(expression.needle), expressionNullTest(expression.haystack),
      expression.start ? expressionNullTest(expression.start) : 'false',
    ], '||');
    case 'variant-get': return mergeNullTests([
      expressionNullTest(expression.value), expressionNullTest(expression.path), `(${emit(expression)} == null)`,
    ], '||');
    case 'case': return `(${emit(expression)} == null)`;
  }
}

export function predicateTruth(expression: Expr, truth: boolean): string {
  if (expression.kind === 'unary' && expression.operator === 'NOT') {
    return predicateTruth(expression.value, !truth);
  }
  if (expression.kind === 'binary' && (expression.operator === 'AND' || expression.operator === 'OR')) {
    const all = expression.operator === 'AND' ? truth : !truth;
    const left = predicateTruth(expression.left, truth);
    const right = predicateTruth(expression.right, truth);
    return `(${left} ${all ? '&&' : '||'} ${right})`;
  }
  if (expression.kind === 'is-null') {return truth ? emit(expression) : `!(${emit(expression)})`;}
  if (expression.kind === 'in') {return membershipTruth(expression, truth);}
  let nullTest: string | undefined;
  if (expression.kind === 'binary' && !['AND', 'OR'].includes(expression.operator)) {
    nullTest = mergeNullTests([expressionNullTest(expression.left), expressionNullTest(expression.right)], '||');
  } else if (expression.kind === 'between') {
    nullTest = mergeNullTests([
      expressionNullTest(expression.value), expressionNullTest(expression.low), expressionNullTest(expression.high),
    ], '||');
  } else if (expression.kind === 'like') {
    nullTest = expressionNullTest(expression.value);
  } else {
    nullTest = expressionNullTest(expression);
  }
  const value = emit(expression);
  const equalsTruth = `(${value} == ${truth ? 'true' : 'false'})`;
  return nullTest === undefined || nullTest === 'false' ? equalsTruth : `(!(${nullTest}) && ${equalsTruth})`;
}

export function collectionItemNullTest(
  collection: LogicalType | undefined,
  list: Expr,
  unknownCollectionResult: string | undefined,
): string | undefined {
  if (collection?.type === 'ARRAY') {
    return collection.element?.nullable === false ? 'false' : `${emit(list)}.exists(v, dyn(v) == null)`;
  }
  if (collection?.type === 'MULTISET') {
    return isStringType(collection.element) ? 'false' : undefined;
  }
  if (collection?.type === 'MAP') {
    return isStringType(collection.key) ? 'false' : undefined;
  }
  return unknownCollectionResult;
}

export function emitMembership(expression: Extract<Expr, { kind: 'in' }>, render: (value: Expr) => string): string {
  if (expression.list) {
    return `(${render(expression.value)} in ${render(expression.list)})`;
  }
  return `(${render(expression.value)} in [${expression.values.map(render).join(', ')}])`;
}

export function temporalArithmeticKind(left: ValueKind, right: ValueKind, operator: string): ValueKind | undefined {
  if (operator === '+' && (left === 'datetime' && right === 'duration' || left === 'duration' && right === 'datetime')) {
    return 'datetime';
  }
  if (operator === '-' && left === 'datetime' && right === 'duration') {return 'datetime';}
  if (operator === '-' && left === 'datetime' && right === 'datetime') {return 'duration';}
  if ((operator === '+' || operator === '-') && left === 'duration' && right === 'duration') {return 'duration';}
  if (isUnknownTemporalArithmetic(left, right, operator)) {return 'unknown';}
  return undefined;
}

export function emit(expression: Expr): string {
  switch (expression.kind) {
    case 'literal': return expression.text;
    case 'identifier': return expression.text;
    case 'select': return celSelect(emit(expression.value), expression.field);
    case 'call': return emitCall(expression);
    default: return emitOperation(expression);
  }
}

export function emitTimestampReceiver(expression: Expr): string {
  const value = emit(expression);
  const logicalType = logicalTypeOf(expression);
  return logicalType && (logicalType.type === 'TIMESTAMP' || logicalType.type === 'TIMESTAMP_LTZ')
    ? `timestamp(${value})`
    : value;
}

export function integerExpression(expression: Expr): boolean | undefined {
  if (expression.kind === 'literal') {
    return expression.valueKind === 'number'
      ? /^\d+$/u.test(expression.text) && Number.isSafeInteger(Number(expression.text)) : undefined;
  }
  if (expression.kind === 'identifier' || expression.kind === 'select' || expression.kind === 'index') {
    const type = expression.logicalType?.type;
    if (type === undefined) {return undefined;}
    return ['TINYINT', 'SMALLINT', 'INT', 'BIGINT'].includes(type);
  }
  if (expression.kind === 'unary' && (expression.operator === '+' || expression.operator === '-')) {
    return integerExpression(expression.value);
  }
  if (expression.kind === 'cast') {
    if (['TINYINT', 'SMALLINT', 'INT', 'INTEGER', 'BIGINT'].includes(expression.target)) {return true;}
    if (['FLOAT', 'REAL', 'DOUBLE', 'DOUBLE PRECISION', 'DEC', 'DECIMAL', 'NUMERIC'].includes(expression.target)) {return false;}
  }
  if (expression.kind === 'binary' && ['+', '-', '*', '/', '%'].includes(expression.operator)) {
    const left = integerExpression(expression.left);
    const right = integerExpression(expression.right);
    if (left === false || right === false) {return false;}
    if (left === true && right === true) {return true;}
  }
  if (expression.kind === 'call' && expression.name === 'LENGTH') {return true;}
  return undefined;
}

export function integerLiteralValue(expression: Expr): number | undefined {
  if (expression.kind === 'literal' && expression.valueKind === 'number' && /^\d+$/u.test(expression.text) &&
    Number.isSafeInteger(Number(expression.text))) {
    return Number(expression.text);
  }
  if (expression.kind === 'unary' && (expression.operator === '+' || expression.operator === '-')) {
    const value = integerLiteralValue(expression.value);
    if (value !== undefined) {return expression.operator === '-' ? -value : value;}
  }
  return undefined;
}

export function isDecimalExpression(expression: Expr): boolean {
  if (expression.kind === 'identifier' || expression.kind === 'select' || expression.kind === 'index') {
    return expression.logicalType?.type === 'DECIMAL';
  }
  if (expression.kind === 'cast') {return ['DEC', 'DECIMAL', 'NUMERIC'].includes(expression.target);}
  return false;
}

export function emitCall(expression: Extract<Expr, { kind: 'call' }>): string {
  const args = expression.args.map(emit);
  const receiver = args[0] ?? '';
  return emitTextCall(expression.name, args, receiver) ??
    emitVariantCall(expression.name, args, receiver) ?? emitNumericCall(expression.name, args, receiver) ??
    unsupportedCall(expression.name);
}

function emitTextCall(name: string, args: string[], receiver: string): string | undefined {
  switch (name) {
    case 'CURRENT_TIMESTAMP': return 'now';
    case 'LENGTH': return `size(${receiver})`;
    case 'UPPER': return `${receiver}.upperAscii()`;
    case 'LOWER': return `${receiver}.lowerAscii()`;
    case 'TRIM': return `${receiver}.trim()`;
    case 'STARTS_WITH': return `${receiver}.startsWith(${args[1]})`;
    case 'ENDS_WITH': return `${receiver}.endsWith(${args[1]})`;
    case 'CONTAINS': return `${receiver}.contains(${args[1]})`;
    case 'REPLACE': return `${receiver}.replace(${args[1]}, ${args[2]})`;
    case 'MATCHES': return `${receiver}.matches(${args[1]})`;
    case 'IS_EMAIL': return `${receiver}.isEmail()`;
    case 'IS_HOSTNAME': return `${receiver}.isHostname()`;
    case 'IS_IPV4': return `${receiver}.isIpv4()`;
    case 'IS_IPV6': return `${receiver}.isIpv6()`;
    case 'IS_URI': return `${receiver}.isUri()`;
    case 'IS_URI_REF': return `${receiver}.isUriRef()`;
    case 'IS_UUID': return `${receiver}.isUuid()`;
    default: return undefined;
  }
}

function emitVariantCall(name: string, args: string[], receiver: string): string | undefined {
  switch (name) {
    case 'PARSE_JSON': return `variants.parseJson(${receiver})`;
    case 'TRY_PARSE_JSON': return `variants.tryParseJson(${receiver})`;
    case 'TO_JSON': return `variants.toJson(${receiver})`;
    case 'TYPE_OF_VARIANT': return `variants.type(${receiver})`;
    case 'VARIANT_IS_NULL': return `variants.isNull(${receiver})`;
    case 'VARIANT_GET': return `variants.path(${receiver}, ${args[1]})`;
    case 'EVERY': return `${receiver}.all(${args[1]}, ${args[2]})`;
    case 'ANY': return `${receiver}.exists(${args[1]}, ${args[2]})`;
    case 'ONE': return `${receiver}.exists_one(${args[1]}, ${args[2]})`;
    default: return undefined;
  }
}

function emitNumericCall(name: string, args: string[], receiver: string): string | undefined {
  switch (name) {
    case 'ABS': return `math.abs(${receiver})`;
    case 'SIGN': return `math.sign(${receiver})`;
    case 'FLOOR': return `math.floor(${receiver})`;
    case 'CEIL': case 'CEILING': return `math.ceil(${receiver})`;
    case 'ROUND': return `math.round(${receiver})`;
    case 'TRUNCATE': return `math.trunc(${receiver})`;
    case 'SQRT': return `math.sqrt(${receiver})`;
    case 'COALESCE': return args.slice(0, -1).reduceRight((fallback, value) =>
      `(${value} != null ? ${value} : ${fallback})`, args.at(-1) ?? 'null');
    case 'NULLIF': return `(${receiver} == ${args[1]} ? null : ${receiver})`;
    case 'GREATEST': case 'LEAST': {
      const operator = name === 'GREATEST' ? '>=' : '<=';
      return args.slice(1).reduce((value, next) => `(${value} ${operator} ${next} ? ${value} : ${next})`, receiver);
    }
    default: return undefined;
  }
}

function unsupportedCall(name: string): never {
  throw invalidSchema(`Function '${name}' is not supported in this CHECK expression`);
}

function nullMembership(expression: Extract<Expr, { kind: 'in' }>): string | undefined {
  const valueNull = expressionNullTest(expression.value);
  let listNull: string | undefined = 'false';
  let itemNull: string | undefined = 'false';
  if (expression.list) {
    listNull = expressionNullTest(expression.list);
    itemNull = collectionItemNullTest(logicalTypeOf(expression.list), expression.list, undefined);
  } else {
    itemNull = mergeNullTests(expression.values.map(expressionNullTest), '||');
  }
  const membership = emitMembership(expression, emit);
  let noMatchWithNullItem: string | undefined;
  if (itemNull !== 'false' && itemNull !== undefined) {
    noMatchWithNullItem = `(!(${membership}) && (${itemNull}))`;
  } else {
    noMatchWithNullItem = itemNull;
  }
  let nullSubject = valueNull;
  if (expression.list) {
    nullSubject = valueNull === undefined
      ? undefined
      : `(${valueNull} && size(${emit(expression.list)}) > 0)`;
  }
  return mergeNullTests([listNull, nullSubject, noMatchWithNullItem], '||');
}

function nullCall(expression: Extract<Expr, { kind: 'call' }>): string | undefined {
  if (expression.name === 'CURRENT_TIMESTAMP') {return 'false';}
  if (expression.name === 'COALESCE') {
    return mergeNullTests(expression.args.map(expressionNullTest), '&&');
  }
  if (expression.name === 'NULLIF' && expression.args.length === 2) {
    const [first, second] = expression.args;
    const firstNull = expressionNullTest(first!);
    const secondNull = expressionNullTest(second!);
    const equal = `(${emit(first!)} == ${emit(second!)})`;
    return mergeNullTests([firstNull, secondNull === undefined ? undefined
      : `(!(${secondNull}) && ${equal})`], '||');
  }
  if (['EVERY', 'ANY', 'ONE', 'VARIANT_IS_NULL'].includes(expression.name)) {return undefined;}
  const strictFunctions = new Set([
    'LENGTH', 'UPPER', 'LOWER', 'REPLACE', 'TRIM', 'STARTS_WITH', 'ENDS_WITH', 'CONTAINS', 'MATCHES',
    'IS_EMAIL', 'IS_HOSTNAME', 'IS_IPV4', 'IS_IPV6', 'IS_URI', 'IS_URI_REF', 'IS_UUID', 'ABS', 'SIGN',
    'FLOOR', 'CEIL', 'CEILING', 'ROUND', 'TRUNCATE', 'SQRT', 'GREATEST', 'LEAST', 'PARSE_JSON',
    'TO_JSON', 'TYPE_OF_VARIANT', 'TRY_PARSE_JSON',
  ]);
  if (strictFunctions.has(expression.name)) {
    const inputNull = mergeNullTests(expression.args.map(expressionNullTest), '||');
    if (expression.name === 'TRY_PARSE_JSON') {
      return mergeNullTests([inputNull, `(${emit(expression)} == null)`], '||');
    }
    return inputNull;
  }
  if (expression.name === 'VARIANT_GET') {
    return mergeNullTests([
      ...expression.args.map(expressionNullTest), `(${emit(expression)} == null)`,
    ], '||');
  }
  return undefined;
}

function emitBinary(expression: Extract<Expr, { kind: 'binary' }>): string {
  let operator = expression.operator;
  if (operator === 'OR') {operator = '||';}
  else if (operator === 'AND') {operator = '&&';}
  else if (operator === '=') {operator = '==';}
  else if (operator === '<>') {operator = '!=';}
  else if (operator === '||') {operator = '+';}
  const temporalComparison = ['=', '<>', '!=', '<', '<=', '>', '>='].includes(expression.operator) &&
    (expression.left.valueKind === 'datetime' || expression.right.valueKind === 'datetime');
  const temporalOperation = ['+', '-'].includes(expression.operator) &&
    temporalArithmeticKind(expression.left.valueKind, expression.right.valueKind, expression.operator) !== undefined;
  const normalizeTemporal = temporalComparison || temporalOperation;
  const left = normalizeTemporal ? emitTimestampReceiver(expression.left) : emit(expression.left);
  const right = normalizeTemporal ? emitTimestampReceiver(expression.right) : emit(expression.right);
  return `(${left} ${operator} ${right})`;
}

function nullCast(expression: Extract<Expr, { kind: 'cast' }>): string | undefined {
  const inputNull = expressionNullTest(expression.value);
  return logicalTypeOf(expression.value)?.type === 'VARIANT'
    ? mergeNullTests([inputNull, `(${emit(expression)} == null)`], '||')
    : inputNull;
}

function emitBetween(expression: Extract<Expr, { kind: 'between' }>): string {
  const value = emitTimestampReceiver(expression.value);
  const low = emitTimestampReceiver(expression.low);
  const high = emitTimestampReceiver(expression.high);
  const lower = `(${value} >= ${low})`;
  const upper = `(${value} <= ${high})`;
  const reverseLower = `(${value} >= ${high})`;
  const reverseUpper = `(${value} <= ${low})`;
  const regular = expression.symmetric
    ? `((${lower} && ${upper}) || (${reverseLower} && ${reverseUpper}))`
    : `(${lower} && ${upper})`;
  return expression.negate ? `!${regular}` : regular;
}

function emitIn(expression: Extract<Expr, { kind: 'in' }>): string {
  const target = expression.list
    ? emit(expression.list)
    : `[${expression.values.map(emitTimestampReceiver).join(', ')}]`;
  const membership = `(${emitTimestampReceiver(expression.value)} in ${target})`;
  return expression.negate ? `!${membership}` : membership;
}

function emitLike(expression: Extract<Expr, { kind: 'like' }>): string {
  const matches = `(${emit(expression.value)}.matches(${JSON.stringify(likeRegex(expression.pattern, expression.escape))}))`;
  return expression.negate ? `!${matches}` : matches;
}

function emitExtract(expression: Extract<Expr, { kind: 'extract' }>): string {
  const receiver = emitTimestampReceiver(expression.value);
  switch (expression.unit) {
    case 'YEAR': return `${receiver}.getFullYear()`;
    case 'MONTH': return `(${receiver}.getMonth() + 1)`;
    case 'DAY': return `${receiver}.getDate()`;
    case 'HOUR': return `${receiver}.getHours()`;
    case 'MINUTE': return `${receiver}.getMinutes()`;
    case 'SECOND': return `${receiver}.getSeconds()`;
    case 'EPOCH': return `int(${receiver})`;
    default: throw invalidSchema(`EXTRACT field '${expression.unit}' is not supported`);
  }
}

function emitVariantGet(expression: Extract<Expr, { kind: 'variant-get' }>): string {
  const path = `variants.path(${emit(expression.value)}, ${emit(expression.path)})`;
  if (!expression.target) {return path;}
  const label = variantTypeInfo(expression.target)!.label;
  return `variants.${expression.safe ? 'tryAs' : 'as'}(${path}, ${JSON.stringify(label)})`;
}

function emitSubstring(expression: Extract<Expr, { kind: 'substring' }>): string {
  const start = `(${emit(expression.start)} - 1)`;
  const value = emit(expression.value);
  return expression.length
    ? `${value}.substring(${start}, (${start} + ${emit(expression.length)}))`
    : `${value}.substring(${start})`;
}

function emitPosition(expression: Extract<Expr, { kind: 'position' }>): string {
  const needle = emit(expression.needle);
  const haystack = emit(expression.haystack);
  if (!expression.start) {return `(${haystack}.indexOf(${needle}) + 1)`;}
  const start = emit(expression.start);
  const empty = expression.needle.valueKind === 'bytes' ? 'b""' : '""';
  const offset = `(${start} <= 1 ? 0 : (${start} - 1))`;
  return `(${needle} == ${empty} ? 1 : (${start} > size(${haystack}) ? 0 : (${haystack}.indexOf(${needle}, ${offset}) + 1)))`;
}

function emitCase(expression: Extract<Expr, { kind: 'case' }>): string {
  let fallback = expression.otherwise ? emit(expression.otherwise) : 'null';
  for (let index = expression.branches.length - 1; index >= 0; index -= 1) {
    const branch = expression.branches[index]!;
    const condition = expression.subject
      ? `(!(${mergeNullTests([
        expressionNullTest(expression.subject), expressionNullTest(branch.when),
      ], '||') ?? 'false'}) && (${emitTimestampReceiver(expression.subject)} == ${emitTimestampReceiver(branch.when)}))`
      : predicateTruth(branch.when, true);
    fallback = `(${condition} ? ${emit(branch.result)} : ${fallback})`;
  }
  return fallback;
}

function membershipTruth(expression: Extract<Expr, { kind: 'in' }>, truth: boolean): string {
  const memberTruth = expression.negate ? !truth : truth;
  const target = expression.list
    ? emit(expression.list)
    : `[${expression.values.map(emitTimestampReceiver).join(', ')}]`;
  const membership = `(${emitTimestampReceiver(expression.value)} in ${target})`;
  const subjectNull = expressionNullTest(expression.value);
  const listNull = expression.list ? expressionNullTest(expression.list) : 'false';
  let itemNull: string | undefined = 'false';
  if (expression.list) {
    itemNull = collectionItemNullTest(logicalTypeOf(expression.list), expression.list, 'false');
  } else {
    itemNull = mergeNullTests(expression.values.map(expressionNullTest), '||');
  }
  if (memberTruth) {
    if (expression.list) {
      const empty = `size(${target}) == 0`;
      const guard = mergeNullTests([listNull, subjectNull], '||');
      return guard === undefined ? `(!(${empty}) && ${membership})`
        : `(!(${listNull ?? 'false'}) && !(${empty}) && !(${subjectNull ?? 'false'}) && ${membership})`;
    }
    const guard = mergeNullTests([subjectNull, listNull], '||');
    if (guard === 'false') {return membership;}
    if (guard === undefined) {return `(${membership} == true)`;}
    return `(!(${guard}) && ${membership})`;
  }
  if (expression.list) {
    const empty = `size(${target}) == 0`;
    return `(!(${listNull ?? 'false'}) && (${empty} || (!(${subjectNull ?? 'false'}) && !(${itemNull ?? 'false'}) && !(${membership}))))`;
  }
  const guard = mergeNullTests([subjectNull, listNull, itemNull], '||');
  const nonMember = `!(${membership})`;
  if (guard === 'false') {return nonMember;}
  if (guard === undefined) {return `(${nonMember} == true)`;}
  return `(!(${guard}) && ${nonMember})`;
}

function isUnknownTemporalArithmetic(left: ValueKind, right: ValueKind, operator: string): boolean {
  return (operator === '+' || operator === '-') &&
    (left === 'unknown' || left === 'null' || right === 'unknown' || right === 'null') &&
    (left === 'datetime' || left === 'duration' || right === 'datetime' || right === 'duration');
}

function quotedVariantKeyEnd(chars: readonly string[], start: number, quote: string, path: string): number {
  let index = start;
  let closed = false;
  while (index < chars.length) {
    const current = chars[index++]!;
    if (current === '\\') {
      if (index >= chars.length) {throw invalidSchema(`unterminated escape in variant path: ${path}`);}
      const escaped = chars[index++]!;
      if (escaped !== '\\' && escaped !== quote) {
        throw invalidSchema(`unsupported escape in quoted key of variant path: ${path}`);
      }
    } else if (current === quote) {
      closed = true;
      break;
    }
  }
  if (!closed) {throw invalidSchema(`unterminated quoted key in variant path: ${path}`);}
  return index;
}

function emitSpecial(expression: Extract<Expr, { kind: 'extract' | 'variant-get' | 'substring' | 'position' | 'case' }>): string {
  switch (expression.kind) {
    case 'extract': return emitExtract(expression);
    case 'variant-get': return emitVariantGet(expression);
    case 'substring': return emitSubstring(expression);
    case 'position': return emitPosition(expression);
    case 'case': return emitCase(expression);
  }
}

function emitOperation(expression: Exclude<Expr, { kind: 'literal' | 'identifier' | 'select' | 'call' }>): string {
  switch (expression.kind) {
    case 'index': {
      const value = emit(expression.value);
      const index = emit(expression.index);
      return expression.collectionType === 'MAP' ? `${value}[${index}]` : `${value}[(${index} - 1)]`;
    }
    case 'unary': return expression.operator === 'NOT' ? `!(${emit(expression.value)})`
      : `${expression.operator}(${emit(expression.value)})`;
    case 'binary': return emitBinary(expression);
    case 'is-null': {
      const nullTest = expressionNullTest(expression.value) ?? `(${emit(expression.value)} == null)`;
      return expression.negate ? `!(${nullTest})` : nullTest;
    }
    case 'between': return emitBetween(expression);
    case 'in': return emitIn(expression);
    case 'like': return emitLike(expression);
    case 'cast': {
      if (expression.value.kind === 'literal' && expression.value.valueKind === 'null') {return 'dyn(null)';}
      const sourceIsDecimal = isDecimalExpression(expression.value);
      if (['DEC', 'DECIMAL', 'NUMERIC'].includes(expression.target)) {
        const value = emit(expression.value);
        const decimal = sourceIsDecimal ? value : `decimal(${value})`;
        return `decimals.round(${decimal}, ${expression.scale ?? 0})`;
      }
      let target = 'string';
      if (['TINYINT', 'SMALLINT', 'INT', 'INTEGER', 'BIGINT'].includes(expression.target)) {
        target = 'int';
      } else if (['FLOAT', 'REAL', 'DOUBLE', 'DOUBLE PRECISION'].includes(expression.target)) {
        target = 'double';
      } else if (expression.target === 'BOOLEAN') {
        target = 'bool';
      } else if (['BYTES', 'BINARY', 'BINARY VARYING', 'VARBINARY'].includes(expression.target)) {
        target = 'bytes';
      }
      if (sourceIsDecimal && ['int', 'bool', 'bytes'].includes(target)) {
        throw invalidSchema(`CAST from DECIMAL to ${expression.target} is not supported`);
      }
      return `${target}(${emit(expression.value)})`;
    }

    default: return emitSpecial(expression);
  }
}
