import { invalidSchema } from '../domain/errors.js';
import {
  callValueKind,
  celSelect,
  emit,
  expressionNullTest,
  integerExpression,
  integerLiteralValue,
  isStringType,
  logicalTypeOf,
  mergeNullTests,
  nullableFieldNullTest,
  predicateTruth,
  resolveIdentifier,
  temporalArithmeticKind,
  typeKind,
  validateLiteralVariantPath,
} from './logical-check-expressions.js';
import { CheckParser, type Expr, type ValueKind } from './logical-check-parser.js';
import type { LogicalRule, LogicalType } from './logical.js';

export function logicalCheckRule(sql: string, name: string | undefined, doc: string | undefined,
  scope: 'column' | 'table', columns: ReadonlyMap<string, LogicalType>, constrainedField?: string): LogicalRule {
  const parsed = new CheckParser(sql).parse();
  const resolver = new CheckExpressionResolver(scope, columns, constrainedField);
  const resolved = resolver.validate(resolver.resolve(parsed));
  if (resolved.valueKind !== 'boolean') {throw invalidSchema('CHECK expression must produce a boolean value');}
  return {
    ...(name ? { name } : {}), ...(doc !== undefined ? { doc } : {}),
    expr: `!(${predicateTruth(resolved, false)})`, sql,
  };
}

class CheckExpressionResolver {
  constructor(private readonly scope: 'column' | 'table', private readonly columns: ReadonlyMap<string, LogicalType>,
    private readonly constrainedField: string | undefined) {}

  resolve(expression: Expr, locals: ReadonlyMap<string, LogicalType> = new Map()): Expr {
    return this.resolveAccess(expression, locals) ??
      this.resolveIndex(expression, locals) ??
      this.resolveChildren(expression, locals) ??
      this.resolveCall(expression, locals) ??
      this.resolveSpecialChildren(expression, locals) ?? expression;
  }

  private resolveAccess(expression: Expr, locals: ReadonlyMap<string, LogicalType>): Expr | undefined {
    if (expression.kind === 'identifier') {return resolveIdentifier(expression, this.scope, this.columns, this.constrainedField, locals);}
    if (expression.kind === 'select') {
      const value = this.resolve(expression.value, locals);
      const valueType = logicalTypeOf(value);
      let logicalType: LogicalType;
      if (valueType?.type === 'STRUCT') {
        const field = valueType.fields?.find((entry) => entry.name === expression.field);
        if (!field) {throw invalidSchema(`Unknown CHECK field '${expression.field}'`);}
        logicalType = field.schema;
      } else if (!valueType || valueType.type === 'VARIANT' || valueType.type === 'NAMED_TYPE_REF') {
        logicalType = { type: 'VARIANT', nullable: true };
      } else {
        throw invalidSchema(`Cannot select CHECK field '${expression.field}' from ${valueType.type}`);
      }
      const base = emit(value);
      const selected = celSelect(base, expression.field);
      const ownNullTest = logicalType.nullable === false
        ? 'false' : nullableFieldNullTest(selected);
      const nullTest = mergeNullTests([expressionNullTest(value), ownNullTest], '||');
      return {
        ...expression, value, logicalType, valueKind: typeKind(logicalType),
        ...(nullTest !== undefined ? { nullTest } : {}),
      };
    }
    return undefined;
  }

  private resolveIndex(expression: Expr, locals: ReadonlyMap<string, LogicalType>): Expr | undefined {
    if (expression.kind === 'index') {
      const value = this.resolve(expression.value, locals);
      const index = this.resolve(expression.index, locals);
      const valueType = logicalTypeOf(value);
      let collectionType: Extract<Expr, { kind: 'index' }>['collectionType'] = 'UNKNOWN';
      let logicalType: LogicalType | undefined;
      if (valueType?.type === 'ARRAY' || valueType?.type === 'MULTISET') {
        collectionType = valueType.type;
        logicalType = valueType.element;
      } else if (valueType?.type === 'MAP') {
        collectionType = 'MAP';
        logicalType = valueType.value;
      } else if (valueType && valueType.type !== 'VARIANT' && valueType.type !== 'NAMED_TYPE_REF') {
        throw invalidSchema(`CHECK subscript requires an array, multiset, or map; found ${valueType.type}`);
      }
      if (collectionType === 'UNKNOWN') {
        throw invalidSchema('CHECK subscript requires a resolved array, multiset, or map type');
      }
      const nullTests = indexNullTests(collectionType, logicalType, valueType, value, index);
      const nullTest = mergeNullTests(nullTests, '||');
      return {
        ...expression, value, index, collectionType, ...(logicalType ? { logicalType } : {}),
        valueKind: typeKind(logicalType), ...(nullTest !== undefined ? { nullTest } : {}),
      };
    }
    return undefined;
  }

  private resolveChildren(expression: Expr, locals: ReadonlyMap<string, LogicalType>): Expr | undefined {
    if (expression.kind === 'unary') {return { ...expression, value: this.resolve(expression.value, locals) };}
    if (expression.kind === 'binary') {return {
        ...expression, left: this.resolve(expression.left, locals), right: this.resolve(expression.right, locals),
      };}
    if (expression.kind === 'is-null') {return { ...expression, value: this.resolve(expression.value, locals) };}
    if (expression.kind === 'between') {return {
        ...expression,
        value: this.resolve(expression.value, locals),
        low: this.resolve(expression.low, locals),
        high: this.resolve(expression.high, locals),
      };}
    if (expression.kind === 'in') {return {
        ...expression,
        value: this.resolve(expression.value, locals),
        values: expression.values.map((value) => this.resolve(value, locals)),
        ...(expression.list ? { list: this.resolve(expression.list, locals) } : {}),
      };}
    if (expression.kind === 'like') {return { ...expression, value: this.resolve(expression.value, locals) };}
    if (expression.kind === 'cast') {return { ...expression, value: this.resolve(expression.value, locals) };}
    return undefined;
  }

  private resolveCall(expression: Expr, locals: ReadonlyMap<string, LogicalType>): Expr | undefined {
    if (expression.kind === 'call') {
      if (['EVERY', 'ANY', 'ONE'].includes(expression.name)) {
        if (expression.args.length !== 3) {
          throw invalidSchema(`${expression.name}() expects 3 arguments (array, iteration variable, predicate), got ${expression.args.length}`);
        }
        const [collectionSource, iteration, predicate] = expression.args;
        if (iteration?.kind !== 'identifier' || iteration.path.length !== 1 || iteration.quoted || iteration.explicitThis ||
          !/^[A-Za-z_][A-Za-z0-9_]*$/u.test(iteration.path[0]!) || iteration.path[0]!.toLowerCase() === 'this') {
          throw invalidSchema(`Second argument to ${expression.name}() must be a simple identifier naming the iteration variable`);
        }
        const collection = this.resolve(collectionSource!, locals);
        const collectionType = logicalTypeOf(collection);
        if (collectionType && collectionType.type !== 'ARRAY' && collectionType.type !== 'MULTISET') {
          throw invalidSchema(`${expression.name}() requires an array or multiset as its first argument`);
        }
        const nestedLocals = new Map(locals);
        nestedLocals.set(iteration.path[0]!, collectionType?.element ?? { type: 'VARIANT', nullable: true });
        const resolvedIteration = resolveIdentifier(iteration, this.scope, this.columns, this.constrainedField, nestedLocals);
        return {
          ...expression,
          args: [collection, resolvedIteration, this.resolve(predicate!, nestedLocals)],
          valueKind: 'boolean',
        };
      }
      return { ...expression, args: expression.args.map((arg) => this.resolve(arg, locals)) };
    }
    if (expression.kind === 'extract') {return { ...expression, value: this.resolve(expression.value, locals) };}
    if (expression.kind === 'variant-get') {return {
        ...expression,
        value: this.resolve(expression.value, locals),
        path: this.resolve(expression.path, locals),
      };}
    return undefined;
  }

  private resolveSpecialChildren(expression: Expr, locals: ReadonlyMap<string, LogicalType>): Expr | undefined {
    if (expression.kind === 'substring') {return {
        ...expression,
        value: this.resolve(expression.value, locals),
        start: this.resolve(expression.start, locals),
        ...(expression.length ? { length: this.resolve(expression.length, locals) } : {}),
      };}
    if (expression.kind === 'position') {return {
        ...expression,
        needle: this.resolve(expression.needle, locals),
        haystack: this.resolve(expression.haystack, locals),
        ...(expression.start ? { start: this.resolve(expression.start, locals) } : {}),
      };}
    if (expression.kind === 'case') {return {
        ...expression,
        ...(expression.subject ? { subject: this.resolve(expression.subject, locals) } : {}),
        branches: expression.branches.map((branch) => ({
          when: this.resolve(branch.when, locals), result: this.resolve(branch.result, locals),
        })),
        ...(expression.otherwise ? { otherwise: this.resolve(expression.otherwise, locals) } : {}),
      };}
    return undefined;
  }

  validate(expression: Expr): Expr {
    return this.validateSelect(expression) ??
      this.validateUnary(expression) ??
      this.validateBinary(expression) ??
      this.validateBetween(expression) ??
      this.validateIn(expression) ??
      this.validateTextAndVariant(expression) ??
      this.validateSubstring(expression) ??
      this.validatePosition(expression) ??
      this.validateCase(expression) ??
      this.validateCall(expression) ?? expression;
  }

  private validateSelect(expression: Expr): Expr | undefined {
    if (expression.kind === 'select') {
      return { ...expression, value: this.validate(expression.value) };
    }
    if (expression.kind === 'index') {
      const value = this.validate(expression.value);
      const index = this.validate(expression.index);
      if (expression.collectionType === 'ARRAY' || expression.collectionType === 'MULTISET') {
        if (index.valueKind !== 'number' && index.valueKind !== 'unknown' && index.valueKind !== 'null') {
          throw invalidSchema('Array subscript must be an integer expression');
        }
        if (integerExpression(index) === false) {throw invalidSchema('Array subscript must be an integer expression');}
      } else if (expression.collectionType === 'MAP') {
        const keyKind = typeKind(logicalTypeOf(value)?.key);
        if (keyKind !== 'unknown' && keyKind !== 'null' && index.valueKind !== 'unknown' &&
          index.valueKind !== 'null' && keyKind !== index.valueKind) {
          throw invalidSchema(`Map subscript must have ${keyKind} type`);
        }
      }
      return { ...expression, value, index };
    }
    return undefined;
  }

  private validateUnary(expression: Expr): Expr | undefined {
    if (expression.kind === 'unary') {
      const value = this.validate(expression.value);
      if (expression.operator !== 'NOT' && value.valueKind === 'duration') {
        return { ...expression, value, valueKind: 'duration' };
      }
      const expected = expression.operator === 'NOT' ? 'boolean' : 'number';
      if (value.valueKind !== expected && value.valueKind !== 'unknown' && value.valueKind !== 'null') {
        throw invalidSchema(expression.operator === 'NOT'
          ? 'NOT requires a boolean expression' : `Unary '${expression.operator}' requires a numeric value`);
      }
      return { ...expression, value, valueKind: expected };
    }
    return undefined;
  }

  private validateBinary(expression: Expr): Expr | undefined {
    if (expression.kind === 'binary') {
      const left = this.validate(expression.left);
      const right = this.validate(expression.right);
      const operator = expression.operator;
      if (operator === 'AND' || operator === 'OR') {
        requireOperandKinds(left, right, 'boolean', `${operator} requires boolean expressions`);
        return { ...expression, left, right, valueKind: 'boolean' };
      }
      if (['+', '-'].includes(operator)) {
        const temporalKind = temporalArithmeticKind(left.valueKind, right.valueKind, operator);
        if (temporalKind !== undefined) {return { ...expression, left, right, valueKind: temporalKind };}
      }
      if (['+', '-', '*', '/', '%'].includes(operator)) {
        requireOperandKinds(left, right, 'number', `Operator '${operator}' requires numeric values`);
        return { ...expression, left, right, valueKind: 'number' };
      }
      if (operator === '||') {
        const expected = left.valueKind === 'bytes' || right.valueKind === 'bytes' ? 'bytes' : 'string';
        requireOperandKinds(left, right, expected, `Operator '||' requires ${expected} values`);
        return { ...expression, left, right, valueKind: expected };
      }
      if (left.valueKind !== 'unknown' && right.valueKind !== 'unknown' && left.valueKind !== 'null' &&
        right.valueKind !== 'null' && left.valueKind !== right.valueKind) {
        throw invalidSchema(`Cannot compare ${left.valueKind} and ${right.valueKind} values in CHECK expression`);
      }
      if (['<', '<=', '>', '>='].includes(operator) && (left.valueKind === 'boolean' || right.valueKind === 'boolean')) {
        throw invalidSchema(`Operator '${operator}' cannot compare boolean values`);
      }
      return { ...expression, left, right, valueKind: 'boolean' };
    }
    return undefined;
  }

  private validateBetween(expression: Expr): Expr | undefined {
    if (expression.kind === 'is-null') {return { ...expression, value: this.validate(expression.value) };}
    if (expression.kind === 'between') {
      const value = this.validate(expression.value);
      const low = this.validate(expression.low);
      const high = this.validate(expression.high);
      for (const bound of [low, high]) {
        if (value.valueKind !== 'unknown' && bound.valueKind !== 'unknown' && value.valueKind !== 'null' &&
          bound.valueKind !== 'null' && value.valueKind !== bound.valueKind) {
          throw invalidSchema(`Cannot compare ${value.valueKind} and ${bound.valueKind} values in CHECK expression`);
        }
      }
      return { ...expression, value, low, high };
    }
    return undefined;
  }

  private validateIn(expression: Expr): Expr | undefined {
    if (expression.kind === 'in') {
      const value = this.validate(expression.value);
      const values = expression.values.map((value) => this.validate(value));
      const list = expression.list ? this.validate(expression.list) : undefined;
      if (list) {validateMembershipList(value, list);}
      for (const item of values) {
        if (value.valueKind !== 'unknown' && item.valueKind !== 'unknown' && value.valueKind !== 'null' &&
          item.valueKind !== 'null' && value.valueKind !== item.valueKind) {
          throw invalidSchema(`Cannot compare ${value.valueKind} and ${item.valueKind} values in CHECK expression`);
        }
      }
      if (expressionNullTest(value) === undefined ||
        (list ? expressionNullTest(list) === undefined : values.some((item) => expressionNullTest(item) === undefined))) {
        throw invalidSchema('IN requires inputs whose NULL behavior can be determined');
      }
      return { ...expression, value, values, ...(list ? { list } : {}) };
    }
    return undefined;
  }

  private validateTextAndVariant(expression: Expr): Expr | undefined {
    if (expression.kind === 'like') {
      const value = this.validate(expression.value);
      if (value.valueKind !== 'string' && value.valueKind !== 'unknown' && value.valueKind !== 'null') {
        throw invalidSchema('LIKE requires a string expression');
      }
      return { ...expression, value };
    }
    if (expression.kind === 'cast') {return { ...expression, value: this.validate(expression.value) };}
    if (expression.kind === 'extract') {
      const value = this.validate(expression.value);
      if (value.valueKind !== 'datetime' && value.valueKind !== 'unknown' && value.valueKind !== 'null') {
        throw invalidSchema(`EXTRACT(${expression.unit} FROM ...) requires a temporal expression`);
      }
      return { ...expression, value };
    }
    if (expression.kind === 'variant-get') {
      const value = this.validate(expression.value);
      const path = this.validate(expression.path);
      if (path.valueKind !== 'string' && path.valueKind !== 'unknown' && path.valueKind !== 'null') {
        throw invalidSchema('Variant path must be a string expression');
      }
      validateLiteralVariantPath(path);
      return { ...expression, value, path };
    }
    return undefined;
  }

  private validateSubstring(expression: Expr): Expr | undefined {
    if (expression.kind === 'substring') {
      const value = this.validate(expression.value);
      const start = this.validate(expression.start);
      const length = expression.length ? this.validate(expression.length) : undefined;
      if (!['string', 'bytes', 'unknown', 'null'].includes(value.valueKind)) {
        throw invalidSchema('SUBSTRING requires a string or bytes expression');
      }
      for (const [label, number] of [['start index', start], ['length', length]] as const) {
        if (!number) {continue;}
        if (number.valueKind !== 'number' && number.valueKind !== 'unknown') {
          throw invalidSchema(`SUBSTRING ${label} must be an integer expression`);
        }
        if (integerExpression(number) === false) {
          throw invalidSchema(`SUBSTRING ${label} must be an integer expression`);
        }
      }
      const literalStart = integerLiteralValue(start);
      if (literalStart !== undefined && literalStart <= 0) {
        throw invalidSchema(`SUBSTRING start index must be >= 1 (SQL is 1-indexed); got ${literalStart}`);
      }
      const literalLength = length ? integerLiteralValue(length) : undefined;
      if (literalLength !== undefined && literalLength < 0) {
        throw invalidSchema(`SUBSTRING length must be >= 0; got ${literalLength}`);
      }
      return { ...expression, value, start, ...(length ? { length } : {}), valueKind: value.valueKind };
    }
    return undefined;
  }

  private validatePosition(expression: Expr): Expr | undefined {
    if (expression.kind === 'position') {
      const needle = this.validate(expression.needle);
      const haystack = this.validate(expression.haystack);
      const start = expression.start ? this.validate(expression.start) : undefined;
      if (!['string', 'bytes', 'unknown', 'null'].includes(needle.valueKind) ||
        !['string', 'bytes', 'unknown', 'null'].includes(haystack.valueKind)) {
        throw invalidSchema('POSITION requires string or bytes expressions');
      }
      if (needle.valueKind !== 'unknown' && needle.valueKind !== 'null' &&
        haystack.valueKind !== 'unknown' && haystack.valueKind !== 'null' && needle.valueKind !== haystack.valueKind) {
        throw invalidSchema('POSITION needle and haystack must have compatible types');
      }
      if (start && start.valueKind !== 'number' && start.valueKind !== 'unknown') {
        throw invalidSchema('POSITION start must be an integer expression');
      }
      if (start && integerExpression(start) === false) {
        throw invalidSchema('POSITION start must be an integer expression');
      }
      return { ...expression, needle, haystack, ...(start ? { start } : {}) };
    }
    return undefined;
  }

  private validateCase(expression: Expr): Expr | undefined {
    if (expression.kind === 'case') {
      const subject = expression.subject ? this.validate(expression.subject) : undefined;
      const branches = expression.branches.map((branch) => {
        const when = this.validate(branch.when);
        if (subject) {
          if (when.valueKind !== 'unknown' && when.valueKind !== 'null' &&
            subject.valueKind !== 'unknown' && subject.valueKind !== 'null' && when.valueKind !== subject.valueKind) {
            throw invalidSchema(`CASE subject and WHEN value have incompatible types: ${subject.valueKind} and ${when.valueKind}`);
          }
        } else if (when.valueKind !== 'boolean' && when.valueKind !== 'unknown' && when.valueKind !== 'null') {
          throw invalidSchema('Searched CASE WHEN requires a boolean condition');
        }
        return { when, result: this.validate(branch.result) };
      });
      const otherwise = expression.otherwise ? this.validate(expression.otherwise) : undefined;
      const resultKinds = [...branches.map((branch) => branch.result.valueKind), otherwise?.valueKind ?? 'null'];
      const valueKind = resultKinds.find((kind) => kind !== 'unknown' && kind !== 'null') ?? 'unknown';
      if (resultKinds.some((kind) => kind !== 'unknown' && kind !== 'null' && kind !== valueKind)) {
        throw invalidSchema('CASE result branches must have compatible types');
      }
      return {
        ...expression,
        ...(subject ? { subject } : {}),
        branches,
        ...(otherwise ? { otherwise } : {}),
        valueKind,
      };
    }
    return undefined;
  }

  private validateCall(expression: Expr): Expr | undefined {
    if (expression.kind === 'call') {
      const args = expression.args.map((value) => this.validate(value));
      const arity = (minimum: number, maximum = minimum): void => {
        if (args.length < minimum || args.length > maximum) {
          const expected = minimum === maximum ? `${minimum}` : `${minimum} to ${maximum}`;
          throw invalidSchema(`${expression.name}() expects ${expected} argument(s), got ${args.length}`);
        }
      };
      const requireArgsKind = (expected: ValueKind, from = 0): void => {
        for (const value of args.slice(from)) {
          if (value.valueKind !== expected && value.valueKind !== 'unknown' && value.valueKind !== 'null') {
            throw invalidSchema(`${expression.name}() requires ${expected} arguments`);
          }
        }
      };
      const simple = simpleCheckCalls.get(expression.name);
      if (simple) {
        arity(simple.arity);
        if (simple.kind) {requireArgsKind(simple.kind);}
      } else if (expression.name === 'LENGTH') {
        arity(1);
        if (!['string', 'bytes', 'collection', 'unknown', 'null'].includes(args[0]!.valueKind)) {
          throw invalidSchema('LENGTH() requires a string, bytes, or collection');
        }
      } else if (expression.name === 'VARIANT_GET') {
        arity(2);
        if (args[1]!.valueKind !== 'string' && args[1]!.valueKind !== 'unknown' && args[1]!.valueKind !== 'null') {
          throw invalidSchema('VARIANT_GET path must be a string expression');
        }
        validateLiteralVariantPath(args[1]!);
      } else if (['EVERY', 'ANY', 'ONE'].includes(expression.name)) {
        arity(3);
        const collection = args[0]!;
        const collectionType = logicalTypeOf(collection);
        if (collectionType && collectionType.type !== 'ARRAY' && collectionType.type !== 'MULTISET') {
          throw invalidSchema(`${expression.name}() requires an array or multiset as its first argument`);
        }
        if (!collectionType && collection.valueKind !== 'collection' && collection.valueKind !== 'unknown') {
          throw invalidSchema(`${expression.name}() requires an array or multiset as its first argument`);
        }
        if (args[2]!.valueKind !== 'boolean' && args[2]!.valueKind !== 'unknown') {
          throw invalidSchema(`${expression.name}() predicate must be boolean`);
        }
        return { ...expression, args, valueKind: 'boolean' };
      } else if (['COALESCE', 'NULLIF', 'GREATEST', 'LEAST'].includes(expression.name)) {
        return validateValueCall(expression, args, arity);
      } else {
        throw invalidSchema(`Unknown function in CHECK: '${expression.name}'`);
      }
      return { ...expression, args, valueKind: callValueKind(expression.name) };
    }
    return undefined;
  }
}

function indexNullTests(collectionType: 'ARRAY' | 'MULTISET' | 'MAP', logicalType: LogicalType | undefined,
  valueType: LogicalType | undefined, value: Expr, index: Expr): Array<string | undefined> {
  const base = emit(value);
  const subscript = emit(index);
  const nullTests: Array<string | undefined> = [expressionNullTest(value), expressionNullTest(index)];
  if (collectionType === 'ARRAY') {
    const literalIndex = integerLiteralValue(index);
    if (literalIndex !== undefined && literalIndex <= 0) {
      throw invalidSchema(`ARRAY indexing is 1-based in SQL; got literal ${literalIndex}. Use a positive index`);
    }
    const outOfRange = `((${subscript} < 1) || (size(${base}) < ${subscript}))`;
    nullTests.push(logicalType?.nullable === false ? outOfRange
      : `((${outOfRange}) || dyn(${base}[(${subscript} - 1)]) == null)`);
  } else if (collectionType === 'MAP') {
    if (!isStringType(valueType?.key)) {
      throw invalidSchema(`A subscript of a MAP with ${valueType?.key?.type ?? 'unknown'} keys is not supported: it is held as entries of a key and its value, so it would be read as a list. A MAP with string keys is supported`);
    }
    nullTests.push(`!(${subscript} in ${base})`);
    if (logicalType?.nullable !== false) {nullTests.push(`dyn(${base}[${subscript}]) == null`);}
  } else if (collectionType === 'MULTISET') {
    throw invalidSchema('A subscript of a MULTISET is not supported: a MULTISET has no order, and it is held as a map of each value to its count. Use EVERY, ANY or IN over it instead');
  }
  return nullTests;
}

function validateMembershipList(value: Expr, list: Expr): void {
  const listType = logicalTypeOf(list);
  if (listType && listType.type !== 'ARRAY' && listType.type !== 'MULTISET' && listType.type !== 'MAP') {
    throw invalidSchema('IN requires an array, multiset, or map expression');
  }
  if (!listType) {
    throw invalidSchema('IN requires a resolved array, multiset, or map expression');
  }
  if (listType.type === 'MULTISET' && !isStringType(listType.element)) {
    throw invalidSchema(`IN over a MULTISET of ${listType.element?.type ?? 'unknown'} values is not supported: it is held as entries of a value and its count, so it would be read as a list. A MULTISET of strings is supported`);
  }
  if (listType.type === 'MAP' && !isStringType(listType.key)) {
    throw invalidSchema(`IN over a MAP with ${listType.key?.type ?? 'unknown'} keys is not supported: it is held as entries of a key and its value, so it would be read as a list. A MAP with string keys is supported`);
  }
  const itemKind = typeKind(listType.type === 'MAP' ? listType.key : listType.element);
  if (itemKind !== 'unknown' && itemKind !== 'null' && value.valueKind !== 'unknown' &&
    value.valueKind !== 'null' && value.valueKind !== itemKind) {
    throw invalidSchema(`Cannot compare ${value.valueKind} and ${itemKind} values in CHECK expression`);
  }
}

const simpleCheckCalls = new Map<string, { arity: number; kind?: ValueKind }>([
  ['CURRENT_TIMESTAMP', { arity: 0 }],
  ...['UPPER', 'LOWER', 'IS_EMAIL', 'IS_HOSTNAME', 'IS_IPV4', 'IS_IPV6', 'IS_URI', 'IS_URI_REF', 'IS_UUID',
    'TRIM', 'PARSE_JSON', 'TRY_PARSE_JSON'].map((name): [string, { arity: number; kind: ValueKind }] =>
      [name, { arity: 1, kind: 'string' }]),
  ...['STARTS_WITH', 'ENDS_WITH', 'CONTAINS', 'MATCHES'].map((name): [string, { arity: number; kind: ValueKind }] =>
    [name, { arity: 2, kind: 'string' }]),
  ['REPLACE', { arity: 3, kind: 'string' }],
  ...['TO_JSON', 'TYPE_OF_VARIANT', 'VARIANT_IS_NULL'].map((name): [string, { arity: number }] => [name, { arity: 1 }]),
  ...['ABS', 'SIGN', 'FLOOR', 'CEIL', 'CEILING', 'ROUND', 'TRUNCATE', 'SQRT'].map((name): [string, { arity: number; kind: ValueKind }] =>
    [name, { arity: 1, kind: 'number' }]),
]);

function requireOperandKinds(left: Expr, right: Expr, expected: ValueKind, message: string): void {
  for (const value of [left, right]) {
    if (value.valueKind !== expected && value.valueKind !== 'unknown' && value.valueKind !== 'null') {
      throw invalidSchema(message);
    }
  }
}

function validateValueCall(expression: Extract<Expr, { kind: 'call' }>, args: Expr[],
  arity: (minimum: number, maximum?: number) => void): Expr {
  if (expression.name === 'COALESCE') {
    arity(1, Number.MAX_SAFE_INTEGER);
    const kind = args.find((value) => value.valueKind !== 'null' && value.valueKind !== 'unknown')?.valueKind ?? 'unknown';
    for (const value of args) {
      if (value.valueKind !== kind && value.valueKind !== 'null' && value.valueKind !== 'unknown') {
        throw invalidSchema('COALESCE() arguments must have compatible types');
      }
    }
    return { ...expression, args, valueKind: kind };
  } else if (expression.name === 'NULLIF') {
    arity(2);
    if (args[0]!.valueKind !== args[1]!.valueKind && args[0]!.valueKind !== 'unknown' && args[1]!.valueKind !== 'unknown') {
      throw invalidSchema('NULLIF() arguments must have compatible types');
    }
    return { ...expression, args, valueKind: args[0]!.valueKind };
  } else if (expression.name === 'GREATEST' || expression.name === 'LEAST') {
    arity(1, Number.MAX_SAFE_INTEGER);
    const kind = args[0]!.valueKind;
    if (args.some((value) => value.valueKind !== kind && value.valueKind !== 'unknown' && value.valueKind !== 'null')) {
      throw invalidSchema(`${expression.name}() arguments must have compatible types`);
    }
    return { ...expression, args, valueKind: kind };
  }
  throw invalidSchema(`Unknown function in CHECK: '${expression.name}'`);
}
