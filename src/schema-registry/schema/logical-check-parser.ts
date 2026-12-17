import { invalidSchema } from '../domain/errors.js';
import {
  callValueKind,
  castValueKind,
  intervalSeconds,
  normalizeSqlTimestamp,
  temporalArithmeticKind,
  variantTypeInfo,
} from './logical-check-expressions.js';
import type { LogicalType } from './logical.js';

type TokenKind = 'word' | 'quoted' | 'string' | 'number' | 'symbol' | 'eof';

interface Token {
  kind: TokenKind;
  text: string;
  value?: string;
  start?: number;
  end?: number;
}
export type ValueKind = 'boolean' | 'number' | 'string' | 'bytes' | 'datetime' | 'duration' | 'collection' | 'null' | 'unknown';

export type Expr =
  | { kind: 'literal'; text: string; valueKind: ValueKind }
  | { kind: 'identifier'; path: readonly string[]; text: string; valueKind: ValueKind; logicalType?: LogicalType;
    local?: boolean; explicitThis?: boolean; quoted?: boolean; nullTest?: string }
  | { kind: 'select'; value: Expr; field: string; valueKind: ValueKind; logicalType?: LogicalType; nullTest?: string }
  | { kind: 'index'; value: Expr; index: Expr; collectionType: 'ARRAY' | 'MULTISET' | 'MAP' | 'UNKNOWN';
    valueKind: ValueKind; logicalType?: LogicalType; nullTest?: string }
  | { kind: 'unary'; operator: 'NOT' | '+' | '-'; value: Expr; valueKind: ValueKind }
  | { kind: 'binary'; operator: string; left: Expr; right: Expr; valueKind: ValueKind }
  | { kind: 'is-null'; value: Expr; negate: boolean; valueKind: 'boolean' }
  | { kind: 'between'; value: Expr; low: Expr; high: Expr; negate: boolean; symmetric: boolean; valueKind: 'boolean' }
  | { kind: 'in'; value: Expr; values: readonly Expr[]; list?: Expr; negate: boolean; valueKind: 'boolean' }
  | { kind: 'like'; value: Expr; pattern: string; escape: string; negate: boolean; valueKind: 'boolean' }
  | { kind: 'call'; name: string; args: readonly Expr[]; valueKind: ValueKind }
  | { kind: 'extract'; unit: string; value: Expr; valueKind: 'number' }
  | { kind: 'substring'; value: Expr; start: Expr; length?: Expr; valueKind: ValueKind }
  | { kind: 'position'; needle: Expr; haystack: Expr; start?: Expr; valueKind: 'number' }
  | { kind: 'variant-get'; value: Expr; path: Expr; target?: string; safe: boolean; valueKind: ValueKind }
  | { kind: 'case'; subject?: Expr; branches: readonly { when: Expr; result: Expr }[]; otherwise?: Expr; valueKind: ValueKind }
  | { kind: 'cast'; target: string; value: Expr; valueKind: ValueKind; scale?: number };

const CHECK_RESERVED_KEYWORDS = new Set([
  'USING', 'AND', 'ARRAY', 'AS', 'BETWEEN', 'BIGINT', 'BINARY', 'BOOLEAN', 'BOTH', 'BYTES', 'CASE', 'CAST',
  'CHARACTER', 'CHAR', 'CHECK', 'COMMENT', 'CONSTRAINT', 'CURRENT_TIMESTAMP', 'DATE', 'DEC', 'DECIMAL', 'DEFAULT',
  'DOUBLE', 'ELSE', 'END', 'ESCAPE', 'EXTRACT', 'FALSE', 'FLOAT', 'FOR', 'FROM', 'IN', 'INT', 'INTEGER', 'IS',
  'LEADING', 'LIKE', 'LOCAL', 'MULTISET', 'NOT', 'NULL', 'NUMERIC', 'OR', 'POSITION', 'PRECISION', 'REAL', 'ROW',
  'SMALLINT', 'STRING', 'SUBSTRING', 'SYMMETRIC', 'THEN', 'TIME', 'TIMESTAMP_LTZ', 'TIMESTAMP', 'TINYINT',
  'TRAILING', 'TRIM', 'TRUE', 'TRY_VARIANT_GET', 'UNION', 'VARBINARY', 'VARCHAR', 'VARYING', 'VARIANT_GET',
  'WHEN', 'WITH', 'WITHOUT',
]);

class CheckLexer {
  private index = 0;

  constructor(private readonly source: string) {}

  next(): Token {
    this.skipTrivia();
    if (this.index >= this.source.length) {return { kind: 'eof', text: '' };}
    const start = this.index;
    const char = this.source[this.index]!;
    if (char === '\'') {
      return this.readString(start);
    }
    if (char === '`') {
      return this.readQuotedIdentifier(start);
    }
    if (/[A-Za-z_]/u.test(char)) {
      this.index += 1;
      while (/[A-Za-z_0-9]/u.test(this.source[this.index] ?? '')) {this.index += 1;}
      return { kind: 'word', text: this.source.slice(start, this.index), start, end: this.index };
    }
    if (/[0-9]/u.test(char) || (char === '.' && /[0-9]/u.test(this.source[this.index + 1] ?? ''))) {
      this.index += 1;
      while (/[0-9.]/u.test(this.source[this.index] ?? '')) {this.index += 1;}
      if (/[eE]/u.test(this.source[this.index] ?? '')) {
        this.index += 1;
        if (/[+-]/u.test(this.source[this.index] ?? '')) {this.index += 1;}
        while (/[0-9]/u.test(this.source[this.index] ?? '')) {this.index += 1;}
      }
      const text = this.source.slice(start, this.index);
      if (!Number.isFinite(Number(text))) {this.fail(`Invalid CHECK number '${text}'`);}
      return { kind: 'number', text };
    }
    for (const operator of ['<=', '>=', '<>', '!=', '||']) {
      if (this.source.startsWith(operator, this.index)) {
        this.index += operator.length;
        return { kind: 'symbol', text: operator };
      }
    }
    this.index += 1;
    if ('()[],.<>+-*/%='.includes(char)) {return { kind: 'symbol', text: char };}
    this.fail(`Unsupported CHECK character '${char}'`);
  }

  private skipTrivia(): void {
    while (this.index < this.source.length) {
      const char = this.source[this.index]!;
      if (/\s/u.test(char)) { this.index += 1; continue; }
      if (this.source.startsWith('--', this.index) || this.source.startsWith('//', this.index)) {
        while (this.index < this.source.length && this.source[this.index] !== '\n') {this.index += 1;}
        continue;
      }
      if (this.source.startsWith('/*', this.index)) {
        const end = this.source.indexOf('*/', this.index + 2);
        if (end < 0) {this.fail('Unterminated CHECK comment');}
        this.index = end + 2;
        continue;
      }
      break;
    }
  }

  private readString(start: number): Token {
    this.index += 1;
    let value = '';
    while (this.index < this.source.length) {
      const next = this.source[this.index++]!;
      if (next !== '\'') { value += next; continue; }
      if (this.source[this.index] === '\'') { value += '\''; this.index += 1; continue; }
      return { kind: 'string', text: this.source.slice(start, this.index), value, start, end: this.index };
    }
    this.fail('Unterminated CHECK string literal');
  }

  private readQuotedIdentifier(start: number): Token {
    this.index += 1;
    let value = '';
    while (this.index < this.source.length) {
      const next = this.source[this.index++]!;
      if (next !== '`') { value += next; continue; }
      if (this.source[this.index] === '`') { value += '`'; this.index += 1; continue; }
      return { kind: 'quoted', text: this.source.slice(start, this.index), value, start, end: this.index };
    }
    this.fail('Unterminated CHECK identifier');
  }

  private fail(message: string): never {
    throw invalidSchema(message);
  }
}

export class CheckParser {
  private readonly lexer: CheckLexer;
  private token: Token;
  private nextToken: Token | undefined;

  constructor(private readonly source: string) {
    this.lexer = new CheckLexer(source);
    this.token = this.lexer.next();
  }

  parse(): Expr {
    const expression = this.parseOr();
    if (this.token.kind !== 'eof') {this.fail(`Unexpected token '${this.token.text}' in CHECK expression`);}
    return expression;
  }

  private parseOr(): Expr {
    let value = this.parseAnd();
    while (this.takeWord('OR')) {value = this.binary('OR', value, this.parseAnd(), 'boolean');}
    return value;
  }

  private parseAnd(): Expr {
    let value = this.parseNot();
    while (this.takeWord('AND')) {value = this.binary('AND', value, this.parseNot(), 'boolean');}
    return value;
  }

  private parseNot(): Expr {
    if (this.takeWord('NOT')) {
      const value = this.parseNot();
      this.requireKind(value.valueKind, 'boolean', 'NOT requires a boolean expression');
      return { kind: 'unary', operator: 'NOT', value, valueKind: 'boolean' };
    }
    return this.parsePredicate();
  }

  private parsePredicate(): Expr {
    const value = this.parseCompare();
    if (this.takeWord('IS')) {
      const negate = this.takeWord('NOT');
      if (!this.takeWord('NULL')) {this.fail('IS in a CHECK expression must be followed by NULL or NOT NULL');}
      return { kind: 'is-null', value, negate, valueKind: 'boolean' };
    }
    return value;
  }

  private parseCompare(): Expr {
    const value = this.parseBetween();
    const operator = this.takeOneOf(['=', '<>', '!=', '<', '<=', '>', '>=']);
    if (!operator) {return value;}
    const right = this.parseBetween();
    this.requireComparable(value, right);
    if (['<', '<=', '>', '>='].includes(operator) &&
      (value.valueKind === 'boolean' || right.valueKind === 'boolean')) {
      this.fail(`Operator '${operator}' cannot compare boolean values`);
    }
    return this.binary(operator, value, right, 'boolean');
  }

  private parseBetween(): Expr {
    const value = this.parseIn();
    const negate = this.takeNotBefore('BETWEEN');
    if (this.takeWord('BETWEEN')) {
      const symmetric = this.takeWord('SYMMETRIC');
      const low = this.parseIn();
      if (!this.takeWord('AND')) {this.fail('BETWEEN requires AND');}
      const high = this.parseIn();
      this.requireComparable(value, low);
      this.requireComparable(value, high);
      return { kind: 'between', value, low, high, negate, symmetric, valueKind: 'boolean' };
    }
    return value;
  }

  private parseIn(): Expr {
    const value = this.parseLike();
    const negate = this.takeNotBefore('IN');
    if (this.takeWord('IN')) {
      const values: Expr[] = [];
      let list: Expr | undefined;
      if (this.take('(')) {
        if (!this.take(')')) {
          do {
            const item = this.parseOr();
            this.requireComparable(value, item);
            values.push(item);
          } while (this.take(','));
          this.require(')');
        }
        if (values.length === 0) {this.fail('IN requires at least one value');}
      } else {
        list = this.parseAdditive();
      }
      return { kind: 'in', value, values, ...(list ? { list } : {}), negate, valueKind: 'boolean' };
    }
    return value;
  }

  private parseLike(): Expr {
    const value = this.parseAdditive();
    const negate = this.takeNotBefore('LIKE');
    if (this.takeWord('LIKE')) {
      const pattern = this.requireString();
      const escape = this.takeWord('ESCAPE') ? this.requireString() : '\\';
      if (escape.length !== 1) {this.fail('LIKE ESCAPE must contain exactly one character');}
      this.requireKind(value.valueKind, 'string', 'LIKE requires a string expression');
      return { kind: 'like', value, pattern, escape, negate, valueKind: 'boolean' };
    }
    return value;
  }

  private parseAdditive(): Expr {
    let value = this.parseMultiplicative();
    while (this.token.text === '+' || this.token.text === '-') {
      const operator = this.token.text;
      this.advance();
      const right = this.parseMultiplicative();
      const temporalKind = temporalArithmeticKind(value.valueKind, right.valueKind, operator);
      if (temporalKind !== undefined) {value = this.binary(operator, value, right, temporalKind);}
      else {
        this.requireKind(value.valueKind, 'number', `Operator '${operator}' requires numeric values`);
        this.requireKind(right.valueKind, 'number', `Operator '${operator}' requires numeric values`);
        value = this.binary(operator, value, right, 'number');
      }
    }
    return value;
  }

  private parseMultiplicative(): Expr {
    let value = this.parseUnary();
    while (['*', '/', '%', '||'].includes(this.token.text)) {
      const operator = this.token.text;
      this.advance();
      const right = this.parseUnary();
      let kind: ValueKind = 'number';
      if (operator === '||') {
        kind = value.valueKind === 'bytes' ? 'bytes' : 'string';
      }
      this.requireKind(value.valueKind, kind, `Operator '${operator}' requires ${kind} values`);
      this.requireKind(right.valueKind, kind, `Operator '${operator}' requires ${kind} values`);
      value = this.binary(operator, value, right, kind);
    }
    return value;
  }

  private parseUnary(): Expr {
    if (this.token.text === '+' || this.token.text === '-') {
      const operator = this.token.text;
      this.advance();
      const value = this.parseUnary();
      if (value.valueKind === 'duration') {return { kind: 'unary', operator, value, valueKind: 'duration' };}
      this.requireKind(value.valueKind, 'number', `Unary '${operator}' requires a numeric value`);
      return { kind: 'unary', operator, value, valueKind: 'number' };
    }
    return this.parsePrimary();
  }

  private parsePrimary(): Expr {
    if (this.takeWord('CASE')) {return this.parseCase();}
    if (this.token.kind === 'number') {
      const text = this.token.text;
      this.advance();
      return { kind: 'literal', text, valueKind: 'number' };
    }
    if (this.token.kind === 'string') {
      const value = this.token.value ?? '';
      this.advance();
      return { kind: 'literal', text: JSON.stringify(value), valueKind: 'string' };
    }
    if (this.takeWord('TRUE')) {return { kind: 'literal', text: 'true', valueKind: 'boolean' };}
    if (this.takeWord('FALSE')) {return { kind: 'literal', text: 'false', valueKind: 'boolean' };}
    if (this.takeWord('NULL')) {return { kind: 'literal', text: 'null', valueKind: 'null' };}
    if (this.take('(')) {
      const value = this.parseOr();
      this.require(')');
      return this.parseIndirection(value);
    }
    if (this.token.kind !== 'word' && this.token.kind !== 'quoted') {
      this.fail(`Expected a value in CHECK expression; found '${this.token.text}'`);
    }
    const quoted = this.token.kind === 'quoted';
    const first = quoted ? this.token.value ?? '' : this.token.text;
    const firstTokenEnd = this.token.end!;
    const isThis = !quoted && first.toLowerCase() === 'this';
    this.advance();
    const functionName = first.toUpperCase();
    const special = this.parseSpecialPrimary(functionName, quoted, firstTokenEnd);
    if (special) {return special;}
    if (!quoted && CHECK_RESERVED_KEYWORDS.has(functionName)) {
      this.fail(`Reserved CHECK keyword '${first}' must be quoted when used as a field name`);
    }
    if (this.take('(')) {
      const args: Expr[] = [];
      if (!this.take(')')) {
        do { args.push(this.parseOr()); } while (this.take(','));
        this.require(')');
      }
      return { kind: 'call', name: functionName, args, valueKind: callValueKind(functionName) };
    }
    const path = isThis ? [] : [first];
    while (this.take('.')) {path.push(this.requireFieldIdentifier());}
    if (path.length === 0) {return this.parseIndirection({
        kind: 'identifier', path, text: 'this', valueKind: 'unknown', explicitThis: true,
      });}
    return this.parseIndirection({
      kind: 'identifier', path, text: path.join('.'), valueKind: 'unknown',
      ...(isThis ? { explicitThis: true } : {}),
      ...(quoted ? { quoted: true } : {}),
    });
  }

  private parseSpecialPrimary(functionName: string, quoted: boolean, firstTokenEnd: number): Expr | undefined {
    const literal = this.parseSpecialLiteral(functionName, quoted, firstTokenEnd);
    if (literal) {return literal;}
    if (!quoted && functionName === 'TRIM' && this.take('(')) {
      return this.parseTrim(functionName);
    }
    if (!quoted && functionName === 'EXTRACT' && this.take('(')) {
      return this.parseExtract();
    }
    if (!quoted && functionName === 'POSITION' && this.take('(')) {
      return this.parsePosition();
    }
    if (!quoted && functionName === 'SUBSTRING' && this.take('(')) {
      return this.parseSubstring();
    }
    if (!quoted && (functionName === 'VARIANT_GET' || functionName === 'TRY_VARIANT_GET') && this.take('(')) {
      return this.parseVariantGet(functionName);
    }
    if (!quoted && functionName === 'CAST' && this.take('(')) {
      return this.parseCast();
    }
    return undefined;
  }

  private parseSpecialLiteral(functionName: string, quoted: boolean, firstTokenEnd: number): Expr | undefined {
    if (!quoted && functionName === 'TIMESTAMP' && this.hasStringToken()) {
      const timestamp = normalizeSqlTimestamp(this.requireString());
      return { kind: 'literal', text: `timestamp(${JSON.stringify(timestamp)})`, valueKind: 'datetime' };
    }
    if (!quoted && functionName === 'INTERVAL' && this.hasStringToken()) {
      const amount = this.requireString();
      const unit = this.requireIdentifier().toUpperCase();
      const seconds = intervalSeconds(amount, unit);
      return { kind: 'literal', text: `duration(${JSON.stringify(`${seconds}s`)})`, valueKind: 'duration' };
    }
    if (!quoted && functionName === 'X' && this.hasStringToken(firstTokenEnd)) {
      const hex = this.requireString();
      if (hex.length % 2 !== 0) {this.fail('Bytes literal must have an even number of hex digits');}
      if (!/^[0-9A-Fa-f]*$/u.test(hex)) {this.fail('Bytes literal contains a non-hex character');}
      const bytes = hex.match(/.{2}/gu)?.map((pair) => `\\x${pair.toUpperCase()}`).join('') ?? '';
      return { kind: 'literal', text: `b"${bytes}"`, valueKind: 'bytes' };
    }
    if (!quoted && functionName === 'CURRENT_TIMESTAMP') {
      if (this.token.text === '(') {this.fail('CURRENT_TIMESTAMP is a runtime variable and does not take parentheses');}
      return { kind: 'call', name: functionName, args: [], valueKind: 'datetime' };
    }
    return undefined;
  }

  private parseTrim(functionName: string): Expr {
    let mode: string | undefined;
    if (this.token.kind === 'word' && ['BOTH', 'LEADING', 'TRAILING'].includes(this.token.text.toUpperCase())) {
      mode = this.token.text.toUpperCase();
      this.advance();
    }
    const value = this.parseOr();
    const trimCharacters = this.takeWord('FROM') ? this.parseOr() : undefined;
    this.require(')');
    if (mode === 'LEADING' || mode === 'TRAILING') {
      this.fail(`TRIM ${mode} is not supported; use TRIM(x) to trim whitespace at both ends`);
    }
    if (trimCharacters) {
      this.fail('TRIM with a character set is not supported; use TRIM(x) to trim whitespace at both ends');
    }
    return { kind: 'call', name: functionName, args: [value], valueKind: 'string' };
  }

  private parseExtract(): Expr {
    const unit = this.requireIdentifier().toUpperCase();
    if (!['YEAR', 'MONTH', 'DAY', 'HOUR', 'MINUTE', 'SECOND', 'EPOCH'].includes(unit)) {
      this.fail(`EXTRACT field '${unit}' is not supported; expected YEAR, MONTH, DAY, HOUR, MINUTE, SECOND, or EPOCH`);
    }
    if (!this.takeWord('FROM')) {this.fail('EXTRACT requires FROM and a temporal expression');}
    const value = this.parseOr();
    this.require(')');
    return { kind: 'extract', unit, value, valueKind: 'number' };
  }

  private parsePosition(): Expr {
    const needle = this.parseAdditive();
    if (!this.takeWord('IN')) {this.fail('POSITION requires IN and a haystack expression');}
    const haystack = this.parseOr();
    const start = this.takeWord('FROM') ? this.parseOr() : undefined;
    this.require(')');
    return { kind: 'position', needle, haystack, ...(start ? { start } : {}), valueKind: 'number' };
  }

  private parseSubstring(): Expr {
    const value = this.parseOr();
    let start: Expr;
    let length: Expr | undefined;
    if (this.takeWord('FROM')) {
      start = this.parseOr();
      if (this.takeWord('FOR')) {length = this.parseOr();}
    } else {
      this.require(',');
      start = this.parseOr();
      if (this.take(',')) {length = this.parseOr();}
    }
    this.require(')');
    return { kind: 'substring', value, start, ...(length ? { length } : {}), valueKind: 'unknown' };
  }

  private parseVariantGet(functionName: string): Expr {
    const value = this.parseOr();
    this.require(',');
    const path = this.parseOr();
    let target: string | undefined;
    if (this.takeWord('RETURNING')) {
      target = this.requireIdentifier().toUpperCase();
      if (target === 'DOUBLE' && this.takeWord('PRECISION')) {target = 'DOUBLE PRECISION';}
      else if (target === 'CHARACTER' && this.takeWord('VARYING')) {target = 'CHARACTER VARYING';}
      else if (target === 'BINARY' && this.takeWord('VARYING')) {target = 'BINARY VARYING';}
      if (this.take('(')) {
        this.requireNumber();
        if (this.take(',')) {this.requireNumber();}
        this.require(')');
      }
    }
    if (functionName === 'TRY_VARIANT_GET' && !target) {
      this.fail('TRY_VARIANT_GET requires RETURNING and a scalar type');
    }
    if (target && !variantTypeInfo(target)) {
      this.fail(`VARIANT_GET RETURNING type '${target}' is not supported`);
    }
    this.require(')');
    return {
      kind: 'variant-get', value, path, ...(target ? { target } : {}),
      safe: functionName === 'TRY_VARIANT_GET',
      valueKind: target ? variantTypeInfo(target)!.kind : 'unknown',
    };
  }

  private parseCast(): Expr {
    const value = this.parseOr();
    if (!this.takeWord('AS')) {this.fail('CAST requires AS and a target type');}
    let target = this.requireIdentifier().toUpperCase();
    if (target === 'DOUBLE' && this.takeWord('PRECISION')) {target = 'DOUBLE PRECISION';}
    else if (target === 'CHARACTER' && this.takeWord('VARYING')) {target = 'CHARACTER VARYING';}
    else if (target === 'BINARY' && this.takeWord('VARYING')) {target = 'BINARY VARYING';}
    let scale = 0;
    if (this.take('(')) {
      this.requireNumber();
      if (this.take(',')) {scale = this.requireNumber();}
      this.require(')');
    }
    this.require(')');
    const valueKind = castValueKind(target);
    if (valueKind === 'unknown') {this.fail(`Unsupported CAST target '${target}'`);}
    return {
      kind: 'cast', target, value, valueKind,
      ...(['DEC', 'DECIMAL', 'NUMERIC'].includes(target) ? { scale } : {}),
    };
  }

  private parseIndirection(base: Expr): Expr {
    let value = base;
    while (true) {
      if (this.take('[')) {
        const index = this.parseOr();
        this.require(']');
        value = { kind: 'index', value, index, collectionType: 'UNKNOWN', valueKind: 'unknown' };
      } else if (this.take('.')) {
        value = { kind: 'select', value, field: this.requireFieldIdentifier(), valueKind: 'unknown' };
      } else {
        return value;
      }
    }
  }

  private parseCase(): Expr {
    const subject = this.token.kind === 'word' && this.token.text.toUpperCase() === 'WHEN'
      ? undefined
      : this.parseOr();
    const branches: Array<{ when: Expr; result: Expr }> = [];
    while (this.takeWord('WHEN')) {
      const when = this.parseOr();
      if (!this.takeWord('THEN')) {this.fail(`CASE WHEN requires THEN; found '${this.token.text}'`);}
      branches.push({ when, result: this.parseOr() });
    }
    if (branches.length === 0) {this.fail('CASE requires at least one WHEN clause');}
    const otherwise = this.takeWord('ELSE') ? this.parseOr() : undefined;
    if (!this.takeWord('END')) {this.fail(`CASE requires END; found '${this.token.text}'`);}
    return {
      kind: 'case',
      ...(subject ? { subject } : {}),
      branches,
      ...(otherwise ? { otherwise } : {}),
      valueKind: 'unknown',
    };
  }

  private binary(operator: string, left: Expr, right: Expr, valueKind: ValueKind): Expr {
    return { kind: 'binary', operator, left, right, valueKind };
  }

  private requireComparable(left: Expr, right: Expr): void {
    if (left.valueKind !== 'unknown' && right.valueKind !== 'unknown' && left.valueKind !== 'null' &&
      right.valueKind !== 'null' && left.valueKind !== right.valueKind) {
      this.fail(`Cannot compare ${left.valueKind} and ${right.valueKind} values in CHECK expression`);
    }
  }

  private requireKind(actual: ValueKind, expected: ValueKind, message: string): void {
    if (actual !== expected && actual !== 'unknown' && actual !== 'null') {this.fail(message);}
  }

  private requireString(): string {
    if (this.token.kind !== 'string') {this.fail(`Expected a string literal; found '${this.token.text}'`);}
    const value = this.token.value ?? '';
    this.advance();
    return value;
  }

  private requireIdentifier(): string {
    if (this.token.kind !== 'word' && this.token.kind !== 'quoted') {
      this.fail(`Expected an identifier; found '${this.token.text}'`);
    }
    const result = this.token.kind === 'quoted' ? this.token.value ?? '' : this.token.text;
    this.advance();
    return result;
  }

  private requireFieldIdentifier(): string {
    if (this.token.kind === 'word' && CHECK_RESERVED_KEYWORDS.has(this.token.text.toUpperCase())) {
      this.fail(`Reserved CHECK keyword '${this.token.text}' must be quoted when used as a field name`);
    }
    return this.requireIdentifier();
  }

  private requireNumber(): number {
    if (this.token.kind !== 'number') {this.fail(`Expected a numeric type parameter; found '${this.token.text}'`);}
    const value = Number(this.token.text);
    if (!Number.isSafeInteger(value)) {this.fail(`Expected an integer type parameter; found '${this.token.text}'`);}
    this.advance();
    return value;
  }

  private takeOneOf(values: readonly string[]): string | undefined {
    const operator = values.find((value) => this.token.text === value);
    if (operator) {this.advance();}
    return operator;
  }

  private takeWord(value: string): boolean {
    if (this.token.kind !== 'word' || this.token.text.toUpperCase() !== value) {return false;}
    this.advance();
    return true;
  }

  private takeNotBefore(word: string): boolean {
    if (this.token.kind !== 'word' || this.token.text.toUpperCase() !== 'NOT') {return false;}
    this.nextToken ??= this.lexer.next();
    if (this.nextToken.kind !== 'word' || this.nextToken.text.toUpperCase() !== word) {return false;}
    this.advance();
    return true;
  }

  private hasStringToken(adjacentTo?: number): boolean {
    return this.token.kind === 'string' && (adjacentTo === undefined || this.token.start === adjacentTo);
  }

  private take(symbol: string): boolean {
    if (this.token.text !== symbol) {return false;}
    this.advance();
    return true;
  }

  private require(symbol: string): void {
    if (!this.take(symbol)) {this.fail(`Expected '${symbol}'; found '${this.token.text}'`);}
  }

  private advance(): void {
    this.token = this.nextToken ?? this.lexer.next();
    this.nextToken = undefined;
  }

  private fail(message: string): never {
    throw invalidSchema(message);
  }
}
