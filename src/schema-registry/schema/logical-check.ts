import { invalidSchema } from '../domain/errors.js';
import type { LogicalRule, LogicalType } from './logical.js';

type TokenKind = 'word' | 'quoted' | 'string' | 'number' | 'symbol' | 'eof';

interface Token {
  kind: TokenKind;
  text: string;
  value?: string;
  start?: number;
  end?: number;
}

type ValueKind = 'boolean' | 'number' | 'string' | 'bytes' | 'datetime' | 'duration' | 'collection' | 'null' | 'unknown';

type Expr =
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
    if (this.index >= this.source.length) {return { kind: 'eof', text: '' };}
    const start = this.index;
    const char = this.source[this.index]!;
    if (char === '\'') {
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
    if (char === '`') {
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

  private fail(message: string): never {
    throw invalidSchema(message);
  }
}

class CheckParser {
  private readonly lexer: CheckLexer;
  private token: Token;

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
    const negate = this.takeWord('NOT');
    if (this.takeWord('BETWEEN')) {
      const symmetric = this.takeWord('SYMMETRIC');
      const low = this.parseIn();
      if (!this.takeWord('AND')) {this.fail('BETWEEN requires AND');}
      const high = this.parseIn();
      this.requireComparable(value, low);
      this.requireComparable(value, high);
      return { kind: 'between', value, low, high, negate, symmetric, valueKind: 'boolean' };
    }
    if (negate) {this.fail('NOT must be followed by BETWEEN');}
    return value;
  }

  private parseIn(): Expr {
    const value = this.parseLike();
    const negate = this.takeWord('NOT');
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
    if (negate) {this.fail('NOT must be followed by IN');}
    return value;
  }

  private parseLike(): Expr {
    const value = this.parseAdditive();
    const negate = this.takeWord('NOT');
    if (this.takeWord('LIKE')) {
      const pattern = this.requireString();
      const escape = this.takeWord('ESCAPE') ? this.requireString() : '\\';
      if (escape.length !== 1) {this.fail('LIKE ESCAPE must contain exactly one character');}
      this.requireKind(value.valueKind, 'string', 'LIKE requires a string expression');
      return { kind: 'like', value, pattern, escape, negate, valueKind: 'boolean' };
    }
    if (negate) {this.fail('NOT must be followed by LIKE');}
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
    if (!quoted && functionName === 'TRIM' && this.take('(')) {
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
    if (!quoted && functionName === 'EXTRACT' && this.take('(')) {
      const unit = this.requireIdentifier().toUpperCase();
      if (!['YEAR', 'MONTH', 'DAY', 'HOUR', 'MINUTE', 'SECOND', 'EPOCH'].includes(unit)) {
        this.fail(`EXTRACT field '${unit}' is not supported; expected YEAR, MONTH, DAY, HOUR, MINUTE, SECOND, or EPOCH`);
      }
      if (!this.takeWord('FROM')) {this.fail('EXTRACT requires FROM and a temporal expression');}
      const value = this.parseOr();
      this.require(')');
      return { kind: 'extract', unit, value, valueKind: 'number' };
    }
    if (!quoted && functionName === 'POSITION' && this.take('(')) {
      const needle = this.parseAdditive();
      if (!this.takeWord('IN')) {this.fail('POSITION requires IN and a haystack expression');}
      const haystack = this.parseOr();
      const start = this.takeWord('FROM') ? this.parseOr() : undefined;
      this.require(')');
      return { kind: 'position', needle, haystack, ...(start ? { start } : {}), valueKind: 'number' };
    }
    if (!quoted && functionName === 'SUBSTRING' && this.take('(')) {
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
    if (!quoted && (functionName === 'VARIANT_GET' || functionName === 'TRY_VARIANT_GET') && this.take('(')) {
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
    if (!quoted && functionName === 'CAST' && this.take('(')) {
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
    this.token = this.lexer.next();
  }

  private fail(message: string): never {
    throw invalidSchema(message);
  }
}

function variantTypeInfo(target: string): { kind: ValueKind; label: string } | undefined {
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

function validateVariantPath(path: string): void {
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

function validateLiteralVariantPath(expression: Expr): void {
  if (expression.kind !== 'literal' || expression.valueKind !== 'string') {return;}
  validateVariantPath(JSON.parse(expression.text) as string);
}

function typeKind(type: LogicalType | undefined): ValueKind {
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

function isStringType(type: LogicalType | undefined): boolean {
  return type?.type === 'CHAR' || type?.type === 'VARCHAR';
}

function logicalTypeOf(expression: Expr): LogicalType | undefined {
  return expression.kind === 'identifier' || expression.kind === 'select' || expression.kind === 'index'
    ? expression.logicalType : undefined;
}

function castValueKind(target: string): ValueKind {
  if (target === 'BOOLEAN') {return 'boolean';}
  if (['TINYINT', 'SMALLINT', 'INT', 'INTEGER', 'BIGINT', 'FLOAT', 'REAL', 'DOUBLE', 'DOUBLE PRECISION',
    'DEC', 'DECIMAL', 'NUMERIC'].includes(target)) {return 'number';}
  if (['CHAR', 'CHARACTER', 'CHARACTER VARYING', 'VARCHAR', 'STRING'].includes(target)) {return 'string';}
  if (['BYTES', 'BINARY', 'BINARY VARYING', 'VARBINARY'].includes(target)) {return 'bytes';}
  return 'unknown';
}

function callValueKind(name: string): ValueKind {
  if (['STARTS_WITH', 'ENDS_WITH', 'CONTAINS', 'MATCHES', 'IS_EMAIL', 'IS_HOSTNAME', 'IS_IPV4', 'IS_IPV6',
    'IS_URI', 'IS_URI_REF', 'IS_UUID', 'VARIANT_IS_NULL', 'EVERY', 'ANY', 'ONE'].includes(name)) {return 'boolean';}
  if (['LENGTH', 'ABS', 'SIGN', 'FLOOR', 'CEIL', 'CEILING', 'ROUND', 'TRUNCATE', 'SQRT'].includes(name)) {return 'number';}
  if (['UPPER', 'LOWER', 'REPLACE', 'TRIM', 'TO_JSON', 'TYPE_OF_VARIANT'].includes(name)) {return 'string';}
  if (name === 'CURRENT_TIMESTAMP') {return 'datetime';}
  return 'unknown';
}

function celSelect(base: string, field: string): string {
  if (/^[A-Za-z_][A-Za-z0-9_]*$/u.test(field) &&
    !['as', 'in', 'null', 'true', 'false', 'break', 'continue', 'else', 'for', 'if', 'import', 'let', 'package', 'namespace', 'return', 'var', 'void'].includes(field)) {
    return `${base}.${field}`;
  }
  return `${base}[${JSON.stringify(field)}]`;
}

function mergeNullTests(tests: readonly (string | undefined)[], operator: '||' | '&&'): string | undefined {
  if (tests.some((test) => test === undefined)) {return undefined;}
  const identity = operator === '||' ? 'false' : 'true';
  const values = tests.filter((test): test is string => test !== identity);
  if (values.length === 0) {return identity;}
  return values.length === 1 ? values[0] : `(${values.join(` ${operator} `)})`;
}

function nullableFieldNullTest(selected: string): string {
  const presence = selected.includes('[') ? '' : `!has(${selected}) || `;
  return `(${presence}dyn(${selected}) == null)`;
}

function resolveIdentifier(expression: Extract<Expr, { kind: 'identifier' }>, scope: 'column' | 'table',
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

function escapeRegex(value: string): string {
  return value.replace(/[.*+?^${}()|[\]\\]/gu, '\\$&');
}

function likeRegex(pattern: string, escape: string): string {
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

function normalizeSqlTimestamp(value: string): string {
  let timestamp = value.trim().replace(/\s+/u, 'T');
  if (/^\d{4}-\d{2}-\d{2}$/u.test(timestamp)) {timestamp += 'T00:00:00';}
  if (!/^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d+)?(?:Z|[+-]\d{2}:\d{2})?$/u.test(timestamp) ||
    !Number.isFinite(Date.parse(timestamp))) {
    throw invalidSchema(`Invalid TIMESTAMP literal '${value}'. Expected YYYY-MM-DD HH:MM:SS, optionally with a zone offset`);
  }
  return /(?:Z|[+-]\d{2}:\d{2})$/u.test(timestamp) ? timestamp : `${timestamp}Z`;
}

function intervalSeconds(value: string, unit: string): string {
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

function expressionNullTest(expression: Expr): string | undefined {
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
    case 'in': {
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
    case 'like': return expressionNullTest(expression.value);
    case 'cast': {
      const inputNull = expressionNullTest(expression.value);
      return logicalTypeOf(expression.value)?.type === 'VARIANT'
        ? mergeNullTests([inputNull, `(${emit(expression)} == null)`], '||')
        : inputNull;
    }
    case 'call': {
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

function predicateTruth(expression: Expr, truth: boolean): string {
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
  if (expression.kind === 'in') {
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

function collectionItemNullTest(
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

function emitMembership(expression: Extract<Expr, { kind: 'in' }>, render: (value: Expr) => string): string {
  if (expression.list) {
    return `(${render(expression.value)} in ${render(expression.list)})`;
  }
  return `(${render(expression.value)} in [${expression.values.map(render).join(', ')}])`;
}

function temporalArithmeticKind(left: ValueKind, right: ValueKind, operator: string): ValueKind | undefined {
  if (operator === '+' && (left === 'datetime' && right === 'duration' || left === 'duration' && right === 'datetime')) {
    return 'datetime';
  }
  if (operator === '-' && left === 'datetime' && right === 'duration') {return 'datetime';}
  if (operator === '-' && left === 'datetime' && right === 'datetime') {return 'duration';}
  if ((operator === '+' || operator === '-') && left === 'duration' && right === 'duration') {return 'duration';}
  if ((operator === '+' || operator === '-') &&
    (left === 'unknown' || left === 'null' || right === 'unknown' || right === 'null') &&
    (left === 'datetime' || left === 'duration' || right === 'datetime' || right === 'duration')) {return 'unknown';}
  return undefined;
}

function emit(expression: Expr): string {
  switch (expression.kind) {
    case 'literal': return expression.text;
    case 'identifier': return expression.text;
    case 'select': return celSelect(emit(expression.value), expression.field);
    case 'index': {
      const value = emit(expression.value);
      const index = emit(expression.index);
      return expression.collectionType === 'MAP' ? `${value}[${index}]` : `${value}[(${index} - 1)]`;
    }
    case 'unary': return expression.operator === 'NOT' ? `!(${emit(expression.value)})`
      : `${expression.operator}(${emit(expression.value)})`;
    case 'binary': {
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
    case 'is-null': {
      const nullTest = expressionNullTest(expression.value) ?? `(${emit(expression.value)} == null)`;
      return expression.negate ? `!(${nullTest})` : nullTest;
    }
    case 'between': {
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
    case 'in': {
      const target = expression.list
        ? emit(expression.list)
        : `[${expression.values.map(emitTimestampReceiver).join(', ')}]`;
      const membership = `(${emitTimestampReceiver(expression.value)} in ${target})`;
      return expression.negate ? `!${membership}` : membership;
    }
    case 'like': {
      const matches = `(${emit(expression.value)}.matches(${JSON.stringify(likeRegex(expression.pattern, expression.escape))}))`;
      return expression.negate ? `!${matches}` : matches;
    }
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
    case 'call': return emitCall(expression);
    case 'extract': {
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
    case 'variant-get': {
      const path = `variants.path(${emit(expression.value)}, ${emit(expression.path)})`;
      if (!expression.target) {return path;}
      const label = variantTypeInfo(expression.target)!.label;
      return `variants.${expression.safe ? 'tryAs' : 'as'}(${path}, ${JSON.stringify(label)})`;
    }
    case 'substring': {
      const start = `(${emit(expression.start)} - 1)`;
      const value = emit(expression.value);
      return expression.length
        ? `${value}.substring(${start}, (${start} + ${emit(expression.length)}))`
        : `${value}.substring(${start})`;
    }
    case 'position': {
      const needle = emit(expression.needle);
      const haystack = emit(expression.haystack);
      if (!expression.start) {return `(${haystack}.indexOf(${needle}) + 1)`;}
      const start = emit(expression.start);
      const empty = expression.needle.valueKind === 'bytes' ? 'b""' : '""';
      const offset = `(${start} <= 1 ? 0 : (${start} - 1))`;
      return `(${needle} == ${empty} ? 1 : (${start} > size(${haystack}) ? 0 : (${haystack}.indexOf(${needle}, ${offset}) + 1)))`;
    }
    case 'case': {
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
  }
}

function emitTimestampReceiver(expression: Expr): string {
  const value = emit(expression);
  const logicalType = logicalTypeOf(expression);
  return logicalType && (logicalType.type === 'TIMESTAMP' || logicalType.type === 'TIMESTAMP_LTZ')
    ? `timestamp(${value})`
    : value;
}

function integerExpression(expression: Expr): boolean | undefined {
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

function integerLiteralValue(expression: Expr): number | undefined {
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

function isDecimalExpression(expression: Expr): boolean {
  if (expression.kind === 'identifier' || expression.kind === 'select' || expression.kind === 'index') {
    return expression.logicalType?.type === 'DECIMAL';
  }
  if (expression.kind === 'cast') {return ['DEC', 'DECIMAL', 'NUMERIC'].includes(expression.target);}
  return false;
}

function emitCall(expression: Extract<Expr, { kind: 'call' }>): string {
  const args = expression.args.map(emit);
  const receiver = args[0] ?? '';
  switch (expression.name) {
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
    case 'PARSE_JSON': return `variants.parseJson(${receiver})`;
    case 'TRY_PARSE_JSON': return `variants.tryParseJson(${receiver})`;
    case 'TO_JSON': return `variants.toJson(${receiver})`;
    case 'TYPE_OF_VARIANT': return `variants.type(${receiver})`;
    case 'VARIANT_IS_NULL': return `variants.isNull(${receiver})`;
    case 'VARIANT_GET': return `variants.path(${receiver}, ${args[1]})`;
    case 'EVERY': return `${receiver}.all(${args[1]}, ${args[2]})`;
    case 'ANY': return `${receiver}.exists(${args[1]}, ${args[2]})`;
    case 'ONE': return `${receiver}.exists_one(${args[1]}, ${args[2]})`;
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
      const operator = expression.name === 'GREATEST' ? '>=' : '<=';
      return args.slice(1).reduce((value, next) => `(${value} ${operator} ${next} ? ${value} : ${next})`, receiver);
    }
    default: throw invalidSchema(`Function '${expression.name}' is not supported in this CHECK expression`);
  }
}

export function logicalCheckRule(sql: string, name: string | undefined, doc: string | undefined,
  scope: 'column' | 'table', columns: ReadonlyMap<string, LogicalType>, constrainedField?: string): LogicalRule {
  const parsed = new CheckParser(sql).parse();
  const resolve = (expression: Expr, locals: ReadonlyMap<string, LogicalType> = new Map()): Expr => {
    if (expression.kind === 'identifier') {return resolveIdentifier(expression, scope, columns, constrainedField, locals);}
    if (expression.kind === 'select') {
      const value = resolve(expression.value, locals);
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
    if (expression.kind === 'index') {
      const value = resolve(expression.value, locals);
      const index = resolve(expression.index, locals);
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
      const nullTest = mergeNullTests(nullTests, '||');
      return {
        ...expression, value, index, collectionType, ...(logicalType ? { logicalType } : {}),
        valueKind: typeKind(logicalType), ...(nullTest !== undefined ? { nullTest } : {}),
      };
    }
    if (expression.kind === 'unary') {return { ...expression, value: resolve(expression.value, locals) };}
    if (expression.kind === 'binary') {return {
      ...expression, left: resolve(expression.left, locals), right: resolve(expression.right, locals),
    };}
    if (expression.kind === 'is-null') {return { ...expression, value: resolve(expression.value, locals) };}
    if (expression.kind === 'between') {return {
      ...expression,
      value: resolve(expression.value, locals),
      low: resolve(expression.low, locals),
      high: resolve(expression.high, locals),
    };}
    if (expression.kind === 'in') {return {
      ...expression,
      value: resolve(expression.value, locals),
      values: expression.values.map((value) => resolve(value, locals)),
      ...(expression.list ? { list: resolve(expression.list, locals) } : {}),
    };}
    if (expression.kind === 'like') {return { ...expression, value: resolve(expression.value, locals) };}
    if (expression.kind === 'cast') {return { ...expression, value: resolve(expression.value, locals) };}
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
        const collection = resolve(collectionSource!, locals);
        const collectionType = logicalTypeOf(collection);
        if (collectionType && collectionType.type !== 'ARRAY' && collectionType.type !== 'MULTISET') {
          throw invalidSchema(`${expression.name}() requires an array or multiset as its first argument`);
        }
        const nestedLocals = new Map(locals);
        nestedLocals.set(iteration.path[0]!, collectionType?.element ?? { type: 'VARIANT', nullable: true });
        const resolvedIteration = resolveIdentifier(iteration, scope, columns, constrainedField, nestedLocals);
        return {
          ...expression,
          args: [collection, resolvedIteration, resolve(predicate!, nestedLocals)],
          valueKind: 'boolean',
        };
      }
      return { ...expression, args: expression.args.map((arg) => resolve(arg, locals)) };
    }
    if (expression.kind === 'extract') {return { ...expression, value: resolve(expression.value, locals) };}
    if (expression.kind === 'variant-get') {return {
      ...expression,
      value: resolve(expression.value, locals),
      path: resolve(expression.path, locals),
    };}
    if (expression.kind === 'substring') {return {
      ...expression,
      value: resolve(expression.value, locals),
      start: resolve(expression.start, locals),
      ...(expression.length ? { length: resolve(expression.length, locals) } : {}),
    };}
    if (expression.kind === 'position') {return {
      ...expression,
      needle: resolve(expression.needle, locals),
      haystack: resolve(expression.haystack, locals),
      ...(expression.start ? { start: resolve(expression.start, locals) } : {}),
    };}
    if (expression.kind === 'case') {return {
      ...expression,
      ...(expression.subject ? { subject: resolve(expression.subject, locals) } : {}),
      branches: expression.branches.map((branch) => ({
        when: resolve(branch.when, locals), result: resolve(branch.result, locals),
      })),
      ...(expression.otherwise ? { otherwise: resolve(expression.otherwise, locals) } : {}),
    };}
    return expression;
  };
  const validate = (expression: Expr): Expr => {
    if (expression.kind === 'select') {
      return { ...expression, value: validate(expression.value) };
    }
    if (expression.kind === 'index') {
      const value = validate(expression.value);
      const index = validate(expression.index);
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
    if (expression.kind === 'unary') {
      const value = validate(expression.value);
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
    if (expression.kind === 'binary') {
      const left = validate(expression.left);
      const right = validate(expression.right);
      const operator = expression.operator;
      if (operator === 'AND' || operator === 'OR') {
        for (const value of [left, right]) {
          if (value.valueKind !== 'boolean' && value.valueKind !== 'unknown' && value.valueKind !== 'null') {
            throw invalidSchema(`${operator} requires boolean expressions`);
          }
        }
        return { ...expression, left, right, valueKind: 'boolean' };
      }
      if (['+', '-'].includes(operator)) {
        const temporalKind = temporalArithmeticKind(left.valueKind, right.valueKind, operator);
        if (temporalKind !== undefined) {return { ...expression, left, right, valueKind: temporalKind };}
      }
      if (['+', '-', '*', '/', '%'].includes(operator)) {
        for (const value of [left, right]) {
          if (value.valueKind !== 'number' && value.valueKind !== 'unknown' && value.valueKind !== 'null') {
            throw invalidSchema(`Operator '${operator}' requires numeric values`);
          }
        }
        return { ...expression, left, right, valueKind: 'number' };
      }
      if (operator === '||') {
        const expected = left.valueKind === 'bytes' || right.valueKind === 'bytes' ? 'bytes' : 'string';
        for (const value of [left, right]) {
          if (value.valueKind !== expected && value.valueKind !== 'unknown' && value.valueKind !== 'null') {
            throw invalidSchema(`Operator '||' requires ${expected} values`);
          }
        }
        return { ...expression, left, right, valueKind: expected };
      }
      if (left.valueKind !== 'unknown' && right.valueKind !== 'unknown' && left.valueKind !== 'null' &&
        right.valueKind !== 'null' && left.valueKind !== right.valueKind) {
        throw invalidSchema(`Cannot compare ${left.valueKind} and ${right.valueKind} values in CHECK expression`);
      }
      if (['<', '<=', '>', '>='].includes(operator) && left.valueKind === 'boolean') {
        throw invalidSchema(`Operator '${operator}' cannot compare boolean values`);
      }
      return { ...expression, left, right, valueKind: 'boolean' };
    }
    if (expression.kind === 'is-null') {return { ...expression, value: validate(expression.value) };}
    if (expression.kind === 'between') {
      const value = validate(expression.value);
      const low = validate(expression.low);
      const high = validate(expression.high);
      for (const bound of [low, high]) {
        if (value.valueKind !== 'unknown' && bound.valueKind !== 'unknown' && value.valueKind !== 'null' &&
          bound.valueKind !== 'null' && value.valueKind !== bound.valueKind) {
          throw invalidSchema(`Cannot compare ${value.valueKind} and ${bound.valueKind} values in CHECK expression`);
        }
      }
      return { ...expression, value, low, high };
    }
    if (expression.kind === 'in') {
      const value = validate(expression.value);
      const values = expression.values.map(validate);
      const list = expression.list ? validate(expression.list) : undefined;
      if (list) {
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
    if (expression.kind === 'like') {
      const value = validate(expression.value);
      if (value.valueKind !== 'string' && value.valueKind !== 'unknown' && value.valueKind !== 'null') {
        throw invalidSchema('LIKE requires a string expression');
      }
      return { ...expression, value };
    }
    if (expression.kind === 'cast') {return { ...expression, value: validate(expression.value) };}
    if (expression.kind === 'extract') {
      const value = validate(expression.value);
      if (value.valueKind !== 'datetime' && value.valueKind !== 'unknown' && value.valueKind !== 'null') {
        throw invalidSchema(`EXTRACT(${expression.unit} FROM ...) requires a temporal expression`);
      }
      return { ...expression, value };
    }
    if (expression.kind === 'variant-get') {
      const value = validate(expression.value);
      const path = validate(expression.path);
      if (path.valueKind !== 'string' && path.valueKind !== 'unknown' && path.valueKind !== 'null') {
        throw invalidSchema('Variant path must be a string expression');
      }
      validateLiteralVariantPath(path);
      return { ...expression, value, path };
    }
    if (expression.kind === 'substring') {
      const value = validate(expression.value);
      const start = validate(expression.start);
      const length = expression.length ? validate(expression.length) : undefined;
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
    if (expression.kind === 'position') {
      const needle = validate(expression.needle);
      const haystack = validate(expression.haystack);
      const start = expression.start ? validate(expression.start) : undefined;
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
    if (expression.kind === 'case') {
      const subject = expression.subject ? validate(expression.subject) : undefined;
      const branches = expression.branches.map((branch) => {
        const when = validate(branch.when);
        if (subject) {
          if (when.valueKind !== 'unknown' && when.valueKind !== 'null' &&
            subject.valueKind !== 'unknown' && subject.valueKind !== 'null' && when.valueKind !== subject.valueKind) {
            throw invalidSchema(`CASE subject and WHEN value have incompatible types: ${subject.valueKind} and ${when.valueKind}`);
          }
        } else if (when.valueKind !== 'boolean' && when.valueKind !== 'unknown' && when.valueKind !== 'null') {
          throw invalidSchema('Searched CASE WHEN requires a boolean condition');
        }
        return { when, result: validate(branch.result) };
      });
      const otherwise = expression.otherwise ? validate(expression.otherwise) : undefined;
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
    if (expression.kind === 'call') {
      const args = expression.args.map(validate);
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
      if (expression.name === 'CURRENT_TIMESTAMP') {arity(0);}
      else if (expression.name === 'LENGTH') {
        arity(1);
        if (!['string', 'bytes', 'collection', 'unknown', 'null'].includes(args[0]!.valueKind)) {
          throw invalidSchema('LENGTH() requires a string, bytes, or collection');
        }
      } else if (['UPPER', 'LOWER', 'IS_EMAIL', 'IS_HOSTNAME', 'IS_IPV4', 'IS_IPV6', 'IS_URI', 'IS_URI_REF', 'IS_UUID'].includes(expression.name)) {
        arity(1); requireArgsKind('string');
      } else if (['STARTS_WITH', 'ENDS_WITH', 'CONTAINS', 'MATCHES'].includes(expression.name)) {
        arity(2); requireArgsKind('string');
      } else if (expression.name === 'REPLACE') {
        arity(3); requireArgsKind('string');
      } else if (expression.name === 'TRIM') {
        arity(1); requireArgsKind('string');
      } else if (expression.name === 'PARSE_JSON' || expression.name === 'TRY_PARSE_JSON') {
        arity(1); requireArgsKind('string');
      } else if (['TO_JSON', 'TYPE_OF_VARIANT', 'VARIANT_IS_NULL'].includes(expression.name)) {
        arity(1);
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
      } else if (['ABS', 'SIGN', 'FLOOR', 'CEIL', 'CEILING', 'ROUND', 'TRUNCATE', 'SQRT'].includes(expression.name)) {
        arity(1); requireArgsKind('number');
      } else if (expression.name === 'COALESCE') {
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
      } else {
        throw invalidSchema(`Unknown function in CHECK: '${expression.name}'`);
      }
      return { ...expression, args, valueKind: callValueKind(expression.name) };
    }
    return expression;
  };
  const resolved = validate(resolve(parsed));
  if (resolved.valueKind !== 'boolean') {throw invalidSchema('CHECK expression must produce a boolean value');}
  return {
    ...(name ? { name } : {}), ...(doc !== undefined ? { doc } : {}),
    expr: `!(${predicateTruth(resolved, false)})`, sql,
  };
}
