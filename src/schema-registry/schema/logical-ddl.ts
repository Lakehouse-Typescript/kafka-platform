import { invalidSchema } from '../domain/errors.js';
import type { SchemaType } from '../domain/types.js';
import { parseProto } from 'buffers-protocol/compiler';
import type { ProtoDeclaration } from 'buffers-protocol';
import type { ResolvedSchemaReference } from './provider.js';
import { logicalCheckRule } from './logical-check.js';
import { parseSchemaJson, stringifySchemaJson } from './schema-json.js';
import type { LogicalEnumValue, LogicalRule } from './logical.js';

type LogicalName = 'STRUCT' | 'ENUM' | 'UNION' | 'MAP' | 'ARRAY' | 'MULTISET' |
  'BOOLEAN' | 'TINYINT' | 'SMALLINT' | 'INT' | 'BIGINT' | 'FLOAT' | 'DOUBLE' |
  'DECIMAL' | 'VARCHAR' | 'CHAR' | 'BINARY' | 'VARBINARY' | 'DATE' | 'TIME' |
  'TIMESTAMP' | 'TIMESTAMP_LTZ' | 'VARIANT' | 'NAMED_TYPE_REF';

interface LogicalField {
  name: string;
  schema: LogicalType;
  hasDefault?: boolean;
  defaultValue?: unknown;
  comment?: string;
  tags?: readonly string[];
  params?: Readonly<Record<string, string>>;
  rules?: LogicalRule[];
}

interface LogicalType {
  type: LogicalName;
  nullable: boolean;
  name?: string;
  ref?: string;
  refUri?: string;
  precision?: number;
  scale?: number;
  length?: number;
  fields?: LogicalField[];
  branches?: LogicalField[];
  element?: LogicalType;
  key?: LogicalType;
  value?: LogicalType;
  symbols?: string[];
  enumValues?: LogicalEnumValue[];
  comment?: string;
  tags?: readonly string[];
  params?: Readonly<Record<string, string>>;
  rules?: LogicalRule[];
}

function logicalCharacterType(name: string): LogicalName {
  if (name === 'CHAR' || name === 'CHARACTER') {return 'CHAR';}
  if (name === 'VARCHAR') {return 'VARCHAR';}
  if (name === 'BINARY') {return 'BINARY';}
  return 'VARBINARY';
}

interface Token {
  kind: 'word' | 'quoted' | 'string' | 'number' | 'symbol' | 'eof';
  text: string;
  start: number;
  end: number;
  value?: string;
}

class LogicalDdlSyntaxError extends Error {}

class Lexer {
  private index = 0;
  constructor(private readonly source: string) {}

  next(): Token {
    const source = this.source;
    this.skipTrivia();
    if (this.index >= source.length) {return { kind: 'eof', text: '', start: this.index, end: this.index };}
    const start = this.index;
    const char = source[this.index]!;
    if (char === '\'') {
      return this.readString(start);
    }
    if (char === '`') {
      return this.readQuotedIdentifier(start);
    }
    if (/[A-Za-z_]/u.test(char)) {
      this.index++;
      while (this.index < source.length && /[A-Za-z_0-9]/u.test(source[this.index]!)) {this.index++;}
      return { kind: 'word', text: source.slice(start, this.index), start, end: this.index };
    }
    if (/[0-9]/u.test(char) || (char === '.' && /[0-9]/u.test(source[this.index + 1] ?? ''))) {
      this.index++;
      while (this.index < source.length && /[0-9.]/u.test(source[this.index]!)) {this.index++;}
      if (/[eE]/u.test(source[this.index] ?? '')) {
        this.index++;
        if (/[+-]/u.test(source[this.index] ?? '')) {this.index++;}
        while (/[0-9]/u.test(source[this.index] ?? '')) {this.index++;}
      }
      return { kind: 'number', text: source.slice(start, this.index), start, end: this.index };
    }
    for (const op of ['<=', '>=', '<>', '!=', '||']) {
      if (source.startsWith(op, this.index)) { this.index += op.length; return { kind: 'symbol', text: op, start, end: this.index }; }
    }
    this.index++;
    if ('()<>.,;=+-*/%[]'.includes(char)) {return { kind: 'symbol', text: char, start, end: this.index };}
    throw new LogicalDdlSyntaxError(`Unexpected character '${char}'`);
  }
  private skipTrivia(): void {
    const source = this.source;
    while (this.index < source.length) {
      const char = source[this.index]!;
      if (/\s/u.test(char)) { this.index++; continue; }
      if (source.startsWith('--', this.index) || source.startsWith('//', this.index)) {
        while (this.index < source.length && source[this.index] !== '\n') {this.index++;}
        continue;
      }
      if (source.startsWith('/*', this.index)) {
        const end = source.indexOf('*/', this.index + 2);
        if (end < 0) {throw new LogicalDdlSyntaxError('Unterminated block comment');}
        this.index = end + 2;
        continue;
      }
      break;
    }
  }

  private readString(start: number): Token {
    this.index++;
    let value = '';
    while (this.index < this.source.length) {
      const next = this.source[this.index++]!;
      if (next !== '\'') { value += next; continue; }
      if (this.source[this.index] === '\'') { value += '\''; this.index++; continue; }
      return { kind: 'string', text: this.source.slice(start, this.index), start, end: this.index, value };
    }
    throw new LogicalDdlSyntaxError('Unterminated string literal');
  }

  private readQuotedIdentifier(start: number): Token {
    this.index++;
    let value = '';
    while (this.index < this.source.length) {
      const next = this.source[this.index++]!;
      if (next !== '`') { value += next; continue; }
      if (this.source[this.index] === '`') { value += '`'; this.index++; continue; }
      return { kind: 'quoted', text: this.source.slice(start, this.index), start, end: this.index, value };
    }
    throw new LogicalDdlSyntaxError('Unterminated quoted identifier');
  }

}

interface DdlField extends LogicalField {}
interface Declaration { name: string; kind: 'STRUCT' | 'ENUM'; body: LogicalType; }
interface TypeAlias { name: string; target: string; uri?: string; }
interface Script { namespace?: string; declarations: Declaration[]; aliases: TypeAlias[]; root?: LogicalType; }
interface PendingCheck { name?: string; doc?: string; sql: string; }

class Parser {
  private token: Token;
  private readonly lexer: Lexer;
  constructor(private readonly source: string) {
    this.lexer = new Lexer(source);
    this.token = this.lexer.next();
  }

  parse(): Script {
    const script: Script = { declarations: [], aliases: [] };
    let sawRegister = false;
    while (this.token.kind !== 'eof') {
      if (this.take(';')) {continue;}
      if (this.is('NAMESPACE')) {
        if (script.namespace !== undefined || script.declarations.length || script.aliases.length || script.root) {
          this.syntax('NAMESPACE must appear before declarations');
        }
        this.advance();
        script.namespace = this.qualifiedName();
        this.require(';');
      } else if (this.is('USING')) {
        if (sawRegister) {this.syntax('USING TYPE must appear before TYPE');}
        this.advance(); this.requireWord('TYPE');
        const name = this.qualifiedName(); this.requireWord('FOR');
        if (this.takeWord('REF')) {
          const uri = this.stringValue();
          script.aliases.push({ name, target: name, uri });
        } else {
          this.takeWord('TYPE');
          script.aliases.push({ name, target: this.qualifiedName() });
        }
        this.require(';');
      } else if (this.is('STRUCT') || this.is('ROW') || this.is('ENUM')) {
        if (sawRegister) {this.syntax('Type declarations must appear before TYPE');}
        script.declarations.push(this.declaration());
        this.take(';');
      } else if (this.is('TYPE')) {
        if (script.root) {this.syntax('Only one TYPE root may be declared');}
        this.advance(); script.root = this.typeExpression(); sawRegister = true;
        this.take(';');
      } else {
        this.syntax(`Expected NAMESPACE, USING TYPE, STRUCT, ENUM, or TYPE; found '${this.token.text}'`);
      }
    }
    return script;
  }

  private declaration(): Declaration {
    const kind = this.word();
    this.advance();
    const name = this.qualifiedName();
    let body: LogicalType;
    if (kind === 'ENUM') {
      this.require('(');
      const enumValues: LogicalEnumValue[] = [];
      do {
        const valueName = this.stringValue();
        const metadata = this.metadataClauses();
        enumValues.push({ name: valueName,
          ...(metadata.comment !== undefined ? { comment: metadata.comment } : {}),
          ...(metadata.params ? { params: metadata.params } : {}) });
      } while (this.take(','));
      this.require(')');
      body = { type: 'ENUM', nullable: false, name, symbols: enumValues.map((entry) => entry.name), enumValues };
      const metadata = this.metadataClauses();
      Object.assign(body, metadata);
    } else {
      body = this.structBody(name);
      const metadata = this.metadataClauses();
      Object.assign(body, metadata);
    }
    return { name, kind: kind === 'ENUM' ? 'ENUM' : 'STRUCT', body };
  }

  private structBody(name?: string): LogicalType {
    this.require('(');
    const fields: DdlField[] = [];
    const checks: PendingCheck[] = [];
    if (!this.take(')')) {
      do {
        if (this.is('CHECK') || this.is('CONSTRAINT')) {
          checks.push(this.checkClause());
        } else {
          fields.push(this.fieldDefinition());
        }
      } while (this.take(','));
      this.require(')');
    }
    const columns = new Map(fields.map((field) => [field.name, field.schema]));
    const rules = checks.map((check) => logicalCheckRule(check.sql, check.name, check.doc,
      'table', columns));
    return { type: 'STRUCT', nullable: false, ...(name ? { name } : {}), fields,
      ...(rules.length ? { rules } : {}) };
  }

  private fieldDefinition(): DdlField {
    const name = this.identifier();
    const schema = this.typeExpression();
    const field: DdlField = { name, schema };
    if (this.takeWord('DEFAULT')) {
      field.hasDefault = true;
      field.defaultValue = this.literal();
      if (typeof field.defaultValue === 'string' && ['STRUCT', 'ARRAY', 'MAP', 'MULTISET'].includes(schema.type)) {
        try {
          const value = parseSchemaJson(field.defaultValue);
          if (typeof value === 'object' && value !== null) {field.defaultValue = value;}
        } catch { /* Leave the literal for schema validation. */ }
      }
    }
    const checks: PendingCheck[] = [];
    while (this.is('CHECK') || this.is('CONSTRAINT')) {checks.push(this.checkClause());}
    Object.assign(field, this.metadataClauses());
    if (checks.length > 0) {
      field.rules = checks.map((check) => logicalCheckRule(check.sql, check.name, check.doc,
        'column', new Map([[name, schema]]), name));
    }
    return field;
  }

  private metadataClauses(): Partial<LogicalType> & Partial<LogicalField> {
    let comment: string | undefined;
    let tags: string[] | undefined;
    let params: Record<string, string> | undefined;
    let consumed = true;
    while (consumed) {
      consumed = false;
      if (this.takeWord('COMMENT')) { comment = this.stringValue(); consumed = true; }
      else if (this.token.kind === 'string') { comment = this.stringValue(); consumed = true; }
      else if (this.takeWord('TAGS')) {
        this.require('('); tags = [this.stringValue()];
        while (this.take(',')) {tags.push(this.stringValue());}
        this.require(')'); consumed = true;
      } else if (this.takeWord('WITH')) {
        this.require('('); params ??= {};
        do { const key = this.stringValue(); this.require('='); params[key] = this.stringValue(); } while (this.take(','));
        this.require(')'); consumed = true;
      }
    }
    return { ...(comment === undefined ? {} : { comment }), ...(tags ? { tags } : {}), ...(params ? { params } : {}) };
  }

  private checkClause(): PendingCheck {
    const name = this.takeWord('CONSTRAINT') ? this.identifier() : undefined;
    this.requireWord('CHECK'); this.require('(');
    let depth = 1;
    const start = this.token.start;
    let end = start;
    while (depth > 0 && this.token.kind !== 'eof') {
      if (this.token.text === '(') { depth++; this.advance(); }
      else if (this.token.text === ')') {
        depth--;
        if (depth === 0) { end = this.token.start; this.advance(); }
        else {this.advance();}
      } else {this.advance();}
    }
    if (depth !== 0) {this.syntax('Unterminated CHECK expression');}
    const sql = this.source.slice(start, end).trim();
    if (!sql) {this.syntax('CHECK expression cannot be empty');}
    const doc = this.takeWord('MESSAGE') ? this.stringValue() : undefined;
    return { ...(name ? { name } : {}), ...(doc !== undefined ? { doc } : {}), sql };
  }

  private typeExpression(): LogicalType {
    let type: LogicalType;
    if (this.takeWord('ARRAY')) {
      this.require('<'); const element = this.typeExpression(); this.require('>');
      type = { type: 'ARRAY', nullable: true, element };
    } else if (this.takeWord('MULTISET')) {
      this.require('<'); const element = this.typeExpression(); this.require('>');
      type = { type: 'MULTISET', nullable: true, element };
    } else if (this.takeWord('MAP')) {
      this.require('<'); const key = this.typeExpression(); this.require(','); const value = this.typeExpression(); this.require('>');
      type = { type: 'MAP', nullable: true, key, value };
    } else if (this.takeWord('UNION')) {
      const open = this.take('<') ? '<' : (this.require('('), '(');
      const close = open === '<' ? '>' : ')';
      const branches: DdlField[] = [];
      do {
        const branch: DdlField = { name: this.identifier(), schema: this.typeExpression() };
        Object.assign(branch, this.metadataClauses()); branches.push(branch);
      } while (this.take(','));
      this.require(close); type = { type: 'UNION', nullable: true, branches };
    } else if (this.is('STRUCT') || this.is('ROW')) {
      this.advance();
      const open = this.take('<') ? '<' : (this.require('('), '(');
      const close = open === '<' ? '>' : ')';
      const fields: DdlField[] = [];
      do { fields.push(this.fieldDefinition()); } while (this.take(','));
      this.require(close); type = { type: 'STRUCT', nullable: true, fields };
    } else if (this.takeWord('ENUM')) {
      this.require('(');
      const enumValues: LogicalEnumValue[] = [];
      do {
        const name = this.stringValue();
        const metadata = this.metadataClauses();
        enumValues.push({ name,
          ...(metadata.comment !== undefined ? { comment: metadata.comment } : {}),
          ...(metadata.params ? { params: metadata.params } : {}) });
      } while (this.take(','));
      this.require(')'); type = { type: 'ENUM', nullable: true, symbols: enumValues.map((entry) => entry.name), enumValues };
    } else {
      type = this.primitiveOrReference();
    }

    if (this.takeWord('ARRAY')) {type = { type: 'ARRAY', nullable: true, element: type };}
    else if (this.takeWord('MULTISET')) {type = { type: 'MULTISET', nullable: true, element: type };}
    if (this.takeWord('NOT')) { this.requireWord('NULL'); type.nullable = false; }
    else if (this.takeWord('NULL')) {type.nullable = true;}
    return type;
  }

  private primitiveOrReference(): LogicalType {
    const first = this.identifier();
    const upper = first.toUpperCase();
    let scale: number | undefined;
    if (upper === 'DOUBLE') {this.takeWord('PRECISION');}
    if (upper === 'CHARACTER' || upper === 'BINARY') {
      if (this.takeWord('VARYING')) {
        const type = upper === 'CHARACTER' ? 'VARCHAR' : 'VARBINARY';
        let length: number | undefined;
        if (this.take('(')) {length = this.integer(); this.require(')');}
        return { type, nullable: true, length: length ?? Number.MAX_SAFE_INTEGER };
      }
    }
    if (['VARCHAR', 'CHAR', 'CHARACTER', 'VARBINARY', 'BINARY'].includes(upper)) {
      return this.characterType(upper);
    }
    if (upper === 'DECIMAL' || upper === 'DEC' || upper === 'NUMERIC') {
      let precision: number | undefined;
      if (this.take('(')) { precision = this.integer(); if (this.take(',')) {scale = this.integer();} this.require(')'); }
      return { type: 'DECIMAL', nullable: true, precision: precision ?? 10, scale: scale ?? 0 };
    }
    if (['TIME', 'TIMESTAMP', 'TIMESTAMP_LTZ'].includes(upper)) {return this.temporalType(upper);}
    const names: Readonly<Record<string, LogicalName>> = {
      BOOLEAN: 'BOOLEAN', TINYINT: 'TINYINT', SMALLINT: 'SMALLINT', INTEGER: 'INT', INT: 'INT',
      BIGINT: 'BIGINT', FLOAT: 'FLOAT', REAL: 'FLOAT', DOUBLE: 'DOUBLE', STRING: 'VARCHAR',
      BYTES: 'VARBINARY', DATE: 'DATE', VARIANT: 'VARIANT',
    };
    const primitive = names[upper];
    if (primitive) {return { type: primitive, nullable: true,
        ...(primitive === 'VARCHAR' || primitive === 'VARBINARY' ? { length: Number.MAX_SAFE_INTEGER } : {}) };}
    let name = first;
    while (this.take('.')) {name += `.${this.identifier()}`;}
    return { type: 'NAMED_TYPE_REF', nullable: true, ref: name };
  }

  private characterType(upper: string): LogicalType {
    let length: number | undefined;
    if (this.take('(')) { length = this.integer(); this.require(')'); }
    const fixed = upper === 'CHAR' || upper === 'CHARACTER' || upper === 'BINARY';
    return { type: logicalCharacterType(upper), nullable: true,
      length: length ?? (fixed ? 1 : Number.MAX_SAFE_INTEGER) };
  }

  private temporalType(upper: string): LogicalType {
    let precision: number | undefined;
    if (this.take('(')) {precision = this.integer(); this.require(')');}
    let type: LogicalName = upper as 'TIME' | 'TIMESTAMP' | 'TIMESTAMP_LTZ';
    if (upper === 'TIMESTAMP') {
      if (this.takeWord('WITH')) {
        if (!this.takeWord('LOCAL')) {this.syntax('Only WITH LOCAL TIME ZONE is supported');}
        this.requireWord('TIME'); this.requireWord('ZONE');
        type = 'TIMESTAMP_LTZ';
      } else if (this.takeWord('WITHOUT')) {
        this.requireWord('TIME'); this.requireWord('ZONE');
      }
    }
    return { type, nullable: true, precision: precision ?? (type === 'TIME' ? 0 : 6) };
  }

  private literal(): unknown {
    let sign = 1;
    if (this.take('-')) {sign = -1;}
    else {this.take('+');}
    if (this.token.kind === 'string') {return this.stringValue();}
    if (this.token.kind === 'number') {
      const literal = this.token.text;
      const value = sign * Number(literal);
      const result = /^\d+$/u.test(literal) && !Number.isSafeInteger(value)
        ? BigInt(sign) * BigInt(literal) : value;
      this.advance(); return result;
    }
    if (this.takeWord('TRUE')) {return true;}
    if (this.takeWord('FALSE')) {return false;}
    if (this.takeWord('NULL')) {return null;}
    if (this.takeWord('TIMESTAMP')) {return this.stringValue();}
    if (this.takeWord('INTERVAL')) { const value = this.stringValue(); this.identifier(); return value; }
    if (this.token.text.toUpperCase() === 'X') { this.advance(); return this.stringValue(); }
    this.syntax(`Expected a literal; found '${this.token.text}'`);
  }

  private integer(): number {
    const sign = this.take('-') ? -1 : 1;
    if (this.token.kind !== 'number' || !/^\d+$/u.test(this.token.text)) {this.syntax('Expected an integer');}
    const result = sign * Number(this.token.text); this.advance();
    if (!Number.isSafeInteger(result)) {this.syntax('Integer parameter is out of range');}
    return result;
  }

  private qualifiedName(): string {
    let name = this.identifier();
    while (this.take('.')) {name += `.${this.identifier()}`;}
    return name;
  }

  private identifier(): string {
    if (this.token.kind === 'word' || this.token.kind === 'quoted') {
      const value = this.token.kind === 'quoted' ? this.token.value! : this.token.text;
      this.advance(); return value;
    }
    this.syntax(`Expected an identifier; found '${this.token.text}'`);
  }

  private stringValue(): string {
    if (this.token.kind !== 'string') {this.syntax(`Expected a string literal; found '${this.token.text}'`);}
    const value = this.token.value!; this.advance(); return value;
  }

  private word(): string { return this.token.text.toUpperCase(); }
  private is(value: string): boolean { return this.token.kind === 'word' && this.word() === value; }
  private takeWord(value: string): boolean { if (!this.is(value)) {return false;} this.advance(); return true; }
  private requireWord(value: string): void { if (!this.takeWord(value)) {this.syntax(`Expected ${value}`);} }
  private take(value: string): boolean { if (this.token.text !== value) {return false;} this.advance(); return true; }
  private require(value: string): void { if (!this.take(value)) {this.syntax(`Expected '${value}'`);} }
  private advance(): void { this.token = this.lexer.next(); }
  private syntax(message: string): never { throw new LogicalDdlSyntaxError(`${message} at '${this.token.text || 'end of input'}'`); }
}

function fullName(name: string, namespace: string | undefined): string {
  return name.includes('.') || !namespace ? name : `${namespace}.${name}`;
}

function simpleName(name: string): string { return name.slice(name.lastIndexOf('.') + 1); }
function namespaceOf(name: string): string { return name.includes('.') ? name.slice(0, name.lastIndexOf('.')) : ''; }
function avroName(name: string): string {
  const value = name.replace(/[^A-Za-z0-9_]/gu, '_');
  return /^[A-Za-z_]/u.test(value) ? value : `_${value}`;
}
function protoName(name: string): string {
  const value = name.replace(/[^A-Za-z0-9_]/gu, '_');
  return /^[A-Za-z_]/u.test(value) ? value : `_${value}`;
}
function jsonPointer(name: string): string { return name.replaceAll('~', '~0').replaceAll('/', '~1'); }

function resolveScript(script: Script, schemaType: SchemaType, subject: string): { root: LogicalType; named: Map<string, LogicalType>; namespace?: string } {
  const namespace = script.namespace;
  const { declarations, aliases } = scriptDeclarations(script, namespace);
  const usedAliases = new Set<string>();
  const resolve = (type: LogicalType, depth = 0): LogicalType => {
    if (depth > 100) {throw invalidSchema('Logical type schema exceeds the maximum nesting depth of 100');}
    if (type.type === 'NAMED_TYPE_REF') {
      const raw = type.ref ?? '';
      const alias = aliases.get(raw);
      if (alias) {usedAliases.add(raw);}
      let target: string;
      if (!alias) {target = qualifyDdlReference(raw, namespace, declarations);}
      else if (alias.uri) {target = fullName(alias.name, namespace);}
      else {
        const localTarget = qualifyDdlReference(alias.target, namespace, declarations);
        target = declarations.has(localTarget) ? localTarget : alias.target;
      }
      const resolvedName = target;
      return { ...type, ref: resolvedName, ...(alias?.uri ? { refUri: alias.uri } : {}) };
    }
    return {
      ...type,
      ...(type.fields ? { fields: type.fields.map((field) => ({ ...field, schema: resolve(field.schema, depth + 1) })) } : {}),
      ...(type.branches ? { branches: type.branches.map((field) => ({ ...field, schema: resolve(field.schema, depth + 1) })) } : {}),
      ...(type.element ? { element: resolve(type.element, depth + 1) } : {}),
      ...(type.key ? { key: resolve(type.key, depth + 1) } : {}),
      ...(type.value ? { value: resolve(type.value, depth + 1) } : {}),
    };
  };
  const named = new Map<string, LogicalType>();
  for (const [name, declaration] of declarations) {named.set(name, resolve(declaration.body));}
  let root = script.root ? resolve(script.root) : undefined;
  if (!root) {root = inferDdlRoot(declarations, named, schemaType);}
  if (root.type === 'NAMED_TYPE_REF' && !named.has(root.ref ?? '') && !(root.refUri)) {
    const name = root.ref ?? '';
    if (name.length === 0) {throw invalidSchema('TYPE root must name a logical type');}
  }
  if (root.type === 'NAMED_TYPE_REF' && root.ref && [...named.keys()].some((name) => root.ref!.startsWith(`${name}.`))) {
    throw invalidSchema(`A nested logical type cannot be registered as a root: '${root.ref}'`);
  }
  const danglingAliases = [...aliases.keys()].filter((name) => !usedAliases.has(name));
  if (danglingAliases.length > 0) {throw invalidSchema(`USING TYPE declaration is not referenced by a local type or root: ${danglingAliases.join(', ')}`);}
  for (const [name, alias] of aliases) {
    const localName = fullName(name, namespace);
    if (named.has(localName) && (alias.uri !== undefined || alias.target !== name)) {
      throw invalidSchema(`USING TYPE '${name}' conflicts with a locally declared type '${localName}'`);
    }
    if (!alias.uri && alias.target === name && !namespace) {
      throw invalidSchema(`USING TYPE ${name} FOR ${alias.target} aliases a name to itself`);
    }
  }
  if (root.name === undefined && root.type === 'STRUCT') {root.name = subjectName(subject);}
  return { root, named, ...(namespace ? { namespace } : {}) };
}

function inferDdlRoot(declarations: ReadonlyMap<string, Declaration>, named: ReadonlyMap<string, LogicalType>,
  schemaType: SchemaType): LogicalType {
  if (declarations.size === 0) {throw invalidSchema('No type to register; add a named type or a trailing TYPE declaration');}
  const referenced = new Set<string>();
  const collect = (type: LogicalType, owner?: string): void => {
    if (type.type === 'NAMED_TYPE_REF') {
      const name = type.ref ?? '';
      if (name !== owner && named.has(name)) {referenced.add(name);}
      return;
    }
    for (const field of [...(type.fields ?? []), ...(type.branches ?? [])]) {collect(field.schema, owner);}
    if (type.element) {collect(type.element, owner);}
    if (type.key) {collect(type.key, owner);}
    if (type.value) {collect(type.value, owner);}
  };
  for (const [name, type] of named) {collect(type, name);}
  const roots = [...named.keys()].filter((name) => !referenced.has(name) &&
    ![...named.keys()].some((candidate) => candidate.startsWith(`${name}.`)));
  const topMessages = [...named].filter(([name, type]) => type.type === 'STRUCT' &&
    ![...named.keys()].some((candidate) => candidate.startsWith(`${name}.`)));
  const inferred = schemaType === 'PROTOBUF' && topMessages.length > 1
    ? topMessages[0]?.[0]
    : roots[0];
  if (!inferred) {throw invalidSchema('Cannot infer a root type because the named declarations form a dependency cycle; add a trailing TYPE declaration');}
  return { type: 'NAMED_TYPE_REF', nullable: false, ref: inferred };
}

function scriptDeclarations(script: Script, namespace: string | undefined) {
  const declarations = new Map<string, Declaration>();
  for (const declaration of script.declarations) {
    const priorNames = [...declarations.keys()];
    const hasLocalPrefix = (value: string, names: readonly string[]): boolean => {
      let dot = value.lastIndexOf('.');
      while (dot > 0) {
        const prefix = value.slice(0, dot);
        if (names.includes(prefix) || (namespace && names.includes(`${namespace}.${prefix}`))) {return true;}
        dot = value.lastIndexOf('.', dot - 1);
      }
      return false;
    };
    let name = declaration.name;
    if (namespace && !declaration.name.startsWith(`${namespace}.`) &&
      (!declaration.name.includes('.') || hasLocalPrefix(declaration.name, priorNames))) {
      name = `${namespace}.${declaration.name}`;
    }
    if (declarations.has(name)) {throw invalidSchema(`Duplicate logical type '${name}'`);}
    const parentCandidates = [...declarations.keys()].filter((candidate) => name.startsWith(`${candidate}.`))
      .sort((left, right) => right.length - left.length);
    const parent = parentCandidates[0];
    if (parent && parent !== name.slice(0, name.lastIndexOf('.'))) {
      throw invalidSchema(`Nested type '${name}' has no immediate parent '${name.slice(0, name.lastIndexOf('.'))}'`);
    }
    declarations.set(name, { ...declaration, name, body: { ...declaration.body, name } });
  }
  const aliases = new Map<string, TypeAlias>();
  for (const alias of script.aliases) {
    if (aliases.has(alias.name)) {throw invalidSchema(`Duplicate USING TYPE '${alias.name}'`);}
    if (alias.uri !== undefined && alias.uri.trim().length === 0) {throw invalidSchema(`USING TYPE ${alias.name} FOR REF requires a URI`);}
    aliases.set(alias.name, alias);
  }
  for (const alias of aliases.values()) {
    if (!alias.uri && aliases.has(alias.target)) {
      throw invalidSchema(`USING TYPE alias chains are not supported: '${alias.name}' refers to alias '${alias.target}'`);
    }
  }
  return { declarations, aliases };
}

function qualifyDdlReference(name: string, namespace: string | undefined, declarations: ReadonlyMap<string, Declaration>): string {
  if (!namespace || name.startsWith(`${namespace}.`)) {return name;}
  if (!name.includes('.')) {return `${namespace}.${name}`;}
  let dot = name.lastIndexOf('.');
  while (dot > 0) {
    const prefix = name.slice(0, dot);
    if (declarations.has(prefix) || declarations.has(`${namespace}.${prefix}`)) {return `${namespace}.${name}`;}
    dot = name.lastIndexOf('.', dot - 1);
  }
  return name;
}

function subjectName(subject: string): string {
  let name = subject.replace(/[^A-Za-z0-9_]/gu, '_');
  if (!name || /^[0-9]/u.test(name)) {name = `Envelope${name}`;}
  return name;
}

function avroSchema(root: LogicalType, named: Map<string, LogicalType>, namespace?: string): unknown {
  const emitted = new Set<string>();
  const full = (name: string): string => name.includes('.') || !namespace ? name : `${namespace}.${name}`;
  const record = (type: LogicalType, name: string): unknown => {
    const fullName = full(type.name ?? name);
    const simple = avroName(simpleName(fullName));
    const ns = namespaceOf(fullName);
    const schema: Record<string, unknown> = {
      type: 'record', name: simple,
      ...(ns ? { namespace: ns } : {}),
      ...(type.comment ? { doc: type.comment } : {}),
      ...(type.tags?.length ? { 'confluent:tags': type.tags } : {}),
      ...(type.params && Object.keys(type.params).length ? { 'confluent:params': type.params } : {}),
      ...(type.rules?.length ? { 'confluent:rules': type.rules } : {}),
      fields: (type.fields ?? []).map((field) => {
        const fieldSchema: Record<string, unknown> = {
          name: avroName(field.name),
          type: avroType(field.schema, `${simple}_${avroName(field.name)}`, false),
        };
        if (field.hasDefault) {fieldSchema.default = field.defaultValue;}
        if (field.comment) {fieldSchema.doc = field.comment;}
        if (field.tags?.length) {fieldSchema['confluent:tags'] = field.tags;}
        if (field.params && Object.keys(field.params).length) {fieldSchema['confluent:params'] = field.params;}
        if (field.rules?.length) {fieldSchema['confluent:rules'] = field.rules;}
        return fieldSchema;
      }),
    };
    return schema;
  };
  const enumeration = (type: LogicalType, name: string): unknown => {
    const fullName = full(type.name ?? name);
    const ns = namespaceOf(fullName);
    const symbols = type.symbols ?? [];
    if (symbols.some((symbol) => !/^[A-Za-z_][A-Za-z0-9_]*$/u.test(symbol))) {
      throw invalidSchema(`Enum '${fullName}' contains a symbol that Avro cannot represent`);
    }
    const enumValues = symbols.map((symbol, index) => {
      const value = type.enumValues?.[index];
      const params = Object.fromEntries(Object.entries(value?.params ?? {})
        .filter(([key]) => !key.startsWith('avro.') && !key.startsWith('protobuf.')));
      return { name: symbol,
        ...(value?.comment !== undefined ? { doc: value.comment } : {}),
        ...(Object.keys(params).length ? { params } : {}) };
    });
    const hasEnumMetadata = enumValues.some((value) => value.doc !== undefined || value.params !== undefined);
    return { type: 'enum', name: avroName(simpleName(fullName)), ...(ns ? { namespace: ns } : {}), symbols,
      ...(type.comment ? { doc: type.comment } : {}), ...(type.tags?.length ? { 'confluent:tags': type.tags } : {}),
      ...(type.params && Object.keys(type.params).length ? { 'confluent:params': type.params } : {}),
      ...(hasEnumMetadata ? { 'confluent:enum': enumValues } : {}) };
  };
  const namedDefinition = (name: string): unknown => {
    const canonical = full(name);
    const target = named.get(canonical);
    if (!target) {return canonical;}
    if (emitted.has(canonical)) {return canonical;}
    emitted.add(canonical);
    if (target.type === 'STRUCT') {return record(target, canonical);}
    if (target.type === 'ENUM') {return enumeration(target, canonical);}
    return avroType(target, simpleName(canonical), true);
  };
  const avroType = (type: LogicalType, nameHint: string, isRoot: boolean): unknown => {
    let raw: unknown;
    switch (type.type) {
      case 'NAMED_TYPE_REF': raw = namedDefinition(type.ref ?? ''); break;
      case 'STRUCT': raw = record(type, type.name ?? nameHint); break;
      case 'ENUM': raw = enumeration(type, type.name ?? nameHint); break;
      case 'UNION': raw = (type.branches ?? []).map((branch) => avroType(branch.schema, branch.name, false)); break;
      case 'ARRAY': raw = { type: 'array', items: avroType(type.element ?? { type: 'VARIANT', nullable: true }, `${nameHint}_item`, false) }; break;
      case 'MULTISET': raw = { type: 'map', values: 'int', 'logicalType': 'confluent:multiset' }; break;
      case 'MAP': raw = avroMapType(type, nameHint); break;
      default: raw = avroPrimitive(type);

    }
    if (type.nullable && !isRoot && type.type !== 'UNION') {
      return Array.isArray(raw) ? [...raw, 'null'] : ['null', raw];
    }
    if (type.nullable && !isRoot && type.type === 'UNION') {return [...(raw as unknown[]), 'null'];}
    return raw;
  };
  function avroPrimitive(type: LogicalType): unknown {
    switch (type.type) {
      case 'BOOLEAN': return 'boolean';
      case 'TINYINT': case 'SMALLINT': case 'INT': return 'int';
      case 'BIGINT': return 'long';
      case 'FLOAT': return 'float';
      case 'DOUBLE': return 'double';
      case 'DECIMAL': return { type: 'bytes', logicalType: 'decimal', precision: type.precision ?? 10, scale: type.scale ?? 0 };
      case 'VARCHAR': case 'CHAR': return 'string';
      case 'BINARY': case 'VARBINARY': case 'VARIANT': return 'bytes';
      case 'DATE': return { type: 'int', logicalType: 'date' };
      case 'TIME': return { type: (type.precision ?? 0) <= 3 ? 'int' : 'long', logicalType: (type.precision ?? 0) <= 3 ? 'time-millis' : 'time-micros' };
      case 'TIMESTAMP': case 'TIMESTAMP_LTZ': return { type: 'long', logicalType: type.type === 'TIMESTAMP_LTZ' ? 'timestamp-micros' : 'local-timestamp-micros' };
      default: return 'bytes';
    }
  }

  function avroMapType(type: LogicalType, nameHint: string): unknown {
    const key = type.key?.type;
    if (key === 'VARCHAR' || key === 'CHAR') {
      return { type: 'map', values: avroType(type.value ?? { type: 'VARIANT', nullable: true }, `${nameHint}_value`, false) };
    }
    return { type: 'array', items: { type: 'record', name: avroName(`${nameHint}_Entry`), fields: [
          { name: 'key', type: avroType(type.key ?? { type: 'VARIANT', nullable: false }, `${nameHint}_key`, false) },
          { name: 'value', type: avroType(type.value ?? { type: 'VARIANT', nullable: true }, `${nameHint}_value`, false) },
        ] } };
  }

  if (root.type === 'NAMED_TYPE_REF') {return namedDefinition(root.ref ?? '');}
  return avroType(root, root.name ?? 'Envelope', true);
}

function jsonSchema(root: LogicalType, named: Map<string, LogicalType>, references: readonly ResolvedSchemaReference[], namespace?: string): unknown {
  const external = new Map<string, string>();
  const seenReferences = new Set<string>();
  const collectReferences = (entries: readonly ResolvedSchemaReference[]): void => {
    for (const reference of entries) {
      const identity = `${reference.subject}\0${reference.version}`;
      if (seenReferences.has(identity)) {continue;}
      seenReferences.add(identity);
      collectReferences(reference.references);
      if (reference.schemaType !== 'JSON') {continue;}
      let value: unknown;
      try { value = JSON.parse(reference.schema) as unknown; } catch { continue; }
      if (typeof value !== 'object' || value === null || Array.isArray(value)) {
        external.set(reference.name, reference.name); continue;
      }
      const schema = value as Record<string, unknown>;
      for (const [key, containerName] of [['$defs', '$defs'], ['definitions', 'definitions']] as const) {
        const container = schema[key];
        if (!container || typeof container !== 'object' || Array.isArray(container)) {continue;}
        for (const name of Object.keys(container as Record<string, unknown>)) {
          external.set(name, `${reference.name}#/${containerName}/${jsonPointer(name)}`);
          external.set(`${reference.name}.${name}`, `${reference.name}#/${containerName}/${jsonPointer(name)}`);
        }
      }
      if (typeof schema.title === 'string') {external.set(schema.title, reference.name);}
      external.set(reference.name, reference.name);
    }
  };
  collectReferences(references);
  const localName = (name: string): string => name;
  const jsonType = (type: LogicalType, nameHint: string, isRoot = false): Record<string, unknown> => {
    let schema: Record<string, unknown>;
    switch (type.type) {
      case 'NAMED_TYPE_REF': schema = type.refUri || named.has(type.ref ?? '')
        ? { $ref: `#/$defs/${jsonPointer(localName(type.ref ?? ''))}` }
        : { $ref: external.get(type.ref ?? '') ?? `#/$defs/${jsonPointer(localName(type.ref ?? ''))}` };
        break;
      case 'STRUCT': schema = jsonStructType(type, nameHint); break;
      case 'ENUM': schema = jsonEnumType(type); break;
      case 'UNION': schema = { anyOf: (type.branches ?? []).map((branch) => jsonType(branch.schema, branch.name)) }; break;
      case 'ARRAY': schema = { type: 'array', items: jsonType(type.element ?? { type: 'VARIANT', nullable: true }, `${nameHint}Item`) }; break;
      case 'MULTISET': schema = { type: 'array', uniqueItems: true, items: jsonType(type.element ?? { type: 'VARIANT', nullable: true }, `${nameHint}Item`) }; break;
      case 'MAP': schema = { type: 'object', additionalProperties: jsonType(type.value ?? { type: 'VARIANT', nullable: true }, `${nameHint}Value`) }; break;
      default: schema = jsonPrimitive(type);

    }
    return wrapJsonNullable(type, isRoot, schema);
  };
  function wrapJsonNullable(type: LogicalType, isRoot: boolean, schema: Record<string, unknown>): Record<string, unknown> {
    if (type.nullable && !isRoot && type.type !== 'UNION' && type.type !== 'NAMED_TYPE_REF') {
      const nullable: Record<string, unknown> = { anyOf: [schema, { type: 'null' }] };
      if (type.comment) {nullable.description = type.comment;}
      return nullable;
    }
    if (type.nullable && !isRoot && type.type === 'NAMED_TYPE_REF') {return { anyOf: [schema, { type: 'null' }] };}
    return schema;
  }

  function jsonPrimitive(type: LogicalType): Record<string, unknown> {
    switch (type.type) {
      case 'BOOLEAN': return { type: 'boolean' };
      case 'TINYINT': case 'SMALLINT': case 'INT': case 'BIGINT': return { type: 'integer' };
      case 'FLOAT': case 'DOUBLE': return { type: 'number' };
      case 'DECIMAL': return { type: 'number', multipleOf: Math.pow(10, -(type.scale ?? 0)), 'confluent:logicalType': 'decimal', precision: type.precision ?? 10, scale: type.scale ?? 0 };
      case 'VARCHAR': case 'CHAR': return { type: 'string', ...(type.length && type.length < Number.MAX_SAFE_INTEGER ? { maxLength: type.length } : {}) };
      case 'BINARY': case 'VARBINARY': return { type: 'string', contentEncoding: 'base64' };
      case 'DATE': return { type: 'string', format: 'date' };
      case 'TIME': return { type: 'string', format: 'time', 'confluent:precision': type.precision ?? 0 };
      case 'TIMESTAMP': case 'TIMESTAMP_LTZ': return { type: 'string', format: 'date-time', 'confluent:logicalType': type.type.toLowerCase(), 'confluent:precision': type.precision ?? 6 };
      case 'VARIANT': return {};
      default: return {};
    }
  }

  function jsonStructType(type: LogicalType, nameHint: string): Record<string, unknown> {
    const properties: Record<string, unknown> = {};
    const required: string[] = [];
    for (const field of type.fields ?? []) {
      properties[field.name] = jsonType(field.schema, field.name);
      const prop = properties[field.name] as Record<string, unknown>;
      if (field.hasDefault) {prop.default = field.defaultValue;}
      if (field.comment) {prop.description = field.comment;}
      if (field.tags?.length) {prop['confluent:tags'] = field.tags;}
      if (field.params && Object.keys(field.params).length) {prop['confluent:params'] = field.params;}
      if (field.rules?.length) {prop['confluent:rules'] = field.rules;}
      if (!field.schema.nullable) {required.push(field.name);}
    }
    return { type: 'object', ...(type.name ?? nameHint ? { title: type.name ?? nameHint } : {}),
      properties, ...(required.length ? { required } : {}), additionalProperties: false,
      ...(type.comment ? { description: type.comment } : {}), ...(type.tags?.length ? { 'confluent:tags': type.tags } : {}),
      ...(type.params && Object.keys(type.params).length ? { 'confluent:params': type.params } : {}),
      ...(type.rules?.length ? { 'confluent:rules': type.rules } : {}) };
  }

  function jsonEnumType(type: LogicalType): Record<string, unknown> {
    const symbols = type.symbols ?? [];
    const enumValues = symbols.map((symbol, index) => {
      const value = type.enumValues?.[index];
      const params = Object.fromEntries(Object.entries(value?.params ?? {})
        .filter(([key]) => !key.startsWith('avro.') && !key.startsWith('protobuf.')));
      return { name: symbol,
        ...(value?.comment !== undefined ? { doc: value.comment } : {}),
        ...(Object.keys(params).length ? { params } : {}) };
    });
    const hasEnumMetadata = enumValues.some((value) => value.doc !== undefined || value.params !== undefined);
    return { type: 'string', enum: symbols, ...(type.name ? { title: type.name } : {}),
      ...(type.comment ? { description: type.comment } : {}), ...(type.tags?.length ? { 'confluent:tags': type.tags } : {}),
      ...(type.params && Object.keys(type.params).length ? { 'confluent:params': type.params } : {}),
      ...(hasEnumMetadata ? { 'confluent:enum': enumValues } : {}) };
  }

  const definitions: Record<string, unknown> = {};
  for (const [name, type] of named) {definitions[name] = jsonType(type, name, true);}
  for (const [name, uri] of new Map([root, ...named.values()].flatMap((type) => collectLogicalReferences(type))
    .filter((reference) => reference.refUri !== undefined).map((reference) => [reference.ref!, reference.refUri!] as const))) {
    if (!Object.hasOwn(definitions, name)) {definitions[name] = { $ref: uri, 'logical.ref': true };}
  }
  let rootSchema: Record<string, unknown>;
  if (root.type === 'NAMED_TYPE_REF' && named.has(root.ref ?? '')) {
    rootSchema = { $ref: `#/$defs/${jsonPointer(root.ref ?? '')}` };
  } else if (root.type === 'NAMED_TYPE_REF' && (root.refUri || external.has(root.ref ?? ''))) {
    rootSchema = root.refUri
      ? { $ref: `#/$defs/${jsonPointer(root.ref ?? '')}` }
      : { $ref: external.get(root.ref ?? '') };
  } else {
    rootSchema = jsonType(root, root.name ?? 'Envelope', true);
  }
  return { $schema: 'https://json-schema.org/draft/2020-12/schema', ...rootSchema,
    ...(Object.keys(definitions).length ? { $defs: definitions } : {}), ...(namespace ? { 'confluent:namespace': namespace } : {}) };
}

function collectLogicalReferences(type: LogicalType): LogicalType[] {
  if (type.type === 'NAMED_TYPE_REF') {return [type];}
  return [
    ...(type.fields ?? []).flatMap((field) => collectLogicalReferences(field.schema)),
    ...(type.branches ?? []).flatMap((branch) => collectLogicalReferences(branch.schema)),
    ...(type.element ? collectLogicalReferences(type.element) : []),
    ...(type.key ? collectLogicalReferences(type.key) : []),
    ...(type.value ? collectLogicalReferences(type.value) : []),
  ];
}

function protobufSchema(root: LogicalType, named: Map<string, LogicalType>, references: readonly ResolvedSchemaReference[], namespace?: string, subject = 'Envelope'): string {
  const topName = protoTopName;
  const known = new Map([...named.keys()].map((name) => [name, topName(name)]));
  const external = new Map<string, string>();
  const externalPaths = new Map<string, string>();
  const seenReferences = new Set<string>();
  const collectProtoTypes = (declarations: readonly ProtoDeclaration[], packageName: string, path: string): void => {
    for (const declaration of declarations) {
      if (declaration.kind !== 'message' && declaration.kind !== 'enum') {continue;}
      const full = packageName ? `${packageName}.${declaration.name}` : declaration.name;
      external.set(full, `.${full}`);
      externalPaths.set(full, path);
      if (declaration.kind === 'message') {collectProtoTypes([...declaration.messages, ...declaration.enums], full, path);}
    }
  };
  const collectProtoReferences = (entries: readonly ResolvedSchemaReference[]): void => {
    for (const reference of entries) {
      const identity = `${reference.subject}\0${reference.version}`;
      if (seenReferences.has(identity)) {continue;}
      seenReferences.add(identity);
      collectProtoReferences(reference.references);
      if (reference.schemaType !== 'PROTOBUF') {continue;}
      try {
        const file = parseProto(reference.schema, reference.name);
        collectProtoTypes(file.declarations, file.packageName ?? '', reference.name);
      } catch { continue; }
    }
  };
  collectProtoReferences(references);
  const imports = new Set<string>();
  const duplicateNames = new Set<string>();
  for (const [fullName, simple] of known) {
    if ([...known].some(([other, candidate]) => other !== fullName && candidate === simple)) {duplicateNames.add(simple);}
  }
  if (duplicateNames.size) {throw invalidSchema(`Protocol Buffers cannot represent duplicate simple type names: ${[...duplicateNames].join(', ')}`);}
  const declarations: string[] = [];
  const emittedNested = new Set<string>();
  let nestedIndex = 0;
  const scalar = (type: LogicalType): string => protoScalar(type, imports, known, external, externalPaths,
    () => protoTopName(`Nested${++nestedIndex}`));
  const typeName = (type: LogicalType, hint: string, nested: string[]): string => {
    if (type.type === 'STRUCT' || type.type === 'ENUM') {
      const name = topName(type.name ?? hint);
      if (type.type === 'ENUM') {
        if (!emittedNested.has(name) && !named.has(type.name ?? '')) { nested.push(protoEnumDeclaration(type, name, imports)); emittedNested.add(name); }
      } else if (!emittedNested.has(name) && !named.has(type.name ?? '')) {
        nested.push(messageDeclaration(type, name)); emittedNested.add(name);
      }
      return name;
    }
    if (type.type === 'NAMED_TYPE_REF') {return scalar(type);}
    if (type.type === 'ARRAY' || type.type === 'MULTISET' || type.type === 'MAP' || type.type === 'UNION') {
      const name = protoName(`${hint}Value${++nestedIndex}`);
      if (!emittedNested.has(name)) {
        const schema = messageDeclaration({ type: 'STRUCT', nullable: false,
          fields: [{ name: 'value', schema: type }] }, name);
        nested.push(schema); emittedNested.add(name);
      }
      return name;
    }
    return scalar(type);
  };
  const messageDeclaration = (type: LogicalType, name: string): string => {
    const members: string[] = [];
    const inner: string[] = [];
    let number = 1;
    const usedNumbers = new Set<number>();
    const usedNames = new Set<string>();
    const usedJsonNames = new Set<string>();
    const declareName = (fieldName: string, isField: boolean): void => {
      if (usedNames.has(fieldName)) {
        throw invalidSchema(`Duplicate Protocol Buffers name '${fieldName}' in message '${name}'`);
      }
      usedNames.add(fieldName);
      if (!isField) {return;}
      const jsonName = protoJsonName(fieldName);
      if (usedJsonNames.has(jsonName)) {
        throw invalidSchema(`Duplicate Protocol Buffers JSON field name '${jsonName}' in message '${name}'`);
      }
      usedJsonNames.add(jsonName);
    };
    const fieldNumber = (field: LogicalField): number => {
      const raw = field.params?.['protobuf.field.number'] ?? field.schema.params?.['protobuf.field.number'];
      let selected: number;
      if (raw !== undefined) {
        selected = Number(raw);
        if (!Number.isSafeInteger(selected) || selected < 1 || selected > 536_870_911 ||
          (selected >= 19_000 && selected <= 19_999)) {
          throw invalidSchema(`Invalid Protocol Buffers field number '${raw}' for '${field.name}'`);
        }
      } else {
        while (usedNumbers.has(number) || (number >= 19_000 && number <= 19_999)) {number++;}
        selected = number++;
      }
      if (usedNumbers.has(selected)) {throw invalidSchema(`Duplicate Protocol Buffers field number '${selected}'`);}
      usedNumbers.add(selected);
      return selected;
    };
    for (const field of type.fields ?? []) {writeField(field);}
    function writeField(field: LogicalField): void {
      const fieldType = field.schema;
      const fname = protoName(field.name);
      declareName(fname, fieldType.type !== 'UNION');
      const number = fieldType.type === 'UNION' ? undefined : fieldNumber(field);
      if (fieldType.type === 'ARRAY') {
        const item = fieldType.element ?? { type: 'VARIANT', nullable: true } as LogicalType;
        if (fieldType.nullable) {
          const wrapperName = protoName(`${fname}RepeatedWrapper`);
          const wrapperType: LogicalType = { type: 'STRUCT', nullable: false,
            fields: [{ name: 'value', schema: { ...fieldType, nullable: false } }] };
          inner.push(messageDeclaration(wrapperType, wrapperName));
          const wrapperField: LogicalField = { name: field.name, schema: fieldType, params: { 'flink.wrapped': 'true' } };
          members.push(`  optional ${wrapperName} ${fname} = ${number}${protoFieldOptions(wrapperField, named, imports)};`);
        } else {
          const nativeType = typeName(item, `${name}_${fname}`, inner);
          members.push(`  repeated ${nativeType} ${fname} = ${number}${protoFieldOptions(field, named, imports)};`);
        }
      } else if (fieldType.type === 'MAP') {
        const key = fieldType.key ?? { type: 'VARCHAR', nullable: false } as LogicalType;
        const value = fieldType.value ?? { type: 'VARIANT', nullable: true } as LogicalType;
        const keyType = scalar(key);
        if (!['string', 'bool', 'int32', 'int64'].includes(keyType)) {throw invalidSchema(`Protocol Buffers map key '${field.name}' must be a string, boolean, or integer`);}
        if (fieldType.nullable) {
          const wrapperName = protoName(`${fname}MapWrapper`);
          const wrapperType: LogicalType = { type: 'STRUCT', nullable: false,
            fields: [{ name: 'value', schema: { ...fieldType, nullable: false } }] };
          inner.push(messageDeclaration(wrapperType, wrapperName));
          const wrapperField: LogicalField = { name: field.name, schema: fieldType, params: { 'flink.wrapped': 'true' } };
          members.push(`  optional ${wrapperName} ${fname} = ${number}${protoFieldOptions(wrapperField, named, imports)};`);
        } else {
          const valueType = typeName(value, `${name}_${fname}Value`, inner);
          members.push(`  map<${keyType}, ${valueType}> ${fname} = ${number}${protoFieldOptions(field, named, imports)};`);
        }
      } else if (fieldType.type === 'MULTISET') {
        const element = fieldType.element ?? { type: 'VARIANT', nullable: true } as LogicalType;
        const keyType = scalar(element);
        if (!['string', 'bool', 'int32', 'int64'].includes(keyType)) {throw invalidSchema(`Protocol Buffers multiset element '${field.name}' must be a string, boolean, or integer`);}
        if (fieldType.nullable) {
          const wrapperName = protoName(`${fname}MultisetWrapper`);
          const wrapperType: LogicalType = { type: 'STRUCT', nullable: false,
            fields: [{ name: 'value', schema: { ...fieldType, nullable: false } }] };
          inner.push(messageDeclaration(wrapperType, wrapperName));
          const wrapperField: LogicalField = { name: field.name, schema: fieldType, params: { 'flink.wrapped': 'true' } };
          members.push(`  optional ${wrapperName} ${fname} = ${number}${protoFieldOptions(wrapperField, named, imports)};`);
        } else {
          members.push(`  map<${keyType}, int32> ${fname} = ${number}${protoFieldOptions(field, named, imports)};`);
        }
      } else if (fieldType.type === 'UNION') {
        const unionFields: string[] = [];
        for (const branch of fieldType.branches ?? []) {
          declareName(protoName(branch.name), true);
          const branchType = typeName(branch.schema, `${name}_${fname}_${branch.name}`, inner);
          unionFields.push(`    ${branchType} ${protoName(branch.name)} = ${fieldNumber(branch)}${protoFieldOptions(branch, named, imports)};`);
        }
        members.push(`  oneof ${fname} {\n${unionFields.join('\n')}\n  }`);
      } else {
        const nativeType = typeName(fieldType, `${name}_${fname}`, inner);
        const optional = fieldType.nullable ? 'optional ' : '';
        members.push(`  ${optional}${nativeType} ${fname} = ${number}${protoFieldOptions(field, named, imports)};`);
      }
    }
    const metadata: string[] = [];
    if (type.comment) {metadata.push(`doc: ${JSON.stringify(type.comment)}`);}
    if (type.params && Object.keys(type.params).length) {metadata.push(protoParameterEntries(type.params));}
    if (type.rules?.length) {metadata.push(protoRuleEntries(type.rules));}
    const messageOptions = metadata.length ? [`  option (confluent.message_meta) = { ${metadata.join(', ')} };`] : [];
    if (type.tags?.length) {messageOptions.push(...type.tags.map((tag) => `  option (confluent.message_meta).tags = ${JSON.stringify(tag)};`));}
    if (messageOptions.length) {imports.add('confluent/meta.proto');}
    return `message ${name} {\n${[...messageOptions, ...inner.map((entry) => `  ${entry.replaceAll('\n', '\n  ')}`), ...members].join('\n')}\n}`;
  };

  for (const [name, type] of named) {
    if (type.type === 'ENUM') {declarations.push(protoEnumDeclaration(type, name, imports));}
    else if (type.type === 'STRUCT') {declarations.push(messageDeclaration(type, topName(name)));}
  }
  let rootType = root;
  if (root.type === 'NAMED_TYPE_REF' && named.has(root.ref ?? '')) {rootType = named.get(root.ref ?? '')!;}
  if (rootType.type === 'ENUM') {
    if (![...named.values()].includes(rootType)) {declarations.push(protoEnumDeclaration(rootType, rootType.name ?? subjectName(subject), imports));}
  } else if (rootType.type === 'STRUCT') {
    const name = rootType.name ?? subjectName(subject);
    if (!declarations.some((entry) => entry.startsWith(`message ${topName(name)} `))) {
      declarations.push(messageDeclaration(rootType, topName(name)));
    }
  } else if (!declarations.some((entry) => entry.startsWith(`message ${subjectName(subject)} `))) {
    declarations.push(messageDeclaration({ type: 'STRUCT', nullable: false,
      fields: [{ name: 'value', schema: rootType }] }, subjectName(subject)));
  }
  const localDeclarations = named.size > 0;
  const rootReference = root.type === 'NAMED_TYPE_REF' ? root.ref : undefined;
  const publicImport = rootReference && !localDeclarations ? externalPaths.get(rootReference) : undefined;
  if (publicImport) {
    return [`syntax = "proto3";`, ...(namespace ? [`package ${namespace};`] : []), `import public ${JSON.stringify(publicImport)};`].join('\n');
  }
  return [`syntax = "proto3";`, ...(namespace ? [`package ${namespace};`] : []),
    ...[...imports].sort().map((path) => `import ${JSON.stringify(path)};`), '', ...declarations].join('\n');
}

export function logicalDdlToNative(source: string, schemaType: SchemaType, subject: string,
  references: readonly ResolvedSchemaReference[] = []): string | undefined {
  let script: Script;
  try { script = new Parser(source).parse(); }
  catch (cause) {
    if (cause instanceof LogicalDdlSyntaxError) {return undefined;}
    throw cause;
  }
  const { root, named, namespace } = resolveScript(script, schemaType, subject);
  const hasUriReference = (type: LogicalType): boolean => type.refUri !== undefined ||
    (type.fields ?? []).some((field) => hasUriReference(field.schema)) ||
    (type.branches ?? []).some((field) => hasUriReference(field.schema)) ||
    (type.element ? hasUriReference(type.element) : false) ||
    (type.key ? hasUriReference(type.key) : false) || (type.value ? hasUriReference(type.value) : false);
  if (schemaType !== 'JSON' && ([root, ...named.values()].some(hasUriReference))) {
    throw invalidSchema(`USING TYPE ... FOR REF cannot be emitted as ${schemaType}; URI imports are supported only for JSON Schema`);
  }
  if (schemaType === 'AVRO') {
    if ([...named.values()].some((type) => type.params && Object.keys(type.params).length > 0)) {
      // Parameter metadata is carried on fields and types as Avro properties where supported.
    }
    return stringifySchemaJson(avroSchema(root, named, namespace));
  }
  if (schemaType === 'JSON') {return stringifySchemaJson(jsonSchema(root, named, references, namespace));}
  return protobufSchema(root, named, references, namespace, subject);
}

function protoTopName(name: string): string { return protoName(simpleName(name)); }

function protoJsonName(name: string): string {
  return name.replace(/_+([a-z]?)/gu, (_, next: string) => next.toUpperCase());
}

function protoParameterEntries(params: Readonly<Record<string, string>>): string {
  return Object.entries(params).map(([key, value]) =>
    `params: { key: ${JSON.stringify(key)} value: ${JSON.stringify(value)} }`).join(', ');
}

function protoEnumDeclaration(type: LogicalType, name: string, imports: Set<string>): string {
  const enumName = protoTopName(type.name ?? name);
  const symbols = type.symbols ?? [];
  const used = new Set<string>();
  const numbers = symbols.map((_, index) => {
    const raw = type.enumValues?.[index]?.params?.['protobuf.enum.number'];
    const number = raw === undefined ? index : Number(raw);
    if (!Number.isSafeInteger(number) || number < -2_147_483_648 || number > 2_147_483_647) {
      throw invalidSchema(`Invalid Protocol Buffers enum number '${raw}' for '${enumName}'`);
    }
    return number;
  });
  const hasAliases = new Set(numbers).size !== numbers.length;
  if (numbers.length > 0 && numbers[0] !== 0) {
    throw invalidSchema(`Protocol Buffers requires the first value of enum '${enumName}' to have number 0`);
  }
  const values = symbols.map((symbol, index) => {
    const sanitized = protoName(`${enumName}_${symbol}`);
    if (used.has(sanitized)) {throw invalidSchema(`Enum '${enumName}' has duplicate Protocol Buffers symbol '${symbol}'`);}
    used.add(sanitized);
    const metadata = type.enumValues?.[index];
    const params = Object.fromEntries(Object.entries(metadata?.params ?? {})
      .filter(([key]) => !key.startsWith('avro.') && !key.startsWith('protobuf.')));
    const parts = [
      ...(metadata?.comment !== undefined ? [`doc: ${JSON.stringify(metadata.comment)}`] : []),
      ...(Object.keys(params).length ? [protoParameterEntries(params)] : []),
    ];
    if (parts.length) {imports.add('confluent/meta.proto');}
    const options = parts.length ? ` [(confluent.enum_value_meta) = { ${parts.join(', ')} }]` : '';
    return `  ${sanitized} = ${numbers[index]}${options};`;
  });
  if (values.length === 0) {values.push(`  ${enumName.toUpperCase()}_UNSPECIFIED = 0;`);}
  const metadata: string[] = [];
  const params = Object.fromEntries(Object.entries(type.params ?? {})
    .filter(([key]) => !key.startsWith('avro.') && !key.startsWith('protobuf.')));
  if (type.comment) {metadata.push(`option (confluent.enum_meta) = { doc: ${JSON.stringify(type.comment)}${Object.keys(params).length
      ? `, ${protoParameterEntries(params)}` : ''} };`);}
  else if (Object.keys(params).length) {metadata.push(`option (confluent.enum_meta) = { ${protoParameterEntries(params)} };`);}
  if (type.tags?.length) {metadata.push(...type.tags.map((tag) => `option (confluent.enum_meta).tags = ${JSON.stringify(tag)};`));}
  if (metadata.length > 0) {imports.add('confluent/meta.proto');}
  if (hasAliases) {metadata.unshift('option allow_alias = true;');}
  return `enum ${enumName} {\n${[...metadata.map((line) => `  ${line}`), ...values].join('\n')}\n}`;
}

function protoFieldOptions(field: LogicalField, named: ReadonlyMap<string, LogicalType>, imports: Set<string>): string {
  const params = protoFieldParams(field, named);
  const tags = field.tags ?? [];
  const clauses: string[] = [];
  if (Object.keys(params).length || field.comment) {
    const parts: string[] = [];
    if (field.comment) {parts.push(`doc: ${JSON.stringify(field.comment)}`);}
    if (Object.keys(params).length) {parts.push(protoParameterEntries(params));}
    if (field.rules?.length) {parts.push(protoRuleEntries(field.rules));}
    clauses.push(`(confluent.field_meta) = { ${parts.join(', ')} }`);
    imports.add('confluent/meta.proto');
  }
  if (field.rules?.length && !clauses.some((clause) => clause.startsWith('(confluent.field_meta)'))) {
    clauses.push(`(confluent.field_meta) = { ${protoRuleEntries(field.rules)} }`);
    imports.add('confluent/meta.proto');
  }
  clauses.push(...tags.map((tag) => `(confluent.field_meta).tags = ${JSON.stringify(tag)}`));
  if (tags.length) {imports.add('confluent/meta.proto');}
  return clauses.length ? ` [${clauses.join(', ')}]` : '';
}

function protoRule(rule: LogicalRule): string {
  const values = [
    ...(rule.name ? [`name: ${JSON.stringify(rule.name)}`] : []),
    ...(rule.doc !== undefined ? [`doc: ${JSON.stringify(rule.doc)}`] : []),
    `expr: ${JSON.stringify(rule.expr)}`,
    `sql: ${JSON.stringify(rule.sql)}`,
  ];
  return `{ ${values.join(', ')} }`;
}

function protoRuleEntries(rules: readonly LogicalRule[]): string {
  return rules.map((rule) => `rules: ${protoRule(rule)}`).join(', ');
}

function protoFieldParams(field: LogicalField, named: ReadonlyMap<string, LogicalType>): Record<string, string> {
  const type = field.schema;
  const params: Record<string, string> = { ...type.params, ...field.params };
  delete params['protobuf.field.number'];
  if (type.type === 'TINYINT') {params['connect.type'] = 'int8';}
  if (type.type === 'SMALLINT') {params['connect.type'] = 'int16';}
  addProtoLengthAndTimeParams(type, params);
  if (type.type === 'MULTISET') {params['flink.type'] = 'multiset';}
  const isMessage = ['STRUCT', 'DATE', 'TIME', 'TIMESTAMP', 'TIMESTAMP_LTZ', 'DECIMAL', 'VARIANT'].includes(type.type) ||
    (type.type === 'NAMED_TYPE_REF' && named.get(type.ref ?? '')?.type === 'STRUCT');
  if (isMessage && !type.nullable) {params['flink.notNull'] = 'true';}
  if (field.hasDefault && field.defaultValue !== null && field.defaultValue !== undefined) {
    params['connect.default'] = typeof field.defaultValue === 'string'
      ? field.defaultValue : stringifySchemaJson(field.defaultValue);
  }
  return params;
}

function protoScalar(type: LogicalType, imports: Set<string>, known: ReadonlyMap<string, string>,
  external: ReadonlyMap<string, string>, externalPaths: ReadonlyMap<string, string>, nextName: () => string): string {
  switch (type.type) {
    case 'BOOLEAN': return 'bool';
    case 'TINYINT': case 'SMALLINT': case 'INT': return 'int32';
    case 'BIGINT': return 'int64';
    case 'FLOAT': return 'float';
    case 'DOUBLE': return 'double';
    case 'VARCHAR': case 'CHAR': return 'string';
    case 'BINARY': case 'VARBINARY': return 'bytes';
    case 'DATE': imports.add('google/type/date.proto'); return '.google.type.Date';
    case 'TIME': imports.add('google/type/timeofday.proto'); return '.google.type.TimeOfDay';
    case 'TIMESTAMP': case 'TIMESTAMP_LTZ': imports.add('google/protobuf/timestamp.proto'); return '.google.protobuf.Timestamp';
    case 'DECIMAL': imports.add('confluent/type/decimal.proto'); return '.confluent.type.Decimal';
    case 'VARIANT': imports.add('confluent/type/variant.proto'); return '.confluent.type.Variant';
    case 'ENUM': case 'STRUCT': return type.name !== undefined ? protoTopName(type.name) : nextName();
    case 'NAMED_TYPE_REF': return protoReferenceName(type, known, external, externalPaths, imports);
    default: return 'bytes';
  }
}

function protoReferenceName(type: LogicalType, known: ReadonlyMap<string, string>, external: ReadonlyMap<string, string>,
  externalPaths: ReadonlyMap<string, string>, imports: Set<string>): string {
  if (type.refUri) {throw invalidSchema('USING TYPE ... FOR REF is supported only for JSON Schema');}
  const ref = type.ref ?? '';
  if (known.has(ref)) {return known.get(ref)!;}
  if (external.has(ref)) { const path = externalPaths.get(ref); if (path) {imports.add(path);} return external.get(ref)!; }
  return protoTopName(ref);
}

function addProtoLengthAndTimeParams(type: LogicalType, params: Record<string, string>): void {
  if (type.type === 'VARCHAR' || type.type === 'CHAR') {
    const length = type.length ?? Number.MAX_SAFE_INTEGER;
    if (type.type === 'CHAR') {params['flink.minLength'] = String(length);}
    if (length < Number.MAX_SAFE_INTEGER) {params['flink.maxLength'] = String(length);}
  }
  if (type.type === 'BINARY' || type.type === 'VARBINARY') {
    const length = type.length ?? Number.MAX_SAFE_INTEGER;
    if (type.type === 'BINARY') {params['flink.minLength'] = String(length);}
    if (length < Number.MAX_SAFE_INTEGER) {params['flink.maxLength'] = String(length);}
  }
  if (type.type === 'TIME' && (type.precision ?? 9) !== 9) {params['flink.precision'] = String(type.precision ?? 0);}
  if (type.type === 'TIMESTAMP' || type.type === 'TIMESTAMP_LTZ') {
    if ((type.precision ?? 9) !== 9) {params['flink.precision'] = String(type.precision ?? 6);}
    if (type.type === 'TIMESTAMP') {params['flink.type'] = 'timestamp';}
  }
  if (type.type === 'DECIMAL') {
    params.precision = String(type.precision ?? 10);
    params.scale = String(type.scale ?? 0);
  }
}
