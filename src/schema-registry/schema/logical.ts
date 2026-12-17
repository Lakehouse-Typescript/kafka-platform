import type { ProvenanceField, SchemaType } from '../domain/types.js';
import { stringifySchemaJson } from './schema-json.js';

export type LogicalTypeName =
  | 'STRUCT' | 'ENUM' | 'UNION' | 'MAP' | 'ARRAY' | 'MULTISET'
  | 'BOOLEAN' | 'TINYINT' | 'SMALLINT' | 'INT' | 'BIGINT' | 'FLOAT' | 'DOUBLE'
  | 'DECIMAL' | 'VARCHAR' | 'CHAR' | 'BINARY' | 'VARBINARY'
  | 'DATE' | 'TIME' | 'TIMESTAMP' | 'TIMESTAMP_LTZ' | 'VARIANT' | 'NAMED_TYPE_REF';

export interface LogicalRule {
  name?: string;
  doc?: string;
  expr: string;
  sql: string;
}

export interface LogicalEnumValue {
  name: string;
  comment?: string;
  params?: Readonly<Record<string, string>>;
}

export function logicalRulesFromValue(value: unknown): LogicalRule[] {
  if (!Array.isArray(value)) {return [];}
  return value.flatMap((entry): LogicalRule[] => {
    if (typeof entry !== 'object' || entry === null || Array.isArray(entry)) {return [];}
    const rule = entry as Record<string, unknown>;
    if (typeof rule.expr !== 'string' || rule.expr.length === 0 ||
      typeof rule.sql !== 'string' || rule.sql.length === 0) {return [];}
    return [{
      ...(typeof rule.name === 'string' && rule.name.length > 0 ? { name: rule.name } : {}),
      ...(typeof rule.doc === 'string' && rule.doc.length > 0 ? { doc: rule.doc } : {}),
      expr: rule.expr,
      sql: rule.sql,
    }];
  });
}

export function logicalEnumValuesFromValue(value: unknown, symbols: readonly string[],
  sourceIndexes: readonly number[] = symbols.map((_, index) => index)): LogicalEnumValue[] | undefined {
  if (!Array.isArray(value)) {return undefined;}
  return symbols.map((name, index) => {
    const entry = value[sourceIndexes[index] ?? index];
    if (typeof entry !== 'object' || entry === null || Array.isArray(entry)) {return { name };}
    const metadata = entry as Record<string, unknown>;
    const rawParams = metadata.params;
    const params = typeof rawParams === 'object' && rawParams !== null && !Array.isArray(rawParams)
      ? Object.fromEntries(Object.entries(rawParams as Record<string, unknown>)
        .filter(([key]) => !key.startsWith('avro.') && !key.startsWith('protobuf.'))
        .map(([key, item]) => [key, String(item)]))
      : undefined;
    return {
      name,
      ...(typeof metadata.doc === 'string' ? { comment: metadata.doc } : {}),
      ...(params && Object.keys(params).length ? { params } : {}),
    };
  });
}

export interface LogicalField {
  name: string;
  schema: LogicalType;
  pid?: number;
  hasDefault?: boolean;
  defaultValue?: unknown;
  aliases?: readonly string[];
  fieldNumber?: number;
  comment?: string;
  tags?: readonly string[];
  params?: Readonly<Record<string, string>>;
  rules?: readonly LogicalRule[];
}

export interface LogicalType {
  type: LogicalTypeName;
  nullable?: boolean;
  name?: string;
  ref?: string;
  precision?: number;
  scale?: number;
  length?: number;
  fields?: readonly LogicalField[];
  branches?: readonly LogicalField[];
  element?: LogicalType;
  key?: LogicalType;
  value?: LogicalType;
  symbols?: readonly string[];
  enumValues?: readonly LogicalEnumValue[];
  comment?: string;
  tags?: readonly string[];
  params?: Readonly<Record<string, string>>;
  rules?: readonly LogicalRule[];
}

export interface LogicalSchema {
  root: LogicalType;
  namedTypes?: Readonly<Record<string, LogicalType>>;
  namespace?: string;
}

export const maxLogicalTypeDepth = 100;

export class LogicalSchemaTooDeepError extends Error {
  constructor() {
    super(`Schema nests types more than ${maxLogicalTypeDepth} deep with its named types inlined`);
    this.name = 'LogicalSchemaTooDeepError';
  }
}

export function assertLogicalSchemaDepth(schema: LogicalSchema): void {
  const namedTypes = schema.namedTypes ?? {};
  const measured = new Map<string, number>();
  const measure = (input: LogicalType, depth: number, active: Set<string>): number => {
    if (depth > maxLogicalTypeDepth) {throw new LogicalSchemaTooDeepError();}
    if (input.type === 'NAMED_TYPE_REF') {
      const name = input.ref ?? input.name ?? '';
      if (active.has(name)) {return 0;}
      const cached = measured.get(name);
      if (cached !== undefined) {
        if (depth + cached - 1 > maxLogicalTypeDepth) {throw new LogicalSchemaTooDeepError();}
        return depth + cached - 1;
      }
      const target = namedTypes[name];
      if (!target) {return 0;}
      const next = new Set(active).add(name);
      const targetDepth = measure(target, depth, next);
      measured.set(name, targetDepth - depth + 1);
      return targetDepth;
    }
    let children: LogicalType[] = [];
    if (input.type === 'STRUCT') {
      children = (input.fields ?? []).map((field) => field.schema);
    } else if (input.type === 'UNION') {
      children = (input.branches ?? []).map((branch) => branch.schema);
    } else if ((input.type === 'ARRAY' || input.type === 'MULTISET') && input.element) {
      children = [input.element];
    } else if (input.type === 'MAP') {
      children = [input.key, input.value].filter((value): value is LogicalType => value !== undefined);
    }
    let maxDepth = depth;
    for (const child of children) {maxDepth = Math.max(maxDepth, measure(child, depth + 1, active));}
    if (maxDepth > maxLogicalTypeDepth) {throw new LogicalSchemaTooDeepError();}
    return maxDepth;
  };
  measure(schema.root, 1, new Set());
}

function logicalIdentifier(value: string): string {
  return value.split('.').map((part) => '`' + part.replaceAll('`', '``') + '`').join('.');
}

function logicalString(value: string): string {
  return "'" + value.replaceAll("'", "''") + "'";
}

function logicalDefault(value: unknown): string {
  if (value === null) {return 'NULL';}
  if (typeof value === 'boolean' || typeof value === 'number' || typeof value === 'bigint') {return String(value);}
  if (value instanceof Uint8Array) {return "X'" + Buffer.from(value).toString('hex') + "'";}
  if (typeof value === 'string') {return logicalString(value);}
  return logicalString(stringifySchemaJson(value));
}

function logicalMetadata(value: { comment?: string; tags?: readonly string[]; params?: Readonly<Record<string, string>>; fieldNumber?: number }): string {
  const clauses: string[] = [];
  if (value.comment) {clauses.push('COMMENT ' + logicalString(value.comment));}
  if (value.tags?.length) {clauses.push('TAGS (' + value.tags.map(logicalString).join(', ') + ')');}
  const params = { ...value.params };
  if (value.fieldNumber !== undefined) {params['protobuf.field.number'] = String(value.fieldNumber);}
  const properties = Object.entries(params);
  if (properties.length) {clauses.push('WITH (' + properties.map(([key, entry]) =>
    logicalString(key) + ' = ' + logicalString(entry)).join(', ') + ')');}
  return clauses.length ? ' ' + clauses.join(' ') : '';
}

function logicalRuleDdl(rule: LogicalRule): string {
  return (rule.name ? 'CONSTRAINT ' + logicalIdentifier(rule.name) + ' ' : '') +
    'CHECK (' + rule.sql + ')' + (rule.doc !== undefined ? ' MESSAGE ' + logicalString(rule.doc) : '');
}

function localLogicalName(name: string, namespace?: string): string {
  return namespace && name.startsWith(namespace + '.') ? name.slice(namespace.length + 1) : name;
}

function logicalTypeDdl(schema: LogicalType, namespace?: string): string {
  const suffix = schema.nullable === false ? ' NOT NULL' : '';
  let value: string;
  const composite = logicalCompositeDdl(schema, namespace);
  if (composite !== undefined) {return composite + suffix;}
  switch (schema.type) {
    case 'DECIMAL':
      value = 'DECIMAL(' + (schema.precision ?? 38) + ', ' + (schema.scale ?? 0) + ')';
      break;
    case 'CHAR':
    case 'BINARY':
      value = schema.length === undefined || schema.length === Number.MAX_SAFE_INTEGER
        ? schema.type : schema.type + '(' + schema.length + ')';
      break;
    case 'VARCHAR':
      value = schema.length === undefined || schema.length === Number.MAX_SAFE_INTEGER
        ? 'STRING' : 'VARCHAR(' + schema.length + ')';
      break;
    case 'VARBINARY':
      value = schema.length === undefined || schema.length === Number.MAX_SAFE_INTEGER
        ? 'BYTES' : 'VARBINARY(' + schema.length + ')';
      break;
    case 'TIME':
    case 'TIMESTAMP':
    case 'TIMESTAMP_LTZ':
      value = schema.precision === undefined ? schema.type : schema.type + '(' + schema.precision + ')';
      break;
    case 'NAMED_TYPE_REF':
      value = logicalIdentifier(localLogicalName(schema.ref ?? schema.name ?? 'unknown', namespace));
      break;
    default:
      value = schema.type;
  }
  return value + suffix;
}

function logicalCompositeDdl(schema: LogicalType, namespace?: string): string | undefined {
  let value: string;
  switch (schema.type) {
    case 'STRUCT':
      value = 'STRUCT(' + [
        ...(schema.fields ?? []).map((field) =>
        logicalIdentifier(field.name) + ' ' + logicalTypeDdl(field.schema, namespace) +
        (field.hasDefault ? ' DEFAULT ' + logicalDefault(field.defaultValue) : '') +
        (field.rules ?? []).map(logicalRuleDdl).map((rule) => ' ' + rule).join('') + logicalMetadata(field)),
        ...(schema.rules ?? []).map(logicalRuleDdl),
      ].join(', ') + ')';
      break;
    case 'ENUM': {
      const values: readonly LogicalEnumValue[] = schema.enumValues ?? (schema.symbols ?? []).map((name) => ({ name }));
      value = 'ENUM(' + values.map((entry) =>
        logicalString(entry.name) + logicalMetadata({
          ...(entry.comment === undefined ? {} : { comment: entry.comment }),
          ...(entry.params === undefined ? {} : { params: entry.params }),
        })).join(', ') + ')';
      break;
    }
    case 'UNION':
      value = 'UNION(' + (schema.branches ?? []).map((branch) =>
        logicalIdentifier(branch.name) + ' ' + logicalTypeDdl(branch.schema, namespace) + logicalMetadata(branch)).join(', ') + ')';
      break;
    case 'MAP':
      value = 'MAP<' + (schema.key ? logicalTypeDdl(schema.key, namespace) : 'VARIANT') + ', ' +
        (schema.value ? logicalTypeDdl(schema.value, namespace) : 'VARIANT') + '>';
      break;
    case 'ARRAY':
      value = 'ARRAY<' + (schema.element ? logicalTypeDdl(schema.element, namespace) : 'VARIANT') + '>';
      break;
    case 'MULTISET':
      value = 'MULTISET<' + (schema.element ? logicalTypeDdl(schema.element, namespace) : 'VARIANT') + '>';
      break;
    default: return undefined;
  }
  return value;
}

export function logicalSchemaToDdl(schema: LogicalSchema, schemaType: SchemaType): string {
  assertLogicalSchemaDepth(schema);
  const namedTypes = schema.namedTypes ?? {};
  const statements: string[] = [];
  const root = schema.root;
  const rootName = root.name;
  const rootBodyIsDeclared = rootName !== undefined && namedTypes[rootName] !== undefined;
  if (schema.namespace) {statements.push('NAMESPACE ' + logicalIdentifier(schema.namespace));}
  if (rootName && !rootBodyIsDeclared && (root.type === 'STRUCT' || root.type === 'ENUM')) {
    const keyword = root.type === 'STRUCT' ? 'STRUCT' : 'ENUM';
    const body = logicalTypeDdl({ ...root, nullable: true }, schema.namespace);
    statements.push(keyword + ' ' + logicalIdentifier(localLogicalName(rootName, schema.namespace)) + ' ' + body.slice(keyword.length) + logicalMetadata(root));
  }
  for (const [name, body] of Object.entries(namedTypes)) {
    if (body.type === 'STRUCT' || body.type === 'ENUM') {
      statements.push(body.type + ' ' + logicalIdentifier(localLogicalName(name, schema.namespace)) + ' ' +
        logicalTypeDdl({ ...body, nullable: true }, schema.namespace).slice(body.type.length) + logicalMetadata(body));
    }
  }
  const multiMessageRoot = schemaType === 'PROTOBUF' && root.type === 'STRUCT' &&
    (root.fields?.length ?? 0) > 1 && root.fields!.every((field) => field.schema.type === 'NAMED_TYPE_REF');
  if (!multiMessageRoot) {
    const rootExpression = rootBodyIsDeclared && rootName
      ? logicalIdentifier(localLogicalName(rootName, schema.namespace))
      : logicalTypeDdl(root, schema.namespace);
    statements.push('TYPE ' + rootExpression);
  }
  return statements.map((statement) => statement + ';').join('\n');
}

export function logicalSchemaWithProvenance(schema: LogicalSchema, fields: readonly ProvenanceField[]): LogicalSchema {
  assertLogicalSchemaDepth(schema);
  const namedTypes: Record<string, LogicalType> = Object.fromEntries(Object.entries(schema.namedTypes ?? {})
    .map(([name, value]) => [name, cloneLogicalType(value)]));
  const root = cloneLogicalType(schema.root);
  const assign = (input: LogicalType, path: readonly number[], pid: number,
    index: number, active: Set<string>): void => {
    const current = isNamedRef(input) ? (() => {
      const name = input.ref ?? input.name ?? '';
      if (active.has(name)) {return input;}
      const target = namedTypes[name];
      if (!target) {return input;}
      active.add(name);
      return target;
    })() : input;
    if (index >= path.length) {return;}
    const childIndex = path[index]!;
    let members: readonly LogicalField[] | undefined;
    if (current.type === 'STRUCT') {
      members = current.fields;
    } else if (current.type === 'UNION') {
      members = current.branches;
    }
    if (members) {
      const member = members[childIndex];
      if (!member) {return;}
      if (index === path.length - 1) {member.pid = pid;}
      else {assign(member.schema, path, pid, index + 1, new Set(active));}
      return;
    }
    if ((current.type === 'ARRAY' || current.type === 'MULTISET') && childIndex === 0 && current.element) {
      assign(current.element, path, pid, index + 1, new Set(active));
    } else if (current.type === 'MAP') {
      let child: LogicalType | undefined;
      if (childIndex === 0) {child = current.key;}
      else if (childIndex === 1) {child = current.value;}
      if (child) {assign(child, path, pid, index + 1, new Set(active));}
    }
  };
  for (const field of fields) {assign(root, field.path, field.pid, 0, new Set());}
  return { root, namedTypes, ...(schema.namespace ? { namespace: schema.namespace } : {}) };
}

function cloneLogicalType(schema: LogicalType): LogicalType {
  return {
    ...schema,
    ...(schema.fields ? { fields: schema.fields.map((field) => ({ ...field, schema: cloneLogicalType(field.schema) })) } : {}),
    ...(schema.branches ? { branches: schema.branches.map((branch) => ({ ...branch, schema: cloneLogicalType(branch.schema) })) } : {}),
    ...(schema.element ? { element: cloneLogicalType(schema.element) } : {}),
    ...(schema.key ? { key: cloneLogicalType(schema.key) } : {}),
    ...(schema.value ? { value: cloneLogicalType(schema.value) } : {}),
  };
}

export type LogicalMode = 'FLINK' | 'ICEBERG_V2';

export interface LogicalFinding {
  rule: string;
  path: string;
  message: string;
  modes: readonly LogicalMode[];
}

interface Finding {
  rule: string;
  path: string;
  message: string;
  mode: LogicalMode;
}

const maxDecimalPrecision = 38;
const maxIcebergTimestampPrecision = 6;
const logicalCompatibilityRules = [
  'REQUIRED_FIELD_ADDED', 'FIELD_DELETED', 'ENUM_DELETED', 'FIELD_REORDERED', 'FIELD_RENAMED',
  'NULLABLE_TO_NON_NULLABLE', 'NON_NULLABLE_DEFAULT_REMOVED', 'MAP_KEY_TYPE_MISMATCH',
  'TYPE_MISMATCH', 'UNSUPPORTED_TYPE_CHANGE',
] as const;
const defaultLogicalCompatibilityRules: ReadonlySet<string> = new Set(logicalCompatibilityRules);

export function parseLogicalChecks(entries: readonly string[] = []): ReadonlySet<string> {
  const enabled = new Set(defaultLogicalCompatibilityRules);
  const seen = new Map<string, boolean>();
  for (const entry of entries) {
    const trimmed = entry.trim();
    if (!trimmed || (trimmed[0] !== '+' && trimmed[0] !== '-')) {
      throw new Error("Entry '" + entry + "' must start with '+' to enable a check or '-' to disable it");
    }
    const enable = trimmed[0] === '+';
    const name = trimmed.slice(1).trim().toUpperCase();
    if (!logicalCompatibilityRules.includes(name as (typeof logicalCompatibilityRules)[number])) {
      throw new Error("Unknown check '" + trimmed.slice(1) + "'; expected one of " + logicalCompatibilityRules.join(', '));
    }
    const previous = seen.get(name);
    if (previous !== undefined && previous !== enable) {
      throw new Error("Check '" + name + "' is both enabled and disabled");
    }
    seen.set(name, enable);
    if (enable) {enabled.add(name);}
    else {enabled.delete(name);}
  }
  return enabled;
}

function nullable(schema: LogicalType): boolean {
  return schema.nullable !== false;
}

function childPath(parent: string, child: string): string {
  return parent ? parent + '.' + child : child;
}

function describeType(schema: LogicalType): string {
  if (schema.type === 'NAMED_TYPE_REF') {return 'ref(' + (schema.ref ?? schema.name ?? 'unknown') + ')';}
  if (schema.type === 'DECIMAL') {return 'DECIMAL(' + schema.precision + ', ' + (schema.scale ?? 0) + ')';}
  if (schema.type === 'CHAR' || schema.type === 'VARCHAR' || schema.type === 'BINARY' || schema.type === 'VARBINARY') {
    return schema.type + '(' + schema.length + ')';
  }
  if (schema.type === 'TIME' || schema.type === 'TIMESTAMP' || schema.type === 'TIMESTAMP_LTZ') {
    return schema.type + '(' + schema.precision + ')';
  }
  return schema.type;
}

function fieldNameOf(path: string): string {
  let trimmed = path;
  if (trimmed.endsWith('{key}')) {trimmed = trimmed.slice(0, -5);}
  else if (trimmed.endsWith('[]') || trimmed.endsWith('{}')) {trimmed = trimmed.slice(0, -2);}
  const index = trimmed.lastIndexOf('.');
  return index < 0 ? trimmed : trimmed.slice(index + 1);
}

function describeChange(path: string, original: LogicalType, update: LogicalType): string {
  const field = fieldNameOf(path);
  const subject = field ? "field '" + field + "'" : 'the schema';
  return "The type of " + subject + " changed from '" + describeType(original) + "' to '" +
    describeType(update) + "'. ";
}

function isNamedRef(schema: LogicalType): boolean {
  return schema.type === 'NAMED_TYPE_REF';
}

function resolve(schema: LogicalType, namedTypes: Readonly<Record<string, LogicalType>>): LogicalType {
  let current = schema;
  const seen = new Set<string>();
  while (isNamedRef(current)) {
    const name = current.ref ?? current.name;
    if (name === undefined || seen.has(name)) {return current;}
    seen.add(name);
    const body = namedTypes[name];
    if (body === undefined) {return current;}
    current = body;
  }
  return current;
}

function logicalKind(schema: LogicalType, mode: LogicalMode): 'STRUCT' | 'LIST' | 'MAP' | 'MULTISET' | 'PRIMITIVE' {
  if (schema.type === 'STRUCT' || schema.type === 'UNION') {return 'STRUCT';}
  if (schema.type === 'ARRAY') {return 'LIST';}
  if (schema.type === 'MULTISET') {return mode === 'FLINK' ? 'MULTISET' : 'MAP';}
  if (schema.type === 'MAP') {return 'MAP';}
  return 'PRIMITIVE';
}

function fieldViews(schema: LogicalType): readonly LogicalField[] {
  if (schema.type === 'UNION') {
    return (schema.branches ?? []).map((branch) => ({ ...branch, schema: { ...branch.schema, nullable: true } }));
  }
  return schema.fields ?? [];
}

function effectiveNullable(field: LogicalField): boolean {
  return nullable(field.schema);
}

function nonNullDefault(field: LogicalField | undefined): boolean {
  return field?.hasDefault === true && field.defaultValue !== null;
}

function fieldPairing(
  original: readonly LogicalField[],
  update: readonly LogicalField[],
  schemaType?: SchemaType,
  byProvenanceId = false,
): readonly number[] {
  const partners = update.map(() => -1);
  const claimed = new Set<number>();
  const claim = (updateIndex: number, originalIndex: number): void => {
    if (partners[updateIndex] === -1 && !claimed.has(originalIndex)) {
      partners[updateIndex] = originalIndex;
      claimed.add(originalIndex);
    }
  };
  if (byProvenanceId) {
    const byPid = new Map<number, number>();
    original.forEach((field, index) => {
      if (field.pid !== undefined) {byPid.set(field.pid, index);}
    });
    update.forEach((field, index) => {
      if (field.pid === undefined) {return;}
      const originalIndex = byPid.get(field.pid);
      if (originalIndex !== undefined) {claim(index, originalIndex);}
    });
    return partners;
  }
  if (schemaType === 'PROTOBUF') {
    const byNumber = new Map<number, number>();
    original.forEach((field, index) => {
      if (field.fieldNumber !== undefined && !byNumber.has(field.fieldNumber)) {byNumber.set(field.fieldNumber, index);}
    });
    update.forEach((field, index) => {
      if (field.fieldNumber !== undefined) {
        const originalIndex = byNumber.get(field.fieldNumber);
        if (originalIndex !== undefined) {claim(index, originalIndex);}
      }
    });
    const branchNumbers = (field: LogicalField): Set<number> => new Set(
      field.schema.type === 'UNION' ? (field.schema.branches ?? []).flatMap((branch) =>
        branch.fieldNumber === undefined ? [] : [branch.fieldNumber]) : [],
    );
    update.forEach((field, index) => {
      if (partners[index] !== -1 || field.schema.type !== 'UNION') {return;}
      const numbers = branchNumbers(field);
      if (numbers.size === 0) {return;}
      const match = original.findIndex((candidate, candidateIndex) =>
        !claimed.has(candidateIndex) && candidate.schema.type === 'UNION' &&
        [...branchNumbers(candidate)].some((number) => numbers.has(number)));
      if (match >= 0) {claim(index, match);}
    });
  }
  if (schemaType === 'AVRO') {
    update.forEach((field, updateIndex) => {
      if (original.some((candidate) => candidate.name === field.name)) {return;}
      for (const alias of field.aliases ?? []) {
        const originalIndex = original.findIndex((candidate) => candidate.name === alias);
        if (originalIndex >= 0) {
          claim(updateIndex, originalIndex);
          break;
        }
      }
    });
  }
  update.forEach((field, index) => {
    if (partners[index] !== -1) {return;}
    const originalIndex = original.findIndex((candidate) => candidate.name === field.name);
    if (originalIndex < 0) {return;}
    if (schemaType === 'PROTOBUF' && field.fieldNumber !== undefined &&
      original[originalIndex]?.fieldNumber !== undefined) {return;}
    claim(index, originalIndex);
  });
  return partners;
}

type FlinkTypeRoot = LogicalTypeName | 'INTEGER';

const flinkImplicitSources: Readonly<Record<FlinkTypeRoot, ReadonlySet<FlinkTypeRoot>>> = {
  STRUCT: new Set(), ENUM: new Set(), UNION: new Set(), MAP: new Set(), ARRAY: new Set(), MULTISET: new Set(),
  BOOLEAN: new Set(['BOOLEAN']),
  TINYINT: new Set(['TINYINT']),
  SMALLINT: new Set(['TINYINT', 'SMALLINT']),
  INT: new Set(['TINYINT', 'SMALLINT', 'INT']),
  INTEGER: new Set(['TINYINT', 'SMALLINT', 'INTEGER']),
  BIGINT: new Set(['TINYINT', 'SMALLINT', 'INTEGER', 'BIGINT']),
  FLOAT: new Set(['TINYINT', 'SMALLINT', 'FLOAT']),
  DOUBLE: new Set(['TINYINT', 'SMALLINT', 'INTEGER', 'FLOAT', 'DOUBLE']),
  DECIMAL: new Set(['TINYINT', 'SMALLINT', 'INTEGER', 'BIGINT', 'DECIMAL']),
  VARCHAR: new Set(['CHAR', 'VARCHAR']),
  CHAR: new Set(['CHAR']),
  BINARY: new Set(['BINARY']),
  VARBINARY: new Set(['BINARY', 'VARBINARY']),
  DATE: new Set(['DATE']),
  TIME: new Set(['TIME']),
  TIMESTAMP: new Set(['TIMESTAMP']),
  TIMESTAMP_LTZ: new Set(['TIMESTAMP_LTZ']),
  VARIANT: new Set(['VARIANT']),
  NAMED_TYPE_REF: new Set(),
};

function flinkRoot(schema: LogicalType): FlinkTypeRoot {
  if (schema.type === 'ENUM') {return 'VARCHAR';}
  if (schema.type === 'INT') {return 'INTEGER';}
  return schema.type;
}

type FlinkParamKind = 'NONE' | 'FIXED_LENGTH' | 'VARIABLE_LENGTH' | 'PRECISION' | 'PRECISION_AND_SCALE';

function flinkParamKind(root: FlinkTypeRoot): FlinkParamKind {
  if (root === 'CHAR' || root === 'BINARY') {return 'FIXED_LENGTH';}
  if (root === 'VARCHAR' || root === 'VARBINARY') {return 'VARIABLE_LENGTH';}
  if (root === 'TIME' || root === 'TIMESTAMP' || root === 'TIMESTAMP_LTZ') {return 'PRECISION';}
  if (root === 'DECIMAL') {return 'PRECISION_AND_SCALE';}
  return 'NONE';
}

function flinkLength(schema: LogicalType): number {
  if (schema.type === 'ENUM') {return Number.MAX_SAFE_INTEGER;}
  const length = schema.length ?? Number.MAX_SAFE_INTEGER;
  if ((schema.type === 'VARCHAR' || schema.type === 'VARBINARY') && length <= 0) {return Number.MAX_SAFE_INTEGER;}
  return length;
}

function icebergClass(schema: LogicalType): string {
  switch (schema.type) {
    case 'TINYINT':
    case 'SMALLINT':
    case 'INT': return 'INT';
    case 'BIGINT': return 'LONG';
    case 'CHAR':
    case 'VARCHAR':
    case 'ENUM': return 'STRING';
    case 'BINARY': return 'FIXED';
    case 'VARBINARY': return 'BINARY';
    case 'TIMESTAMP': return (schema.precision ?? 0) > maxIcebergTimestampPrecision ? 'TIMESTAMP_NANO' : 'TIMESTAMP';
    case 'TIMESTAMP_LTZ': return (schema.precision ?? 0) > maxIcebergTimestampPrecision ? 'TIMESTAMPTZ_NANO' : 'TIMESTAMPTZ';
    default: return schema.type;
  }
}

function icebergPromotionAllowed(from: string, to: string): boolean {
  return (from === 'INT' && to === 'LONG') || (from === 'FLOAT' && to === 'DOUBLE');
}

function erasedKey(schema: LogicalType, namedTypes: Readonly<Record<string, LogicalType>>, seen = new Set<string>()): string {
  if (isNamedRef(schema)) {
    const name = schema.ref ?? schema.name ?? '';
    if (seen.has(name)) {return 'REF:' + name;}
    const body = namedTypes[name];
    if (!body) {return 'REF:' + name;}
    return erasedKey(body, namedTypes, new Set(seen).add(name));
  }
  const kind = logicalKind(schema, 'ICEBERG_V2');
  if (kind === 'STRUCT') {
    return 'STRUCT(' + fieldViews(schema).map((field) =>
      field.name + ':' + erasedKey(field.schema, namedTypes, seen)).join(',') + ')';
  }
  if (kind === 'LIST') {return 'LIST<' + (schema.element ? erasedKey(schema.element, namedTypes, seen) : '') + '>';}
  if (kind === 'MAP') {
    const key = schema.type === 'MULTISET' ? schema.element : schema.key;
    const value = schema.type === 'MULTISET' ? { type: 'INT' as const } : schema.value;
    return 'MAP<' + (key ? erasedKey(key, namedTypes, seen) : '') + ',' +
      (value ? erasedKey(value, namedTypes, seen) : '') + '>';
  }
  const typeClass = icebergClass(schema);
  if (typeClass === 'DECIMAL') {return 'DECIMAL:' + (schema.precision ?? '') + ':' + (schema.scale ?? 0);}
  if (typeClass === 'FIXED') {return 'FIXED:' + (schema.length ?? '');}
  return typeClass;
}

export function validateLogicalSchema(schema: LogicalSchema, modes: readonly LogicalMode[] = ['FLINK', 'ICEBERG_V2']): LogicalFinding[] {
  assertLogicalSchemaDepth(schema);
  const found: Finding[] = [];
  const namedTypes = schema.namedTypes ?? {};
  const add = (mode: LogicalMode, rule: string, path: string, message: string): void => {
    found.push({ mode, rule, path, message });
  };
  const walk = (input: LogicalType, path: string, mode: LogicalMode, active: Set<string>, walked: Set<string>): void => {
    if (isNamedRef(input)) {
      const name = input.ref ?? input.name ?? '';
      const target = namedTypes[name];
      if (!target) {
        add(mode, 'UNRESOLVED_TYPE_REF', path, "Schema uses type '" + name + "', but doesn't define it. Define the type or remove the reference.");
        return;
      }
      if (active.has(name)) {
        add(mode, 'CYCLIC_TYPE', path, "Type '" + name + "' refers to itself. Remove the self-reference.");
        return;
      }
      if (!walked.has(name)) {
        walked.add(name);
        walk(target, path, mode, new Set(active).add(name), walked);
      }
      return;
    }
    if (input.type === 'STRUCT' || input.type === 'UNION') {
      const fields = fieldViews(input);
      if (mode === 'ICEBERG_V2' && fields.length === 0) {
        const subject = path ? "'" + path + "'" : 'The schema';
        add(mode, 'EMPTY_STRUCT', path, subject + ' has no fields. Add at least one field or, for a union, at least one type.');
      }
      if (mode === 'ICEBERG_V2') {
        checkFieldNameCollisions(fields, path, mode, add);
      }
      for (const field of fields) {walk(field.schema, childPath(path, field.name), mode, active, walked);}
      return;
    }
    if (input.type === 'ARRAY' || input.type === 'MULTISET') {
      if (input.element) {walk(input.element, path + '[]', mode, active, walked);}
      return;
    }
    if (input.type === 'MAP') {
      if (input.key) {walk(input.key, path + '{key}', mode, active, walked);}
      if (input.value) {walk(input.value, path + '{}', mode, active, walked);}
      return;
    }
    validateLogicalScalar(input, path, mode, add);
  };
  for (const mode of modes) {
    const rootNames = schema.root.name ? new Set([schema.root.name]) : new Set<string>();
    walk(schema.root, '', mode, new Set(rootNames), new Set(rootNames));
  }
  const merged = new Map<string, { rule: string; path: string; message: string; modes: LogicalMode[] }>();
  for (const finding of found) {
    const key = finding.rule + '\0' + finding.path;
    let entry = merged.get(key);
    if (!entry) {
      entry = { rule: finding.rule, path: finding.path, message: finding.message, modes: [] };
      merged.set(key, entry);
    }
    if (!entry.modes.includes(finding.mode)) {entry.modes.push(finding.mode);}
  }
  return [...merged.values()];
}

function validateLogicalScalar(
  input: LogicalType, path: string, mode: LogicalMode,
  add: (mode: LogicalMode, rule: string, path: string, message: string) => void,
): void {
  if (input.type === 'DECIMAL') {
    if (input.precision === undefined || input.precision < 1 || input.precision > maxDecimalPrecision) {
      add(mode, 'PRECISION_OUT_OF_RANGE', path,
        "DECIMAL precision '" + input.precision + "' falls outside the supported range. Use a precision from 1 to 38.");
    }
    if (input.scale !== undefined && (input.scale < 0 || input.scale > (input.precision ?? 0))) {
      add(mode, 'SCALE_OUT_OF_RANGE', path,
        "DECIMAL scale '" + input.scale + "' falls outside the supported range. Use a scale from 0 to '" + input.precision + "'.");
    }
    return;
  }
  if (input.type === 'TIMESTAMP' || input.type === 'TIMESTAMP_LTZ') {
    if (mode === 'ICEBERG_V2' && (input.precision ?? 0) > maxIcebergTimestampPrecision) {
      add(mode, 'UNREPRESENTABLE_TYPE', path,
        input.type + '(' + input.precision + ") exceeds the supported precision. Use a precision of 6 or lower.");
    }
    return;
  }
  if (input.type === 'CHAR' || input.type === 'BINARY' || input.type === 'VARCHAR' || input.type === 'VARBINARY') {
    const zeroMeansUnbounded = input.type === 'VARCHAR' || input.type === 'VARBINARY';
    const min = zeroMeansUnbounded ? 0 : 1;
    if ((input.length ?? -1) < min) {
      add(mode, 'LENGTH_OUT_OF_RANGE', path,
        "'" + input.type + "' length '" + input.length + "' is too small. Use a length of at least '" + min + "'.");
    }
    return;
  }
  if (input.type === 'VARIANT' && mode === 'ICEBERG_V2') {
    add(mode, 'UNREPRESENTABLE_TYPE', path, "This version doesn't support VARIANT for Iceberg tables. Use a different type.");
  }
}

function checkFieldNameCollisions(
  fields: readonly LogicalField[], path: string, mode: LogicalMode,
  add: (mode: LogicalMode, rule: string, path: string, message: string) => void,
): void {
    const seen = new Map<string, string>();
    const reported = new Set<string>();
    for (const field of fields) {
      const key = field.name.toLocaleLowerCase('en-US');
      const first = seen.get(key);
      if (first !== undefined && !reported.has(key)) {
        reported.add(key);
        add(mode, 'FIELD_NAME_CASE_COLLISION', path,
          "Fields '" + first + "' and '" + field.name + "' differ only by letter case. Rename one of them.");
      }
      if (first === undefined) {seen.set(key, field.name);}
    }
}

export function compareLogicalSchemas(
  original: LogicalSchema,
  update: LogicalSchema,
  schemaType?: SchemaType,
  modes: readonly LogicalMode[] = ['FLINK', 'ICEBERG_V2'],
  pairByProvenanceId = false,
  enabledRules: ReadonlySet<string> = defaultLogicalCompatibilityRules,
): LogicalFinding[] {
  assertLogicalSchemaDepth(original);
  assertLogicalSchemaDepth(update);
  const findings: Finding[] = [];
  const originalNames = original.namedTypes ?? {};
  const updateNames = update.namedTypes ?? {};
  const add = (mode: LogicalMode, rule: string, path: string, message: string): void => {
    if (enabledRules.has(rule)) {findings.push({ mode, rule, path, message });}
  };
    const effectivelyOptional = (field: LogicalField, mode: LogicalMode, previous?: LogicalField): boolean => {
      if (effectiveNullable(field)) {return true;}
      if (mode === 'FLINK') {return previous === undefined && nonNullDefault(field);}
      const resolved = resolve(field.schema, updateNames);
      const kind = logicalKind(resolved, 'ICEBERG_V2');
      const isContainer = kind === 'LIST' || kind === 'MAP';
      return isContainer && field.hasDefault === true &&
        (previous === undefined || effectiveNullable(previous));
    };

  function checkFieldRename(oldField: LogicalField, field: LogicalField, fieldPath: string, mode: LogicalMode,
    beforeNames: Set<string>, afterNames: Set<string>): void {
    if (mode === 'ICEBERG_V2' && !pairByProvenanceId && schemaType && oldField.name !== field.name) {
      let guidance = "Keep '" + oldField.name + "', and add '" + field.name + "' as a new optional field.";
      const newNameIsNew = !beforeNames.has(field.name);
      const oldNameRemains = afterNames.has(oldField.name);
      if (!(newNameIsNew && !oldNameRemains) && schemaType === 'AVRO') {
        guidance = "Remove the alias '" + oldField.name + "' from '" + field.name + "'.";
      } else if (!(newNameIsNew && !oldNameRemains) && schemaType === 'PROTOBUF' &&
        oldField.fieldNumber !== undefined) {
        guidance = 'Give field number ' + oldField.fieldNumber + " back to '" + oldField.name + "'" +
          (newNameIsNew ? ", and give '" + field.name + "' a new field number." : '.');
      } else if (!(newNameIsNew && !oldNameRemains) && schemaType === 'PROTOBUF' &&
        oldField.schema.type === 'UNION' && field.schema.type === 'UNION') {
        const oldNumbers = new Set((oldField.schema.branches ?? []).flatMap((branch) =>
          branch.fieldNumber === undefined ? [] : [branch.fieldNumber]));
        const sharedMember = field.schema.branches?.find((branch) =>
          branch.fieldNumber !== undefined && oldNumbers.has(branch.fieldNumber))?.name;
        if (sharedMember) {guidance = "Name the oneof holding '" + sharedMember + "' '" + oldField.name + "' again.";}
      }
      add(mode, 'FIELD_RENAMED', fieldPath,
        "Field '" + oldField.name + "' was renamed to '" + field.name + "'. Renaming a field isn't supported. " + guidance);
    }
  }

  function compareFields(before: LogicalType, after: LogicalType, path: string, mode: LogicalMode, nextSeen: Set<string>): void {
    const beforeFields = fieldViews(before);
    const afterFields = fieldViews(after);
    const partners = fieldPairing(beforeFields, afterFields,
      pairByProvenanceId || mode === 'ICEBERG_V2' ? schemaType : undefined, pairByProvenanceId);
    const paired = new Set<number>();
    const beforeNames = new Set(beforeFields.map((field) => field.name));
    const afterNames = new Set(afterFields.map((field) => field.name));
    let lastOriginalIndex = -1;
    let lastFieldName: string | undefined;
    for (let afterIndex = 0; afterIndex < afterFields.length; afterIndex += 1) {
      const field = afterFields[afterIndex]!;
      const fieldPath = childPath(path, field.name);
      const beforeIndex = partners[afterIndex]!;
      const oldField = beforeIndex < 0 ? undefined : beforeFields[beforeIndex];
      if (oldField) {checkFieldRename(oldField, field, fieldPath, mode, beforeNames, afterNames);}
      if (!oldField) {
        if (!effectivelyOptional(field, mode)) {
          add(mode, 'REQUIRED_FIELD_ADDED', fieldPath,
            "This schema adds '" + field.name + "' as a required field. Add it as an optional field by setting its default value to null.");
        }
        continue;
      }
      paired.add(beforeIndex);
      if (mode === 'ICEBERG_V2' && beforeIndex < lastOriginalIndex) {
        add(mode, 'FIELD_REORDERED', fieldPath,
          "The order of fields '" + lastFieldName + "' and '" + field.name + "' changed. Restore the original order.");
      }
      if (mode === 'ICEBERG_V2') {
        lastOriginalIndex = beforeIndex;
        lastFieldName = field.name;
      }
      if (effectiveNullable(oldField) && !effectivelyOptional(field, mode, oldField)) {
        add(mode, 'NULLABLE_TO_NON_NULLABLE', fieldPath,
          "Field '" + field.name + "' changed to NOT NULL, but existing data may contain null values. Keep the field nullable.");
      }
      if (mode === 'FLINK' && !effectiveNullable(field) && nonNullDefault(oldField) && !nonNullDefault(field)) {
        add(mode, 'NON_NULLABLE_DEFAULT_REMOVED', fieldPath,
          "Field '" + field.name + "' lost its default while NOT NULL. Keep the default or make the field nullable.");
      }
      compare(oldField.schema, field.schema, fieldPath, mode, nextSeen);
    }
    if (mode === 'ICEBERG_V2') {
      for (let index = 0; index < beforeFields.length; index += 1) {
        if (!paired.has(index)) {
          const oldField = beforeFields[index]!;
          add(mode, 'FIELD_DELETED', childPath(path, oldField.name),
            "Schema no longer includes field '" + oldField.name + "'. Restore the field.");
        }
      }
    }
    return;
  }

  function compareCollection(before: LogicalType, after: LogicalType, path: string, mode: LogicalMode,
    nextSeen: Set<string>, beforeKind: string): void {
  if (beforeKind === 'LIST') {
    if (before.element && after.element) {compare(before.element, after.element, path + '[]', mode, nextSeen,
      mode === 'FLINK');}
    return;
  }
  if (beforeKind === 'MULTISET') {
    if (before.element && after.element) {compare(before.element, after.element, path + '[]', mode, nextSeen, true);}
    return;
  }
  if (beforeKind === 'MAP') {
    const beforeKey = before.type === 'MULTISET' ? before.element : before.key;
    const afterKey = after.type === 'MULTISET' ? after.element : after.key;
    const beforeValue = before.type === 'MULTISET' ? { type: 'INT' as const, nullable: false } : before.value;
    const afterValue = after.type === 'MULTISET' ? { type: 'INT' as const, nullable: false } : after.value;
    if (mode === 'FLINK') {
      if (beforeKey && afterKey) {compare(beforeKey, afterKey, path + '{key}', mode, nextSeen, true);}
      if (beforeValue && afterValue) {compare(beforeValue, afterValue, path + '{}', mode, nextSeen, true);}
      return;
    }
    if (beforeKey && afterKey && erasedKey(beforeKey, originalNames) !== erasedKey(afterKey, updateNames)) {
      add(mode, 'MAP_KEY_TYPE_MISMATCH', path,
        "The key type of map '" + fieldNameOf(path) + "' changed from '" + describeType(beforeKey) +
        "' to '" + describeType(afterKey) + "'. Keep '" + describeType(beforeKey) + "'.");
    }
    if (beforeValue && afterValue) {compare(beforeValue, afterValue, path + '{}', mode, nextSeen);}
    return;
  }
  }

  const compare = (beforeInput: LogicalType, afterInput: LogicalType, path: string,
    mode: LogicalMode, seen: Set<string>, checkChildNullability = false): void => {
    if (checkChildNullability && mode === 'FLINK' && nullable(beforeInput) && !nullable(afterInput)) {
      add(mode, 'NULLABLE_TO_NON_NULLABLE', path,
        "Items in '" + fieldNameOf(path) + "' changed to NOT NULL, but existing data may " +
        'contain null values. Keep the items nullable.');
    }
    const before = resolve(beforeInput, originalNames);
    const after = resolve(afterInput, updateNames);
    if (isNamedRef(before) || isNamedRef(after)) {
      if (!isNamedRef(before) || !isNamedRef(after) || (before.ref ?? before.name) !== (after.ref ?? after.name)) {
        add(mode, 'TYPE_MISMATCH', path,
          describeChange(path, before, after) + "Keep the type as '" + describeType(before) + "'.");
      }
      return;
    }
    const pairKey = before.name + '\0' + after.name;
    if (before.name && after.name && seen.has(pairKey)) {return;}
    const nextSeen = before.name && after.name ? new Set(seen).add(pairKey) : seen;
    const beforeKind = logicalKind(before, mode);
    const afterKind = logicalKind(after, mode);
    if (beforeKind !== afterKind) {
      add(mode, 'TYPE_MISMATCH', path,
        describeChange(path, before, after) + "Keep the type as '" + describeType(before) + "'.");
      return;
    }
    if (beforeKind === 'STRUCT') {
      compareFields(before, after, path, mode, nextSeen);
      return;
    }
    if (beforeKind === 'LIST' || beforeKind === 'MULTISET' || beforeKind === 'MAP') {
      compareCollection(before, after, path, mode, nextSeen, beforeKind);
      return;
    }
    comparePrimitives(before, after, path, mode, add);
  };
  for (const mode of modes) {compare(original.root, update.root, '', mode, new Set());}
  const merged = new Map<string, { rule: string; path: string; message: string; modes: LogicalMode[] }>();
  for (const finding of findings) {
    const key = finding.rule + '\0' + finding.path;
    let entry = merged.get(key);
    if (!entry) {
      entry = { rule: finding.rule, path: finding.path, message: finding.message, modes: [] };
      merged.set(key, entry);
    }
    if (!entry.modes.includes(finding.mode)) {entry.modes.push(finding.mode);}
  }
  return [...merged.values()];
}

function comparePrimitives(
  original: LogicalType,
  update: LogicalType,
  path: string,
  mode: LogicalMode,
  add: (mode: LogicalMode, rule: string, path: string, message: string) => void,
): void {
  if (mode === 'FLINK') {
    compareFlinkPrimitives(original, update, path, mode, add);
    return;
  }

  const from = icebergClass(original);
  const to = icebergClass(update);
  if (from === to) {
    if (from === 'DECIMAL' &&
      ((update.scale ?? 0) !== (original.scale ?? 0) ||
        (update.precision ?? 0) < (original.precision ?? 0))) {
      add(mode, 'UNSUPPORTED_TYPE_CHANGE', path,
        describeChange(path, original, update) + 'Keep the same scale and use the same or greater precision.');
      return;
    }
    if (from === 'FIXED' && update.length !== original.length) {
      add(mode, 'UNSUPPORTED_TYPE_CHANGE', path,
        describeChange(path, original, update) + 'Keep the original length.');
      return;
    }
    if (from === 'STRING' && original.type === 'ENUM' && update.type === 'ENUM') {
      const updateSymbols = new Set(update.symbols ?? []);
      const removed = (original.symbols ?? []).filter((symbol) => !updateSymbols.has(symbol));
      if (removed.length > 0) {
        add(mode, 'ENUM_DELETED', path,
          "Schema no longer includes enum symbols '" + removed.join(',') + "', which existing records may use. Keep all existing symbols.");
      }
    }
    return;
  }
  if (!icebergPromotionAllowed(from, to)) {
    add(mode, 'UNSUPPORTED_TYPE_CHANGE', path,
      describeChange(path, original, update) + "'" + describeType(update) + "' can't hold all values of '" +
      describeType(original) + "'. Keep the original type.");
  }
}

function compareFlinkPrimitives(
  original: LogicalType, update: LogicalType, path: string, mode: LogicalMode,
  add: (mode: LogicalMode, rule: string, path: string, message: string) => void,
): void {
  const from = flinkRoot(original);
  const to = flinkRoot(update);
  if (!flinkImplicitSources[to].has(from)) {
    add(mode, 'UNSUPPORTED_TYPE_CHANGE', path,
      describeChange(path, original, update) + 'Keep the original type.');
    return;
  }
  const fromParams = flinkParamKind(from);
  const toParams = flinkParamKind(to);
  const reject = (reason: string): void => {
    add(mode, 'UNSUPPORTED_TYPE_CHANGE', path, describeChange(path, original, update) + reason);
  };
  if (fromParams === 'FIXED_LENGTH' && toParams === 'VARIABLE_LENGTH') {
    if (flinkLength(update) < flinkLength(original)) {reject('Increase the length or keep the original length.');}
    return;
  }
  if (fromParams === toParams) {
    if (fromParams === 'FIXED_LENGTH' && flinkLength(update) !== flinkLength(original)) {
      reject('Keep the original length.');
    } else if (fromParams === 'VARIABLE_LENGTH' && flinkLength(update) < flinkLength(original)) {
      reject('Increase the length or keep the original length.');
    } else if (fromParams === 'PRECISION' && update.precision !== original.precision) {
      reject('Keep the original time precision.');
    } else if (fromParams === 'PRECISION_AND_SCALE' &&
      ((update.scale ?? 0) !== (original.scale ?? 0) ||
        (update.precision ?? 0) < (original.precision ?? 0))) {
      reject('Keep the same scale and use the same or greater precision.');
    }
    return;
  }
  if (toParams === 'PRECISION_AND_SCALE') {
    const requiredDigits: Partial<Record<FlinkTypeRoot, number>> = {
      TINYINT: 3, SMALLINT: 5, INTEGER: 10, BIGINT: 19,
    };
    const digits = requiredDigits[from] ?? 0;
    if (digits > 0 && (update.precision ?? 0) - (update.scale ?? 0) < digits) {
      reject("'" + describeType(update) + "' can't hold all values of '" + describeType(original) +
        "'. Keep the original type.");
    }
  }
  return;
}
