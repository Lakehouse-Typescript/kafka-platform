import { compileProtoFiles, includeWellKnownImports, parseProto } from 'buffers-protocol/compiler';
import type {
  ProtoDeclaration,
  ProtoEnum,
  ProtoField,
  ProtoFile,
  ProtoMessage,
  ProtoOption,
  ProtoService,
} from 'buffers-protocol';
import { invalidSchema, SchemaRegistryError } from '../domain/errors.js';
import type { CompatibilityResult, SchemaEntity, SchemaTags, SchemaType } from '../domain/types.js';
import type { ParsedSchema, ResolvedSchemaReference, SchemaLocation, SchemaProvider } from './provider.js';
import { serializeProtobufDescriptor } from './protobuf-descriptor.js';
import { entityKey, normalizedEntityPath, tagsForEntity, toSchemaTags, validateSchemaTags } from './tag-utils.js';
import { assertLogicalSchemaDepth, logicalSchemaToDdl } from './logical.js';
import type { LogicalField, LogicalSchema, LogicalType } from './logical.js';

interface ParsedProto {
  file: ReturnType<typeof parseProto>;
  files: readonly ProtoFile[];
  canonical: string;
  messages: Map<string, ProtoMessage>;
  enums: Map<string, ProtoEnum>;
}

function collectDeclarations(
  declarations: readonly ProtoDeclaration[],
  namespace: string,
  messages: Map<string, ProtoMessage>,
  enums: Map<string, ProtoEnum>,
): void {
  for (const declaration of declarations) {
    if (declaration.kind === 'message') {
      const name = namespace ? `${namespace}.${declaration.name}` : declaration.name;
      messages.set(name, declaration);
      collectDeclarations([...declaration.messages, ...declaration.enums], name, messages, enums);
    } else if (declaration.kind === 'enum') {
      const name = namespace ? `${namespace}.${declaration.name}` : declaration.name;
      enums.set(name, declaration);
    }
  }
}

const logicalProtoSources = new Map<string, string>([
  ['google/type/date.proto', 'syntax = "proto3"; package google.type; message Date { int32 year = 1; int32 month = 2; int32 day = 3; }'],
  ['google/type/timeofday.proto', 'syntax = "proto3"; package google.type; message TimeOfDay { int32 hours = 1; int32 minutes = 2; int32 seconds = 3; int32 nanos = 4; }'],
  ['confluent/type/decimal.proto', 'syntax = "proto3"; package confluent.type; message Decimal { bytes value = 1; uint32 precision = 2; int32 scale = 3; }'],
  ['confluent/type/variant.proto', 'syntax = "proto3"; package confluent.type; message Variant { bytes metadata = 1; bytes value = 2; }'],
  ['confluent/meta.proto', 'syntax = "proto2"; package confluent; import "google/protobuf/descriptor.proto"; message Meta { optional string doc = 1; map<string, string> params = 2; repeated string tags = 3; repeated Rule rules = 4; } message Rule { optional string name = 1; optional string doc = 2; optional string expr = 3; optional string sql = 4; } extend google.protobuf.FileOptions { optional Meta file_meta = 1088; } extend google.protobuf.MessageOptions { optional Meta message_meta = 1088; } extend google.protobuf.FieldOptions { optional Meta field_meta = 1088; } extend google.protobuf.EnumOptions { optional Meta enum_meta = 1088; } extend google.protobuf.EnumValueOptions { optional Meta enum_value_meta = 1088; }'],
]);

function includeLogicalProtoImports(files: readonly ProtoFile[]): ProtoFile[] {
  const result = [...files];
  const included = new Set(files.map((file) => file.sourceName.replaceAll('\\', '/')));
  const pending = [...files];
  while (pending.length > 0) {
    const file = pending.pop()!;
    for (const entry of file.imports) {
      const path = entry.path.replaceAll('\\', '/');
      const source = logicalProtoSources.get(path);
      if (!source || included.has(path)) {continue;}
      const imported = parseProto(source, path);
      included.add(path); result.push(imported); pending.push(imported);
    }
  }
  return result;
}

function protoRecord(value: unknown): Record<string, unknown> {
  if (typeof value !== 'object' || value === null || Array.isArray(value)) {return {};}
  const record = value as Record<string, unknown>;
  if (!Array.isArray(record.entries)) {return record;}
  return Object.fromEntries((record.entries as Array<{ name: string; value: unknown }>)
    .map((entry) => [entry.name, entry.value]));
}

function protoOptionValues(value: unknown, name: string): unknown[] {
  if (typeof value !== 'object' || value === null || Array.isArray(value)) {return [];}
  const record = value as Record<string, unknown>;
  if (Array.isArray(record.entries)) {
    return (record.entries as Array<{ name: string; value: unknown }>)
      .filter((entry) => entry.name === name)
      .flatMap((entry) => Array.isArray(entry.value) ? entry.value : [entry.value]);
  }
  const entry = record[name];
  if (entry === undefined) {return [];}
  return Array.isArray(entry) ? entry : [entry];
}

function protoParameters(value: unknown): Record<string, unknown> {
  return Object.fromEntries(protoOptionValues(value, 'params').flatMap((entry) => {
    const parameter = protoRecord(entry);
    const key = protoText(parameter.key);
    return key === undefined ? Object.entries(parameter) : [[key, parameter.value ?? '']];
  }));
}

function protoMetadata(options: readonly ProtoOption[], kind: 'field' | 'message' | 'enum' | 'enum_value'): Pick<LogicalType, 'comment' | 'tags' | 'params' | 'rules'> {
  const suffix = `${kind}_meta`;
  const option = options.find((entry) => entry.name.replace(/[().]/g, '').toLowerCase().endsWith(suffix));
  const metadata = protoRecord(option?.value);
  const params = protoParameters(option?.value);
  const rules = protoOptionValues(option?.value, 'rules').flatMap((entry) => {
    const rule = protoRecord(entry);
    const expr = protoText(rule.expr);
    const sql = protoText(rule.sql);
    if (!expr || !sql) {return [];}
    const name = protoText(rule.name);
    const doc = protoText(rule.doc);
    return [{ ...(name ? { name } : {}), ...(doc ? { doc } : {}), expr, sql }];
  });
  const tagOption = `(confluent.${kind}_meta).tags`;
  const tags = [
    ...protoOptionValues(option?.value, 'tags').flatMap((entry) => typeof entry === 'string' ? [entry] : []),
    ...options.filter((entry) => entry.name === tagOption && typeof entry.value === 'string')
      .map((entry) => entry.value as string),
  ];
  return {
    ...(typeof metadata.doc === 'string' ? { comment: metadata.doc } : {}),
    ...(tags.length ? { tags } : {}),
    ...(Object.keys(params).length ? { params: Object.fromEntries(Object.entries(params).map(([key, value]) => [key, String(value)])) } : {}),
    ...(rules.length ? { rules } : {}),
  };
}

function protoFieldParams(field: ProtoField): Record<string, unknown> {
  const option = field.options.find((entry) => entry.name.replace(/[().]/g, '').toLowerCase().endsWith('field_meta'));
  return protoParameters(option?.value);
}

function protoNumber(value: unknown): number | undefined {
  if (typeof value === 'number' && Number.isFinite(value)) {return value;}
  if (typeof value === 'string' && value.trim() !== '' && Number.isFinite(Number(value))) {return Number(value);}
  return undefined;
}

function protoText(value: unknown): string | undefined {
  if (typeof value === 'string') {return value;}
  if (typeof value === 'object' && value !== null && 'identifier' in value &&
    typeof (value as { identifier?: unknown }).identifier === 'string') {
    return (value as { identifier: string }).identifier;
  }
  return undefined;
}

function protoScalarNode(type: string, params: Record<string, unknown>, nullable: boolean): LogicalType {
    if (type === 'double') {return { type: 'DOUBLE', nullable };}
    if (type === 'float') {return { type: 'FLOAT', nullable };}
    if (type === 'bool') {return { type: 'BOOLEAN', nullable };}
    if (type === 'int32' || type === 'sint32' || type === 'sfixed32') {
      const connectType = params['connect.type'];
      let logicalType: LogicalType['type'] = 'INT';
      if (connectType === 'int8') {
        logicalType = 'TINYINT';
      } else if (connectType === 'int16') {
        logicalType = 'SMALLINT';
      }
      return { type: logicalType, nullable };
    }
    if (['uint32', 'fixed32', 'int64', 'uint64', 'sint64', 'fixed64', 'sfixed64'].includes(type)) {
      return { type: 'BIGINT', nullable };
    }
    if (type === 'string') {
      const minimum = protoNumber(params['flink.minLength']);
      const maximum = protoNumber(params['flink.maxLength']);
      if (minimum !== undefined && minimum === maximum) {return { type: 'CHAR', nullable, length: maximum };}
      return { type: 'VARCHAR', nullable, length: maximum ?? Number.MAX_SAFE_INTEGER };
    }
    if (type === 'bytes') {
      const minimum = protoNumber(params['flink.minLength']);
      const maximum = protoNumber(params['flink.maxLength']);
      if (minimum !== undefined && minimum === maximum) {return { type: 'BINARY', nullable, length: maximum };}
      return { type: 'VARBINARY', nullable, length: maximum ?? Number.MAX_SAFE_INTEGER };
    }
    return { type: 'VARIANT', nullable };
}

function collectProtoReferences(references: readonly ResolvedSchemaReference[], messages: Map<string, ProtoMessage>,
  enums: Map<string, ProtoEnum>, visited = new Set<string>()): void {
  for (const reference of references) {
    const key = reference.subject + '\0' + reference.version;
    if (visited.has(key)) {continue;}
    visited.add(key);
    collectProtoReferences(reference.references, messages, enums, visited);
    if (reference.schemaType !== 'PROTOBUF') {continue;}
    try {
      const file = parseProto(reference.schema, reference.name);
      const refMessages = new Map<string, ProtoMessage>();
      const refEnums = new Map<string, ProtoEnum>();
      collectDeclarations(file.declarations, file.packageName ?? '', refMessages, refEnums);
      for (const [name, value] of refMessages) {
        if (!messages.has(name)) {messages.set(name, value);}
      }
      for (const [name, value] of refEnums) {
        if (!enums.has(name)) {
          enums.set(name, value);
        }
      }
    } catch {
      continue;
    }
  }
}

function protobufLogicalSchema(schema: ParsedSchema): LogicalSchema {
  const parsed = schema.value as ParsedProto;
  const messages = new Map(parsed.messages);
  const enums = new Map(parsed.enums);
  collectProtoReferences(schema.resolvedReferences ?? [], messages, enums);
  const allNames = new Set([...messages.keys(), ...enums.keys()]);
  const qualify = (name: string, scope: string): string => resolvedTypeName(name, scope, allNames).replace(/^\./, '');
  const enumNode = (enumeration: ProtoEnum, fullName: string): LogicalType => {
    const symbols = enumeration.values.map((value) => value.name);
    const recordNumbers = enumeration.values.some((value, index) => value.number !== index);
    const enumValues = enumeration.values.map((value) => {
      const metadata = protoMetadata(value.options, 'enum_value');
      const params = Object.fromEntries(Object.entries(metadata.params ?? {})
        .filter(([key]) => !key.startsWith('avro.') && !key.startsWith('protobuf.')));
      if (recordNumbers) {params['protobuf.enum.number'] = String(value.number);}
      return { name: value.name, ...(metadata.comment !== undefined ? { comment: metadata.comment } : {}), params };
    });
    return {
      type: 'ENUM', nullable: false, name: fullName, symbols, enumValues,
      ...protoMetadata(enumeration.options, 'enum'),
    };
  };
  const fieldNode = (field: ProtoField, scope: string, isNullable = false): LogicalType => {
    const params = protoFieldParams(field);
    const fullName = qualify(field.type, scope);
    if (params['flink.wrapped'] === 'true') {
      const wrappedType = wrappedFieldNode(fullName, params);
      if (wrappedType) {return wrappedType;}
    }
    const wrapped = fullName.startsWith('google.protobuf.') ? fullName.slice('google.protobuf.'.length) : '';
    const wrapperType = protoWrapperType(wrapped);
    if (wrapperType) {return wrapperType;}
    if (fullName === 'google.type.Date') {return { type: 'DATE', nullable: isNullable };}
    if (fullName === 'google.type.TimeOfDay') {return { type: 'TIME', nullable: isNullable, precision: protoNumber(params['flink.precision']) ?? 9 };}
    if (fullName === 'google.protobuf.Timestamp') {return {
      type: params['flink.type'] === 'timestamp' ? 'TIMESTAMP' : 'TIMESTAMP_LTZ',
      nullable: isNullable,
      precision: protoNumber(params['flink.precision']) ?? 9,
    };}
    if (fullName === 'confluent.type.Variant') {return { type: 'VARIANT', nullable: isNullable };}
    if (fullName === 'confluent.type.Decimal') {return {
      type: 'DECIMAL', nullable: isNullable,
      precision: protoNumber(params.precision) ?? 38,
      scale: protoNumber(params.scale) ?? 18,
    };}
    const enumeration = enums.get(fullName);
    if (enumeration) {return { type: 'NAMED_TYPE_REF', nullable: isNullable, ref: fullName };}
    if (!protobufScalarTypes.has(field.type)) {return { type: 'NAMED_TYPE_REF', nullable: isNullable, ref: fullName };}
    return protoScalarNode(field.type, params, isNullable);
  };
  function wrappedFieldNode(fullName: string, params: Record<string, unknown>): LogicalType | undefined {
    const wrapper = messages.get(fullName);
    if (wrapper) {
      const payload = wrapper.fields.find((candidate) => candidate.name === 'value');
      if (payload?.mapKeyType) {
        const key = protoScalarNode(payload.mapKeyType, {}, false);
        const value = fieldNode(payload, fullName, false);
        return params['flink.type'] === 'multiset'
          ? { type: 'MULTISET', nullable: true, element: key }
          : { type: 'MAP', nullable: true, key, value };
      }
      if (payload?.label === 'repeated') {
        return { type: 'ARRAY', nullable: true, element: fieldNode(payload, fullName, false) };
      }
      const oneof = wrapper.oneofs.find((entry) => entry.name === 'value' && !entry.synthetic);
      if (oneof) {
        return { type: 'UNION', nullable: true,
          branches: oneof.fields.map((member): LogicalField => ({
            name: member.name, fieldNumber: member.number, schema: fieldNode(member, fullName, true),
            ...protoMetadata(member.options, 'field'),
          })) };
      }
      if (payload) {return { ...fieldNode(payload, fullName, false), nullable: true };}
    }
    return undefined;
  }
  const messageNode = (message: ProtoMessage, fullName: string, active: Set<string>): LogicalType => {
    if (active.has(fullName)) {return { type: 'NAMED_TYPE_REF', nullable: false, ref: fullName };}
    const realOneofs = new Map(message.oneofs.filter((oneof) => !oneof.synthetic).map((oneof) => [oneof.name, oneof]));
    const emitted = new Set<string>();
    const fields: LogicalField[] = [];
    for (const field of message.fields) {
      const oneof = field.oneof ? realOneofs.get(field.oneof) : undefined;
      if (oneof) {
        if (emitted.has(oneof.name)) {continue;}
        emitted.add(oneof.name);
        fields.push({
          name: oneof.name,
          schema: {
            type: 'UNION', nullable: true,
            branches: oneof.fields.map((member): LogicalField => ({
              name: member.name,
              fieldNumber: member.number,
              schema: fieldNode(member, fullName, true),
              ...protoMetadata(member.options, 'field'),
            })),
          },
        });
        continue;
      }
      const typeName = qualify(field.type, fullName);
      const typeMessage = messages.has(typeName);
      const explicitlyOptional = field.label === 'optional' && field.labelSpecified;
      const params = protoFieldParams(field);
      const nullableType = params['flink.notNull'] === 'true' ? false : typeMessage;
      const fieldNullable = explicitlyOptional || nullableType;
      let fieldSchema: LogicalType;
      let defaultValue: unknown;
      let hasDefault = false;
      if (field.mapKeyType) {
        const key = protoScalarNode(field.mapKeyType, {}, false);
        const value = fieldNode(field, fullName, false);
        fieldSchema = params['flink.type'] === 'multiset'
          ? { type: 'MULTISET', nullable: false, element: key }
          : { type: 'MAP', nullable: false, key, value };
        defaultValue = {};
        hasDefault = true;
      } else if (field.label === 'repeated') {
        fieldSchema = { type: 'ARRAY', nullable: false, element: fieldNode(field, fullName, false) };
        defaultValue = [];
        hasDefault = true;
      } else {
        fieldSchema = fieldNode(field, fullName, fieldNullable);
        const defaultOption = field.options.find((entry) => entry.name === 'default');
        if (defaultOption) {
          defaultValue = defaultOption.value;
          hasDefault = true;
        } else if (typeof params['connect.default'] === 'string') {
          const encoded = params['connect.default'];
          try { defaultValue = JSON.parse(encoded) as unknown; } catch { defaultValue = encoded; }
          hasDefault = true;
        }
      }
      fields.push({
        name: field.name,
        fieldNumber: field.number,
        schema: fieldSchema,
        ...(hasDefault ? { hasDefault: true, defaultValue } : {}),
        ...protoMetadata(field.options, 'field'),
      });
    }
    return { type: 'STRUCT', nullable: false, name: fullName, fields, ...protoMetadata(message.options, 'message') };
  };
  const rootFile = protoRootFile(parsed);
  const rootMessages = new Map<string, ProtoMessage>();
  const rootEnums = new Map<string, ProtoEnum>();
  collectDeclarations(rootFile.declarations, rootFile.packageName ?? '', rootMessages, rootEnums);
  const pending = new Set([...rootEnums.keys(), ...rootMessages.keys()]);
  const included = new Map<string, LogicalType>();
  const includeReferences = (type: LogicalType): void => {
    if (type.type === 'NAMED_TYPE_REF') {
      if (type.ref) {pending.add(type.ref);}
      return;
    }
    for (const field of [...(type.fields ?? []), ...(type.branches ?? [])]) {includeReferences(field.schema);}
    for (const child of [type.element, type.key, type.value]) {
      if (child) {includeReferences(child);}
    }
  };
  for (const name of pending) {
    const enumeration = enums.get(name);
    const message = messages.get(name);
    let type: LogicalType | undefined;
    if (enumeration) {type = enumNode(enumeration, name);}
    else if (message) {type = messageNode(message, name, new Set());}
    if (type) {
      included.set(name, type);
      includeReferences(type);
    }
  }
  const namedTypes: Record<string, LogicalType> = {};
  for (const name of [...enums.keys(), ...messages.keys()]) {
    const type = included.get(name);
    if (type) {namedTypes[name] = type;}
  }
  const topMessages = rootFile.declarations.filter((declaration): declaration is ProtoMessage => declaration.kind === 'message');
  if (topMessages.length === 0) {
    const subject = rootFile === parsed.file ? 'Protocol Buffers schema' :
      `Protocol Buffers public import '${rootFile.sourceName}'`;
    throw invalidSchema(`${subject} has no top-level messages`);
  }
  let root: LogicalType;
  if (topMessages.length === 1) {
    const message = topMessages[0]!;
    const rootPackage = rootFile.packageName ?? '';
    const name = rootPackage ? rootPackage + '.' + message.name : message.name;
    root = messageNode(message, name, new Set());
  } else {
    root = {
      type: 'STRUCT', nullable: false,
      fields: topMessages.map((message): LogicalField => {
        const rootPackage = rootFile.packageName ?? '';
        const name = rootPackage ? rootPackage + '.' + message.name : message.name;
        return { name: message.name, schema: { type: 'NAMED_TYPE_REF', nullable: false, ref: name } };
      }),
    };
  }
  return { root, namedTypes, ...(rootFile.packageName ? { namespace: rootFile.packageName } : {}) };
}

function protoWrapperType(name: string): LogicalType | undefined {
  switch (name) {
    case 'BoolValue': return { type: 'BOOLEAN', nullable: true };
    case 'Int32Value':
    case 'UInt32Value': return { type: 'INT', nullable: true };
    case 'Int64Value':
    case 'UInt64Value': return { type: 'BIGINT', nullable: true };
    case 'FloatValue': return { type: 'FLOAT', nullable: true };
    case 'DoubleValue': return { type: 'DOUBLE', nullable: true };
    case 'StringValue': return { type: 'VARCHAR', nullable: true, length: Number.MAX_SAFE_INTEGER };
    case 'BytesValue': return { type: 'VARBINARY', nullable: true, length: Number.MAX_SAFE_INTEGER };
    default: return undefined;
  }
}

function protoRootFile(parsed: ParsedProto): ParsedProto['file'] {
  let rootFile = parsed.file;
  const declaredTypes = parsed.file.declarations.some((declaration) =>
    declaration.kind === 'message' || declaration.kind === 'enum');
  const publicImports = parsed.file.imports.filter((entry) => entry.modifier === 'public');
  if (!declaredTypes && publicImports.length > 0) {
    if (publicImports.length !== 1) {
      throw invalidSchema('A Protocol Buffers public-import wrapper must contain exactly one public import');
    }
    const importPath = publicImports[0]!.path;
    const imported = parsed.files.find((file) => file.sourceName === importPath);
    if (!imported) {
      throw invalidSchema(`Could not resolve Protocol Buffers public import '${importPath}'`);
    }
    if (imported.imports.some((entry) => entry.modifier === 'public') &&
      !imported.declarations.some((declaration) => declaration.kind === 'message' || declaration.kind === 'enum')) {
      throw invalidSchema(`Protocol Buffers public import '${importPath}' re-exports another file`);
    }
    rootFile = imported;
  }
  return rootFile;
}

function protoString(value: string): string {
  return JSON.stringify(value).replaceAll('\u2028', '\\u2028').replaceAll('\u2029', '\\u2029');
}

function protoConstant(value: unknown): string {
  if (typeof value === 'string') {return protoString(value);}
  if (typeof value === 'number' || typeof value === 'bigint' || typeof value === 'boolean') {return String(value);}
  if (value instanceof Uint8Array) {return protoString(Buffer.from(value).toString('latin1'));}
  if (Array.isArray(value)) {return `[${value.map(protoConstant).join(', ')}]`;}
  if (typeof value === 'object' && value !== null) {
    const object = value as Record<string, unknown>;
    if (typeof object.identifier === 'string') {return object.identifier;}
    if (Array.isArray(object.entries)) {
      const entries = object.entries as Array<{ name: string; value: unknown }>;
      return `{ ${entries.map((entry) => `${entry.name}: ${protoConstant(entry.value)}`).join(', ')} }`;
    }
  }
  return String(value);
}

function orderedOptions(options: readonly ProtoOption[], normalize: boolean, ignoreExtensions: boolean): ProtoOption[] {
  const result = options.filter((option) => !ignoreExtensions || !option.name.startsWith('(') ||
    option.name.startsWith('(confluent.'));
  return normalize ? result.sort((left, right) => left.name.localeCompare(right.name)) : result;
}

function inlineOptions(options: readonly ProtoOption[], normalize: boolean, ignoreExtensions: boolean): string {
  const ordered = orderedOptions(options, normalize, ignoreExtensions);
  return ordered.length === 0 ? '' : ` [${ordered.map((option) => `${option.name} = ${protoConstant(option.value)}`).join(', ')}]`;
}

function optionStatements(options: readonly ProtoOption[], normalize: boolean, ignoreExtensions: boolean): string[] {
  return orderedOptions(options, normalize, ignoreExtensions)
    .map((option) => `option ${option.name} = ${protoConstant(option.value)};`);
}

function indented(lines: readonly string[]): string[] {
  return lines.flatMap((line) => line.split('\n').map((part) => part.length > 0 ? `  ${part}` : part));
}

function rangeText(start: number, end: number, normalize: boolean, maximum: number): string {
  if (normalize && start === end) {return String(start);}
  return `${start} to ${end >= maximum ? 'max' : end}`;
}

function reservedStatements(ranges: readonly { start: number; end: number }[], names: readonly string[],
  normalize: boolean, maximum: number): string[] {
  const orderedRanges = [...ranges];
  if (normalize) {orderedRanges.sort((left, right) => left.start - right.start || left.end - right.end);}
  const values = orderedRanges.map((range) => rangeText(range.start, range.end, normalize, maximum));
  values.push(...names.map(protoString));
  return values.length === 0 ? [] : [`reserved ${values.join(', ')};`];
}

const protobufScalarTypes = new Set(['double', 'float', 'int32', 'int64', 'uint32', 'uint64', 'sint32', 'sint64',
  'fixed32', 'fixed64', 'sfixed32', 'sfixed64', 'bool', 'string', 'bytes']);

function resolvedTypeName(type: string, scope: string, knownTypes: ReadonlySet<string>): string {
  if (type.startsWith('.')) {return `.${type.slice(1)}`;}
  const parts = scope ? scope.split('.') : [];
  for (let index = parts.length; index >= 0; index -= 1) {
    const candidate = [...parts.slice(0, index), type].filter(Boolean).join('.');
    if (knownTypes.has(candidate)) {return `.${candidate}`;}
  }
  return type;
}

function fieldStatement(field: ProtoField, normalize = false, ignoreExtensions = false,
  scope = '', knownTypes: ReadonlySet<string> = new Set()): string {
  if (field.group) {
    const group = messageBlock(field.group, normalize, ignoreExtensions, scope, knownTypes);
    const header = `${field.labelSpecified ? `${field.label} ` : ''}group ${field.group.name} = ${field.number}`;
    const body = group.slice(group.indexOf('{') + 1, group.lastIndexOf('}')).trim();
    return body.length === 0 ? `${header} {};` : `${header} {\n${indented(body.split('\n')).join('\n')}\n}`;
  }
  const label = field.labelSpecified ? `${field.label} ` : '';
  const valueType = normalize && !protobufScalarTypes.has(field.type)
    ? resolvedTypeName(field.type, scope, knownTypes)
    : field.type;
  let type = field.type;
  if (field.mapKeyType) {
    type = `map<${field.mapKeyType}, ${valueType}>`;
  } else if (normalize && !protobufScalarTypes.has(field.type)) {
    type = valueType;
  }
  return `${label}${type} ${field.name} = ${field.number}${inlineOptions(field.options, normalize, ignoreExtensions)};`;
}

function messageBlock(message: ProtoMessage, normalize: boolean, ignoreExtensions: boolean,
  parentScope: string, knownTypes: ReadonlySet<string>): string {
  const scope = parentScope ? `${parentScope}.${message.name}` : message.name;
  const groupDeclarations = new Set(message.fields.flatMap((field) => field.group ? [field.group] : []));
  const fields = message.fields.filter((field) => field.oneof === undefined && field.group === undefined);
  const orderedFields = [...fields];
  if (normalize) {orderedFields.sort((left, right) => left.number - right.number || left.name.localeCompare(right.name));}
  const groups = message.fields.filter((field) => field.group !== undefined);
  const orderedGroups = [...groups];
  if (normalize) {orderedGroups.sort((left, right) => left.number - right.number || left.name.localeCompare(right.name));}
  const oneofs = [...message.oneofs];
  if (normalize) {
    oneofs.sort((left, right) => Math.min(...left.fields.map((field) => field.number)) -
      Math.min(...right.fields.map((field) => field.number)) || left.name.localeCompare(right.name));
  }
  const nestedMessages = message.messages.filter((nested) => !groupDeclarations.has(nested));
  const nestedEnums = [...message.enums];
  const sections: string[][] = [];
  const reserved = reservedStatements(message.reservedRanges, message.reservedNames, normalize, 0x7fff_ffff);
  if (reserved.length > 0) {sections.push(reserved);}
  const options = optionStatements(message.options, normalize, ignoreExtensions);
  if (options.length > 0) {sections.push(options);}
  if (orderedFields.length > 0) {
    sections.push(orderedFields.map((field) => fieldStatement(field, normalize, ignoreExtensions, scope, knownTypes)));
  }
  if (oneofs.length > 0) {sections.push(oneofs.map((oneof) => {
    const oneofFields = [...oneof.fields];
    if (normalize) {
      oneofFields.sort((left, right) => left.number - right.number || left.name.localeCompare(right.name));
    }
    const options = optionStatements(oneof.options, normalize, ignoreExtensions);
    const sections = [options, oneofFields.map((field) => fieldStatement(field, normalize, ignoreExtensions, scope, knownTypes))]
      .filter((section) => section.length > 0);
    const body = sections.map((section) => indented(section).join('\n')).join('\n\n');
    return sections.length === 0 ? `oneof ${oneof.name} {}` : `oneof ${oneof.name} {\n${body}\n}`;
  }));}
  if (orderedGroups.length > 0) {
    sections.push(orderedGroups.map((group) => fieldStatement(group, normalize, ignoreExtensions, scope, knownTypes)));
  }
  if (!ignoreExtensions && message.extensionRanges.length > 0) {
    const ranges = [...message.extensionRanges];
    if (normalize) {ranges.sort((left, right) => left.start - right.start || left.end - right.end);}
    sections.push(ranges.map((range) => `extensions ${rangeText(range.start, range.end, normalize, 536_870_911)}${inlineOptions(range.options, normalize, ignoreExtensions)};`));
  }
  if (!ignoreExtensions && message.extends.length > 0) {
    sections.push(message.extends.map((extension) => extendBlock(extension, normalize, ignoreExtensions, scope, knownTypes).trimEnd()));
  }
  if (nestedMessages.length > 0) {
    sections.push(nestedMessages.map((nested) => messageBlock(nested, normalize, ignoreExtensions, scope, knownTypes).trimEnd()));
  }
  if (nestedEnums.length > 0) {sections.push(nestedEnums.map((nested) => enumBlock(nested, normalize, ignoreExtensions).trimEnd()));}
  const body = sections.map((section) => indented(section).join('\n')).join('\n\n');
  return sections.length === 0 ? `message ${message.name} {}` : `message ${message.name} {\n${body}\n}`;
}

function enumBlock(enumeration: ProtoEnum, normalize: boolean, ignoreExtensions: boolean): string {
  const body: string[] = [];
  const reserved = reservedStatements(enumeration.reservedRanges, enumeration.reservedNames, normalize, 0x7fff_ffff);
  body.push(...reserved);
  const options = optionStatements(enumeration.options, normalize, ignoreExtensions);
  body.push(...options);
  const values = [...enumeration.values];
  if (normalize) {values.sort((left, right) => left.number - right.number || left.name.localeCompare(right.name));}
  if (values.length > 0) {
    body.push(...values.map((value) => `${value.name} = ${value.number}${inlineOptions(value.options, normalize, ignoreExtensions)};`));
  }
  return body.length === 0 ? `enum ${enumeration.name} {}` : `enum ${enumeration.name} {\n${indented(body).join('\n')}\n}`;
}

function extendBlock(extension: Extract<ProtoDeclaration, { kind: 'extend' }>, normalize: boolean,
  ignoreExtensions: boolean, scope: string, knownTypes: ReadonlySet<string>): string {
  const fields = [...extension.fields];
  if (normalize) {fields.sort((left, right) => left.number - right.number || left.name.localeCompare(right.name));}
  const extendee = normalize ? resolvedTypeName(extension.extendee, scope, knownTypes) : extension.extendee;
  const body = indented(fields.map((field) => fieldStatement(field, normalize, ignoreExtensions, scope, knownTypes))).join('\n');
  return fields.length === 0 ? `extend ${extendee} {}` : `extend ${extendee} {\n${body}\n}`;
}

function serviceBlock(service: ProtoService, normalize: boolean, ignoreExtensions: boolean,
  scope: string, knownTypes: ReadonlySet<string>): string {
  const options = optionStatements(service.options, normalize, ignoreExtensions);
  const methods = service.methods.map((method) => {
    const inputType = normalize ? resolvedTypeName(method.inputType, scope, knownTypes) : method.inputType;
    const outputType = normalize ? resolvedTypeName(method.outputType, scope, knownTypes) : method.outputType;
    const request = `${method.clientStreaming ? 'stream ' : ''}${inputType}`;
    const response = `${method.serverStreaming ? 'stream ' : ''}${outputType}`;
    const methodOptions = optionStatements(method.options, normalize, ignoreExtensions);
    return methodOptions.length === 0
      ? `rpc ${method.name} (${request}) returns (${response});`
      : `rpc ${method.name} (${request}) returns (${response}) {\n${indented(methodOptions).join('\n')}\n};`;
  });
  const sections = [options, methods].filter((section) => section.length > 0);
  const body = sections.map((section) => indented(section).join('\n')).join('\n\n');
  return sections.length === 0 ? `service ${service.name} {}` : `service ${service.name} {\n${body}\n}`;
}

function canonicalProto(file: ProtoFile, normalize = false, source = '', ignoreExtensions = false,
  knownTypes: ReadonlySet<string> = new Set()): string {
  const headerSource = source.replace(/\/\*[\s\S]*?\*\//gu, '').replace(/^\s*\/\/.*$/gmu, '');
  const hasHeader = /^\s*(?:syntax|edition)\s*=/u.test(headerSource);
  const sections: string[] = [];
  if ((!normalize && hasHeader) || (normalize && file.syntax === 'proto3')) {
    if (file.syntax === 'editions') {sections.push(`edition = "${file.edition ?? 2023}";`);}
    else {sections.push(`syntax = "${file.syntax}";`);}
  }
  let result = sections.join('\n');
  if (file.packageName) {result += `${result.length > 0 ? '\n' : ''}package ${file.packageName};`;}
  const appendSection = (section: string): void => {
    result += `${result.length > 0 ? '\n\n' : '\n'}${section}`;
  };

  const imports = [...file.imports];
  if (normalize) {
    imports.sort((left, right) => left.path.localeCompare(right.path) || left.modifier.localeCompare(right.modifier));
    for (let index = imports.length - 1; index > 0; index -= 1) {
      if (imports[index]!.path === imports[index - 1]!.path && imports[index]!.modifier === imports[index - 1]!.modifier) {
        imports.splice(index, 1);
      }
    }
  }
  if (imports.length > 0) {appendSection(imports.map((entry) => `import${entry.modifier === 'normal' || entry.modifier === 'option' ? '' : ` ${entry.modifier}`} ${protoString(entry.path)};`).join('\n'));}
  const options = optionStatements(file.options, normalize, ignoreExtensions);
  if (options.length > 0) {appendSection(options.join('\n'));}

  const messages = file.declarations.filter((entry): entry is ProtoMessage => entry.kind === 'message');
  const enums = file.declarations.filter((entry): entry is ProtoEnum => entry.kind === 'enum');
  const extensions = file.declarations.filter((entry): entry is Extract<ProtoDeclaration, { kind: 'extend' }> => entry.kind === 'extend');
  const services = file.declarations.filter((entry): entry is ProtoService => entry.kind === 'service');
  const scope = file.packageName ?? '';
  const types = [...messages.map((message) => messageBlock(message, normalize, ignoreExtensions, scope, knownTypes)),
    ...enums.map((enumeration) => enumBlock(enumeration, normalize, ignoreExtensions))].join('');
  if (types.length > 0) {appendSection(types.trimEnd());}
  if (!ignoreExtensions && extensions.length > 0) {
    appendSection(extensions.map((extension) => extendBlock(extension, normalize, ignoreExtensions, scope, knownTypes)).join('\n'));
  }
  if (services.length > 0) {
    appendSection(services.map((service) => serviceBlock(service, normalize, ignoreExtensions, scope, knownTypes)).join('\n'));
  }
  return `${result}\n`;
}

export function upgradeLegacyProtobufSchema(source: string): string | undefined {
  let value: unknown;
  try {
    value = JSON.parse(source) as unknown;
  } catch {
    return undefined;
  }
  if (!value || typeof value !== 'object' || Array.isArray(value)) {return undefined;}
  const file = value as Partial<ProtoFile>;
  if (typeof file.sourceName !== 'string' ||
    (file.syntax !== 'proto2' && file.syntax !== 'proto3' && file.syntax !== 'editions') ||
    !Array.isArray(file.imports) || !Array.isArray(file.options) || !Array.isArray(file.declarations)) {return undefined;}
  const header = file.syntax === 'editions'
    ? `edition = "${file.edition ?? 2023}";`
    : `syntax = "${file.syntax}";`;
  return canonicalProto(file as ProtoFile, false, header);
}

const protobufMetaImport = 'confluent/meta.proto';

function isSchemaTagOption(value: unknown): boolean {
  if (!value || typeof value !== 'object' || !('name' in value) || typeof value.name !== 'string') {return false;}
  return /^\(confluent\.(?:message|field)_meta\)\.tags$/u.test(value.name);
}

function schemaTagValues(options: readonly { name: string; value: unknown }[], kind: 'message' | 'field'): string[] {
  const name = `(confluent.${kind}_meta).tags`;
  return [...new Set(options.filter((option) => option.name === name && typeof option.value === 'string')
    .map((option) => option.value as string))];
}

function protoTagTargets(file: ProtoFile): Map<string, {
  entity: SchemaEntity;
  target: ProtoMessage | ProtoField;
  kind: 'message' | 'field';
}> {
  const targets = new Map<string, {
    entity: SchemaEntity;
    target: ProtoMessage | ProtoField;
    kind: 'message' | 'field';
  }>();
  const visit = (message: ProtoMessage, parentName: string): void => {
    const messageName = parentName ? `${parentName}.${message.name}` : message.name;
    const recordEntity: SchemaEntity = { entityPath: messageName, entityType: 'sr_record' };
    targets.set(entityKey(recordEntity), { entity: recordEntity, target: message, kind: 'message' });
    for (const field of message.fields) {
      const fieldEntity: SchemaEntity = { entityPath: `${messageName}.${field.name}`, entityType: 'sr_field' };
      targets.set(entityKey(fieldEntity), { entity: fieldEntity, target: field, kind: 'field' });
      if (field.group) {visit(field.group, messageName);}
    }
    for (const nested of message.messages) {visit(nested, messageName);}
  };
  const packageName = file.packageName ?? '';
  for (const declaration of file.declarations) {
    if (declaration.kind === 'message') {visit(declaration, packageName);}
  }
  return targets;
}

function protoSchemaTags(file: ProtoFile): SchemaTags[] {
  return toSchemaTags([...protoTagTargets(file).values()].map(({ entity, target, kind }) => ({
    entity,
    tags: schemaTagValues(target.options, kind),
  })));
}

function withoutSchemaTagOptions<T>(value: T): T {
  if (value instanceof Uint8Array) {return value;}
  if (Array.isArray(value)) {return value.map(withoutSchemaTagOptions) as T;}
  if (typeof value !== 'object' || value === null) {return value;}
  const object = value as Record<string, unknown>;
  return Object.fromEntries(Object.entries(object).map(([key, child]) => {
    if (key === 'imports' && Array.isArray(child)) {
      const keepMetaImport = hasRetainedMetaOptions(object);
      return [key, child.filter((entry) => !entry || typeof entry !== 'object' ||
        (entry as { path?: unknown }).path !== protobufMetaImport || keepMetaImport).map(withoutSchemaTagOptions)];
    }
    if (key === 'options' && Array.isArray(child)) {
      return [key, child.filter((entry) => !isSchemaTagOption(entry)).map(withoutSchemaTagOptions)];
    }
    return [key, withoutSchemaTagOptions(child)];
  })) as T;
}

function hasRetainedMetaOptions(value: unknown): boolean {
  if (Array.isArray(value)) {return value.some(hasRetainedMetaOptions);}
  if (typeof value !== 'object' || value === null) {return false;}
  const object = value as Record<string, unknown>;
  const options = Array.isArray(object.options) ? object.options : [];
  if (options.some((option) => option && typeof option === 'object' && 'name' in option &&
    typeof option.name === 'string' && option.name.startsWith('(confluent.') && !isSchemaTagOption(option))) {return true;}
  return Object.values(object).some(hasRetainedMetaOptions);
}

function sourceOffset(value: number | undefined): number | undefined {
  return typeof value === 'number' && Number.isSafeInteger(value) ? value : undefined;
}

interface SourceEdit {
  start: number;
  end: number;
  value: string;
}

function applySourceEdits(source: string, edits: readonly SourceEdit[]): string {
  let result = source;
  for (const edit of [...edits].sort((a, b) => b.start - a.start || b.end - a.end)) {
    result = `${result.slice(0, edit.start)}${edit.value}${result.slice(edit.end)}`;
  }
  return result;
}

function fieldTagEdit(source: string, field: ProtoField, tags: readonly string[]): SourceEdit | undefined {
  const start = sourceOffset(field.span.start.offset);
  const end = sourceOffset(field.span.end.offset);
  if (start === undefined || end === undefined) {return undefined;}
  const semicolon = source[end] === ';' ? end : source.lastIndexOf(';', end);
  if (semicolon < start || semicolon > end) {return undefined;}
  const open = source.indexOf('[', start);
  const close = open >= 0 && open < semicolon ? source.lastIndexOf(']', semicolon) : -1;
  const retained = field.options.flatMap((option, index) => {
    if (isSchemaTagOption(option)) {return [];}
    const optionStart = sourceOffset(option.span.start.offset);
    const next = field.options[index + 1];
    const optionEnd = next ? sourceOffset(next.span.start.offset) : close;
    if (optionStart === undefined || optionEnd === undefined || optionEnd < optionStart) {return [];}
    return [source.slice(optionStart, optionEnd).trim().replace(/,$/u, '').trimEnd()];
  });
  const newOptions = [
    ...retained,
    ...tags.map((tag) => `(confluent.field_meta).tags = ${JSON.stringify(tag)}`),
  ];
  if (close > open) {
    if (newOptions.length === 0) {return { start: open, end: close + 1, value: '' };}
    return { start: open, end: close + 1, value: `[${newOptions.join(', ')}]` };
  }
  if (tags.length === 0) {return undefined;}
  return { start: semicolon, end: semicolon, value: ` [${newOptions.join(', ')}]` };
}

function messageTagEdits(source: string, message: ProtoMessage, tags: readonly string[]): SourceEdit[] {
  const existing = message.options.filter((option) => isSchemaTagOption(option) &&
    option.name === '(confluent.message_meta).tags');
  const statements = tags.map((tag) => `option (confluent.message_meta).tags = ${JSON.stringify(tag)};`);
  if (existing.length === 0) {
    if (statements.length === 0) {return [];}
    const start = sourceOffset(message.span.start.offset);
    if (start === undefined) {return [];}
    const open = source.indexOf('{', start);
    if (open < 0) {return [];}
    return [{ start: open + 1, end: open + 1, value: ` ${statements.join(' ')}` }];
  }
  const edits: SourceEdit[] = [];
  existing.forEach((option, index) => {
    const start = sourceOffset(option.span.start.offset);
    const optionEnd = sourceOffset(option.span.end.offset);
    if (start === undefined || optionEnd === undefined) {return;}
    const semicolon = source.indexOf(';', optionEnd);
    if (semicolon < 0) {return;}
    edits.push({
      start,
      end: semicolon + 1,
      value: index === 0 ? statements.join(' ') : '',
    });
  });
  return edits;
}

function ensureProtobufMetaImport(source: string): string {
  if (/\bimport\s+(?:(?:public|weak)\s+)?["']confluent\/meta\.proto["']\s*;/u.test(source)) {return source;}
  const importStatement = `import "${protobufMetaImport}";`;
  const imports = [...source.matchAll(/^[ \t]*import[ \t]+(?:(?:public|weak)[ \t]+)?["'][^"']+["'][ \t]*;[ \t]*(?:\/\/[^\r\n]*)?/gmu)];
  if (imports.length > 0) {
    const last = imports.at(-1)!;
    const index = last.index + last[0].length;
    return `${source.slice(0, index)}\n${importStatement}${source.slice(index)}`;
  }
  const syntax = /^[ \t]*(?:syntax|edition)[ \t]*=[ \t]*["'][^"']+["'][ \t]*;[ \t]*(?:\/\/[^\r\n]*)?/mu.exec(source);
  if (syntax && syntax.index !== undefined) {
    const index = syntax.index + syntax[0].length;
    return `${source.slice(0, index)}\n${importStatement}${source.slice(index)}`;
  }
  return `${importStatement}\n${source}`;
}

function referencedProtoFiles(references: readonly ResolvedSchemaReference[], main: ProtoFile): ProtoFile[] {
  const files = new Map<string, { file: ProtoFile; source: string }>();
  const visit = (entries: readonly ResolvedSchemaReference[]): void => {
    for (const reference of entries) {
      if (reference.schemaType !== 'PROTOBUF') {continue;}
      if (reference.name === protobufMetaImport) {continue;}
      visit(reference.references);
      const existing = files.get(reference.name);
      if (existing) {
        if (existing.source !== reference.schema) {
          throw invalidSchema(`Conflicting Protocol Buffers references named '${reference.name}'`);
        }
        continue;
      }
      try {
        files.set(reference.name, { file: parseProto(reference.schema, reference.name), source: reference.schema });
      } catch (cause) {
        throw invalidSchema(`Invalid Protocol Buffers reference '${reference.name}': ${cause instanceof Error ? cause.message : String(cause)}`);
      }
    }
  };
  visit(references);
  if (files.has(main.sourceName)) {throw invalidSchema(`Protocol Buffers reference conflicts with '${main.sourceName}'`);}
  return [...[...files.values()].map(({ file }) => file), main];
}

function fieldWireType(field: ProtoField): string {
  const scalar = new Set(['double', 'float', 'int32', 'int64', 'uint32', 'uint64', 'sint32', 'sint64',
    'fixed32', 'fixed64', 'sfixed32', 'sfixed64', 'bool', 'string', 'bytes']);
  if (scalar.has(field.type)) {return field.type;}
  return field.mapKeyType ? `map:${field.mapKeyType}:${field.type}` : `message:${field.type}`;
}

function compareMessages(writer: ProtoMessage, reader: ProtoMessage, path: string, messages: string[], seen: Set<string>): boolean {
  const pair = `${path}:${writer.name}->${reader.name}`;
  if (seen.has(pair)) {return true;}
  const nextSeen = new Set(seen).add(pair);
  let compatible = true;
  const writerByNumber = new Map(writer.fields.map((field) => [field.number, field]));
  const readerByNumber = new Map(reader.fields.map((field) => [field.number, field]));

  for (const [number, writerField] of writerByNumber) {
    const readerField = readerByNumber.get(number);
    if (!readerField) {continue;}
    if (fieldWireType(writerField) !== fieldWireType(readerField)) {
      messages.push(`${path}: field ${number} changes wire type from ${fieldWireType(writerField)} to ${fieldWireType(readerField)}`);
      compatible = false;
    }
    if (writerField.label !== readerField.label &&
      (writerField.label === 'required' || readerField.label === 'required')) {
      messages.push(`${path}: requiredness changes for field ${number}`);
      compatible = false;
    }
    if (writerField.oneof !== readerField.oneof) {
      messages.push(`${path}: oneof membership changes for field ${number}`);
      compatible = false;
    }
  }

  for (const [number, field] of writerByNumber) {
    if (readerByNumber.has(number)) {continue;}
    if (reader.reservedRanges.some((range) => number >= range.start && number <= range.end)) {continue;}
    if (reader.reservedNames.includes(field.name)) {continue;}
  }
  for (const [number, field] of readerByNumber) {
    if (writerByNumber.has(number)) {continue;}
    if (field.label === 'required') {
      messages.push(`${path}: new required field ${number} cannot be read from existing data`);
      compatible = false;
    }
    if (writer.reservedRanges.some((range) => number >= range.start && number <= range.end) ||
      writer.reservedNames.includes(field.name)) {
      messages.push(`${path}: field ${number} reuses a reserved field number or name`);
      compatible = false;
    }
    const sameName = writer.fields.find((candidate) => candidate.name === field.name);
    if (sameName && sameName.number !== field.number) {
      messages.push(`${path}: field '${field.name}' changes its field number`);
      compatible = false;
    }
  }

  for (const [name, readerNested] of new Map(reader.messages.map((message) => [message.name, message]))) {
    const writerNested = writer.messages.find((message) => message.name === name);
    if (writerNested && !compareMessages(writerNested, readerNested, `${path}.${name}`, messages, nextSeen)) {
      compatible = false;
    }
  }
  return compatible;
}

export class ProtobufSchemaProvider implements SchemaProvider {
  readonly schemaType: SchemaType = 'PROTOBUF';

  formatSchema(schema: ParsedSchema, format: string): string {
    if (format.trim().toUpperCase() === 'LOGICAL') {
      return logicalSchemaToDdl(protobufLogicalSchema(schema), this.schemaType);
    }
    if (format.trim().toLowerCase() === 'serialized') {
      const parsed = schema.value as ParsedProto;
      return serializeProtobufDescriptor(parsed.file, schema.source,
        new Set([...parsed.messages.keys(), ...parsed.enums.keys()]), parsed.messages, parsed.enums);
    }
    if (format.trim().toLowerCase() === 'ignore_extensions') {
      const parsed = schema.value as ParsedProto;
      return canonicalProto(parsed.file, false, schema.source, true);
    }
    return schema.canonical;
  }

  parse(source: string, normalize = false, references: readonly ResolvedSchemaReference[] = []): ParsedSchema {
    let file: ReturnType<typeof parseProto>;
    try {
      file = parseProto(source, 'schema.proto');
    } catch (cause) {
      throw invalidSchema(`Invalid Protocol Buffers schema: ${cause instanceof Error ? cause.message : String(cause)}`);
    }
    let files: readonly ProtoFile[];
    try {
      files = includeWellKnownImports(includeLogicalProtoImports(referencedProtoFiles(references, file)));
      compileProtoFiles(files.map((entry) => withoutSchemaTagOptions(entry)));
    } catch (cause) {
      throw invalidSchema(`Invalid Protocol Buffers schema: ${cause instanceof Error ? cause.message : String(cause)}`);
    }
    const messages = new Map<string, ProtoMessage>();
    const enums = new Map<string, ProtoEnum>();
    for (const protoFile of files) {
      collectDeclarations(protoFile.declarations, protoFile.packageName ?? '', messages, enums);
    }
    const knownTypes = new Set([...messages.keys(), ...enums.keys()]);
    const parsed: ParsedProto = {
      file,
      files,
      canonical: canonicalProto(file, normalize, source, false, knownTypes),
      messages,
      enums,
    };
    return {
      schemaType: this.schemaType,
      source,
      canonical: normalize ? parsed.canonical : parsed.canonical,
      value: parsed,
      resolvedReferences: references,
      topLevelFields: file.declarations.flatMap((declaration) => declaration.kind === 'message'
        ? declaration.fields.map((field) => field.name)
        : []),
      schemaTags: protoSchemaTags(file),
    };
  }

  updateSchemaTags(source: string, additions: readonly SchemaTags[], removals: readonly SchemaTags[],
    options: { ignoreMissing?: boolean } = {}): string {
    validateSchemaTags(additions, 'schemaTagsToAdd');
    validateSchemaTags(removals, 'schemaTagsToRemove');
    if (additions.length === 0 && removals.length === 0) {return source;}
    let file: ProtoFile;
    try {
      file = parseProto(source, 'schema.proto');
    } catch (cause) {
      throw invalidSchema(`Invalid Protocol Buffers schema: ${cause instanceof Error ? cause.message : String(cause)}`);
    }
    const targets = protoTagTargets(file);
    const groupedAdds = new Map<string, string[]>();
    const groupedRemoves = new Map<string, string[]>();
    for (const entry of additions) {
      const key = entityKey(entry.schemaEntity);
      groupedAdds.set(key, [...(groupedAdds.get(key) ?? []), ...entry.tags]);
    }
    for (const entry of removals) {
      const key = entityKey(entry.schemaEntity);
      groupedRemoves.set(key, [...(groupedRemoves.get(key) ?? []), ...entry.tags]);
    }
    const edits: SourceEdit[] = [];
    for (const key of new Set([...groupedAdds.keys(), ...groupedRemoves.keys()])) {
      const target = targets.get(key);
      if (!target) {
        if (options.ignoreMissing && groupedAdds.has(key) && !groupedRemoves.has(key)) {continue;}
        const entry = [...additions, ...removals].find((candidate) => entityKey(candidate.schemaEntity) === key);
        throw invalidSchema(`No matching Protocol Buffers entity '${entry ? normalizedEntityPath(entry.schemaEntity) : key}' found`);
      }
      const tags = tagsForEntity(
        schemaTagValues(target.target.options, target.kind),
        groupedAdds.get(key) ?? [],
        groupedRemoves.get(key) ?? [],
      );
      const edit = target.kind === 'message'
        ? messageTagEdits(source, target.target as ProtoMessage, tags)
        : fieldTagEdit(source, target.target as ProtoField, tags);
      if (Array.isArray(edit)) {edits.push(...edit);}
      else if (edit) {edits.push(edit);}
    }
    const modified = applySourceEdits(source, edits);
    const withTags = protoSchemaTags(parseProto(modified, 'schema.proto')).length > 0;
    return withTags ? ensureProtobufMetaImport(modified) : modified;
  }

  locationTree(schema: ParsedSchema): SchemaLocation {
    const parsed = schema.value as ParsedProto;
    const scalarTypes = new Set(['double', 'float', 'int32', 'int64', 'uint32', 'uint64', 'sint32',
      'sint64', 'fixed32', 'fixed64', 'sfixed32', 'sfixed64', 'bool', 'string', 'bytes']);
    const resolveType = (type: string, namespace: string): { name: string; kind: 'message' | 'enum' } | undefined => {
      const scope = namespace ? namespace.split('.') : [];
      const candidates = type.startsWith('.') ? [type.slice(1)] :
        Array.from({ length: scope.length + 1 }, (_, index) =>
          [...scope.slice(0, scope.length - index), type].join('.'));
      for (const candidate of candidates) {
        if (parsed.messages.has(candidate)) {return { name: candidate, kind: 'message' };}
        if (parsed.enums.has(candidate)) {return { name: candidate, kind: 'enum' };}
      }
      return undefined;
    };
    const messageLocation = (message: ProtoMessage, name: string, active: Set<string>): SchemaLocation => {
      if (active.has(name)) {throw new SchemaRegistryError(422, 42220, `Recursive schema at '${name}'`);}
      const next = new Set(active).add(name);
      const fieldLocation = (field: ProtoField, role: 'FIELD' | 'BRANCH'): SchemaLocation => {
        let fieldShape: SchemaLocation;
        if (field.group) {fieldShape = messageLocation(field.group, `${name}.${field.group.name}`, next);}
        else if (scalarTypes.has(field.type)) {fieldShape = { name: null, kind: 'SCALAR' };}
        else {
          const resolved = resolveType(field.type, name);
          if (!resolved) {fieldShape = { name: null, kind: 'SCALAR' };}
          else if (resolved.kind === 'enum') {
            fieldShape = {
              name: resolved.name,
              kind: 'SCALAR',
              entryNames: [parsed.enums.get(resolved.name)?.name ?? resolved.name],
              typeUse: { name: resolved.name },
            };
          }
          else {
            const nested = parsed.messages.get(resolved.name);
            fieldShape = nested
              ? { ...messageLocation(nested, resolved.name, next), typeUse: { name: resolved.name } }
              : { name: resolved.name, kind: 'STRUCT', typeUse: { name: resolved.name } };
          }
        }
        if (field.mapKeyType) {
          return {
            name: field.name,
            kind: `MAP<SCALAR, ${fieldShape.kind}>`,
            role,
            number: field.number,
            nativeNames: [field.name],
            children: [
              { name: null, kind: 'SCALAR', role: 'ELEMENT', nativeNames: ['key'] },
              { ...fieldShape, name: null, role: 'ELEMENT', nativeNames: ['value'] },
            ],
          };
        }
        if (field.label === 'repeated') {
          return {
            name: field.name,
            kind: `ARRAY<${fieldShape.kind}>`,
            role,
            number: field.number,
            nativeNames: [field.name],
            children: [{ ...fieldShape, name: null, role: 'ELEMENT', nativeNames: [null] }],
          };
        }
        return { ...fieldShape, name: field.name, role, number: field.number, nativeNames: [field.name] };
      };
      const oneofs = new Map(message.oneofs.filter((oneof) => !oneof.synthetic).map((oneof) => [oneof.name, oneof]));
      const emittedOneofs = new Set<string>();
      const children: SchemaLocation[] = [];
      for (const field of message.fields) {
        const oneof = field.oneof ? oneofs.get(field.oneof) : undefined;
        if (!oneof) {
          children.push(fieldLocation(field, 'FIELD'));
          continue;
        }
        if (emittedOneofs.has(oneof.name)) {continue;}
        emittedOneofs.add(oneof.name);
        children.push({
          name: oneof.name,
          kind: 'UNION',
          role: 'FIELD',
          nativeNames: [oneof.name],
          memberNumbers: oneof.fields.map((entry) => entry.number),
          children: oneof.fields.map((entry) => fieldLocation(entry, 'BRANCH')),
        });
      }
      return { name, kind: 'STRUCT', entryNames: [message.name], children };
    };
    const topMessages = parsed.file.declarations.filter((declaration): declaration is ProtoMessage => declaration.kind === 'message');
    if (topMessages.length === 0) {return { name: null, kind: 'STRUCT', children: [] };}
    const packageName = parsed.file.packageName ?? '';
    if (topMessages.length === 1) {
      const message = topMessages[0]!;
      const name = packageName ? `${packageName}.${message.name}` : message.name;
      return messageLocation(message, name, new Set());
    }
    return {
      name: null,
      kind: 'STRUCT',
      children: topMessages.map((message) => {
        const name = packageName ? `${packageName}.${message.name}` : message.name;
        return {
          ...messageLocation(message, name, new Set()),
          role: 'NAMED_TYPE',
          nativeNames: [message.name],
          entryNames: [],
        };
      }),
    };
  }

  toLogicalSchema(schema: ParsedSchema): LogicalSchema {
    if (schema.schemaType !== this.schemaType) {throw invalidSchema('Schema types do not match');}
    const logical = protobufLogicalSchema(schema);
    assertLogicalSchemaDepth(logical);
    return logical;
  }

  checkCompatibility(writer: ParsedSchema, reader: ParsedSchema): CompatibilityResult {
    if (writer.schemaType !== this.schemaType || reader.schemaType !== this.schemaType) {
      return { isCompatible: false, messages: ['Schema types do not match'] };
    }
    const writerProto = writer.value as ParsedProto;
    const readerProto = reader.value as ParsedProto;
    const messages: string[] = [];
    let isCompatible = true;
    for (const [name, writerMessage] of writerProto.messages) {
      const readerMessage = readerProto.messages.get(name);
      if (readerMessage && !compareMessages(writerMessage, readerMessage, name, messages, new Set())) {
        isCompatible = false;
      }
    }
    for (const [name, writerEnum] of writerProto.enums) {
      const readerEnum = readerProto.enums.get(name);
      if (!readerEnum) {continue;}
      const readerValuesByNumber = new Map(readerEnum.values.map((value) => [value.number, value.name]));
      for (const writerValue of writerEnum.values) {
        const readerName = readerValuesByNumber.get(writerValue.number);
        if (readerName !== undefined && readerName !== writerValue.name) {
          messages.push(`${name}: enum number ${writerValue.number} changes from '${writerValue.name}' to '${readerName}'`);
          isCompatible = false;
        }
      }
    }
    return { isCompatible, messages: isCompatible ? [] : messages };
  }
}
