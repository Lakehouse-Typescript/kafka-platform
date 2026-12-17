import {
  compileProtoFiles,
  includeWellKnownImports,
  parseProto,
  tokenizeProto,
} from 'buffers-protocol/compiler';
import type {
  ProtoAggregate,
  ProtoEnum,
  ProtoExtend,
  ProtoField,
  ProtoFile,
  ProtoMessage,
  ProtoOption,
  ProtoService,
  ExtensionDescriptor,
} from 'buffers-protocol';
import { createMessage, encodeMessage } from 'buffers-protocol/runtime';
import type { ExtensionSet } from 'buffers-protocol/runtime';

const metaProto = `syntax = "proto2";
package confluent;
import "google/protobuf/descriptor.proto";
message Meta {
  optional string doc = 1;
  map<string, string> params = 2;
  repeated string tags = 3;
  repeated Rule rules = 4;
}
message Rule {
  optional string name = 1;
  optional string doc = 2;
  optional string expr = 3;
  optional string sql = 4;
}
extend google.protobuf.FileOptions { optional Meta file_meta = 1088; }
extend google.protobuf.MessageOptions { optional Meta message_meta = 1088; }
extend google.protobuf.FieldOptions { optional Meta field_meta = 1088; }
extend google.protobuf.EnumOptions { optional Meta enum_meta = 1088; }
extend google.protobuf.EnumValueOptions { optional Meta enum_value_meta = 1088; }
`;

const descriptorSchema = compileProtoFiles(includeWellKnownImports([
  parseProto(metaProto, 'confluent/meta.proto'),
]));

const scalarDescriptorTypes: Readonly<Record<string, string>> = {
  double: 'TYPE_DOUBLE',
  float: 'TYPE_FLOAT',
  int64: 'TYPE_INT64',
  uint64: 'TYPE_UINT64',
  int32: 'TYPE_INT32',
  fixed64: 'TYPE_FIXED64',
  fixed32: 'TYPE_FIXED32',
  bool: 'TYPE_BOOL',
  string: 'TYPE_STRING',
  bytes: 'TYPE_BYTES',
  uint32: 'TYPE_UINT32',
  sfixed32: 'TYPE_SFIXED32',
  sfixed64: 'TYPE_SFIXED64',
  sint32: 'TYPE_SINT32',
  sint64: 'TYPE_SINT64',
};

const labelDescriptorTypes: Readonly<Record<string, string>> = {
  optional: 'LABEL_OPTIONAL',
  required: 'LABEL_REQUIRED',
  repeated: 'LABEL_REPEATED',
};

const optionFields: Readonly<Record<string, readonly string[]>> = {
  'google.protobuf.FileOptions': [
    'java_package', 'java_outer_classname', 'java_multiple_files', 'java_generate_equals_and_hash',
    'java_string_check_utf8', 'optimize_for', 'go_package', 'cc_generic_services', 'java_generic_services',
    'py_generic_services', 'deprecated', 'cc_enable_arenas', 'objc_class_prefix', 'csharp_namespace',
    'swift_prefix', 'php_class_prefix', 'php_namespace', 'php_metadata_namespace', 'ruby_package', 'features',
  ],
  'google.protobuf.MessageOptions': [
    'no_standard_descriptor_accessor', 'deprecated', 'map_entry', 'features',
  ],
  'google.protobuf.FieldOptions': [
    'ctype', 'packed', 'jstype', 'deprecated', 'debug_redact', 'retention', 'targets', 'edition_defaults',
    'features', 'feature_support',
  ],
  'google.protobuf.OneofOptions': ['features'],
  'google.protobuf.EnumOptions': ['allow_alias', 'deprecated', 'features'],
  'google.protobuf.EnumValueOptions': ['deprecated', 'debug_redact', 'features', 'feature_support'],
  'google.protobuf.ServiceOptions': ['deprecated', 'features'],
  'google.protobuf.MethodOptions': ['deprecated', 'idempotency_level', 'features'],
  'google.protobuf.ExtensionRangeOptions': ['declaration', 'features', 'verification'],
};

type MessageValue = Record<string, unknown>;
type DescriptorTypeMaps = {
  messages: ReadonlyMap<string, ProtoMessage>;
  enums: ReadonlyMap<string, ProtoEnum>;
  knownTypes: ReadonlySet<string>;
};

function optionName(name: string): string {
  const unwrapped = name.replace(/^\(([^)]+)\)/u, '$1');
  return unwrapped.startsWith('.') ? unwrapped.slice(1) : unwrapped;
}

function aggregateEntries(value: unknown): readonly { name: string; value: unknown }[] | undefined {
  if (typeof value !== 'object' || value === null || !('entries' in value)) {return undefined;}
  const entries = (value as ProtoAggregate).entries;
  return Array.isArray(entries) ? entries : undefined;
}

function identifier(value: unknown): string | undefined {
  if (typeof value !== 'object' || value === null || !('identifier' in value)) {return undefined;}
  const name = (value as { identifier: unknown }).identifier;
  return typeof name === 'string' ? name : undefined;
}

function enumNumber(type: string, value: unknown): number | undefined {
  const enumeration = descriptorSchema.enums.get(type);
  if (!enumeration) {return typeof value === 'number' ? value : undefined;}
  if (typeof value === 'number') {return value;}
  const name = identifier(value) ?? (typeof value === 'string' ? value : undefined);
  if (!name) {return undefined;}
  return enumeration.values.get(name) ?? enumeration.values.get(name.split('.').at(-1) ?? name);
}

function convertMessageAggregate(type: string, value: unknown): MessageValue | undefined {
  const entries = aggregateEntries(value);
  if (!entries) {return undefined;}
  const descriptor = descriptorSchema.messages.get(type);
  if (!descriptor) {return undefined;}
  const result: MessageValue = {};
  for (const entry of entries) {
    const field = descriptor.fieldsByName.get(entry.name) ?? descriptor.fieldsByPropertyName.get(entry.name);
    if (!field) {continue;}
    const converted = convertFieldValue(field, entry.value);
    if (field.label === 'repeated') {
      const previous = result[field.propertyName];
      const values = Array.isArray(previous) ? previous : [];
      result[field.propertyName] = Array.isArray(converted) ? [...values, ...converted] : [...values, converted];
    } else {
      result[field.propertyName] = converted;
    }
  }
  return result;
}

function convertFieldValue(field: { type: string | { enum: string } | { message: string }; label: string;
  mapKeyType?: string }, value: unknown): unknown {
  if (Array.isArray(value)) {return value.map((item) => convertFieldValue(field, item));}
  if (typeof field.type !== 'string') {
    if ('enum' in field.type) {return enumNumber(field.type.enum, value) ?? value;}
    return convertMessageAggregate(field.type.message, value) ?? value;
  }
  const name = identifier(value);
  return name ?? value;
}

function optionMessage(type: string, options: readonly ProtoOption[], metaName?: string): MessageValue | undefined {
  const descriptor = descriptorSchema.messages.get(type);
  if (!descriptor) {return undefined;}
  const allowed = new Set(optionFields[type] ?? []);
  const values: MessageValue = {};
  for (const fieldName of allowed) {
    const field = descriptor.fieldsByName.get(fieldName);
    if (!field) {continue;}
    const found = options.filter((option) => optionName(option.name) === fieldName);
    if (found.length === 0) {continue;}
    if (field.label === 'repeated') {
      const valuesForField = found.flatMap((option) => Array.isArray(option.value) ? option.value : [option.value]);
      values[field.propertyName] = valuesForField.map((value) => convertFieldValue(field, value));
    } else {
      values[field.propertyName] = convertFieldValue(field, found.at(-1)?.value);
    }
  }

  const meta = metaName ? metaValue(options, metaName) : undefined;
  if (!meta) {return Object.keys(values).length > 0 ? values : undefined;}

  const message = createMessage(descriptorSchema, type, values) as MessageValue & { $extensions: ExtensionSet<string> };
  const extension = descriptorSchema.extensions.get(`confluent.${metaName}`);
  if (!extension) {return Object.keys(values).length > 0 ? values : undefined;}
  message.$extensions.set(extension as ExtensionDescriptor<string, unknown>, meta);
  return message;
}

function metaValue(options: readonly ProtoOption[], name: string): MessageValue | undefined {
  const prefix = `confluent.${name}`;
  const meta: MessageValue = {};
  const params: Record<string, string> = {};
  const entries = options.flatMap((option) => {
    const optionPath = optionName(option.name);
    if (optionPath === prefix) {return aggregateEntries(option.value) ?? [];}
    if (optionPath.startsWith(`${prefix}.`)) {
      return [{ name: optionPath.slice(prefix.length + 1), value: option.value }];
    }
    return [];
  });
  for (const entry of entries) {
    if (entry.name === 'doc') {
      const doc = scalarText(entry.value);
      if (doc) {meta.doc = doc;}
    } else if (entry.name === 'tags') {
      const tags = asValues(entry.value).map(scalarText).filter((tag): tag is string => !!tag);
      if (tags.length > 0) {meta.tags = [...(Array.isArray(meta.tags) ? meta.tags : []), ...tags];}
    } else if (entry.name === 'params') {
      addParams(params, entry.value);
    } else if (entry.name === 'rules') {
      const rules = asValues(entry.value).map(ruleValue).filter((rule): rule is MessageValue => !!rule);
      if (rules.length > 0) {meta.rules = [...(Array.isArray(meta.rules) ? meta.rules : []), ...rules];}
    }
  }
  if (Object.keys(params).length > 0) {meta.params = params;}
  return Object.keys(meta).length > 0 ? meta : undefined;
}

function asValues(value: unknown): readonly unknown[] {
  return Array.isArray(value) ? value : [value];
}

function scalarText(value: unknown): string | undefined {
  const name = identifier(value);
  if (name !== undefined) {return name;}
  if (typeof value === 'string' || typeof value === 'number' || typeof value === 'boolean') {return String(value);}
  return undefined;
}

function addParams(target: Record<string, string>, value: unknown): void {
  const candidates = asValues(value);
  for (const candidate of candidates) {
    const entries = aggregateEntries(candidate);
    if (!entries) {continue;}
    const pair = Object.fromEntries(entries.map((entry) => [entry.name, entry.value]));
    if (typeof pair.key === 'string' && typeof pair.value === 'string') {target[pair.key] = pair.value;}
    else {
      for (const [key, item] of Object.entries(pair)) {
        const text = scalarText(item);
        if (text !== undefined) {target[key] = text;}
      }
    }
  }
}

function ruleValue(value: unknown): MessageValue | undefined {
  const entries = aggregateEntries(value);
  if (!entries) {return undefined;}
  const rule: MessageValue = {};
  for (const entry of entries) {
    if (['name', 'doc', 'expr', 'sql'].includes(entry.name)) {
      const text = scalarText(entry.value);
      if (text) {rule[entry.name] = text;}
    }
  }
  return Object.keys(rule).length > 0 ? rule : undefined;
}

function scopedTypeName(type: string, scope: string, knownTypes: ReadonlySet<string>): string {
  if (type.startsWith('.')) {return type.slice(1);}
  const parts = scope ? scope.split('.') : [];
  for (let index = parts.length; index >= 0; index -= 1) {
    const candidate = [...parts.slice(0, index), type].filter(Boolean).join('.');
    if (knownTypes.has(candidate)) {return candidate;}
  }
  return type;
}

function descriptorType(type: string, scope: string, group: ProtoMessage | undefined,
  maps: DescriptorTypeMaps): MessageValue {
  if (group) {
    return {
      type: enumNumber('google.protobuf.FieldDescriptorProto.Type', { identifier: 'TYPE_GROUP' }),
      typeName: `.${scope ? `${scope}.` : ''}${group.name}`,
    };
  }
  const scalar = scalarDescriptorTypes[type];
  if (scalar) {return { type: enumNumber('google.protobuf.FieldDescriptorProto.Type', { identifier: scalar }) };}
  const fullName = scopedTypeName(type, scope, maps.knownTypes);
  const enumType = maps.enums.has(fullName);
  return {
    type: enumNumber('google.protobuf.FieldDescriptorProto.Type', {
      identifier: enumType ? 'TYPE_ENUM' : 'TYPE_MESSAGE',
    }),
    typeName: `.${fullName}`,
  };
}

function protobufCamelCase(name: string, capitalizeFirst: boolean): string {
  let result = '';
  let capitalize = capitalizeFirst;
  for (const character of name) {
    if (character === '_') {
      capitalize = true;
    } else {
      result += capitalize ? character.toUpperCase() : character;
      capitalize = false;
    }
  }
  return result;
}

function mapEntryName(name: string): string {
  return `${protobufCamelCase(name, true)}Entry`;
}

function protobufBytesDefault(bytes: Uint8Array): string {
  return Array.from(bytes, (byte) => {
    if (byte === 9) {return '\\t';}
    if (byte === 10) {return '\\n';}
    if (byte === 13) {return '\\r';}
    if (byte === 34 || byte === 39 || byte === 92) {return `\\${String.fromCharCode(byte)}`;}
    if (byte >= 32 && byte <= 126) {return String.fromCharCode(byte);}
    return `\\${byte.toString(8).padStart(3, '0')}`;
  }).join('');
}

function fieldDescriptor(field: ProtoField, scope: string, maps: DescriptorTypeMaps,
  optionsMetaName = 'field_meta', oneofIndex?: number, proto3Optional = false,
  extendee?: string): MessageValue {
  const isMap = field.mapKeyType !== undefined;
  const type = isMap ? mapEntryName(field.name) : field.type;
  const value: MessageValue = {
    name: field.name,
    number: field.number,
    ...descriptorType(type, scope, field.group, maps),
  };
  let label = field.label;
  if (oneofIndex !== undefined || proto3Optional) {
    label = 'optional';
  } else if (isMap) {
    label = 'repeated';
  }
  value.label = enumNumber('google.protobuf.FieldDescriptorProto.Label', {
    identifier: labelDescriptorTypes[label],
  });
  if (oneofIndex !== undefined) {value.oneofIndex = oneofIndex;}
  if (proto3Optional) {value.proto3Optional = true;}
  if (extendee) {value.extendee = `.${scopedTypeName(extendee, scope, maps.knownTypes)}`;}
  const defaultOption = field.options.find((option) => option.name === 'default');
  if (defaultOption) {
    value.defaultValue = field.type === 'bytes' && defaultOption.stringValueBytes
      ? protobufBytesDefault(defaultOption.stringValueBytes)
      : scalarText(defaultOption.value) ?? String(defaultOption.value);
  }
  const jsonName = field.options.find((option) => option.name === 'json_name');
  value.jsonName = (jsonName ? scalarText(jsonName.value) : undefined) ?? protobufCamelCase(field.name, false);
  const options = optionMessage('google.protobuf.FieldOptions', field.options, optionsMetaName);
  if (options) {value.options = options;}
  return value;
}

function mapEntryDescriptor(field: ProtoField, scope: string, maps: DescriptorTypeMaps): MessageValue {
  const valueType = descriptorType(field.type, scope, undefined, maps);
  return {
    name: mapEntryName(field.name),
    field: [
      {
        name: 'key',
        number: 1,
        jsonName: 'key',
        label: enumNumber('google.protobuf.FieldDescriptorProto.Label', { identifier: 'LABEL_OPTIONAL' }),
        ...descriptorType(field.mapKeyType!, scope, undefined, maps),
      },
      {
        name: 'value',
        number: 2,
        jsonName: 'value',
        label: enumNumber('google.protobuf.FieldDescriptorProto.Label', { identifier: 'LABEL_OPTIONAL' }),
        ...valueType,
      },
    ],
    options: { mapEntry: true },
  };
}

function messageDescriptor(message: ProtoMessage, parentScope: string, maps: DescriptorTypeMaps,
  syntax: string): MessageValue {
  const scope = parentScope ? `${parentScope}.${message.name}` : message.name;
  const oneofIndexes = new Map(message.oneofs.map((oneof, index) => [oneof.name, index]));
  const oneofs = message.oneofs.map((oneof) => ({
    name: oneof.name,
    ...(optionMessage('google.protobuf.OneofOptions', oneof.options) ? {
      options: optionMessage('google.protobuf.OneofOptions', oneof.options),
    } : {}),
  }));
  const fields: MessageValue[] = [];
  const nestedMessages = [...message.messages];
  const groupNames = new Set(message.fields.flatMap((field) => field.group ? [field.group.name] : []));
  const nestedTypes: { position: { line: number; column: number }; descriptor: MessageValue }[] = [];
  for (const field of message.fields) {
    if (field.mapKeyType !== undefined) {
      nestedTypes.push({ position: field.span.start, descriptor: mapEntryDescriptor(field, scope, maps) });
      fields.push(fieldDescriptor(field, scope, maps));
      continue;
    }
    const oneofIndex = field.oneof === undefined ? undefined : oneofIndexes.get(field.oneof);
    if (oneofIndex !== undefined) {
      fields.push(fieldDescriptor(field, scope, maps, 'field_meta', oneofIndex));
      continue;
    }
    const proto3Optional = syntax === 'proto3' && field.labelSpecified && field.label === 'optional';
    if (proto3Optional) {
      const index = oneofs.length;
      oneofs.push({ name: `_${field.name}` });
      fields.push(fieldDescriptor(field, scope, maps, 'field_meta', index, true));
    } else {
      fields.push(fieldDescriptor(field, scope, maps));
    }
  }
  const groups = message.fields.flatMap((field) => field.group ? [field.group] : []);
  for (const nested of [...nestedMessages.filter((entry) => !groupNames.has(entry.name)), ...groups]) {
    nestedTypes.push({ position: nested.span.start, descriptor: messageDescriptor(nested, scope, maps, syntax) });
  }
  const nestedType = nestedTypes.sort((left, right) =>
    left.position.line - right.position.line || left.position.column - right.position.column).map((entry) => entry.descriptor);
  const enums = message.enums.map((enumeration) => enumDescriptor(enumeration));
  const reservedRange = message.reservedRanges.map((range) => ({ start: range.start, end: range.end + 1 }));
  const extensionRange = message.extensionRanges.map((range) => {
    const options = extensionRangeOptions(range.options);
    return {
      start: range.start,
      end: range.end + 1,
      ...(options ? { options } : {}),
    };
  });
  const extensions = message.extends.flatMap((extension) => extension.fields.map((field) =>
    fieldDescriptor(field, scope, maps, 'field_meta', undefined, false, extension.extendee)));
  const messageOptions = optionMessage('google.protobuf.MessageOptions', message.options, 'message_meta');
  return {
    name: message.name,
    field: fields,
    extension: extensions,
    nestedType,
    enumType: enums,
    extensionRange,
    oneofDecl: oneofs,
    reservedRange,
    reservedName: message.reservedNames,
    ...(messageOptions ? { options: messageOptions } : {}),
  };
}

function extensionRangeOptions(options: readonly ProtoOption[]): MessageValue | undefined {
  return optionMessage('google.protobuf.ExtensionRangeOptions', options);
}

function enumDescriptor(enumeration: ProtoEnum): MessageValue {
  const options = optionMessage('google.protobuf.EnumOptions', enumeration.options, 'enum_meta');
  return {
    name: enumeration.name,
    value: enumeration.values.map((entry) => ({
      name: entry.name,
      number: entry.number,
      ...(optionMessage('google.protobuf.EnumValueOptions', entry.options, 'enum_value_meta') ? {
        options: optionMessage('google.protobuf.EnumValueOptions', entry.options, 'enum_value_meta'),
      } : {}),
    })),
    ...(options ? { options } : {}),
    reservedRange: enumeration.reservedRanges.map((range) => ({ start: range.start, end: range.end })),
    reservedName: enumeration.reservedNames,
  };
}

function serviceDescriptor(service: ProtoService, scope: string, maps: DescriptorTypeMaps): MessageValue {
  const options = optionMessage('google.protobuf.ServiceOptions', service.options);
  return {
    name: service.name,
    method: service.methods.map((method) => ({
      name: method.name,
      inputType: `.${scopedTypeName(method.inputType, scope, maps.knownTypes)}`,
      outputType: `.${scopedTypeName(method.outputType, scope, maps.knownTypes)}`,
      ...(method.clientStreaming ? { clientStreaming: true } : {}),
      ...(method.serverStreaming ? { serverStreaming: true } : {}),
      ...(optionMessage('google.protobuf.MethodOptions', method.options) ? {
        options: optionMessage('google.protobuf.MethodOptions', method.options),
      } : {}),
    })),
    ...(options ? { options } : {}),
  };
}

function fileExtensionDescriptor(extension: ProtoExtend, scope: string, maps: DescriptorTypeMaps): MessageValue[] {
  return extension.fields.map((field) => fieldDescriptor(field, scope, maps, 'field_meta', undefined, false, extension.extendee));
}

function hasSyntaxDeclaration(source: string): boolean {
  const tokens = tokenizeProto(source);
  return tokens.some((token, index) => token.kind === 'identifier' &&
    (token.text === 'syntax' || token.text === 'edition') &&
    tokens[index + 1]?.text === '=');
}

function typeMaps(file: ProtoFile, knownTypes: ReadonlySet<string>, messages: ReadonlyMap<string, ProtoMessage>,
  enums: ReadonlyMap<string, ProtoEnum>): DescriptorTypeMaps {
  const names = new Set(knownTypes);
  for (const declaration of file.declarations) {
    if (declaration.kind === 'message') {collectMapEntryNames(declaration, file.packageName ?? '', names);}
  }
  return { messages, enums, knownTypes: names };
}

function collectMapEntryNames(message: ProtoMessage, parentScope: string, names: Set<string>): void {
  const scope = parentScope ? `${parentScope}.${message.name}` : message.name;
  for (const field of message.fields) {
    if (field.mapKeyType !== undefined) {names.add(`${scope}.${mapEntryName(field.name)}`);}
  }
  for (const nested of message.messages) {collectMapEntryNames(nested, scope, names);}
}

function topLevelTypes(file: ProtoFile, maps: DescriptorTypeMaps): {
  messages: MessageValue[];
  enums: MessageValue[];
  services: MessageValue[];
  extensions: MessageValue[];
} {
  const messages: MessageValue[] = [];
  const enums: MessageValue[] = [];
  const services: MessageValue[] = [];
  const extensions: MessageValue[] = [];
  for (const declaration of file.declarations) {
    switch (declaration.kind) {
      case 'message': messages.push(messageDescriptor(declaration, file.packageName ?? '', maps, file.syntax)); break;
      case 'enum': enums.push(enumDescriptor(declaration)); break;
      case 'service': services.push(serviceDescriptor(declaration, file.packageName ?? '', maps)); break;
      case 'extend': extensions.push(...fileExtensionDescriptor(declaration as ProtoExtend, file.packageName ?? '', maps)); break;
    }
  }
  return { messages, enums, services, extensions };
}

export function serializeProtobufDescriptor(file: ProtoFile, source: string,
  knownTypes: ReadonlySet<string>, messages: ReadonlyMap<string, ProtoMessage>,
  enums: ReadonlyMap<string, ProtoEnum>): string {
  const maps = typeMaps(file, knownTypes, messages, enums);
  const types = topLevelTypes(file, maps);
  const normalImports = file.imports.filter((entry) => entry.modifier !== 'public');
  const publicImports = file.imports.filter((entry) => entry.modifier === 'public');
  const dependencies = [...normalImports, ...publicImports];
  const dependencyIndex = new Map(dependencies.map((entry, index) => [entry, index]));
  const fileOptions = optionMessage('google.protobuf.FileOptions', file.options, 'file_meta');
  const descriptor: MessageValue = {
    name: 'default',
    dependency: dependencies.map((entry) => entry.path),
    messageType: types.messages,
    enumType: types.enums,
    service: types.services,
    extension: types.extensions,
    publicDependency: publicImports.map((entry) => dependencyIndex.get(entry)!),
    weakDependency: dependencies.flatMap((entry, index) => entry.modifier === 'weak' ? [index] : []),
    ...(file.packageName ? { package: file.packageName } : {}),
    ...(fileOptions ? { options: fileOptions } : {}),
    ...(hasSyntaxDeclaration(source) && file.syntax !== 'proto2' ? {
      syntax: file.syntax === 'editions' ? 'editions' : file.syntax,
    } : {}),
    ...(file.edition === undefined ? {} : {
      edition: enumNumber('google.protobuf.Edition', { identifier: `EDITION_${file.edition}` }) ?? file.edition,
    }),
  };
  const bytes = encodeMessage(descriptorSchema, 'google.protobuf.FileDescriptorProto', descriptor, {
    deterministic: true,
    checkRequired: false,
  });
  return Buffer.from(bytes).toString('base64');
}
