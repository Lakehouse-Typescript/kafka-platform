import { createHash } from 'node:crypto';
import { invalidSchema, SchemaRegistryError } from '../domain/errors.js';
import type { CompatibilityResult, SchemaEntity, SchemaTags, SchemaType } from '../domain/types.js';
import type { ParsedSchema, ResolvedSchemaReference, SchemaLocation, SchemaProvider } from './provider.js';
import { assertLogicalSchemaDepth, logicalEnumValuesFromValue, logicalRulesFromValue, logicalSchemaToDdl } from './logical.js';
import type { LogicalField, LogicalSchema, LogicalType } from './logical.js';
import { entityKey, normalizedEntityPath, tagsForEntity, tagsFromValue, toSchemaTags, validateSchemaTags } from './tag-utils.js';

type AvroSchema = string | AvroSchema[] | { [key: string]: unknown };
type AvroObject = { [key: string]: unknown };

const primitives = new Set(['null', 'boolean', 'int', 'long', 'float', 'double', 'bytes', 'string']);
const minAvroLongDefault = Number(-(1n << 63n));
const maxAvroLongDefault = Number((1n << 63n) - 1n);
const promotable: Readonly<Record<string, readonly string[]>> = {
  int: ['long', 'float', 'double'],
  long: ['float', 'double'],
  float: ['double'],
  bytes: ['string'],
  string: ['bytes'],
};

function object(value: unknown): AvroObject | undefined {
  return typeof value === 'object' && value !== null && !Array.isArray(value)
    ? value as AvroObject
    : undefined;
}

function fullName(name: string, namespace: string): string {
  if (name.startsWith('.')) {return name.slice(1);}
  if (name.includes('.')) {return name;}
  return namespace ? `${namespace}.${name}` : name;
}

function definitionName(node: AvroObject, namespace: string): string | undefined {
  if (typeof node.name !== 'string') {return undefined;}
  const nodeNamespace = typeof node.namespace === 'string' ? node.namespace : namespace;
  return fullName(node.name, nodeNamespace);
}

function collectNames(schema: AvroSchema, namespace = '', names = new Map<string, AvroObject>()): Map<string, AvroObject> {
  if (Array.isArray(schema)) {
    for (const branch of schema) {collectNames(branch, namespace, names);}
    return names;
  }
  const node = object(schema);
  if (!node) {return names;}
  const type = node.type;
  let childNamespace = namespace;
  if (typeof type === 'string' && ['record', 'error', 'enum', 'fixed'].includes(type)) {
    const name = definitionName(node, namespace);
    if (name) {
      names.set(name, node);
      const dot = name.lastIndexOf('.');
      childNamespace = dot < 0 ? '' : name.slice(0, dot);
    }
  }
  if (type === 'record' || type === 'error') {
    for (const field of Array.isArray(node.fields) ? node.fields : []) {
      const fieldNode = object(field);
      if (fieldNode && isAvroSchema(fieldNode.type)) {collectNames(fieldNode.type, childNamespace, names);}
    }
  } else if (type === 'array' && isAvroSchema(node.items)) {
    collectNames(node.items, childNamespace, names);
  } else if (type === 'map' && isAvroSchema(node.values)) {
    collectNames(node.values, childNamespace, names);
  } else if (isAvroSchema(type)) {
    collectNames(type, childNamespace, names);
  }
  return names;
}

function namespaceOf(fullName: string): string {
  const separator = fullName.lastIndexOf('.');
  return separator < 0 ? '' : fullName.slice(0, separator);
}

function resolveAvroReferences(
  schema: AvroSchema,
  namespace: string,
  names: Map<string, AvroObject>,
  active: Set<string>,
): AvroSchema {
  if (typeof schema === 'string') {
    if (primitives.has(schema)) {return schema;}
    const name = fullName(schema, namespace);
    const target = names.get(name);
    if (!target || active.has(name)) {return schema;}
    return resolveAvroReferences(target, namespaceOf(name), names, new Set(active).add(name));
  }
  if (Array.isArray(schema)) {
    return schema.map((branch) => resolveAvroReferences(branch, namespace, names, active));
  }

  const type = schema.type;
  if (typeof type === 'string' && !primitives.has(type) &&
    !['record', 'error', 'enum', 'fixed', 'array', 'map'].includes(type)) {
    const name = fullName(type, namespace);
    const target = names.get(name);
    if (target && !active.has(name)) {
      return resolveAvroReferences(target, namespaceOf(name), names, new Set(active).add(name));
    }
  }

  let childNamespace = namespace;
  let childActive = active;
  if (typeof type === 'string' && ['record', 'error', 'enum', 'fixed'].includes(type)) {
    const name = definitionName(schema, namespace);
    if (name) {
      childNamespace = namespaceOf(name);
      childActive = new Set(active).add(name);
    }
  }
  return Object.fromEntries(Object.entries(schema).map(([key, value]) => [key,
    isAvroSchema(value)
      ? resolveAvroReferences(value, childNamespace, names, childActive)
      : value])) as AvroObject;
}

function isAvroSchema(value: unknown): value is AvroSchema {
  return typeof value === 'string' || Array.isArray(value) || object(value) !== undefined;
}

function avroTagTargets(schema: AvroSchema): Map<string, { entity: SchemaEntity; node: AvroObject }> {
  const targets = new Map<string, { entity: SchemaEntity; node: AvroObject }>();
  const visit = (value: AvroSchema, namespace: string): void => {
    if (Array.isArray(value)) {
      for (const branch of value) {visit(branch, namespace);}
      return;
    }
    const node = object(value);
    if (!node) {return;}
    const type = node.type;
    let childNamespace = namespace;
    if (type === 'record' || type === 'error') {
      const name = definitionName(node, namespace);
      if (name) {
        const recordEntity: SchemaEntity = { entityPath: name, entityType: 'sr_record' };
        targets.set(entityKey(recordEntity), { entity: recordEntity, node });
        const dot = name.lastIndexOf('.');
        childNamespace = dot < 0 ? '' : name.slice(0, dot);
        for (const field of Array.isArray(node.fields) ? node.fields : []) {
          const fieldNode = object(field);
          if (!fieldNode || typeof fieldNode.name !== 'string') {continue;}
          const fieldEntity: SchemaEntity = { entityPath: `${name}.${fieldNode.name}`, entityType: 'sr_field' };
          targets.set(entityKey(fieldEntity), { entity: fieldEntity, node: fieldNode });
          if (isAvroSchema(fieldNode.type)) {visit(fieldNode.type, childNamespace);}
        }
      }
    } else if (type === 'array' && isAvroSchema(node.items)) {
      visit(node.items, childNamespace);
    } else if (type === 'map' && isAvroSchema(node.values)) {
      visit(node.values, childNamespace);
    } else if (isAvroSchema(type)) {
      visit(type, childNamespace);
    }
  };
  visit(schema, '');
  return targets;
}

function avroSchemaTags(schema: AvroSchema): SchemaTags[] {
  const targets = avroTagTargets(schema);
  return toSchemaTags([...targets.values()].map(({ entity, node }) => ({
    entity,
    tags: tagsFromValue(node['confluent:tags']),
  })));
}

interface AvroLocationShape extends SchemaLocation {}

function avroLocationShape(schema: AvroSchema, namespace: string, names: Map<string, AvroObject>,
  active: Set<string>): AvroLocationShape {
  if (Array.isArray(schema)) {
    return {
      kind: 'UNION',
      name: null,
      children: schema.map((branch): SchemaLocation => {
        const resolved = resolveNamed(branch, names, namespace);
        const shape = avroLocationShape(branch, namespace, names, active);
        const info = namedType(resolved, namespace);
        const branchName = info.name ?? info.type;
        const branchNode = object(resolved);
        return {
          ...shape,
          name: branchName,
          role: 'BRANCH',
          nativeNames: [branchName],
          ...(branchNode ? { aliases: aliases(branchNode) } : {}),
        };
      }),
    };
  }
  if (typeof schema === 'string') {return avroNamedLocationShape(schema, namespace, names, active);}
  const type = schema.type;
  if (type === 'record' || type === 'error') {
    const name = definitionName(schema, namespace) ?? null;
    if (name && active.has(name)) {throw new SchemaRegistryError(422, 42220, `Recursive schema at '${name}'`);}
    const next = name ? new Set(active).add(name) : active;
    const recordNamespace = name?.includes('.') ? name.slice(0, name.lastIndexOf('.')) : '';
    const fields = Array.isArray(schema.fields) ? schema.fields.map((field): SchemaLocation => {
      const fieldObject = object(field) ?? {};
      const fieldName = typeof fieldObject.name === 'string' ? fieldObject.name : null;
      if (!isAvroSchema(fieldObject.type)) {return {
        name: fieldName,
        kind: 'SCALAR',
        role: 'FIELD',
        nativeNames: fieldName === null ? null : [fieldName],
      };}
      const shape = avroLocationShape(fieldObject.type, recordNamespace, names, next);
      return {
        ...shape,
        name: fieldName,
        role: 'FIELD',
        nativeNames: fieldName === null ? null : [fieldName],
        ...(Array.isArray(fieldObject.aliases)
          ? { aliases: fieldObject.aliases.filter((alias): alias is string => typeof alias === 'string') }
          : {}),
      };
    }) : [];
    return { name, kind: 'STRUCT', entryNames: name === null ? [] : [name], children: fields };
  }
  if (type === 'array' && isAvroSchema(schema.items)) {
    const item = avroLocationShape(schema.items, namespace, names, active);
    return {
      name: null,
      kind: `ARRAY<${item.kind}>`,
      children: [{ ...item, name: null, role: 'ELEMENT', nativeNames: [null] }],
    };
  }
  if (type === 'map' && isAvroSchema(schema.values)) {
    const value = avroLocationShape(schema.values, namespace, names, active);
    return {
      name: null,
      kind: `MAP<SCALAR, ${value.kind}>`,
      children: [
        { name: null, kind: 'SCALAR', role: 'ELEMENT', nativeNames: [null] },
        { ...value, name: null, role: 'ELEMENT', nativeNames: [null] },
      ],
    };
  }
  if (type === 'enum' || type === 'fixed') {
    const name = definitionName(schema, namespace) ?? null;
    return { name, kind: 'SCALAR', entryNames: name === null ? [] : [name] };
  }
  if (primitives.has(String(type))) {return { name: null, kind: 'SCALAR' };}
  if (isAvroSchema(type)) {return avroLocationShape(type, namespace, names, active);}
  return { name: null, kind: 'SCALAR' };
}

function collectReferencedNames(references: readonly ResolvedSchemaReference[], names = new Map<string, AvroObject>(),
  seen = new Set<string>()): Map<string, AvroObject> {
  for (const reference of references) {
    if (reference.schemaType !== 'AVRO') {continue;}
    const key = `${reference.subject}\0${reference.version}`;
    if (seen.has(key)) {continue;}
    seen.add(key);
    let value: unknown;
    try {
      value = JSON.parse(reference.schema) as unknown;
    } catch (cause) {
      throw invalidSchema(`Invalid Avro reference '${reference.name}': ${cause instanceof Error ? cause.message : String(cause)}`);
    }
    if (!isAvroSchema(value)) {throw invalidSchema(`Invalid Avro reference '${reference.name}'`);}
    collectNames(value, '', names);
    collectReferencedNames(reference.references, names, seen);
  }
  return names;
}

const avroNamePattern = /^[A-Za-z_][A-Za-z0-9_]*$/u;

function validateAvroName(name: string, validateNamespace: boolean, label: string): void {
  const parts = name.split('.');
  if ((label === 'field' || label === 'enum symbol') && parts.length > 1) {
    throw invalidSchema(`Invalid Avro ${label} name '${name}'`);
  }
  const simpleName = parts.pop() ?? '';
  if (!avroNamePattern.test(simpleName)) {throw invalidSchema(`Invalid Avro ${label} name '${name}'`);}
  if (validateNamespace && parts.some((part) => !avroNamePattern.test(part))) {
    throw invalidSchema(`Invalid Avro namespace '${parts.join('.')}'`);
  }
}

function avroNamedLocationShape(schema: string, namespace: string, names: Map<string, AvroObject>,
  active: Set<string>): AvroLocationShape {
  if (primitives.has(schema)) {return { kind: 'SCALAR', name: null };}
  const name = fullName(schema, namespace);
  const target = names.get(name);
  if (!target) {throw invalidSchema(`Unknown Avro name '${schema}'`);}
  if (active.has(name)) {throw new SchemaRegistryError(422, 42220, `Recursive schema at '${name}'`);}
  const next = new Set(active).add(name);
  const resolvedNamespace = name.includes('.') ? name.slice(0, name.lastIndexOf('.')) : '';
  const shape = avroLocationShape(target, resolvedNamespace, names, next);
  return {
    ...shape,
    typeUse: {
      name,
      aliases: aliases(target).map((alias) => alias.startsWith('.')
        ? alias.slice(1)
        : fullName(alias, resolvedNamespace)),
    },
  };
}

function validateAvroDefault(schema: AvroSchema, value: unknown, namespace: string,
  names: Map<string, AvroObject>, path: string, active = new Set<string>()): void {
  if (Array.isArray(schema)) {
    if (schema.length === 0) {throw invalidSchema(`Invalid default for Avro field '${path}'`);}
    validateAvroDefault(schema[0]!, value, namespace, names, path, active);
    return;
  }
  if (typeof schema === 'string') {
    if (primitives.has(schema)) {
      if (!validAvroPrimitiveDefault(schema, value)) {throw invalidSchema(`Invalid default for Avro field '${path}'`);}
      return;
    }
    const name = fullName(schema, namespace);
    const target = names.get(name);
    if (!target) {throw invalidSchema(`Unknown Avro name '${schema}'`);}
    if (active.has(name)) {throw invalidSchema(`Invalid recursive default for Avro field '${path}'`);}
    validateAvroDefault(target, value, namespaceOf(name), names, path, new Set(active).add(name));
    return;
  }

  const type = schema.type;
  if (typeof type !== 'string') {
    if (isAvroSchema(type)) {validateAvroDefault(type, value, namespace, names, path, active);}
    else {throw invalidSchema(`Invalid default for Avro field '${path}'`);}
    return;
  }
  if (primitives.has(type)) {
    if (!validAvroPrimitiveDefault(type, value)) {throw invalidSchema(`Invalid default for Avro field '${path}'`);}
    return;
  }
  if (type === 'record' || type === 'error') {
    validateAvroRecordDefault(schema, value, namespace, names, path, active);
    return;
  }
  if (['enum', 'fixed', 'array', 'map'].includes(type)) {
    validateAvroContainerDefault(schema, type, value, namespace, names, path, active);
    return;
  }
  const name = fullName(type, namespace);
  const target = names.get(name);
  if (target && !active.has(name)) {
    validateAvroDefault(target, value, namespaceOf(name), names, path, new Set(active).add(name));
    return;
  }
  throw invalidSchema(`Invalid default for Avro field '${path}'`);
}

function validateAvroContainerDefault(schema: AvroObject, type: string, value: unknown, namespace: string,
  names: Map<string, AvroObject>, path: string, active: Set<string>): void {
  if (type === 'enum') {
    if (typeof value !== 'string' || !Array.isArray(schema.symbols) || !schema.symbols.includes(value)) {
      throw invalidSchema(`Invalid enum default for Avro field '${path}'`);
    }
    return;
  }
  if (type === 'fixed') {
    if (typeof value !== 'string' || typeof schema.size !== 'number' || value.length !== schema.size) {
      throw invalidSchema(`Invalid fixed default for Avro field '${path}'`);
    }
    return;
  }
  if (type === 'array') {
    if (!Array.isArray(value) || !isAvroSchema(schema.items)) {throw invalidSchema(`Invalid array default for Avro field '${path}'`);}
    value.forEach((entry, index) => validateAvroDefault(schema.items as AvroSchema, entry, namespace, names,
      `${path}[${index}]`, active));
    return;
  }
  if (type === 'map') {
    if (typeof value !== 'object' || value === null || Array.isArray(value) || !isAvroSchema(schema.values)) {
      throw invalidSchema(`Invalid map default for Avro field '${path}'`);
    }
    for (const [key, entry] of Object.entries(value)) {
      validateAvroDefault(schema.values as AvroSchema, entry, namespace, names, `${path}.${key}`, active);
    }
    return;
  }
}

function validateAvroRecordDefault(schema: AvroObject, value: unknown, namespace: string,
  names: Map<string, AvroObject>, path: string, active: Set<string>): void {
  if (typeof value !== 'object' || value === null || Array.isArray(value)) {
    throw invalidSchema(`Invalid record default for Avro field '${path}'`);
  }
  const name = definitionName(schema, namespace) ?? String(schema.name);
  if (active.has(name)) {throw invalidSchema(`Invalid recursive default for Avro field '${path}'`);}
  const recordNamespace = namespaceOf(name);
  const fields = Array.isArray(schema.fields) ? schema.fields : [];
  for (const rawField of fields) {
    const field = object(rawField);
    if (!field || typeof field.name !== 'string' || !isAvroSchema(field.type) || !Object.hasOwn(value, field.name)) {
      throw invalidSchema(`Invalid record default for Avro field '${path}'`);
    }
    validateAvroDefault(field.type, (value as AvroObject)[field.name], recordNamespace, names,
      `${path}.${field.name}`, new Set(active).add(name));
  }
  return;
}

function validAvroPrimitiveDefault(type: string, value: unknown): boolean {
  switch (type) {
    case 'null': return value === null;
    case 'boolean': return typeof value === 'boolean';
    case 'int': return typeof value === 'number' && Number.isInteger(value) && value >= -0x8000_0000 && value <= 0x7fff_ffff;
    case 'long': return typeof value === 'number' && Number.isInteger(value) &&
      value >= minAvroLongDefault && value <= maxAvroLongDefault;
    case 'float':
    case 'double': return typeof value === 'number' && Number.isFinite(value);
    case 'bytes':
    case 'string': return typeof value === 'string';
    default: return false;
  }
}

function validateFiniteAvroValue(schema: AvroSchema): void {
  const names = collectNames(schema);
  const records = new Map([...names].filter(([, node]) => node.type === 'record' || node.type === 'error'));
  const buildable = new Set<string>();
  const requiredRecords = (value: AvroSchema, namespace: string): string[] | undefined => {
    const branches = Array.isArray(value) ? value : [value];
    const required: string[] = [];
    for (const branch of branches) {
      if (typeof branch === 'string') {
        if (primitives.has(branch)) {return undefined;}
        const name = fullName(branch, namespace);
        const named = names.get(name);
        if (named?.type === 'record' || named?.type === 'error') {required.push(name);}
        else {return undefined;}
      } else {
        const node = object(branch);
        const type = node?.type;
        if (type === 'record' || type === 'error') {
          const name = definitionName(node!, namespace);
          if (name) {required.push(name);}
        } else {
          return undefined;
        }
      }
    }
    return required;
  };
  const requirements = new Map<string, string[][]>();
  for (const [name, record] of records) {
    const recordNamespace = namespaceOf(name);
    const fields = Array.isArray(record.fields) ? record.fields : [];
    requirements.set(name, fields.flatMap((rawField) => {
      const field = object(rawField);
      if (!field || !isAvroSchema(field.type)) {return [];}
      const required = requiredRecords(field.type, recordNamespace);
      return required === undefined ? [] : [required];
    }));
  }
  for (const [name, required] of requirements) {
    if (required.length === 0) {
      buildable.add(name);
    }
  }
  let changed = true;
  while (changed) {
    changed = false;
    for (const [name, required] of requirements) {
      if (!buildable.has(name) && required.every((alternatives) => alternatives.some((entry) => buildable.has(entry)))) {
        buildable.add(name);
        changed = true;
      }
    }
  }
  const finite = (value: AvroSchema, namespace: string, active: Set<string>): boolean => {
    if (Array.isArray(value)) {return value.some((branch) => finite(branch, namespace, active));}
    if (typeof value === 'string') {
      if (primitives.has(value)) {return true;}
      const name = fullName(value, namespace);
      const target = names.get(name);
      if (target?.type === 'record' || target?.type === 'error') {return buildable.has(name);}
      return true;
    }
    const type = value.type;
    if (type === 'record' || type === 'error') {
      const name = definitionName(value, namespace);
      return name !== undefined && buildable.has(name);
    }
    if (type === 'array' || type === 'map' || type === 'enum' || type === 'fixed' ||
      (typeof type === 'string' && primitives.has(type))) {return true;}
    if (Array.isArray(type)) {return type.some((branch) => isAvroSchema(branch) && finite(branch, namespace, active));}
    if (typeof type === 'string') {
      const name = fullName(type, namespace);
      const target = names.get(name);
      if (!target || active.has(name)) {return true;}
      return finite(target, namespaceOf(name), new Set(active).add(name));
    }
    return isAvroSchema(type) ? finite(type, namespace, active) : false;
  };
  if (!finite(schema, '', new Set())) {
    const root = object(schema);
    const name = root && (root.type === 'record' || root.type === 'error')
      ? definitionName(root, '') ?? String(root.name)
      : 'root';
    throw invalidSchema(`Schema has no finite value: ${name}`);
  }
}

function validateAvro(schema: AvroSchema, names = new Map<string, AvroObject>(), validateAsNew = true): void {
  collectNames(schema, '', names);
  const visit = (value: AvroSchema, namespace: string): void => {
    if (typeof value === 'string') {
      if (!primitives.has(value) && !names.has(fullName(value, namespace))) {
        throw invalidSchema(`Unknown Avro name '${value}'`);
      }
      return;
    }
    if (Array.isArray(value)) {
      if (value.length === 0) {throw invalidSchema('An Avro union must contain at least one branch');}
      const seen = new Set<string>();
      for (const branch of value) {
        if (Array.isArray(branch)) {throw invalidSchema('An Avro union cannot contain another union');}
        const key = branchKey(branch, namespace);
        if (seen.has(key)) {throw invalidSchema(`Duplicate Avro union branch '${key}'`);}
        seen.add(key);
        visit(branch, namespace);
      }
      return;
    }
    const type = value.type;
    if (typeof type !== 'string') {
      if (isAvroSchema(type)) {visit(type, namespace);}
      else {throw invalidSchema('Avro schema objects require a string type');}
      return;
    }
    if (primitives.has(type)) {return;}
    if (type === 'record' || type === 'error') {
      validateRecord(value, namespace);
      return;
    }
    if (type === 'enum' || type === 'fixed') {
      validateNamedAvroType(value, namespace, type, validateAsNew);
      return;
    }
    if (type === 'array') {
      if (!isAvroSchema(value.items)) {throw invalidSchema('Avro arrays require an items schema');}
      visit(value.items, namespace);
      return;
    }
    if (type === 'map') {
      if (!isAvroSchema(value.values)) {throw invalidSchema('Avro maps require a values schema');}
      visit(value.values, namespace);
      return;
    }
    if (type === 'union' && Array.isArray(value)) {return;}
    if (names.has(fullName(type, namespace))) {return;}
    throw invalidSchema(`Unknown Avro type '${type}'`);
  };
  function validateRecord(value: AvroObject, namespace: string): void {
    const name = definitionName(value, namespace);
    if (!name) {throw invalidSchema('Avro records require a name');}
    validateAvroName(name, validateAsNew, 'record');
    if (!Array.isArray(value.fields)) {throw invalidSchema(`Avro record '${name}' requires fields`);}
    const childNamespace = name.includes('.') ? name.slice(0, name.lastIndexOf('.')) : '';
    const seenFields = new Set<string>();
    for (const field of value.fields) {
      const fieldObject = object(field);
      if (!fieldObject || typeof fieldObject.name !== 'string' || !isAvroSchema(fieldObject.type)) {
        throw invalidSchema(`Avro record '${name}' has an invalid field`);
      }
      validateAvroName(fieldObject.name, false, 'field');
      if (seenFields.has(fieldObject.name)) {throw invalidSchema(`Duplicate Avro field '${fieldObject.name}'`);}
      seenFields.add(fieldObject.name);
      visit(fieldObject.type, childNamespace);
      if (validateAsNew && Object.hasOwn(fieldObject, 'default')) {
        validateAvroDefault(fieldObject.type, fieldObject.default, childNamespace, names,
          `${name}.${fieldObject.name}`);
      }
    }
    return;
  }
  visit(schema, '');
}

function validateNamedAvroType(value: AvroObject, namespace: string, type: string, validateAsNew: boolean): void {
  if (type === 'enum') {
    if (!definitionName(value, namespace) || !Array.isArray(value.symbols) || value.symbols.length === 0 ||
      value.symbols.some((symbol) => typeof symbol !== 'string')) {
      throw invalidSchema('Avro enums require a name and string symbols');
    }
    validateAvroName(definitionName(value, namespace)!, validateAsNew, 'enum');
    for (const symbol of value.symbols as string[]) {validateAvroName(symbol, false, 'enum symbol');}
    if (new Set(value.symbols).size !== value.symbols.length) {throw invalidSchema('Avro enum symbols must be unique');}
    return;
  }
  if (type === 'fixed') {
    if (!definitionName(value, namespace) || !Number.isSafeInteger(value.size) || Number(value.size) <= 0) {
      throw invalidSchema('Avro fixed types require a name and positive size');
    }
    validateAvroName(definitionName(value, namespace)!, validateAsNew, 'fixed');
    return;
  }
}

function branchKey(schema: AvroSchema, namespace: string): string {
  if (typeof schema === 'string') {return primitives.has(schema) ? schema : fullName(schema, namespace);}
  if (Array.isArray(schema)) {return 'union';}
  const type = typeof schema.type === 'string' ? schema.type : 'unknown';
  return ['record', 'error', 'enum', 'fixed'].includes(type)
    ? definitionName(schema, namespace) ?? type
    : type;
}

function parsingCanonicalForm(schema: AvroSchema, namespace = ''): unknown {
  if (typeof schema === 'string') {
    return primitives.has(schema) ? schema : fullName(schema, namespace);
  }
  if (Array.isArray(schema)) {return schema.map((branch) => parsingCanonicalForm(branch, namespace));}
  const type = schema.type;
  if (typeof type !== 'string') {return parsingCanonicalForm(type as AvroSchema, namespace);}
  if (type === 'record' || type === 'error') {
    const name = definitionName(schema, namespace) ?? String(schema.name);
    const childNamespace = name.includes('.') ? name.slice(0, name.lastIndexOf('.')) : '';
    return {
      name,
      type: 'record',
      fields: (Array.isArray(schema.fields) ? schema.fields : []).map((field) => {
        const fieldObject = object(field) ?? {};
        return { name: fieldObject.name, type: parsingCanonicalForm(fieldObject.type as AvroSchema, childNamespace) };
      }),
    };
  }
  if (type === 'enum') {
    return { name: definitionName(schema, namespace), type, symbols: schema.symbols };
  }
  if (type === 'fixed') {
    return { name: definitionName(schema, namespace), type, size: schema.size };
  }
  if (type === 'array') {return { type, items: parsingCanonicalForm(schema.items as AvroSchema, namespace) };}
  if (type === 'map') {return { type, values: parsingCanonicalForm(schema.values as AvroSchema, namespace) };}
  return primitives.has(type) ? type : fullName(type, namespace);
}

function resolveNamed(schema: AvroSchema, names: Map<string, AvroObject>, namespace: string): AvroSchema {
  if (typeof schema !== 'string' || primitives.has(schema)) {return schema;}
  return names.get(fullName(schema, namespace)) ?? schema;
}

function namedType(schema: AvroSchema, namespace: string): { type: string; name?: string; namespace: string } {
  const node = object(schema);
  if (!node) {return { type: typeof schema === 'string' ? schema : 'union', namespace };}
  const type = typeof node.type === 'string' ? node.type : 'unknown';
  const name = ['record', 'error', 'enum', 'fixed'].includes(type) ? definitionName(node, namespace) : undefined;
  return { type, ...(name ? { name } : {}), namespace: name?.includes('.') ? name.slice(0, name.lastIndexOf('.')) : namespace };
}

function aliases(node: AvroObject): string[] {
  return Array.isArray(node.aliases) ? node.aliases.filter((alias): alias is string => typeof alias === 'string') : [];
}

function avroLogicalPrimitive(type: string, node: AvroObject): LogicalType {
  const logicalType = typeof node.logicalType === 'string' ? node.logicalType : '';
  if (type === 'null') {return { type: 'VARIANT', nullable: true };}
  if (logicalType === 'decimal') {
    return {
      type: 'DECIMAL', nullable: false,
      ...(typeof node.precision === 'number' ? { precision: node.precision } : {}),
      scale: typeof node.scale === 'number' ? node.scale : 0,
    };
  }
  if (logicalType === 'date') {return { type: 'DATE', nullable: false };}
  if (logicalType === 'time-millis') {return { type: 'TIME', nullable: false, precision: 3 };}
  if (logicalType === 'time-micros') {return { type: 'TIME', nullable: false, precision: 6 };}
  if (logicalType === 'time-nanos') {return { type: 'TIME', nullable: false, precision: 9 };}
  if (logicalType.startsWith('timestamp-')) {
    let precision = 9;
    if (logicalType.endsWith('millis')) {
      precision = 3;
    } else if (logicalType.endsWith('micros')) {
      precision = 6;
    }
    return { type: logicalType.includes('local-timestamp') ? 'TIMESTAMP' : 'TIMESTAMP_LTZ', nullable: false, precision };
  }
  if (logicalType === 'uuid') {return { type: 'VARCHAR', nullable: false, length: Number.MAX_SAFE_INTEGER };}
  if (type === 'boolean') {return { type: 'BOOLEAN', nullable: false };}
  if (type === 'int') {return { type: 'INT', nullable: false };}
  if (type === 'long') {return { type: 'BIGINT', nullable: false };}
  if (type === 'float') {return { type: 'FLOAT', nullable: false };}
  if (type === 'double') {return { type: 'DOUBLE', nullable: false };}
  if (type === 'string') {return { type: 'VARCHAR', nullable: false, length: Number.MAX_SAFE_INTEGER };}
  if (type === 'bytes') {return { type: 'VARBINARY', nullable: false, length: Number.MAX_SAFE_INTEGER };}
  if (type === 'fixed') {
    return { type: 'BINARY', nullable: false, length: typeof node.size === 'number' ? node.size : 0 };
  }
  return { type: 'VARIANT', nullable: false };
}

function avroLogicalSchema(schema: ParsedSchema): LogicalSchema {
  const root = schema.value as AvroSchema;
  const names = collectReferencedNames(schema.resolvedReferences ?? []);
  collectNames(root, '', names);
  const metadata = (node: AvroObject): Pick<LogicalType, 'comment' | 'tags' | 'params' | 'rules'> => {
    const tags = Array.isArray(node['confluent:tags'])
      ? node['confluent:tags'].filter((tag): tag is string => typeof tag === 'string') : [];
    const params = object(node['confluent:params']);
    const rules = logicalRulesFromValue(node['confluent:rules']);
    return {
      ...(typeof node.doc === 'string' ? { comment: node.doc } : {}),
      ...(tags.length ? { tags } : {}),
      ...(params ? { params: Object.fromEntries(Object.entries(params).map(([key, value]) => [key, String(value)])) } : {}),
      ...(rules.length ? { rules } : {}),
    };
  };
  const convert = (input: AvroSchema, namespace: string, active: Set<string>): LogicalType => {
    if (Array.isArray(input)) {return convertUnion(input, namespace, active);}
    if (typeof input === 'string') {
      if (primitives.has(input)) {return avroLogicalPrimitive(input, {});}
      const name = fullName(input, namespace);
      return { type: 'NAMED_TYPE_REF', nullable: false, ref: name };
    }
    const node = object(input) ?? {};
    if (typeof node.type !== 'string') {
      if (isAvroSchema(node.type)) {return convert(node.type, namespace, active);}
      return { type: 'VARIANT', nullable: false };
    }
    const type = node.type;
    if (type === 'record' || type === 'error') {
      const name = definitionName(node, namespace);
      const next = name ? new Set(active).add(name) : active;
      const childNamespace = name ? namespaceOf(name) : namespace;
      const fields = (Array.isArray(node.fields) ? node.fields : []).flatMap((field): LogicalField[] => {
        const fieldNode = object(field);
        if (!fieldNode || typeof fieldNode.name !== 'string' || !isAvroSchema(fieldNode.type)) {return [];}
        const aliasesValue = Array.isArray(fieldNode.aliases)
          ? fieldNode.aliases.filter((alias): alias is string => typeof alias === 'string') : [];
        return [{
          name: fieldNode.name,
          schema: convert(fieldNode.type, childNamespace, next),
          hasDefault: Object.hasOwn(fieldNode, 'default'),
          ...(Object.hasOwn(fieldNode, 'default') ? { defaultValue: fieldNode.default } : {}),
          ...(aliasesValue.length > 0 ? { aliases: aliasesValue } : {}),
          ...metadata(fieldNode),
        }];
      });
      return { type: 'STRUCT', nullable: false, ...(name ? { name } : {}), ...metadata(node), fields };
    }
    if (type === 'enum') {
      const symbols = Array.isArray(node.symbols) ? node.symbols.filter((value): value is string => typeof value === 'string') : [];
      const enumValues = logicalEnumValuesFromValue(node['confluent:enum'], symbols);
      return { type: 'ENUM', nullable: false, ...(definitionName(node, namespace) ? { name: definitionName(node, namespace)! } : {}),
        ...metadata(node), symbols, ...(enumValues ? { enumValues } : {}) };
    }
    if (type === 'array' && isAvroSchema(node.items)) {
      return { type: 'ARRAY', nullable: false, element: convert(node.items, namespace, active) };
    }
    if (type === 'map' && isAvroSchema(node.values)) {
      return {
        type: 'MAP', nullable: false,
        key: { type: 'VARCHAR', nullable: false, length: Number.MAX_SAFE_INTEGER },
        value: convert(node.values, namespace, active),
      };
    }
    if (type === 'fixed' || primitives.has(type)) {return avroLogicalPrimitive(type, node);}
    if (type === 'null') {return { type: 'VARIANT', nullable: true };}
    const name = fullName(type, namespace);
    if (names.has(name)) {return { type: 'NAMED_TYPE_REF', nullable: false, ref: name };}
    return { type: 'VARIANT', nullable: false };
  };
  function convertUnion(input: AvroSchema[], namespace: string, active: Set<string>): LogicalType {
    const nullBranch = input.some((branch) => branch === 'null' || object(branch)?.type === 'null');
    const branches = input.filter((branch) => branch !== 'null' && object(branch)?.type !== 'null');
    if (branches.length === 1) {
      const child = convert(branches[0]!, namespace, active);
      return { ...child, nullable: nullBranch || child.nullable !== false };
    }
    return {
      type: 'UNION', nullable: nullBranch,
      branches: branches.map((branch): LogicalField => {
        const resolved = resolveNamed(branch, names, namespace);
        const info = namedType(resolved, namespace);
        const converted = convert(branch, namespace, active);
        const name = info.name ?? info.type;
        const branchObject = object(resolved);
        return {
          name,
          schema: converted,
          ...(branchObject && Array.isArray(branchObject.aliases)
            ? { aliases: branchObject.aliases.filter((alias): alias is string => typeof alias === 'string') } : {}),
        };
      }),
    };
  }
  const namedTypes: Record<string, LogicalType> = {};
  for (const [name, node] of names) {
    namedTypes[name] = convert(node, namespaceOf(name), new Set([name]));
  }
  const rootName = object(root) ? definitionName(object(root)!, '') : undefined;
  const namespace = rootName ? namespaceOf(rootName) : '';
  return { root: convert(root, '', new Set()), namedTypes, ...(namespace ? { namespace } : {}) };
}

function nameMatches(writer: AvroSchema, reader: AvroSchema, writerNs: string, readerNs: string): boolean {
  const writerInfo = namedType(writer, writerNs);
  const readerInfo = namedType(reader, readerNs);
  if (!writerInfo.name || !readerInfo.name) {return false;}
  return writerInfo.name === readerInfo.name || aliases(object(reader) ?? {}).some((alias) =>
    fullName(alias, readerInfo.namespace) === writerInfo.name);
}

function canRead(writer: AvroSchema, reader: AvroSchema, writerNs: string, readerNs: string,
  writerNames: Map<string, AvroObject>, readerNames: Map<string, AvroObject>, seen: Set<string>): boolean {
  if (Array.isArray(reader)) {
    if (Array.isArray(writer)) {
      return writer.every((branch) => reader.some((candidate) =>
        canRead(branch, candidate, writerNs, readerNs, writerNames, readerNames, seen)));
    }
    return reader.some((branch) => canRead(writer, branch, writerNs, readerNs, writerNames, readerNames, seen));
  }
  if (Array.isArray(writer)) {
    return writer.every((branch) => canRead(branch, reader, writerNs, readerNs, writerNames, readerNames, seen));
  }

  const resolvedWriter = resolveNamed(writer, writerNames, writerNs);
  const resolvedReader = resolveNamed(reader, readerNames, readerNs);
  const writerInfo = namedType(resolvedWriter, writerNs);
  const readerInfo = namedType(resolvedReader, readerNs);
  const writerNode = object(resolvedWriter);
  const readerNode = object(resolvedReader);
  const writerType = writerNode && typeof writerNode.type === 'string' ? writerNode.type : writerInfo.type;
  const readerType = readerNode && typeof readerNode.type === 'string' ? readerNode.type : readerInfo.type;

  if (writerType !== readerType) {
    return (promotable[writerType] ?? []).includes(readerType);
  }
  if (primitives.has(writerType)) {return true;}

  if (writerType === 'record' || writerType === 'error') {
    return canReadRecord(resolvedWriter, resolvedReader, writerNode, readerNode, writerInfo, readerInfo, writerType, readerType,
      writerNs, readerNs, writerNames, readerNames, seen);
  }
  if (writerType === 'enum') {
    return canReadEnum(resolvedWriter, resolvedReader, writerNode, readerNode, writerNs, readerNs);
  }
  if (writerType === 'fixed') {
    return Boolean(writerNode && readerNode && nameMatches(resolvedWriter, resolvedReader, writerNs, readerNs) &&
      writerNode.size === readerNode.size);
  }
  if (writerType === 'array' || writerType === 'map') {
    const property = writerType === 'array' ? 'items' : 'values';
    return canReadCollection(writerNode, readerNode, property, writerInfo.namespace, readerInfo.namespace,
      writerNames, readerNames, seen);
  }
  return false;
}

function canReadEnum(resolvedWriter: AvroSchema, resolvedReader: AvroSchema,
  writerNode: AvroObject | undefined, readerNode: AvroObject | undefined,
  writerNs: string, readerNs: string): boolean {
  if (!writerNode || !readerNode || !nameMatches(resolvedWriter, resolvedReader, writerNs, readerNs)) {return false;}
  const writerSymbols = Array.isArray(writerNode.symbols) ? writerNode.symbols : [];
  const readerSymbols = new Set(Array.isArray(readerNode.symbols) ? readerNode.symbols : []);
  return writerSymbols.every((symbol) => readerSymbols.has(symbol)) || Object.hasOwn(readerNode, 'default');
}

function canReadCollection(writer: AvroObject | undefined, reader: AvroObject | undefined,
  property: 'items' | 'values', writerNs: string, readerNs: string,
  writerNames: Map<string, AvroObject>, readerNames: Map<string, AvroObject>, seen: Set<string>): boolean {
  if (!writer || !reader || !isAvroSchema(writer[property]) || !isAvroSchema(reader[property])) {return false;}
  return canRead(writer[property], reader[property], writerNs, readerNs, writerNames, readerNames, seen);
}

function canReadRecord(resolvedWriter: AvroSchema, resolvedReader: AvroSchema,
  writerNode: AvroObject | undefined, readerNode: AvroObject | undefined,
  writerInfo: ReturnType<typeof namedType>, readerInfo: ReturnType<typeof namedType>,
  writerType: string, readerType: string,
  writerNs: string, readerNs: string, writerNames: Map<string, AvroObject>,
  readerNames: Map<string, AvroObject>, seen: Set<string>): boolean {
  if (!writerNode || !readerNode || !nameMatches(resolvedWriter, resolvedReader, writerNs, readerNs)) {return false;}
  const pair = `${writerInfo.name ?? writerType}->${readerInfo.name ?? readerType}`;
  if (seen.has(pair)) {return true;}
  const nextSeen = new Set(seen).add(pair);
  const nextWriterNs = writerInfo.namespace;
  const nextReaderNs = readerInfo.namespace;
  const writerFields = Array.isArray(writerNode.fields) ? writerNode.fields.map(object).filter((x): x is AvroObject => x !== undefined) : [];
  const readerFields = Array.isArray(readerNode.fields) ? readerNode.fields.map(object).filter((x): x is AvroObject => x !== undefined) : [];
  return readerFields.every((readField) => {
    const fieldName = typeof readField.name === 'string' ? readField.name : '';
    const fieldAliases = aliases(readField);
    const writeField = writerFields.find((candidate) => candidate.name === fieldName ||
      (typeof candidate.name === 'string' && fieldAliases.includes(candidate.name)));
    if (!writeField) {return Object.hasOwn(readField, 'default');}
    if (!isAvroSchema(writeField.type) || !isAvroSchema(readField.type)) {return false;}
    return canRead(writeField.type, readField.type, nextWriterNs, nextReaderNs,
      writerNames, readerNames, nextSeen);
  });
}

export class AvroSchemaProvider implements SchemaProvider {
  readonly schemaType: SchemaType = 'AVRO';

  formatSchema(schema: ParsedSchema, format: string): string {
    const normalizedFormat = format.trim().toUpperCase();
    if (normalizedFormat === 'LOGICAL') {return logicalSchemaToDdl(avroLogicalSchema(schema), this.schemaType);}
    if (normalizedFormat !== 'RESOLVED') {return schema.canonical;}
    const value = schema.value as AvroSchema;
    const names = collectReferencedNames(schema.resolvedReferences ?? []);
    collectNames(value, '', names);
    return JSON.stringify(resolveAvroReferences(value, '', names, new Set()));
  }

  parse(source: string, normalize = false, references: readonly ResolvedSchemaReference[] = [],
    validateAsNew = true): ParsedSchema {
    let value: unknown;
    try {
      value = JSON.parse(source) as unknown;
    } catch (cause) {
      throw invalidSchema(`Invalid Avro schema JSON: ${cause instanceof Error ? cause.message : String(cause)}`);
    }
    if (!isAvroSchema(value)) {throw invalidSchema('Avro schema must be a JSON schema value');}
    const names = collectReferencedNames(references);
    validateAvro(value, names, validateAsNew);
    const root = object(value);
    const topLevelFields = root?.type === 'record' || root?.type === 'error'
      ? (Array.isArray(root.fields) ? root.fields : []).flatMap((field) => {
        const fieldObject = object(field);
        return typeof fieldObject?.name === 'string' ? [fieldObject.name] : [];
      })
      : [];
    const canonical = normalize
      ? JSON.stringify(parsingCanonicalForm(value))
      : JSON.stringify(value);
    return {
      schemaType: this.schemaType,
      source,
      canonical,
      value,
      topLevelFields,
      resolvedReferences: references,
      schemaTags: avroSchemaTags(value),
    };
  }

  validate(schema: ParsedSchema): void {
    validateFiniteAvroValue(schema.value as AvroSchema);
  }

  updateSchemaTags(source: string, additions: readonly SchemaTags[], removals: readonly SchemaTags[],
    options: { ignoreMissing?: boolean } = {}): string {
    validateSchemaTags(additions, 'schemaTagsToAdd');
    validateSchemaTags(removals, 'schemaTagsToRemove');
    if (additions.length === 0 && removals.length === 0) {return source;}
    let value: unknown;
    try {
      value = JSON.parse(source) as unknown;
    } catch (cause) {
      throw invalidSchema(`Invalid Avro schema JSON: ${cause instanceof Error ? cause.message : String(cause)}`);
    }
    if (!isAvroSchema(value)) {throw invalidSchema('Avro schema must be a JSON schema value');}
    const targets = avroTagTargets(value);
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
    for (const key of new Set([...groupedAdds.keys(), ...groupedRemoves.keys()])) {
      const target = targets.get(key);
      if (!target) {
        if (options.ignoreMissing && groupedAdds.has(key) && !groupedRemoves.has(key)) {continue;}
        const entry = [...additions, ...removals].find((candidate) => entityKey(candidate.schemaEntity) === key);
        throw invalidSchema(`No matching schema entity '${entry ? normalizedEntityPath(entry.schemaEntity) : key}' found in the Avro schema`);
      }
      const tags = tagsForEntity(
        tagsFromValue(target.node['confluent:tags']),
        groupedAdds.get(key) ?? [],
        groupedRemoves.get(key) ?? [],
      );
      if (tags.length > 0) {target.node['confluent:tags'] = tags;}
      else {delete target.node['confluent:tags'];}
    }
    return JSON.stringify(value);
  }

  locationTree(schema: ParsedSchema): SchemaLocation {
    const value = schema.value as AvroSchema;
    const names = collectReferencedNames(schema.resolvedReferences ?? []);
    collectNames(value, '', names);
    const root = avroLocationShape(value, '', names, new Set());
    const rootLocation = { ...root };
    delete rootLocation.typeUse;
    return rootLocation;
  }

  toLogicalSchema(schema: ParsedSchema): LogicalSchema {
    if (schema.schemaType !== this.schemaType) {throw invalidSchema('Schema types do not match');}
    const logical = avroLogicalSchema(schema);
    assertLogicalSchemaDepth(logical);
    return logical;
  }

  checkCompatibility(writer: ParsedSchema, reader: ParsedSchema): CompatibilityResult {
    if (writer.schemaType !== this.schemaType || reader.schemaType !== this.schemaType) {
      return { isCompatible: false, messages: ['Schema types do not match'] };
    }
    const writerValue = writer.value as AvroSchema;
    const readerValue = reader.value as AvroSchema;
    const writerNames = collectReferencedNames(writer.resolvedReferences ?? []);
    const readerNames = collectReferencedNames(reader.resolvedReferences ?? []);
    collectNames(writerValue, '', writerNames);
    collectNames(readerValue, '', readerNames);
    const compatible = canRead(
      writerValue,
      readerValue,
      '',
      '',
      writerNames,
      readerNames,
      new Set(),
    );
    return {
      isCompatible: compatible,
      messages: compatible ? [] : ['Reader schema cannot read all data written with the writer schema'],
    };
  }
}

export function schemaFingerprint(schemaType: SchemaType, canonicalSchema: string): string {
  return createHash('sha256').update(schemaType).update('\0').update(canonicalSchema).digest('hex');
}
