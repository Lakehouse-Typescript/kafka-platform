import { createRequire } from 'node:module';
import { Ajv } from 'ajv';
import { Ajv2019 } from 'ajv/dist/2019.js';
import { Ajv2020 } from 'ajv/dist/2020.js';
import { invalidSchema, SchemaRegistryError } from '../domain/errors.js';
import type { CompatibilityPolicy, CompatibilityResult, SchemaEntity, SchemaTags, SchemaType } from '../domain/types.js';
import type { ParsedSchema, ResolvedSchemaReference, SchemaLocation, SchemaProvider } from './provider.js';
import { assertLogicalSchemaDepth, logicalEnumValuesFromValue, logicalRulesFromValue, logicalSchemaToDdl } from './logical.js';
import type { LogicalField, LogicalSchema, LogicalType } from './logical.js';
import { entityKey, normalizedEntityPath, tagsForEntity, tagsFromValue, toSchemaTags, validateSchemaTags } from './tag-utils.js';

type JsonSchema = boolean | { [key: string]: unknown };

const require = createRequire(import.meta.url);
const draft6MetaSchema = require('ajv/dist/refs/json-schema-draft-06.json') as Record<string, unknown>;
const draft04Module = require('ajv-draft-04') as {
  default: new (options: ConstructorParameters<typeof Ajv>[0]) => InstanceType<typeof Ajv>;
};
type JsonSchemaValidator = InstanceType<typeof Ajv> | InstanceType<typeof Ajv2019> |
  InstanceType<typeof Ajv2020> | InstanceType<typeof draft04Module.default>;
function dialect(schema: JsonSchema): string {
  if (schema === null || typeof schema !== 'object' || Array.isArray(schema) || schema.$schema === undefined) {
    return 'draft-07';
  }
  if (typeof schema.$schema !== 'string') {throw invalidSchema('JSON Schema $schema must be a string');}
  const uri = schema.$schema.toLowerCase();
  if (uri.includes('draft-04') || uri.includes('draft/04')) {return 'draft-04';}
  if (uri.includes('draft-06') || uri.includes('draft/06')) {return 'draft-06';}
  if (uri.includes('draft-07') || uri.includes('draft/07')) {return 'draft-07';}
  if (uri.includes('2019-09')) {return 'draft-2019-09';}
  if (uri.includes('2020-12')) {return 'draft-2020-12';}
  throw invalidSchema(`Unsupported JSON Schema dialect '${schema.$schema}'`);
}

function validatorFor(version: string): JsonSchemaValidator {
  const options = { allErrors: true, strict: false, validateFormats: false } as const;
  let validator: JsonSchemaValidator;
  if (version === 'draft-04') {validator = new draft04Module.default(options);}
  else if (version === 'draft-06') {
    const ajv = new Ajv(options);
    ajv.addMetaSchema(draft6MetaSchema);
    validator = ajv;
  } else if (version === 'draft-2019-09') {validator = new Ajv2019(options);}
  else if (version === 'draft-2020-12') {validator = new Ajv2020(options);}
  else {validator = new Ajv(options);}
  return validator;
}

function validateSchema(value: JsonSchema, references: readonly ResolvedSchemaReference[]): void {
  const version = dialect(value);
  const validator = validatorFor(version);
  const addedReferences = new Map<string, string>();
  const addReferences = (entries: readonly ResolvedSchemaReference[]): void => {
    for (const reference of entries) {
      addReferences(reference.references);
      if (reference.schemaType !== 'JSON') {continue;}
      let referenced: unknown;
      try {
        referenced = JSON.parse(reference.schema) as unknown;
      } catch (cause) {
        throw invalidSchema(`Invalid JSON Schema reference '${reference.name}': ${cause instanceof Error ? cause.message : String(cause)}`);
      }
      if (!isSchema(referenced)) {throw invalidSchema(`Invalid JSON Schema reference '${reference.name}'`);}
      const previous = addedReferences.get(reference.name);
      if (previous !== undefined) {
        if (previous !== reference.schema) {
          throw invalidSchema(`Conflicting JSON Schema references named '${reference.name}'`);
        }
        continue;
      }
      try {
        validator.addSchema(referenced, reference.name);
        addedReferences.set(reference.name, reference.schema);
      } catch (cause) {
        throw invalidSchema(`Invalid JSON Schema reference '${reference.name}': ${cause instanceof Error ? cause.message : String(cause)}`);
      }
    }
  };
  try {
    addReferences(references);
    if (!validator.validateSchema(value)) {
      throw invalidSchema(`Invalid JSON Schema: ${validator.errorsText(validator.errors)}`);
    }
    validator.compile(value);
  } catch (cause) {
    if (cause instanceof SchemaRegistryError) {throw cause;}
    throw invalidSchema(`Invalid JSON Schema: ${cause instanceof Error ? cause.message : String(cause)}`);
  }
}

function stableJson(value: unknown): string {
  if (Array.isArray(value)) {return `[${value.map(stableJson).join(',')}]`;}
  if (typeof value !== 'object' || value === null) {return JSON.stringify(value);}
  const object = value as Record<string, unknown>;
  return `{${Object.keys(object).sort().map((key) => `${JSON.stringify(key)}:${stableJson(object[key])}`).join(',')}}`;
}

function isSchema(value: unknown): value is JsonSchema {
  return typeof value === 'boolean' || (typeof value === 'object' && value !== null && !Array.isArray(value));
}

function jsonTagTargets(root: JsonSchema): Map<string, { entity: SchemaEntity; node: Record<string, unknown> }> {
  const targets = new Map<string, { entity: SchemaEntity; node: Record<string, unknown> }>();
  const add = (entityPath: string, entityType: SchemaEntity['entityType'], value: unknown): void => {
    if (!value || typeof value !== 'object' || Array.isArray(value)) {return;}
    const entity: SchemaEntity = { entityPath, entityType };
    targets.set(entityKey(entity), { entity, node: value as Record<string, unknown> });
  };
  const visit = (value: unknown, scope: string, isRoot: boolean, visited: Set<object>): void => {
    if (!value || typeof value !== 'object' || Array.isArray(value)) {return;}
    const node = value as Record<string, unknown>;
    if (visited.has(node)) {return;}
    visited.add(node);

    const properties = node.properties && typeof node.properties === 'object' && !Array.isArray(node.properties)
      ? node.properties as Record<string, unknown>
      : undefined;
    if (node.type === 'object' || properties) {
      const objectPath = `${scope}object`;
      if (isRoot) {add(objectPath, 'sr_record', node);}
      for (const [name, property] of Object.entries(properties ?? {})) {
        const propertyPath = `${objectPath}.${name}`;
        add(propertyPath, 'sr_field', property);
        visit(property, `${propertyPath}.`, false, visited);
      }
      for (const definitionKey of ['definitions', '$defs'] as const) {
        const definitions = node[definitionKey];
        if (!definitions || typeof definitions !== 'object' || Array.isArray(definitions)) {continue;}
        for (const [name, definition] of Object.entries(definitions as Record<string, unknown>)) {
          const definitionPath = `${objectPath}.${definitionKey}.${name}`;
          add(definitionPath, 'sr_record', definition);
          visit(definition, `${definitionPath}.`, false, visited);
        }
      }
    }

    if (node.items !== undefined) {visit(node.items, `${scope}array.`, false, visited);}
    for (const [keyword, pathKeyword] of [['anyOf', 'anyof'], ['allOf', 'allof'], ['oneOf', 'oneof']] as const) {
      const branches = node[keyword];
      if (!Array.isArray(branches)) {continue;}
      const ordered = [...branches].sort((left, right) => stableJson(left).localeCompare(stableJson(right)));
      ordered.forEach((branch, index) => visit(branch, `${scope}${pathKeyword}.${index}.`, false, visited));
    }
    if (node.not !== undefined) {visit(node.not, `${scope}not.`, false, visited);}
    for (const key of ['if', 'then', 'else'] as const) {
      if (node[key] !== undefined) {visit(node[key], `${scope}conditional.${key}.`, false, visited);}
    }
  };
  visit(root, '', true, new Set());
  return targets;
}

function jsonSchemaTags(root: JsonSchema): SchemaTags[] {
  return toSchemaTags([...jsonTagTargets(root).values()].map(({ entity, node }) => ({
    entity,
    tags: tagsFromValue(node['confluent:tags']),
  })));
}

function jsonBranchContent(value: JsonSchema, depth = 0, path = ''): string[] {
  if (depth > 3) {return [];}
  if (typeof value === 'boolean') {return ['t:variant'];}
  const entries = new Set<string>();
  const addType = (type: unknown): void => {
    if (typeof type === 'string') {entries.add(`t:${path}${type}`);}
    else if (Array.isArray(type)) {
      for (const branch of type) {
        addType(branch);
      }
    }
  };
  addType(value.type);
  if (Object.hasOwn(value, 'const')) {entries.add(`d:${path}=${stableJson(value.const)}`);}
  if (Array.isArray(value.enum)) {
    for (const entry of value.enum) {entries.add(`s:${path}=${stableJson(entry)}`);}
  }
  const properties = value.properties && typeof value.properties === 'object' && !Array.isArray(value.properties)
    ? value.properties as Record<string, unknown>
    : undefined;
  for (const [name, child] of Object.entries(properties ?? {})) {
    const memberPath = `${path}${name}`;
    entries.add(`m:${memberPath}`);
    if (isSchema(child)) {
      for (const entry of jsonBranchContent(child, depth + 1, `${memberPath}/`)) {
        entries.add(entry);
      }
    }
  }
  if (value.items !== undefined && isSchema(value.items)) {
    for (const entry of jsonBranchContent(value.items, depth + 1, `${path}[]/`)) {entries.add(entry);}
  }
  if (value.additionalProperties !== undefined && isSchema(value.additionalProperties)) {
    for (const entry of jsonBranchContent(value.additionalProperties, depth + 1, `${path}{}/`)) {entries.add(entry);}
  }
  return [...entries].sort();
}

function jsonLocationShape(value: JsonSchema, name: string | null, active: Set<object>,
  role?: SchemaLocation['role'], nativeNames?: readonly (string | null)[] | null): SchemaLocation {
  if (typeof value === 'boolean') {return {
    name,
    kind: 'SCALAR',
    ...(role ? { role } : {}),
    ...(nativeNames === undefined ? {} : { nativeNames }),
  };}
  if (active.has(value)) {throw new SchemaRegistryError(422, 42220, 'Recursive JSON Schema cannot be represented as provenance');}
  const next = new Set(active).add(value);
  const declaredType = value.type;
  if (Array.isArray(declaredType)) {
    return jsonTypeUnionShape(declaredType, name, next, role, nativeNames);
  }
  if (Array.isArray(value.anyOf) || Array.isArray(value.oneOf)) {
    return jsonBranchUnionShape(value, name, next, role, nativeNames);
  }
  const properties = value.properties && typeof value.properties === 'object' && !Array.isArray(value.properties)
    ? value.properties as Record<string, unknown>
    : undefined;
  if (declaredType === 'object' || properties) {
    return jsonObjectLocationShape(value, name, next, properties, role, nativeNames);
  }
  if (value.items !== undefined) {
    const itemValue = Array.isArray(value.items) ? value.items[0] ?? true : value.items;
    const item = jsonLocationShape(isSchema(itemValue) ? itemValue : true, null, next, 'ELEMENT', [null]);
    return {
      name,
      kind: `ARRAY<${item.kind}>`,
      ...(role ? { role } : {}),
      ...(nativeNames === undefined ? {} : { nativeNames }),
      children: [{ ...item, name: null, role: 'ELEMENT', nativeNames: [null] }],
    };
  }
  return {
    name,
    kind: 'SCALAR',
    ...(role ? { role } : {}),
    ...(nativeNames === undefined ? {} : { nativeNames }),
  };
}

function jsonObjectLocationShape(value: Record<string, unknown>, name: string | null, next: Set<object>,
  properties: Record<string, unknown> | undefined, role?: SchemaLocation['role'],
  nativeNames?: readonly (string | null)[] | null): SchemaLocation {
  const children = Object.entries(properties ?? {}).map(([propertyName, property]) =>
    jsonLocationShape(isSchema(property) ? property : true, propertyName, next, 'FIELD', [propertyName]));
  const additional = value.additionalProperties;
  if (children.length === 0 && additional !== false) {
    const item = jsonLocationShape(isSchema(additional) ? additional : true, null, next, 'ELEMENT', [null]);
    return {
      name,
      kind: `MAP<SCALAR, ${item.kind}>`,
      ...(role ? { role } : {}),
      ...(nativeNames === undefined ? {} : { nativeNames }),
      children: [
        { name: null, kind: 'SCALAR', role: 'ELEMENT', nativeNames: [null] },
        { ...item, name: null, role: 'ELEMENT', nativeNames: [null] },
      ],
    };
  }
  return {
    name,
    kind: 'STRUCT',
    ...(role ? { role } : {}),
    ...(nativeNames === undefined ? {} : { nativeNames }),
    entryNames: [],
    children,
  };
}

function jsonTypeUnionShape(declaredType: unknown[], name: string | null, next: Set<object>, role?: SchemaLocation['role'], nativeNames?: readonly (string | null)[] | null): SchemaLocation {
  const branches = declaredType.map((type, index): SchemaLocation => ({
    ...jsonLocationShape({ type }, `connect_union_field_${index}`, next, 'BRANCH', [null]),
    contentKeys: jsonBranchContent({ type }),
  }));
  return {
    name,
    kind: branches.length === 1 ? branches[0]!.kind : 'UNION',
    ...(role ? { role } : {}),
    ...(nativeNames === undefined ? {} : { nativeNames }),
    ...(branches.length === 1 ? {} : { children: branches }),
  };
}

function jsonBranchUnionShape(value: Record<string, unknown>, name: string | null, next: Set<object>, role?: SchemaLocation['role'], nativeNames?: readonly (string | null)[] | null): SchemaLocation {
  const branches = (Array.isArray(value.anyOf) ? value.anyOf : value.oneOf as unknown[])
    .filter(isSchema).map((branch, index): SchemaLocation => {
      const title = typeof branch === 'object' && branch !== null && typeof branch.title === 'string'
        ? branch.title : null;
      return {
        ...jsonLocationShape(branch, `connect_union_field_${index}`, next, 'BRANCH',
          title === null ? [null] : [title]),
        ...(title === null ? {} : { branchTitle: title }),
        contentKeys: jsonBranchContent(branch),
      };
    });
  return {
    name,
    kind: 'UNION',
    ...(role ? { role } : {}),
    ...(nativeNames === undefined ? {} : { nativeNames }),
    children: branches,
  };
}

function referenceSchemaMap(references: readonly ResolvedSchemaReference[]): Map<string, JsonSchema> {
  const schemas = new Map<string, JsonSchema>();
  const visited = new Set<string>();
  const visit = (entries: readonly ResolvedSchemaReference[]): void => {
    for (const reference of entries) {
      const key = `${reference.subject}\0${reference.version}`;
      if (visited.has(key)) {continue;}
      visited.add(key);
      visit(reference.references);
      if (reference.schemaType !== 'JSON') {continue;}
      let schema: unknown;
      try {
        schema = JSON.parse(reference.schema) as unknown;
      } catch (cause) {
        throw invalidSchema(`Invalid JSON Schema reference '${reference.name}': ${cause instanceof Error ? cause.message : String(cause)}`);
      }
      if (!isSchema(schema)) {throw invalidSchema(`Invalid JSON Schema reference '${reference.name}'`);}
      const previous = schemas.get(reference.name);
      if (previous !== undefined && stableJson(previous) !== stableJson(schema)) {
        throw invalidSchema(`Conflicting JSON Schema references named '${reference.name}'`);
      }
      schemas.set(reference.name, schema);
      if (typeof schema === 'object' && typeof schema.$id === 'string') {schemas.set(schema.$id, schema);}
    }
  };
  visit(references);
  return schemas;
}

function pointerValue(root: JsonSchema, fragment: string): unknown {
  if (!fragment) {return root;}
  if (!fragment.startsWith('/')) {return undefined;}
  let current: unknown = root;
  for (const rawPart of fragment.slice(1).split('/')) {
    const part = decodeURIComponent(rawPart.replaceAll('~1', '/').replaceAll('~0', '~'));
    if (Array.isArray(current)) {current = current[Number(part)];}
    else if (typeof current === 'object' && current !== null) {current = (current as Record<string, unknown>)[part];}
    else {return undefined;}
  }
  return current;
}

const schemaMapKeywords = new Set([
  'properties', 'patternProperties', 'definitions', '$defs', 'dependentSchemas',
]);
const schemaValueKeywords = new Set([
  'additionalProperties', 'additionalItems', 'unevaluatedProperties', 'unevaluatedItems',
  'propertyNames', 'not', 'if', 'then', 'else', 'contains', 'contentSchema',
]);
const schemaArrayKeywords = new Set(['allOf', 'anyOf', 'oneOf', 'prefixItems']);
const referenceAnnotations = new Set([
  '$comment', 'title', 'description', 'default', 'examples', 'deprecated', 'readOnly', 'writeOnly',
  'confluent:tags', 'confluent:params', 'confluent:rules',
]);

function resolveExternalReferences(schema: JsonSchema, references: readonly ResolvedSchemaReference[]): JsonSchema {
  const resources = referenceSchemaMap(references);
  const expand = (value: JsonSchema, root: JsonSchema, seen: ReadonlySet<string>): JsonSchema => {
    if (value === null || typeof value !== 'object' || Array.isArray(value)) {return value;}
    const current = value as Record<string, unknown>;
    if (typeof current.$ref === 'string') {
      const ref = current.$ref;
      const hash = ref.indexOf('#');
      const name = hash < 0 ? ref : ref.slice(0, hash);
      const fragment = hash < 0 ? '' : ref.slice(hash + 1);
      const targetRoot = name ? resources.get(name) : root;
      const target = targetRoot === undefined ? undefined : pointerValue(targetRoot, fragment);
      const referenceKey = `${name}#${fragment}`;
      if (target !== undefined && isSchema(target) && !seen.has(referenceKey)) {
        const nextSeen = new Set(seen).add(referenceKey);
        const resolvedTarget = expand(target, targetRoot!, nextSeen);
        const siblings = expandKeywords(current, root, seen, true);
        if (Object.keys(siblings).length === 0) {return resolvedTarget;}
        if (resolvedTarget !== null && typeof resolvedTarget === 'object' && !Array.isArray(resolvedTarget) &&
          Object.keys(siblings).every((key) => referenceAnnotations.has(key) || !Object.hasOwn(resolvedTarget, key))) {
          return { ...(resolvedTarget as Record<string, unknown>), ...siblings };
        }
        const annotations = Object.fromEntries(Object.entries(siblings).filter(([key]) => referenceAnnotations.has(key)));
        return { ...annotations, allOf: [resolvedTarget, siblings] };
      }
    }
    return expandKeywords(current, root, seen);
  };

  function expandKeywords(current: Record<string, unknown>, root: JsonSchema,
    seen: ReadonlySet<string>, omitReference = false): Record<string, unknown> {
    const result: Record<string, unknown> = {};
    for (const [key, child] of Object.entries(current)) {
      if (omitReference && key === '$ref') {continue;}
      if (schemaMapKeywords.has(key) && typeof child === 'object' && child !== null && !Array.isArray(child)) {
        result[key] = Object.fromEntries(Object.entries(child as Record<string, unknown>)
          .map(([name, nested]) => [name, isSchema(nested) ? expand(nested, root, seen) : nested]));
      } else if (schemaValueKeywords.has(key) && isSchema(child)) {
        result[key] = expand(child, root, seen);
      } else if (schemaArrayKeywords.has(key) && Array.isArray(child)) {
        result[key] = child.map((nested) => isSchema(nested) ? expand(nested, root, seen) : nested);
      } else if (key === 'items' && Array.isArray(child)) {
        result[key] = child.map((nested) => isSchema(nested) ? expand(nested, root, seen) : nested);
      } else if (key === 'items' && isSchema(child)) {
        result[key] = expand(child, root, seen);
      } else {
        result[key] = child;
      }
    }
    return result;
  }

  return expand(schema, schema, new Set());
}

function jsonLogicalMetadata(node: Record<string, unknown>): Pick<LogicalType, 'comment' | 'tags' | 'params' | 'rules'> {
    const tags = Array.isArray(node['confluent:tags'])
      ? node['confluent:tags'].filter((tag): tag is string => typeof tag === 'string') : [];
    const params = typeof node['confluent:params'] === 'object' && node['confluent:params'] !== null &&
      !Array.isArray(node['confluent:params']) ? node['confluent:params'] as Record<string, unknown> : undefined;
    const rules = logicalRulesFromValue(node['confluent:rules']);
    return {
      ...(typeof node.description === 'string' ? { comment: node.description } : {}),
      ...(tags.length ? { tags } : {}),
      ...(params ? { params: Object.fromEntries(Object.entries(params).map(([key, value]) => [key, String(value)])) } : {}),
      ...(rules.length ? { rules } : {}),
    };
}

function mergeSimpleJsonSchemas(node: Record<string, unknown>, parts: readonly JsonSchema[]): Record<string, unknown> | undefined {
  if (parts.length === 0 || parts.some((part) => typeof part !== 'object' ||
    ['$ref', 'allOf', 'anyOf', 'oneOf'].some((key) => Object.hasOwn(part, key)))) {
    return undefined;
  }
  const combined: Record<string, unknown> = { ...node };
  delete combined.allOf;
  const lowerBounds = new Set(['minimum', 'exclusiveMinimum', 'minLength', 'minItems', 'minProperties', 'flink.minLength']);
  const upperBounds = new Set(['maximum', 'exclusiveMaximum', 'maxLength', 'maxItems', 'maxProperties', 'flink.maxLength']);
  for (const part of parts) {
    for (const [key, value] of Object.entries(part)) {
      const previous = combined[key];
      if (!Object.hasOwn(combined, key) || sameValue(previous, value) || referenceAnnotations.has(key)) {
        combined[key] = value;
      } else if (typeof previous === 'number' && typeof value === 'number' && lowerBounds.has(key)) {
        combined[key] = Math.max(previous, value);
      } else if (typeof previous === 'number' && typeof value === 'number' && upperBounds.has(key)) {
        combined[key] = Math.min(previous, value);
      } else {
        return undefined;
      }
    }
  }
  return combined;
}

function jsonUnionTag(branch: JsonSchema): { key: string; value: string } | undefined {
    if (typeof branch !== 'object' || branch === null || Array.isArray(branch)) {return undefined;}
    const properties = typeof branch.properties === 'object' && branch.properties !== null && !Array.isArray(branch.properties)
      ? branch.properties as Record<string, unknown> : {};
    let found: { key: string; value: string } | undefined;
    for (const [key, child] of Object.entries(properties)) {
      if (typeof child !== 'object' || child === null || Array.isArray(child)) {continue;}
      const childObject = child as Record<string, unknown>;
      let value: string | undefined;
      if (typeof childObject.const === 'string') {
        value = childObject.const;
      } else if (Array.isArray(childObject.enum) && childObject.enum.length === 1 &&
        typeof childObject.enum[0] === 'string') {
        value = childObject.enum[0];
      }
      if (value === undefined) {continue;}
      if (found) {return undefined;}
      found = { key, value };
    }
    return found;
}

function jsonLogicalScalar(node: Record<string, unknown>, schemaType: string | undefined, optional: boolean): LogicalType | undefined {
  if (schemaType === 'null') {return { type: 'VARIANT', nullable: true };}
  if (schemaType === 'boolean') {return { type: 'BOOLEAN', nullable: optional };}
  if (schemaType === 'integer' || schemaType === 'number') {return jsonLogicalNumber(node, schemaType, optional);}
  if (schemaType === 'string') {return jsonLogicalString(node, optional);}
  if (schemaType === 'enum' || node.const !== undefined) {
    const values = Array.isArray(node.enum) ? node.enum : [node.const];
    const symbols: string[] = [];
    const sourceIndexes: number[] = [];
    const seen = new Set<string>();
    values.forEach((value, index) => {
      if (value === null) {return;}
      const symbol = String(value);
      if (seen.has(symbol)) {return;}
      seen.add(symbol);
      symbols.push(symbol);
      sourceIndexes.push(index);
    });
    const enumValues = logicalEnumValuesFromValue(node['confluent:enum'], symbols, sourceIndexes);
    return { type: 'ENUM', nullable: optional || values.includes(null), ...jsonLogicalMetadata(node), symbols,
      ...(enumValues ? { enumValues } : {}) };
  }
  return undefined;
}
function jsonLogicalNumber(node: Record<string, unknown>, schemaType: string, optional: boolean): LogicalType {
  const connectType = node['connect.type'];
  const title = node.title;
  const parameters = typeof node['connect.parameters'] === 'object' && node['connect.parameters'] !== null
    ? node['connect.parameters'] as Record<string, unknown> : {};
  if (connectType === 'bytes' && title === 'org.apache.kafka.connect.data.Decimal') {
    return {
      type: 'DECIMAL', nullable: optional,
      precision: typeof parameters['connect.decimal.precision'] === 'number' ? parameters['connect.decimal.precision'] : 38,
      scale: typeof parameters.scale === 'number' ? parameters.scale : 18,
    };
  }
  if (connectType === 'int8') {return { type: 'TINYINT', nullable: optional };}
  if (connectType === 'int16') {return { type: 'SMALLINT', nullable: optional };}
  if (connectType === 'int32') {
    if (title === 'org.apache.kafka.connect.data.Date') {return { type: 'DATE', nullable: optional };}
    if (title === 'org.apache.kafka.connect.data.Time') {return { type: 'TIME', nullable: optional, precision: Number(node['flink.precision'] ?? 3) };}
    return { type: 'INT', nullable: optional };
  }
  if (connectType === 'int64') {
    let logicalType: LogicalType['type'] = 'BIGINT';
    if (title === 'org.apache.kafka.connect.data.Timestamp') {
      logicalType = 'TIMESTAMP_LTZ';
    } else if (node['flink.type'] === 'timestamp') {
      logicalType = 'TIMESTAMP';
    }
    const timestamp = title === 'org.apache.kafka.connect.data.Timestamp' ||
      node['flink.type'] === 'timestamp';
    return {
      type: logicalType,
      nullable: optional,
      ...(timestamp ? { precision: Number(node['flink.precision'] ?? 3) } : {}),
    };
  }
  if (connectType === 'float32') {return { type: 'FLOAT', nullable: optional };}
  if (connectType === 'float64') {return { type: 'DOUBLE', nullable: optional };}
  return { type: schemaType === 'integer' ? 'BIGINT' : 'DOUBLE', nullable: optional };
}

function jsonLogicalString(node: Record<string, unknown>, optional: boolean): LogicalType {
  const connectType = node['connect.type'];
  const minLength = Number(node['flink.minLength'] ?? node.minLength ?? NaN);
  const maxLength = Number(node['flink.maxLength'] ?? node.maxLength ?? NaN);
  if (connectType === 'bytes') {
    if (Number.isFinite(minLength) && minLength === maxLength) {return { type: 'BINARY', nullable: optional, length: maxLength };}
    return { type: 'VARBINARY', nullable: optional, length: Number.isFinite(maxLength) ? maxLength : Number.MAX_SAFE_INTEGER };
  }
  if (Number.isFinite(minLength) && minLength === maxLength) {return { type: 'CHAR', nullable: optional, length: maxLength };}
  return { type: 'VARCHAR', nullable: optional, length: Number.isFinite(maxLength) ? maxLength : Number.MAX_SAFE_INTEGER };
}

function jsonLogicalSchema(schema: ParsedSchema, edition: 'V1' | 'V2'): LogicalSchema {
  if (!isSchema(schema.value)) {return { root: { type: 'VARIANT', nullable: false } };}
  const root = schema.value;
  const resources = referenceSchemaMap(schema.resolvedReferences ?? []);
  const namedTypes: Record<string, LogicalType> = {};
  const activeRefs = new Set<string>();
  function convertReference(node: Record<string, unknown>, reference: string, optional: boolean,
    scope: JsonSchema, activeNodes: Set<object>): LogicalType {
    const ref = reference;
    const hash = ref.indexOf('#');
    const resourceName = hash < 0 ? ref : ref.slice(0, hash);
    const fragment = hash < 0 ? '' : ref.slice(hash + 1);
    const targetRoot = resourceName ? resources.get(resourceName) : scope;
    const target = targetRoot === undefined ? undefined : pointerValue(targetRoot, fragment);
    const key = (resourceName || '$root') + '#' + fragment;
    if (target !== undefined && isSchema(target)) {
      if (activeRefs.has(key)) {
        return { type: 'NAMED_TYPE_REF', nullable: optional, ref: key, ...jsonLogicalMetadata(node) };
      }
      activeRefs.add(key);
      try {
        namedTypes[key] = { type: 'STRUCT', nullable: false, fields: [] };
        namedTypes[key] = convert(target, false, targetRoot!, activeNodes);
        const siblings = { ...node };
        delete siblings.$ref;
        if (Object.keys(siblings).some((name) => !referenceAnnotations.has(name))) {
          return { ...convert({ allOf: [target, siblings] }, optional, targetRoot!, activeNodes),
            ...jsonLogicalMetadata(siblings) };
        }
        return { type: 'NAMED_TYPE_REF', nullable: optional, ref: key, ...jsonLogicalMetadata(siblings) };
      } finally {
        activeRefs.delete(key);
      }
    }
    return { type: 'NAMED_TYPE_REF', nullable: optional, ref: key, ...jsonLogicalMetadata(node) };
  }
  function convertAllOf(node: Record<string, unknown>, optional: boolean, scope: JsonSchema,
    nextActive: Set<object>): LogicalType | undefined {
    const parts = (node.allOf as unknown[]).filter(isSchema).filter((part) => part !== true);
    if (parts.includes(false)) {return { type: 'VARIANT', nullable: optional, ...jsonLogicalMetadata(node) };}
    const merged: Record<string, unknown> = { ...node };
    delete merged.allOf;
    if (parts.length === 0) {return convert(merged, optional, scope, nextActive);}
    const properties: Record<string, unknown> = typeof node.properties === 'object' && node.properties !== null &&
      !Array.isArray(node.properties) ? { ...node.properties as Record<string, unknown> } : {};
    const required = new Set<string>(Array.isArray(node.required) ? node.required.filter((value): value is string => typeof value === 'string') : []);
    for (const part of parts) {
      if (typeof part !== 'object' || part === null) {continue;}
      if (typeof part.properties === 'object' && part.properties !== null && !Array.isArray(part.properties)) {
        for (const [name, property] of Object.entries(part.properties)) {
          const previous = properties[name];
          properties[name] = isSchema(previous) && isSchema(property) ? { allOf: [previous, property] } : property;
        }
      }
      if (Array.isArray(part.required)) {
        for (const name of part.required) {
          if (typeof name === 'string') {
            required.add(name);
          }
        }
      }
    }
    if (Object.keys(properties).length > 0) {
      merged.type = 'object';
      merged.properties = properties;
      merged.required = [...required];
      return convert(merged, optional, scope, nextActive);
    }
    const combined = mergeSimpleJsonSchemas(node, parts);
    if (combined) {return convert(combined, optional, scope, nextActive);}
    if (parts[0]) {return convert(parts[0], optional, scope, nextActive);}
    return undefined;
  }
  function convertObject(node: Record<string, unknown>, optional: boolean, scope: JsonSchema,
    nextActive: Set<object>): LogicalType {
    const properties = typeof node.properties === 'object' && node.properties !== null && !Array.isArray(node.properties)
      ? node.properties as Record<string, unknown> : {};
    const required = new Set(Array.isArray(node.required) ? node.required.filter((value): value is string => typeof value === 'string') : []);
    const additional = node.additionalProperties;
    if (Object.keys(properties).length === 0 && isSchema(additional)) {
      const keyLength = Number(node['logical.key.length'] ?? NaN);
      return {
        type: 'MAP', nullable: optional,
        key: Number.isFinite(keyLength) ? { type: 'VARCHAR', nullable: false, length: keyLength }
          : { type: 'VARCHAR', nullable: false, length: Number.MAX_SAFE_INTEGER },
        value: convert(additional, false, scope, nextActive),
      };
    }
    const fields = Object.entries(properties).flatMap(([name, property]): LogicalField[] =>
      isSchema(property) ? [{
        name,
        schema: convert(property, !required.has(name), scope, nextActive),
        hasDefault: typeof property === 'object' && property !== null && Object.hasOwn(property, 'default'),
        ...(typeof property === 'object' && property !== null && Object.hasOwn(property, 'default')
          ? { defaultValue: property.default } : {}),
        ...(typeof property === 'object' && property !== null && !Array.isArray(property)
          ? jsonLogicalMetadata(property as Record<string, unknown>) : {}),
      }] : []);
    return { type: 'STRUCT', nullable: optional, ...(typeof node.title === 'string' ? { name: node.title } : {}), ...jsonLogicalMetadata(node), fields };
  }
  function convertUnion(node: Record<string, unknown>, optional: boolean, scope: JsonSchema,
    nextActive: Set<object>): LogicalType | undefined {
  const typeValue = node.type;
  if (Array.isArray(typeValue)) {
    const nonNullTypes = typeValue.filter((type): type is string => typeof type === 'string' && type !== 'null');
    const hasNull = typeValue.includes('null');
    if (nonNullTypes.length === 1) {
      const child = convert({ ...node, type: nonNullTypes[0] }, optional || hasNull, scope, nextActive);
      return { ...child, ...jsonLogicalMetadata(node), nullable: optional || hasNull || child.nullable === true };
    }
    const branches = nonNullTypes.map((type, index): LogicalField => ({
      name: 'connect_union_field_' + index,
      schema: convert({ type }, false, scope, nextActive),
    }));
    return { type: 'UNION', nullable: optional || hasNull, branches };
  }
  let unionValue: unknown[] | undefined;
  if (Array.isArray(node.anyOf)) {
    unionValue = node.anyOf;
  } else if (Array.isArray(node.oneOf)) {
    unionValue = node.oneOf;
  }
  if (unionValue) {
    const branches = unionValue.filter(isSchema).filter((branch) => !(typeof branch === 'object' && branch !== null &&
      (branch.type === 'null' || branch.const === null || Array.isArray(branch.enum) && branch.enum.length === 1 && branch.enum[0] === null)));
    const hasNull = branches.length !== unionValue.length;
    if (edition === 'V2' && branches.length === 1) {
      const child = convert(branches[0]!, optional || hasNull, scope, nextActive);
      return { ...child, ...jsonLogicalMetadata(node), nullable: optional || hasNull || child.nullable === true };
    }
    return {
      type: 'UNION', nullable: optional || hasNull, ...jsonLogicalMetadata(node),
      branches: branches.map((branch, index): LogicalField => {
        const tag = jsonUnionTag(branch);
        const tags = edition === 'V2' ? branches.map(jsonUnionTag) : [];
        const tagged = tags.length === branches.length && tags.every((entry) => entry !== undefined) &&
          new Set(tags.map((entry) => entry!.key)).size === 1 &&
          new Set(tags.map((entry) => entry!.value)).size === tags.length;
        const branchObject = typeof branch === 'object' && branch !== null ? branch : undefined;
        let name = 'connect_union_field_' + index;
        if (edition === 'V2' && tagged && tag) {
          name = tag.value;
        } else if (edition === 'V2' && branchObject && typeof branchObject.title === 'string') {
          name = branchObject.title;
        }
        return {
        name,
        schema: convert(branch, false, scope, nextActive),
      }; }),
    };
  }
    return undefined;
  }
  const convert = (input: JsonSchema, optional: boolean, scope: JsonSchema,
    activeNodes: Set<object>): LogicalType => {
    if (typeof input === 'boolean') {return { type: 'VARIANT', nullable: optional };}
    if (activeNodes.has(input)) {return { type: 'NAMED_TYPE_REF', nullable: optional, ref: '$cycle' };}
    const node = input as Record<string, unknown>;
    if (typeof node.$ref === 'string') {return convertReference(node, node.$ref, optional, scope, activeNodes);}
    const nextActive = new Set(activeNodes).add(input);
    const union = convertUnion(node, optional, scope, nextActive);
    if (union) {return union;}
    const typeValue = node.type;
    if (Array.isArray(node.allOf)) {
      const combined = convertAllOf(node, optional, scope, nextActive);
      if (combined) {return combined;}
    }
    let schemaType: string | undefined;
    if (typeof typeValue === 'string') {
      schemaType = typeValue;
    } else if (node.properties !== undefined || node.additionalProperties !== undefined) {
      schemaType = 'object';
    } else if (node.items !== undefined) {
      schemaType = 'array';
    } else if (node.enum !== undefined || node.const !== undefined) {
      schemaType = 'enum';
    }
    const scalar = jsonLogicalScalar(node, schemaType, optional);
    if (scalar) {return scalar;}
    if (schemaType === 'array') {
      const item = Array.isArray(node.items) ? node.items[0] : node.items;
      return { type: 'ARRAY', nullable: optional, element: isSchema(item) ? convert(item, false, scope, nextActive) : { type: 'VARIANT', nullable: true } };
    }
    if (schemaType === 'object') {return convertObject(node, optional, scope, nextActive);}
    return { type: 'VARIANT', nullable: optional };
  };
  const resolvedRoot = resolveExternalReferences(root, schema.resolvedReferences ?? []);
  const namespace = typeof root === 'object' && root !== null && !Array.isArray(root) &&
    typeof (root as Record<string, unknown>)['confluent:namespace'] === 'string'
    ? (root as Record<string, string>)['confluent:namespace'] : undefined;
  return { root: convert(resolvedRoot, false, root, new Set()), namedTypes, ...(namespace ? { namespace } : {}) };
}

function typeSet(value: unknown): Set<string> | undefined {
  if (value === undefined) {return undefined;}
  if (typeof value === 'string') {return new Set([value]);}
  if (Array.isArray(value) && value.every((entry) => typeof entry === 'string')) {return new Set(value);}
  return new Set();
}

function sameValue(a: unknown, b: unknown): boolean {
  return stableJson(a) === stableJson(b);
}

function schemaSubset(
  writerInput: JsonSchema,
  readerInput: JsonSchema,
  path: string,
  messages: string[],
  seen: Set<string>,
  policy: CompatibilityPolicy,
): boolean {
  if (writerInput === false || readerInput === true) {return true;}
  if (writerInput === true || readerInput === false) {
    messages.push(`${path}: one schema accepts values the other rejects`);
    return false;
  }
  const writer = writerInput;
  const reader = readerInput;
  const pair = `${stableJson(writer)}=>${stableJson(reader)}`;
  if (seen.has(pair)) {return true;}
  const nextSeen = new Set(seen).add(pair);
  let compatible = true;
  const note = (message: string): void => { messages.push(`${path}: ${message}`); compatible = false; };

  checkType();
  checkValues();
  checkBounds();
  checkProperties();
  checkItems();
  checkKeywords();
  return compatible;

  function checkType(): void {
    const writerType = typeSet(writer.type);
    const readerType = typeSet(reader.type);
    if (readerType && (!writerType || [...writerType].some((type) => !readerType.has(type)))) {
      note('writer permits JSON types excluded by the reader');
    }
  }

  function checkValues(): void {
    const readerEnum = Array.isArray(reader.enum) ? reader.enum : undefined;
    const writerEnum = Array.isArray(writer.enum) ? writer.enum : undefined;
    if (readerEnum) {
      if (writer.const !== undefined) {
        if (!readerEnum.some((value) => sameValue(value, writer.const))) {note('writer const is not allowed by the reader enum');}
      } else if (writerEnum) {
        if (writerEnum.some((value) => !readerEnum.some((accepted) => sameValue(value, accepted)))) {
          note('writer enum contains values excluded by the reader');
        }
      } else if (!sameValue(writer.enum, reader.enum)) {
        note('writer may produce values outside the reader enum');
      }
    }
    if (reader.const !== undefined && writer.const !== undefined && !sameValue(writer.const, reader.const)) {
      note('writer const differs from the reader const');
    } else if (reader.const !== undefined && writer.const === undefined &&
      !(writerEnum && writerEnum.length === 1 && sameValue(writerEnum[0], reader.const))) {
      note('writer permits values other than the reader const');
    }
  }

  function checkBounds(): void {
    for (const key of ['minimum', 'exclusiveMinimum', 'minLength', 'minItems', 'minProperties'] as const) {
      const readerValue = reader[key];
      const writerValue = writer[key];
      if (typeof readerValue === 'number' && (typeof writerValue !== 'number' || writerValue < readerValue)) {
        note(`writer does not guarantee ${key} ${readerValue}`);
      }
    }
    for (const key of ['maximum', 'exclusiveMaximum', 'maxLength', 'maxItems', 'maxProperties'] as const) {
      const readerValue = reader[key];
      const writerValue = writer[key];
      if (typeof readerValue === 'number' && (typeof writerValue !== 'number' || writerValue > readerValue)) {
        note(`writer does not guarantee ${key} ${readerValue}`);
      }
    }
    if (typeof reader.multipleOf === 'number' && writer.multipleOf !== reader.multipleOf) {
      note('multipleOf constraints differ');
    }
    if (typeof reader.pattern === 'string' && writer.pattern !== reader.pattern) {note('pattern constraints differ');}
    if (typeof reader.format === 'string' && writer.format !== reader.format) {note('format constraints differ');}
  }

  function checkProperties(): void {
    const writerProperties = writer.properties && typeof writer.properties === 'object'
      ? writer.properties as Record<string, unknown>
      : {};
    const readerProperties = reader.properties && typeof reader.properties === 'object'
      ? reader.properties as Record<string, unknown>
      : {};
    const writerRequired = new Set(Array.isArray(writer.required) ? writer.required.filter((v): v is string => typeof v === 'string') : []);
    const readerRequired = Array.isArray(reader.required) ? reader.required.filter((v): v is string => typeof v === 'string') : [];
    for (const name of readerRequired) {
      if (writerRequired.has(name)) {continue;}
      const property = readerProperties[name];
      const hasDefault = typeof property === 'object' && property !== null && !Array.isArray(property) &&
        Object.hasOwn(property, 'default');
      if (!hasDefault) {note(`writer does not require property '${name}'`);}
    }

    for (const [name, readerProperty] of Object.entries(readerProperties)) {
      if (!isSchema(readerProperty)) {continue;}
      const writerProperty = writerProperties[name];
      if (writerProperty !== undefined && isSchema(writerProperty)) {
        if (!schemaSubset(writerProperty, readerProperty, `${path}.properties.${name}`, messages, nextSeen, policy)) {compatible = false;}
      } else if (readerProperty === false && writer.additionalProperties !== false) {
        note(`writer may produce property '${name}' that the reader rejects`);
      }
    }
    checkAdditionalProperties();
  }

  function checkAdditionalProperties(): void {
    if (reader.additionalProperties === false) {
      const writerAllowsExtras = writer.additionalProperties !== false && policy !== 'LENIENT';
      if (writerAllowsExtras) {note('writer may produce additional properties that the reader rejects');}
    } else if (isSchema(reader.additionalProperties) && isSchema(writer.additionalProperties)) {
      if (policy !== 'LENIENT' && !schemaSubset(writer.additionalProperties, reader.additionalProperties,
        `${path}.additionalProperties`, messages, nextSeen, policy)) {compatible = false;}
    }
  }

  function checkItems(): void {
    const writerItems = writer.items;
    const readerItems = reader.items;
    if (readerItems !== undefined) {
      if (writerItems === undefined || !isSchema(writerItems) || !isSchema(readerItems)) {
        if (!sameValue(writerItems, readerItems)) {note('array item constraints differ');}
      } else if (!schemaSubset(writerItems, readerItems, `${path}.items`, messages, nextSeen, policy)) {
        compatible = false;
      }
    }

    if (reader.uniqueItems === true && writer.uniqueItems !== true) {
      note('reader requires unique array items');
    }
  }

  function checkKeywords(): void {
    const supported = new Set([
      '$schema', '$id', '$anchor', '$comment', 'title', 'description', 'default', 'examples',
      'type', 'enum', 'const', 'minimum', 'exclusiveMinimum', 'maximum', 'exclusiveMaximum', 'multipleOf',
      'minLength', 'maxLength', 'pattern', 'format', 'minItems', 'maxItems', 'uniqueItems', 'items',
      'minProperties', 'maxProperties', 'required', 'properties', 'additionalProperties', 'definitions', '$defs', 'confluent:tags',
    ]);
    for (const key of new Set([...Object.keys(writer), ...Object.keys(reader)])) {
      if (supported.has(key)) {continue;}
      if (!sameValue(writer[key], reader[key])) {note(`unsupported keyword '${key}' differs`);}
    }
  }
}

export class JsonSchemaProvider implements SchemaProvider {
  readonly schemaType: SchemaType = 'JSON';

  formatSchema(schema: ParsedSchema, format: string): string {
    if (format.trim().toUpperCase() === 'LOGICAL') {
      return logicalSchemaToDdl(jsonLogicalSchema(schema, 'V2'), this.schemaType);
    }
    return schema.canonical;
  }

  parse(source: string, normalize = false, references: readonly ResolvedSchemaReference[] = []): ParsedSchema {
    let value: unknown;
    try {
      value = JSON.parse(source) as unknown;
    } catch (cause) {
      throw invalidSchema(`Invalid JSON Schema: ${cause instanceof Error ? cause.message : String(cause)}`);
    }
    if (!isSchema(value)) {throw invalidSchema('JSON Schema must be an object or boolean');}
    validateSchema(value, references);
    const root = typeof value === 'object' && value !== null && !Array.isArray(value)
      ? value as Record<string, unknown>
      : undefined;
    const properties = root?.properties;
    return {
      schemaType: this.schemaType,
      source,
      canonical: normalize ? stableJson(value) : JSON.stringify(value),
      value,
      topLevelFields: typeof properties === 'object' && properties !== null && !Array.isArray(properties)
        ? Object.keys(properties as Record<string, unknown>)
        : [],
      resolvedReferences: references,
      schemaTags: jsonSchemaTags(value),
    };
  }

  validate(schema: ParsedSchema, strict = false): void {
    if (!strict || typeof schema.value !== 'object' || schema.value === null || Array.isArray(schema.value)) {return;}
    const properties = (schema.value as Record<string, unknown>).properties;
    if (typeof properties !== 'object' || properties === null || Array.isArray(properties)) {return;}
    const restrictedField = Object.keys(properties as Record<string, unknown>).find((name) => name.startsWith('$$'));
    if (restrictedField) {throw invalidSchema(`Field names cannot start with $$ prefix at '#/properties/${restrictedField}'`);}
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
      throw invalidSchema(`Invalid JSON Schema: ${cause instanceof Error ? cause.message : String(cause)}`);
    }
    if (!isSchema(value)) {throw invalidSchema('JSON Schema must be an object or boolean');}
    const targets = jsonTagTargets(value);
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
        throw invalidSchema(`No matching path '${entry ? normalizedEntityPath(entry.schemaEntity) : key}' found in the JSON Schema`);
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
    if (!isSchema(schema.value)) {return { name: null, kind: 'SCALAR' };}
    const resolved = resolveExternalReferences(schema.value, schema.resolvedReferences ?? []);
    return jsonLocationShape(resolved, typeof resolved === 'object' && !Array.isArray(resolved) && typeof resolved.title === 'string'
      ? resolved.title : null, new Set());
  }

  toLogicalSchema(schema: ParsedSchema, edition: 'V1' | 'V2' = 'V1'): LogicalSchema {
    if (schema.schemaType !== this.schemaType) {throw invalidSchema('Schema types do not match');}
    const logical = jsonLogicalSchema(schema, edition);
    assertLogicalSchemaDepth(logical);
    return logical;
  }

  checkCompatibility(writer: ParsedSchema, reader: ParsedSchema, policy: CompatibilityPolicy = 'STRICT'): CompatibilityResult {
    if (!isSchema(writer.value) || !isSchema(reader.value)) {
      return { isCompatible: false, messages: ['Invalid JSON Schema value'] };
    }
    const messages: string[] = [];
    const writerSchema = resolveExternalReferences(writer.value, writer.resolvedReferences ?? []);
    const readerSchema = resolveExternalReferences(reader.value, reader.resolvedReferences ?? []);
    const isCompatible = schemaSubset(writerSchema, readerSchema, '$', messages, new Set(), policy);
    return { isCompatible, messages: isCompatible ? [] : messages };
  }
}
