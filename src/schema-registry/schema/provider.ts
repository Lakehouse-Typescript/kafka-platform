import type { CompatibilityPolicy, CompatibilityResult, SchemaReference, SchemaTags, SchemaType } from '../domain/types.js';
import type { LogicalSchema } from './logical.js';

export interface ResolvedSchemaReference extends SchemaReference {
  schemaType: SchemaType;
  schema: string;
  references: readonly ResolvedSchemaReference[];
}

export interface ParsedSchema {
  schemaType: SchemaType;
  source: string;
  canonical: string;
  value: unknown;
  topLevelFields?: readonly string[];
  resolvedReferences?: readonly ResolvedSchemaReference[];
  schemaTags?: readonly SchemaTags[];
}

export interface SchemaLocation {
  name: string | null;
  kind: string;
  role?: 'FIELD' | 'BRANCH' | 'NAMED_TYPE' | 'ELEMENT';
  aliases?: readonly string[];
  number?: number;
  memberNumbers?: readonly number[];
  branchTitle?: string;
  contentKeys?: readonly string[];
  typeUse?: { name: string; aliases?: readonly string[] };
  nativeNames?: readonly (string | null)[] | null;
  entryNames?: readonly (string | null)[] | null;
  children?: readonly SchemaLocation[];
}

export interface SchemaProvider {
  readonly schemaType: SchemaType;
  parse(source: string, normalize?: boolean, references?: readonly ResolvedSchemaReference[],
    validateAsNew?: boolean): ParsedSchema;
  formatSchema?(schema: ParsedSchema, format: string): string;
  validate?(schema: ParsedSchema, strict?: boolean): void;
  toLogicalSchema(schema: ParsedSchema, edition?: 'V1' | 'V2'): LogicalSchema;
  updateSchemaTags(
    source: string,
    additions: readonly SchemaTags[],
    removals: readonly SchemaTags[],
    options?: { ignoreMissing?: boolean },
  ): string;
  locationTree(schema: ParsedSchema): SchemaLocation;
  checkCompatibility(writer: ParsedSchema, reader: ParsedSchema, policy?: CompatibilityPolicy): CompatibilityResult;
}
