export const schemaTypes = ['AVRO', 'JSON', 'PROTOBUF'] as const;
export type SchemaType = (typeof schemaTypes)[number];

export const compatibilityLevels = [
  'BACKWARD',
  'BACKWARD_TRANSITIVE',
  'FORWARD',
  'FORWARD_TRANSITIVE',
  'FULL',
  'FULL_TRANSITIVE',
  'NONE',
] as const;
export type CompatibilityLevel = (typeof compatibilityLevels)[number];

export const compatibilityPolicies = ['LOGICAL', 'STRICT', 'LENIENT'] as const;
export type CompatibilityPolicy = (typeof compatibilityPolicies)[number];

export const registryModes = ['READWRITE', 'READONLY', 'READONLY_OVERRIDE', 'IMPORT', 'FORWARD'] as const;
export type RegistryMode = (typeof registryModes)[number];

export interface SchemaReference {
  name: string;
  subject: string;
  version: number;
}

export type SchemaEntityType = 'sr_record' | 'sr_field';

export interface SchemaEntity {
  entityPath: string;
  entityType: SchemaEntityType;
}

export interface SchemaTags {
  schemaEntity: SchemaEntity;
  tags: readonly string[];
}

export type AssociationLifecycle = 'STRONG' | 'WEAK';
export type AssociationKind = 'key' | 'value';

export interface RegistryAssociation {
  subject: string;
  guid?: string;
  resourceName: string;
  resourceNamespace: string;
  resourceId: string;
  resourceType: string;
  associationType: AssociationKind;
  lifecycle: AssociationLifecycle;
  frozen: boolean;
  createTs: number;
  updateTs: number;
}

export interface Association extends Omit<RegistryAssociation, 'frozen'> {
  frozen?: boolean;
}

export interface AssociationCreateOrUpdateInfo {
  subject?: string;
  associationType?: string;
  lifecycle?: AssociationLifecycle;
  frozen?: boolean;
  schema?: RegisterSchemaRequest;
  normalize?: boolean;
}

export interface AssociationCreateOrUpdateRequest {
  resourceName?: string;
  resourceNamespace?: string;
  resourceId?: string;
  resourceType?: string;
  associations?: readonly AssociationCreateOrUpdateInfo[];
}

export interface AssociationInfo {
  subject: string;
  associationType: AssociationKind;
  lifecycle: AssociationLifecycle;
  frozen?: boolean;
  schema?: SchemaVersionResponse;
}

export interface AssociationResponse {
  resourceName?: string;
  resourceNamespace?: string;
  resourceId?: string;
  resourceType?: string;
  associations: readonly AssociationInfo[];
}

export type AssociationOperationType = 'CREATE' | 'UPSERT' | 'DELETE';

export interface AssociationBatchOperation extends AssociationCreateOrUpdateInfo {
  opType: AssociationOperationType;
  cascadeLifecycle?: boolean;
  async?: boolean;
}

export interface AssociationBatchRequest {
  requests: readonly (Omit<AssociationCreateOrUpdateRequest, 'associations'> & {
    associations: readonly AssociationBatchOperation[];
  })[];
}

export interface AssociationGetRequest {
  resourceName?: string;
  resourceNamespace?: string;
  resourceId?: string;
  resourceType?: string;
  associationTypes?: readonly string[];
  lifecycle?: AssociationLifecycle;
}

export interface AssociationBatchGetRequest {
  requests: readonly AssociationGetRequest[];
}

export interface AssociationBatchResponse {
  results: readonly {
    result?: AssociationResponse;
    error?: { error_code: number; message: string };
  }[];
}

export interface TagSchemaRequest {
  newVersion?: number;
  tagsToAdd?: readonly SchemaTags[];
  tagsToRemove?: readonly SchemaTags[];
  metadata?: SchemaMetadata;
  ruleSet?: SchemaRuleSet;
  rulesToMerge?: SchemaRuleSet;
  rulesToRemove?: readonly string[];
}

export interface SchemaMetadata {
  properties?: Record<string, string>;
  tags?: Record<string, readonly string[]>;
  sensitive?: readonly string[];
}

export interface SchemaRule {
  name: string;
  doc?: string;
  kind?: 'CONDITION' | 'TRANSFORM';
  mode?: 'WRITE' | 'READ' | 'WRITEREAD' | 'UPGRADE' | 'DOWNGRADE' | 'UPDOWN';
  type: string;
  tags?: readonly string[];
  params?: Record<string, string>;
  expr?: string;
  onSuccess?: string;
  onFailure?: string;
  disabled?: boolean;
}

export interface SchemaRuleSet {
  migrationRules?: readonly SchemaRule[];
  domainRules?: readonly SchemaRule[];
  encodingRules?: readonly SchemaRule[];
  enableAt?: 'ALL' | 'CLIENT' | 'GATEWAY' | 'SERVER' | 'NONE';
}

export interface RegisterSchemaRequest {
  schema: string;
  id?: number;
  version?: number;
  schemaType?: SchemaType;
  references?: readonly SchemaReference[];
  metadata?: SchemaMetadata;
  ruleSet?: SchemaRuleSet;
  schemaTagsToAdd?: readonly SchemaTags[];
  schemaTagsToRemove?: readonly SchemaTags[];
  propagateSchemaTags?: boolean;
}

export interface RegistrySchema {
  id: number;
  context: string;
  subject?: string;
  version?: number;
  maxId?: number;
  guid: string;
  schema: string;
  schemaType: SchemaType;
  references: readonly SchemaReference[];
  metadata?: SchemaMetadata;
  ruleSet?: SchemaRuleSet;
  schemaTags?: readonly SchemaTags[];
  fingerprint: string;
  canonicalSchema: string;
  createdAt: string;
}

export interface SubjectVersion {
  subject: string;
  context: string;
  version: number;
  id: number;
  deleted: boolean;
  createdAt: string;
  metadata?: SchemaMetadata;
  ruleSet?: SchemaRuleSet;
}

export interface RegistryConfig {
  compatibilityLevel: CompatibilityLevel;
  compatibilityPolicy?: CompatibilityPolicy;
  compatibilityGroup?: string;
  normalize?: boolean;
  alias?: string;
  aliasForDeks?: string;
  validateFields?: boolean;
  validateNewSchemas?: boolean;
  validateRules?: boolean;
  defaultMetadata?: SchemaMetadata;
  overrideMetadata?: SchemaMetadata;
  defaultRuleSet?: SchemaRuleSet;
  overrideRuleSet?: SchemaRuleSet;
}

export interface CompatibilityResult {
  isCompatible: boolean;
  messages: readonly string[];
}

export interface RegistryState {
  nextSchemaId: number;
  nextSchemaIds: Record<string, number>;
  contexts: Record<string, boolean>;
  schemas: Record<string, RegistrySchema>;
  fingerprints: Record<string, number>;
  subjects: Record<string, SubjectVersion[]>;
  globalConfig: RegistryConfig;
  globalConfigExplicit: boolean;
  subjectConfigs: Record<string, Partial<RegistryConfig>>;
  globalMode: RegistryMode;
  subjectModes: Record<string, RegistryMode>;
  contextModes: Record<string, RegistryMode>;
  deletedSubjects: Record<string, boolean>;
  associations: RegistryAssociation[];
}

export interface RegisterSchemaResult {
  id: number;
  version: number;
  guid: string;
}

export interface RegisterSchemaResponse {
  id: number;
  version?: number;
  guid?: string;
  schemaType?: SchemaType;
  references?: readonly SchemaReference[];
  metadata?: SchemaMetadata;
  ruleSet?: SchemaRuleSet;
  schema?: string;
  ts?: number;
  createTs?: number;
  deleted?: boolean;
}

export interface SchemaVersionResponse {
  subject: string;
  version: number;
  id: number;
  guid: string;
  ts?: number;
  createTs?: number;
  schemaType: SchemaType;
  references: readonly SchemaReference[];
  schema: string;
  metadata?: SchemaMetadata;
  ruleSet?: SchemaRuleSet;
  schemaTags?: readonly SchemaTags[];
  deleted?: boolean;
  aliases?: readonly string[];
  associations?: readonly Association[];
}

export interface ProvenanceField {
  path: readonly number[];
  names: readonly (string | null)[] | null;
  kind: string;
  pid: number;
}

export interface ProvenanceVersion {
  version: number;
  id: number;
  kind: string;
  fields: readonly ProvenanceField[];
  compatible?: boolean;
  messages?: readonly string[];
}

export interface SchemaProvenance {
  subject: string;
  versions: readonly ProvenanceVersion[];
  missingVersions?: readonly number[];
}

export interface SchemaProvenanceRequest {
  fromVersion?: string;
  toVersion?: string;
  fromId?: number;
  toId?: number;
  includeInterior?: boolean;
  compatibilityPolicy?: string;
}

export function createRegistryState(): RegistryState {
  return {
    nextSchemaId: 1,
    nextSchemaIds: { '.': 1 },
    contexts: { '.': true },
    schemas: {},
    fingerprints: {},
    subjects: {},
    globalConfig: { compatibilityLevel: 'BACKWARD' },
    globalConfigExplicit: false,
    subjectConfigs: {},
    globalMode: 'READWRITE',
    subjectModes: {},
    contextModes: {},
    deletedSubjects: {},
    associations: [],
  };
}
