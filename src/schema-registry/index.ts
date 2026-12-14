export {
  compatibilityLevels,
  compatibilityPolicies,
  createRegistryState,
  registryModes,
  schemaTypes,
  type Association,
  type AssociationBatchGetRequest,
  type AssociationBatchOperation,
  type AssociationBatchRequest,
  type AssociationBatchResponse,
  type AssociationCreateOrUpdateInfo,
  type AssociationCreateOrUpdateRequest,
  type AssociationGetRequest,
  type AssociationInfo,
  type AssociationKind,
  type AssociationLifecycle,
  type AssociationOperationType,
  type AssociationResponse,
  type CompatibilityLevel,
  type CompatibilityPolicy,
  type CompatibilityResult,
  type ProvenanceField,
  type ProvenanceVersion,
  type RegisterSchemaRequest,
  type RegisterSchemaResponse,
  type RegisterSchemaResult,
  type RegistryConfig,
  type RegistryMode,
  type RegistrySchema,
  type RegistryState,
  type RegistryAssociation,
  type SchemaEntity,
  type SchemaEntityType,
  type SchemaMetadata,
  type SchemaProvenance,
  type SchemaProvenanceRequest,
  type SchemaReference,
  type SchemaRule,
  type SchemaRuleSet,
  type SchemaTags,
  type SchemaType,
  type SchemaVersionResponse,
  type SubjectVersion,
  type TagSchemaRequest,
} from './domain/types.js';
export { SchemaRegistryError } from './domain/errors.js';
export { BasicSchemaRegistryAuthenticator } from './basic-authenticator.js';
export type { BasicSchemaRegistryAuthenticatorOptions } from './basic-authenticator.js';
export { SchemaRegistryHttpServer } from './server.js';
export type { SchemaRegistryAuthenticator, SchemaRegistryServerOptions } from './server.js';
export { SchemaRegistryClient } from './client.js';
export type {
  SchemaLookupResponse,
  AssociationListOptions,
  SchemaRegistryClientListOptions,
  SchemaRegistryClientOptions,
  SchemaRegistryClusterMetadata,
  SchemaRegistryDeployment,
  SchemaRegistryServerVersion,
} from './client.js';
export { AvroSchemaProvider, schemaFingerprint } from './schema/avro.js';
export { JsonSchemaProvider } from './schema/json-schema.js';
export { ProtobufSchemaProvider } from './schema/protobuf.js';
export type { ParsedSchema, SchemaLocation, SchemaProvider } from './schema/provider.js';
export type { LogicalEnumValue, LogicalField, LogicalRule, LogicalSchema, LogicalType, LogicalTypeName } from './schema/logical.js';
export { logicalSchemaToDdl } from './schema/logical.js';
export { computeSchemaProvenance } from './schema/provenance.js';
export type { ProvenanceSchemaVersion } from './schema/provenance.js';
export { SchemaRegistryService } from './service/registry-service.js';
export type {
  CompatibilityCheckOptions,
  RegistryServiceOptions,
  SchemaRegistryServerMetadataOptions,
} from './service/registry-service.js';
export { InMemoryRegistryStore } from './storage/store.js';
export type { RegistryStore } from './storage/store.js';
export { KafkaRegistryStore } from './storage/kafka-store.js';
export type { KafkaRegistryStoreOptions } from './storage/kafka-store.js';
