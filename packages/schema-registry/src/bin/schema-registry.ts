import { InMemoryRegistryStore } from '../storage/store.js';
import { KafkaRegistryStore } from '../storage/kafka-store.js';
import { SchemaRegistryService } from '../service/registry-service.js';
import { SchemaRegistryHttpServer } from '../server.js';
import type { KafkaClientOptions, KafkaSASLOptions } from 'kafka-platform/client';

type KafkaCommandConfigModule = {
  loadKafkaCommandProperties(path: string | undefined): Promise<ReadonlyMap<string, string>>;
  kafkaCommandConnectionOptions(properties: ReadonlyMap<string, string>): Promise<
    Pick<KafkaClientOptions, 'tls' | 'sasl'>
  >;
};

const kafkaCommandConfig = await loadKafkaCommandConfigModule(process.env.SCHEMA_REGISTRY_KAFKA_CONFIG);
const kafkaProperties = kafkaCommandConfig
  ? await kafkaCommandConfig.loadKafkaCommandProperties(process.env.SCHEMA_REGISTRY_KAFKA_CONFIG)
  : new Map<string, string>();
const brokers = (
  process.env.SCHEMA_REGISTRY_KAFKA_BROKERS ?? kafkaProperties.get('bootstrap.servers') ?? 'localhost:9092'
)
  .split(',').map((broker) => broker.trim()).filter(Boolean);
const mechanism = process.env.SCHEMA_REGISTRY_KAFKA_SASL_MECHANISM;
const username = process.env.SCHEMA_REGISTRY_KAFKA_SASL_USERNAME;
const password = process.env.SCHEMA_REGISTRY_KAFKA_SASL_PASSWORD;
const sasl = saslOptions(mechanism, username, password);
const tlsSetting = process.env.SCHEMA_REGISTRY_KAFKA_TLS;
const tlsEnvironmentOverride = tlsSetting === undefined ? undefined : tlsSetting === 'true';
const configuredSecurityProtocol = (kafkaProperties.get('security.protocol') ?? 'PLAINTEXT').toUpperCase();
const configuredSasl = configuredSecurityProtocol === 'SASL_PLAINTEXT' || configuredSecurityProtocol === 'SASL_SSL';
const configuredTls = configuredSecurityProtocol === 'SSL' || configuredSecurityProtocol === 'SASL_SSL';
const validSecurityProtocols = ['PLAINTEXT', 'SSL', 'SASL_PLAINTEXT', 'SASL_SSL'];
const environmentSaslOverride = mechanism !== undefined || username !== undefined || password !== undefined;
const useTls = tlsEnvironmentOverride ?? configuredTls;
const useSasl = configuredSasl || environmentSaslOverride;
const connectionProperties = new Map(kafkaProperties);
if (validSecurityProtocols.includes(configuredSecurityProtocol) &&
  (tlsEnvironmentOverride !== undefined || environmentSaslOverride)) {
  let effectiveSecurityProtocol: string;
  if (environmentSaslOverride) {
    effectiveSecurityProtocol = useTls ? 'SSL' : 'PLAINTEXT';
  } else if (useSasl) {
    effectiveSecurityProtocol = useTls ? 'SASL_SSL' : 'SASL_PLAINTEXT';
  } else {
    effectiveSecurityProtocol = useTls ? 'SSL' : 'PLAINTEXT';
  }
  connectionProperties.set('security.protocol', effectiveSecurityProtocol);
}
const kafkaConnectionOptions = kafkaCommandConfig
  ? await kafkaCommandConfig.kafkaCommandConnectionOptions(connectionProperties)
  : {};
let tls: KafkaClientOptions['tls'];
if (tlsEnvironmentOverride === undefined) {
  tls = kafkaConnectionOptions.tls;
} else if (tlsEnvironmentOverride) {
  tls = kafkaConnectionOptions.tls ?? true;
} else {
  tls = false;
}
const kafkaClientOptions = {
  ...kafkaConnectionOptions,
  ...(tls === undefined ? {} : { tls }),
  ...(sasl === undefined ? {} : { sasl }),
};
const clientId = process.env.SCHEMA_REGISTRY_KAFKA_CLIENT_ID ?? kafkaProperties.get('client.id');
const store = process.env.SCHEMA_REGISTRY_STORAGE === 'memory'
  ? new InMemoryRegistryStore()
  : await KafkaRegistryStore.connect({
      brokers,
      ...(clientId === undefined ? {} : { clientId }),
      ...(process.env.SCHEMA_REGISTRY_KAFKA_TOPIC
        ? { topic: process.env.SCHEMA_REGISTRY_KAFKA_TOPIC }
        : {}),
      ...(process.env.SCHEMA_REGISTRY_KAFKA_LEGACY_TOPIC
        ? { legacyTopic: process.env.SCHEMA_REGISTRY_KAFKA_LEGACY_TOPIC }
        : {}),
      ...(process.env.SCHEMA_REGISTRY_KAFKA_TRANSACTIONAL_ID
        ? { transactionalId: process.env.SCHEMA_REGISTRY_KAFKA_TRANSACTIONAL_ID }
        : {}),
      replicationFactor: Number(process.env.SCHEMA_REGISTRY_KAFKA_REPLICATION_FACTOR ?? 1),
      ...(Object.keys(kafkaClientOptions).length > 0 ? { kafkaClientOptions } : {}),
    });
const service = new SchemaRegistryService({
  store,
  modeMutability: process.env.SCHEMA_REGISTRY_MODE_MUTABILITY === 'true',
});
const server = new SchemaRegistryHttpServer({ service });
const port = Number(process.env.SCHEMA_REGISTRY_PORT ?? 8081);
const host = process.env.SCHEMA_REGISTRY_HOST ?? '0.0.0.0';

await server.listen(port, host);
process.stdout.write(`Schema Registry listening on http://${host}:${port}\n`);

const shutdown = async (): Promise<void> => {
  await server.close();
  await service.close();
};
process.once('SIGINT', () => { void shutdown().then(() => process.exit(0)); });
process.once('SIGTERM', () => { void shutdown().then(() => process.exit(0)); });

function saslOptions(
  mechanism: string | undefined,
  username: string | undefined,
  password: string | undefined,
): KafkaSASLOptions | undefined {
  if (mechanism === undefined && username === undefined && password === undefined) {return undefined;}
  if (!mechanism || !username || !password) {
    throw new Error('Set the Schema Registry Kafka SASL mechanism, username, and password together');
  }
  const normalized = mechanism.toLowerCase().replaceAll('_', '-');
  if (normalized === 'plain' || normalized === 'scram-sha-256' || normalized === 'scram-sha-512') {
    return { mechanism: normalized, username, password };
  }
  throw new Error(`Unsupported Schema Registry Kafka SASL mechanism '${mechanism}'`);
}

async function loadKafkaCommandConfigModule(
  path: string | undefined,
): Promise<KafkaCommandConfigModule | undefined> {
  if (path === undefined) {return undefined;}
  try {
    const moduleName: string = 'kafka-platform/command-config';
    return await import(moduleName) as KafkaCommandConfigModule;
  } catch (cause) {
    const code = cause instanceof Error && 'code' in cause ? cause.code : undefined;
    const configExportUnavailable = code === 'ERR_PACKAGE_PATH_NOT_EXPORTED' ||
      (code === 'ERR_MODULE_NOT_FOUND' && cause instanceof Error &&
        cause.message.includes('kafka-platform/command-config'));
    if (configExportUnavailable) {
      throw new Error(
        'SCHEMA_REGISTRY_KAFKA_CONFIG requires kafka-platform 0.3.0 or later',
        { cause },
      );
    }
    throw cause;
  }
}
