import { writeFileSync } from 'node:fs';
import { SchemaRegistryHttpServer } from '../../dist/schema-registry/server.js';
import { InMemoryRegistryStore } from '../../dist/schema-registry/storage/store.js';
import { KafkaRegistryStore } from '../../dist/schema-registry/storage/kafka-store.js';

KafkaRegistryStore.connect = async (options) => {
  if (!process.env.REGISTRY_CLI_OPTIONS_FILE) {throw new Error('Missing registry options file');}
  writeFileSync(process.env.REGISTRY_CLI_OPTIONS_FILE, JSON.stringify(options));
  return new InMemoryRegistryStore();
};

const listen = SchemaRegistryHttpServer.prototype.listen;
SchemaRegistryHttpServer.prototype.listen = async function (port, host) {
  await listen.call(this, port, host);
  const address = this.server.address();
  if (address && typeof address !== 'string') {
    setImmediate(() => process.send?.({ port: address.port }));
  }
};
