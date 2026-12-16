import { randomUUID } from 'node:crypto';
import { KafkaClient, type KafkaClientOptions } from '../../client/index.js';
import { createRegistryState, type RegistryState } from '../domain/types.js';
import { schemaGuid } from '../schema/identity.js';
import { upgradeLegacyProtobufSchema } from '../schema/protobuf.js';
import type { RegistryStore } from './store.js';
import {
  applyRegistryRecord,
  diffRegistryState,
  isNoopRecordKey,
  recordsForRegistryState,
  type KafkaRegistryRecord,
} from './kafka-format.js';

export interface KafkaRegistryStoreOptions {
  brokers: readonly string[];
  clientId?: string;
  topic?: string;
  legacyTopic?: string;
  replicationFactor?: number;
  transactionalId?: string;
  readConsistency?: 'committed' | 'local';
  kafkaClientOptions?: Omit<KafkaClientOptions, 'brokers' | 'clientId' | 'transactionalId' | 'idempotent'>;
  startupTimeoutMs?: number;
}

export class KafkaRegistryStore implements RegistryStore {
  private readonly brokers: readonly string[];
  private readonly topic: string;
  private readonly legacyTopic: string;
  private readonly replicationFactor: number;
  private readonly transactionalId: string;
  private readonly readConsistency: 'committed' | 'local';
  private readonly startupTimeoutMs: number;
  private readonly instanceId = randomUUID();
  private readonly kafkaClientOptions: KafkaRegistryStoreOptions['kafkaClientOptions'];
  private readonly readerClient: KafkaClient;
  private readonly barrierClient: KafkaClient;
  private readonly consumer: ReturnType<KafkaClient['consumer']>;
  private producer: KafkaClient | undefined;
  private readonly offsetWaiters = new Map<number, Array<{
    offset: number;
    resolve: () => void;
    reject: (error: unknown) => void;
  }>>();
  private readonly lastConsumedOffsets = new Map<number, number>();
  private state = createRegistryState();
  private queue: Promise<void> = Promise.resolve();
  private connected = false;
  private closing = false;
  private kafkaClusterId: string | undefined;
  private consumerError: unknown;
  private consumerTask: Promise<void> | undefined;
  private registryRecordCount = 0;

  private constructor(options: KafkaRegistryStoreOptions) {
    this.brokers = [...options.brokers];
    this.topic = options.topic ?? '_schemas';
    this.legacyTopic = options.legacyTopic ?? '__schema_registry_typescript';
    this.replicationFactor = options.replicationFactor ?? 1;
    this.transactionalId = options.transactionalId ?? `schema-registry-${this.topic}`;
    this.readConsistency = options.readConsistency ?? 'committed';
    if (this.readConsistency !== 'committed' && this.readConsistency !== 'local') {
      throw new Error('Kafka Registry readConsistency must be committed or local');
    }
    this.startupTimeoutMs = options.startupTimeoutMs ?? 30_000;
    this.kafkaClientOptions = options.kafkaClientOptions;
    const clientId = options.clientId ?? 'schema-registry-typescript';
    const clientOptions = { ...this.kafkaClientOptions, brokers: this.brokers };
    this.readerClient = new KafkaClient({ ...clientOptions, clientId: `${clientId}-reader` });
    this.barrierClient = new KafkaClient({
      ...clientOptions,
      clientId: `${clientId}-barrier`,
      idempotent: true,
      lingerMs: 0,
    });
    this.consumer = this.readerClient.consumer({
      groupId: `schema-registry-state-${this.instanceId}`,
      autoOffsetReset: 'earliest',
      isolationLevel: 'read_committed',
    });
  }

  static async connect(options: KafkaRegistryStoreOptions): Promise<KafkaRegistryStore> {
    if (options.brokers.length === 0) {throw new Error('Kafka Registry Store requires at least one broker');}
    const store = new KafkaRegistryStore(options);
    try {
      await store.initialize();
      return store;
    } catch (error) {
      await store.closeClients();
      throw error;
    }
  }

  async read<T>(operation: (state: Readonly<RegistryState>) => T | Promise<T>): Promise<T> {
    await this.ensureConnected();
    const snapshot = await this.withLock(async () => {
      if (this.readConsistency === 'committed') {await this.synchronizeState();}
      return structuredClone(this.state);
    });
    return operation(snapshot);
  }

  async transact<T>(operation: (draft: RegistryState) => T | Promise<T>): Promise<T> {
    await this.ensureConnected();
    return this.withLock(async () => {
      for (let attempt = 0; ; attempt += 1) {
        try {
          await this.acquireWriter();
          await this.synchronizeState();
          const draft = structuredClone(this.state);
          const result = await operation(draft);
          const records = diffRegistryState(this.state, draft);
          if (records.length > 0) {
            await this.writeRecords(records);
            await this.synchronizeState();
          }
          return result;
        } catch (error) {
          if (!isProducerFenced(error) || attempt >= 7) {throw error;}
          await delay(10 + Math.floor(Math.random() * 40) + attempt * 15);
        } finally {
          this.releaseWriter();
        }
      }
    });
  }

  async close(): Promise<void> {
    if (this.closing) {return;}
    this.closing = true;
    this.connected = false;
    await this.closeClients();
  }

  async getKafkaClusterId(): Promise<string | undefined> {
    return this.kafkaClusterId;
  }

  private async initialize(): Promise<void> {
    if (this.topic === this.legacyTopic) {
      throw new Error(`Kafka Schema Registry topic '${this.topic}' is a legacy snapshot topic; choose a standard topic and set legacyTopic to migrate it`);
    }
    await this.readerClient.connect();
    const createResult = await this.readerClient.admin.topics.createTopics({
      topics: [{
        name: this.topic,
        numPartitions: 1,
        replicationFactor: this.replicationFactor,
        configs: [{ name: 'cleanup.policy', value: 'compact' }],
      }],
    });
    const createTopicResult = createResult.topics.find((entry) => entry.name === this.topic);
    if (!createTopicResult) {throw new Error(`Kafka did not return a result for Schema Registry topic '${this.topic}'`);}
    if (createTopicResult.errorCode !== 0) {
      const metadata = await this.readerClient.fetchMetadata();
      const existingTopic = metadata.topics.find((entry) => entry.name === this.topic && entry.errorCode === 0);
      if (!existingTopic) {
        throw new Error(`Failed to create Schema Registry topic '${this.topic}' (Kafka error ${createTopicResult.errorCode})`);
      }
    }
    const topicMetadata = await this.waitForTopicReady();
    this.kafkaClusterId = (await this.readerClient.admin.cluster.describeCluster()).clusterId ?? undefined;
    if (topicMetadata.partitions.length !== 1) {
      throw new Error(`Kafka Registry topic '${this.topic}' must have exactly one partition`);
    }

    this.consumer.subscribe([this.topic]);
    this.consumerTask = this.consumeRecords();
    await this.barrierClient.connect();
    await this.synchronizeState();
    if (this.registryRecordCount === 0) {
      const legacyState = await this.readLegacySnapshot();
      if (legacyState) {
        await this.writeInitialRecords(recordsForRegistryState(legacyState));
      }
    }
    this.connected = true;
  }

  private async waitForTopicReady(): Promise<Awaited<ReturnType<KafkaClient['fetchMetadata']>>['topics'][number]> {
    const deadline = Date.now() + this.startupTimeoutMs;
    while (Date.now() < deadline) {
      const metadata = await this.readerClient.fetchMetadata([this.topic]);
      const topic = metadata.topics.find((entry) => entry.name === this.topic && entry.errorCode === 0);
      if (topic && topic.partitions.length > 0 && topic.partitions.every((partition) => partition.leaderId >= 0)) {
        return topic;
      }
      await delay(50);
    }
    throw new Error(`Timed out waiting for Kafka Schema Registry topic '${this.topic}'`);
  }

  private async consumeRecords(): Promise<void> {
    try {
      while (!this.closing) {
        const records = await this.consumer.poll();
        if (records.length === 0) {continue;}
        let nextState: RegistryState | undefined;
        for (const record of records) {
          const key = record.key === null ? undefined : Buffer.from(record.key).toString('utf8');
          if (key && !isNoopRecordKey(key)) {
            this.registryRecordCount += 1;
            nextState ??= structuredClone(this.state);
            applyRegistryRecord(
              nextState,
              key,
              record.value === null ? undefined : Buffer.from(record.value).toString('utf8'),
              record.timestamp.toString(),
            );
          }
        }
        if (nextState) {this.state = nextState;}
        for (const record of records) {this.markOffsetConsumed(record.partition, safeOffset(record.offset));}
      }
    } catch (error) {
      if (this.closing) {return;}
      this.consumerError = error;
      this.rejectOffsetWaiters(error);
    }
  }

  private async acquireWriter(): Promise<void> {
    this.releaseWriter();
    const clientId = `schema-registry-${this.instanceId}-writer`;
    this.producer = new KafkaClient({
      ...this.kafkaClientOptions,
      brokers: this.brokers,
      clientId,
      transactionalId: this.transactionalId,
      idempotent: true,
    });
    await this.producer.connect();
    await this.producer.initTransactions();
  }

  private releaseWriter(): void {
    this.producer?.disconnect();
    this.producer = undefined;
  }

  private async synchronizeState(): Promise<void> {
    const metadata = await this.barrierClient.send({
      topic: this.topic,
      acks: -1,
      messages: [{ key: JSON.stringify({ keytype: 'NOOP', magic: 0 }), value: null }],
    });
    const record = metadata[0];
    if (!record || record.baseOffset === null) {throw new Error('Kafka did not return the Schema Registry barrier offset');}
    await this.waitForOffset(record.partition, safeOffset(record.baseOffset));
  }

  private async ensureConnected(): Promise<void> {
    if (!this.connected) {throw new Error('Kafka Registry Store is not connected');}
    if (this.consumerError) {throw new Error('Kafka Schema Registry consumer stopped', { cause: this.consumerError });}
  }

  private async closeClients(): Promise<void> {
    this.closing = true;
    this.connected = false;
    await this.consumer.close().catch(() => undefined);
    this.releaseWriter();
    this.barrierClient.disconnect();
    this.readerClient.disconnect();
    await this.consumerTask?.catch(() => undefined);
  }

  private async readLegacySnapshot(): Promise<RegistryState | undefined> {
    if (this.legacyTopic === this.topic) {return undefined;}
    const metadata = await this.readerClient.fetchMetadata();
    if (!metadata.topics.some((entry) => entry.name === this.legacyTopic && entry.errorCode === 0)) {return undefined;}
    const legacyConsumer = this.readerClient.consumer({
      groupId: `schema-registry-legacy-${this.instanceId}`,
      autoOffsetReset: 'earliest',
      isolationLevel: 'read_committed',
    });
    let snapshot: RegistryState | undefined;
    let resolveRead!: () => void;
    let rejectRead!: (error: unknown) => void;
    const reachedEnd = new Promise<void>((resolve, reject) => {
      resolveRead = resolve;
      rejectRead = reject;
    });
    legacyConsumer.subscribe([this.legacyTopic]);
    const readTask = (async () => {
      let consecutiveEmptyPolls = 0;
      while (consecutiveEmptyPolls < 2) {
        const records = await legacyConsumer.poll();
        if (records.length === 0) {
          consecutiveEmptyPolls += 1;
          continue;
        }
        consecutiveEmptyPolls = 0;
        for (const record of records) {
          const key = record.key === null ? undefined : Buffer.from(record.key).toString('utf8');
          if (key === 'registry-state' && record.value !== null) {
            snapshot = migrateSnapshot(JSON.parse(Buffer.from(record.value).toString('utf8')) as RegistryState);
          }
        }
      }
      resolveRead();
    })().catch(rejectRead);
    try {
      await withTimeout(reachedEnd, this.startupTimeoutMs, `Timed out reading legacy Schema Registry topic '${this.legacyTopic}'`);
      return snapshot;
    } finally {
      await legacyConsumer.close().catch(() => undefined);
      await readTask.catch(() => undefined);
    }
  }

  private async writeInitialRecords(records: readonly KafkaRegistryRecord[]): Promise<void> {
    if (records.length === 0) {return;}
    for (let attempt = 0; ; attempt += 1) {
      try {
        await this.acquireWriter();
        await this.synchronizeState();
        if (this.registryRecordCount === 0) {
          await this.writeRecords(records);
          await this.synchronizeState();
        }
        return;
      } catch (error) {
        if (!isProducerFenced(error) || attempt >= 7) {throw error;}
        await delay(10 + Math.floor(Math.random() * 40) + attempt * 15);
      } finally {
        this.releaseWriter();
      }
    }
  }

  private async writeRecords(records: readonly KafkaRegistryRecord[]): Promise<void> {
    const producer = this.producer;
    if (!producer) {throw new Error('Kafka Schema Registry writer is not connected');}
    producer.beginTransaction();
    try {
      await producer.send({ topic: this.topic, acks: -1, messages: toKafkaMessages(records) });
      await producer.commitTransaction();
    } catch (error) {
      await producer.abortTransaction().catch(() => undefined);
      throw error;
    }
  }

  private markOffsetConsumed(partition: number, offset: number): void {
    const previous = this.lastConsumedOffsets.get(partition) ?? -1;
    this.lastConsumedOffsets.set(partition, Math.max(previous, offset));
    const waiters = this.offsetWaiters.get(partition);
    if (!waiters) {return;}
    const remaining = waiters.filter((waiter) => {
      if (offset < waiter.offset) {return true;}
      waiter.resolve();
      return false;
    });
    if (remaining.length > 0) {this.offsetWaiters.set(partition, remaining);}
    else {this.offsetWaiters.delete(partition);}
  }

  private async waitForOffset(partition: number, offset: number): Promise<void> {
    if ((this.lastConsumedOffsets.get(partition) ?? -1) >= offset) {return;}
    let resolve!: () => void;
    let reject!: (error: unknown) => void;
    const reached = new Promise<void>((resolvePromise, rejectPromise) => {
      resolve = resolvePromise;
      reject = rejectPromise;
    });
    const waiter = { offset, resolve, reject };
    const waiters = this.offsetWaiters.get(partition) ?? [];
    waiters.push(waiter);
    this.offsetWaiters.set(partition, waiters);
    try {
      await withTimeout(reached, this.startupTimeoutMs, 'Timed out synchronizing Schema Registry state from Kafka');
    } finally {
      const current = this.offsetWaiters.get(partition)?.filter((candidate) => candidate !== waiter) ?? [];
      if (current.length > 0) {this.offsetWaiters.set(partition, current);}
      else {this.offsetWaiters.delete(partition);}
    }
  }

  private rejectOffsetWaiters(error: unknown): void {
    for (const waiters of this.offsetWaiters.values()) {
      for (const waiter of waiters) {waiter.reject(error);}
    }
    this.offsetWaiters.clear();
  }

  private async withLock<T>(operation: () => T | Promise<T>): Promise<T> {
    const previous = this.queue;
    let release!: () => void;
    this.queue = new Promise<void>((resolve) => { release = resolve; });
    await previous;
    try {
      return await operation();
    } finally {
      release();
    }
  }
}

function migrateSnapshot(value: RegistryState): RegistryState {
  if (!value || !Number.isSafeInteger(value.nextSchemaId) || value.nextSchemaId < 1 ||
    !value.schemas || typeof value.schemas !== 'object' || !value.subjects || typeof value.subjects !== 'object' ||
    !value.fingerprints || typeof value.fingerprints !== 'object' || !value.globalConfig ||
    typeof value.globalConfig.compatibilityLevel !== 'string') {
    throw new Error('Kafka Schema Registry state record is invalid');
  }
  const migrated: RegistryState = {
    ...value,
    globalConfigExplicit: typeof value.globalConfigExplicit === 'boolean'
      ? value.globalConfigExplicit
      : value.globalConfig.compatibilityLevel !== 'BACKWARD' ||
        Object.keys(value.globalConfig).some((key) => key !== 'compatibilityLevel'),
    associations: value.associations ?? [],
    nextSchemaIds: value.nextSchemaIds ?? { '.': value.nextSchemaId },
    contexts: value.contexts ?? { '.': true },
    contextModes: value.contextModes ?? {},
    schemas: {},
    fingerprints: {},
  };
  migrated.contexts['.'] = true;
  migrateSchemas(value, migrated);
  migrateContexts(migrated);
  migrated.associations = migrated.associations.map((association) => ({
    ...association,
    guid: association.guid ?? randomUUID(),
  }));
  return migrated;
}

function migrateContexts(migrated: RegistryState): void {
  for (const [subject, versions] of Object.entries(migrated.subjects)) {
    const context = contextForSubject(subject);
    migrated.contexts[context] = true;
    for (const version of versions) {
      version.context ??= context;
      migrated.nextSchemaIds[version.context] = Math.max(migrated.nextSchemaIds[version.context] ?? 1, version.id + 1);
    }
  }
  for (const context of Object.keys(migrated.contextModes)) {migrated.contexts[context] = true;}
  for (const subject of [...Object.keys(migrated.subjectConfigs), ...Object.keys(migrated.subjectModes)]) {
    const context = contextForSubject(subject);
    migrated.contexts[context] = true;
  }
  for (const [context, nextId] of Object.entries(migrated.nextSchemaIds)) {
    if (!Number.isSafeInteger(nextId) || nextId < 1) {throw new Error('Kafka Schema Registry state record is invalid');}
    migrated.contexts[context] = true;
  }
}

function contextForSubject(subject: string): string {
    const match = /^:([^:]*):/u.exec(subject);
    if (!match) {return '.';}
    const context = match[1] ?? '';
    return context === '' || context === '.' ? '.' : `:${context}:`;
}

function migrateSchemas(value: RegistryState, migrated: RegistryState): void {
  for (const schema of Object.values(value.schemas)) {
    const context = schema.context ?? '.';
    const key = JSON.stringify([context, schema.id]);
    const legacySchema = schema.canonicalSchema ?? schema.schema;
    const canonicalSchema = schema.schemaType === 'PROTOBUF'
      ? upgradeLegacyProtobufSchema(legacySchema) ?? upgradeLegacyProtobufSchema(schema.schema) ?? legacySchema
      : legacySchema;
    const fingerprint = schemaGuid(canonicalSchema, schema.references ?? [], schema.metadata, schema.ruleSet);
    migrated.schemas[key] = {
      ...schema,
      schema: canonicalSchema,
      canonicalSchema,
      context,
      guid: fingerprint,
      fingerprint,
    };
    migrated.contexts[context] = true;
    migrated.nextSchemaIds[context] = Math.max(migrated.nextSchemaIds[context] ?? 1, schema.id + 1);
    migrated.fingerprints[JSON.stringify([context, fingerprint])] = schema.id;
  }
}

function toKafkaMessages(records: readonly KafkaRegistryRecord[]): Array<{ key: string; value: string | null }> {
  return records.map(({ key, value }) => ({ key, value }));
}

function withTimeout<T>(promise: Promise<T>, timeoutMs: number, message: string): Promise<T> {
  return new Promise<T>((resolve, reject) => {
    const timer = setTimeout(() => reject(new Error(message)), timeoutMs);
    promise.then((value) => {
      clearTimeout(timer);
      resolve(value);
    }, (error: unknown) => {
      clearTimeout(timer);
      reject(error);
    });
  });
}

function safeOffset(offset: bigint): number {
  const number = Number(offset);
  if (!Number.isSafeInteger(number)) {throw new Error('Kafka Schema Registry offset exceeds the safe integer range');}
  return number;
}

function isProducerFenced(error: unknown): boolean {
  if (typeof error !== 'object' || error === null) {return false;}
  const candidate = error as { type?: unknown; code?: unknown; message?: unknown };
  const text = `${String(candidate.type ?? '')} ${String(candidate.code ?? '')} ${String(candidate.message ?? '')}`.toLowerCase();
  return text.includes('fenc') || text.includes('producer epoch') || text.includes('invalid producer id mapping');
}

function delay(milliseconds: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, milliseconds));
}
