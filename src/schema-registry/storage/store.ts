import { createRegistryState, type RegistryState } from '../domain/types.js';

export interface RegistryStore {
  read<T>(operation: (state: Readonly<RegistryState>) => T | Promise<T>): Promise<T>;
  transact<T>(operation: (draft: RegistryState) => T | Promise<T>): Promise<T>;
  getKafkaClusterId?(): Promise<string | undefined>;
  close(): Promise<void>;
}

export class InMemoryRegistryStore implements RegistryStore {
  private state: RegistryState;
  private queue: Promise<void> = Promise.resolve();

  constructor(initialState: RegistryState = createRegistryState()) {
    this.state = structuredClone(initialState);
  }

  async read<T>(operation: (state: Readonly<RegistryState>) => T | Promise<T>): Promise<T> {
    const snapshot = await this.withLock(() => structuredClone(this.state));
    return operation(snapshot);
  }

  async transact<T>(operation: (draft: RegistryState) => T | Promise<T>): Promise<T> {
    return this.withLock(async () => {
      const draft = structuredClone(this.state);
      const result = await operation(draft);
      this.state = draft;
      return result;
    });
  }

  async close(): Promise<void> {}

  async getKafkaClusterId(): Promise<string | undefined> {
    return undefined;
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
