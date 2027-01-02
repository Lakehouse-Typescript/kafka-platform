import type { KafkaStreamsPath } from './stream-path.js';
import { KafkaProtocolError } from '../errors.js';
import type { KafkaKStream } from './streams-builder.js';
import type {
  KafkaStreamsOperation,
  KafkaStreamsRecord,
  KafkaStreamsRecordContext,
} from './streams-types.js';

type MaybePromise<Value> = Value | Promise<Value>;

export interface KafkaStreamsSplitOptions {
  readonly prefix?: string;
}

export interface KafkaStreamsBranchOptions<Key, Value> {
  readonly name?: string;
  readonly consumer?: (stream: KafkaKStream<Key, Value>) => void;
  readonly transform?: (stream: KafkaKStream<Key, Value>) => KafkaKStream<Key, Value> | null;
}

export type KafkaStreamsBranchPredicate<Key, Value> = (
  record: KafkaStreamsRecord<Key, Value>,
  context: KafkaStreamsRecordContext | null,
) => MaybePromise<boolean>;

type KafkaStreamsBranchOperation = Extract<KafkaStreamsOperation, { readonly kind: 'branch' }>;

/** @internal */
export function createKafkaStreamsSplitPaths<Key, Value>(
  paths: readonly KafkaStreamsPath[],
  predicates: readonly KafkaStreamsBranchPredicate<Key, Value>[],
  includeDefault: boolean,
): KafkaStreamsPath[][] {
  const branchCount = predicates.length + (includeDefault ? 1 : 0);
  const pathsByBranch: KafkaStreamsPath[][] = Array.from({ length: branchCount }, () => []);
  for (const path of paths) {
    const router: KafkaStreamsBranchOperation['router'] = {
      predicates: predicates as unknown as KafkaStreamsBranchOperation['router']['predicates'],
      defaultBranchIndex: includeDefault ? predicates.length : null,
    };
    for (let branchIndex = 0; branchIndex < branchCount; branchIndex += 1) {
      const operation: KafkaStreamsBranchOperation = { kind: 'branch', router, branchIndex };
      pathsByBranch[branchIndex]!.push({ ...path, operations: [...path.operations, operation] });
    }
  }
  return pathsByBranch;
}

interface KafkaStreamsBranchDefinition<Key, Value> {
  readonly predicate: KafkaStreamsBranchPredicate<Key, Value>;
  readonly name: string | undefined;
  readonly consumer: KafkaStreamsBranchOptions<Key, Value>['consumer'];
  readonly transform: KafkaStreamsBranchOptions<Key, Value>['transform'];
}

export class KafkaKBranchedStream<Key, Value> {
  private readonly branches: KafkaStreamsBranchDefinition<Key, Value>[] = [];
  private finalized = false;

  constructor(
    private readonly stream: KafkaKStream<Key, Value>,
    private readonly prefix: string,
  ) {}

  branch(
    predicate: KafkaStreamsBranchPredicate<Key, Value>,
    options: KafkaStreamsBranchOptions<Key, Value> = {},
  ): this {
    this.assertOpen();
    if (typeof predicate !== 'function') {
      throw new KafkaProtocolError('Kafka Streams branch requires a predicate function');
    }
    if (options === null || typeof options !== 'object') {
      throw new KafkaProtocolError('Kafka Streams branch options must be an object');
    }
    if (options.name !== undefined &&
      (typeof options.name !== 'string' || options.name.trim().length === 0)) {
      throw new KafkaProtocolError('Kafka Streams branch name must be a non-empty string');
    }
    this.validateHandlerOptions(options, 'branch');
    this.branches.push({
      predicate,
      name: options.name,
      consumer: options.consumer,
      transform: options.transform,
    });
    return this;
  }

  defaultBranch(
    options: KafkaStreamsBranchOptions<Key, Value> = {},
  ): ReadonlyMap<string, KafkaKStream<Key, Value>> {
    if (options === null || typeof options !== 'object') {
      throw new KafkaProtocolError('Kafka Streams default branch options must be an object');
    }
    if (options.name !== undefined &&
      (typeof options.name !== 'string' || options.name.trim().length === 0)) {
      throw new KafkaProtocolError('Kafka Streams default branch name must be a non-empty string');
    }
    this.validateHandlerOptions(options, 'default branch');
    return this.finish(true, options);
  }

  noDefaultBranch(): ReadonlyMap<string, KafkaKStream<Key, Value>> {
    return this.finish(false, undefined);
  }

  private finish(
    includeDefault: boolean,
    defaultOptions: KafkaStreamsBranchOptions<Key, Value> | undefined,
  ): ReadonlyMap<string, KafkaKStream<Key, Value>> {
    this.assertOpen();
    const names = this.branches.map(({ name }, index) => `${this.prefix}${name ?? index + 1}`);
    if (includeDefault) {
      names.push(`${this.prefix}${defaultOptions?.name ?? '0'}`);
    }
    if (new Set(names).size !== names.length) {
      throw new KafkaProtocolError('Kafka Streams split branch names must be unique');
    }
    this.finalized = true;
    const streams = this.stream.createSplitBranches(
      this.branches.map(({ predicate }) => predicate),
      includeDefault,
    );
    const result = new Map<string, KafkaKStream<Key, Value>>();
    this.branches.forEach((branch, index) => {
      const stream = this.applyBranchHandler(streams[index]!, branch);
      if (stream !== null) {
        result.set(names[index]!, stream);
      }
    });
    if (includeDefault) {
      const defaultIndex = this.branches.length;
      const defaultBranchOptions = defaultOptions ?? {};
      const defaultStream = this.applyBranchHandler(streams[defaultIndex]!, defaultBranchOptions);
      if (defaultStream !== null) {
        result.set(names[defaultIndex]!, defaultStream);
      }
    }
    return result;
  }

  private applyBranchHandler(
    stream: KafkaKStream<Key, Value>,
    handler: Partial<Pick<KafkaStreamsBranchDefinition<Key, Value>, 'consumer' | 'transform'>>,
  ): KafkaKStream<Key, Value> | null {
    if (handler.consumer !== undefined) {
      handler.consumer(stream);
      return null;
    }
    if (handler.transform === undefined) {
      return stream;
    }
    const transformed = handler.transform(stream);
    if (transformed === null) {
      return null;
    }
    if (typeof transformed !== 'object' ||
      typeof transformed.belongsToSameBuilder !== 'function' ||
      !stream.belongsToSameBuilder(transformed)) {
      throw new KafkaProtocolError('Kafka Streams branch transform must return a stream from the same builder');
    }
    return transformed;
  }

  private validateHandlerOptions(
    options: KafkaStreamsBranchOptions<Key, Value>,
    branchKind: string,
  ): void {
    if (options.consumer !== undefined && typeof options.consumer !== 'function') {
      throw new KafkaProtocolError(`Kafka Streams ${branchKind} consumer must be a function`);
    }
    if (options.transform !== undefined && typeof options.transform !== 'function') {
      throw new KafkaProtocolError(`Kafka Streams ${branchKind} transform must be a function`);
    }
    if (options.consumer !== undefined && options.transform !== undefined) {
      throw new KafkaProtocolError(`Kafka Streams ${branchKind} accepts a consumer or transform, not both`);
    }
  }

  private assertOpen(): void {
    if (this.finalized) {
      throw new KafkaProtocolError('Kafka Streams split has already been finalized');
    }
  }
}
