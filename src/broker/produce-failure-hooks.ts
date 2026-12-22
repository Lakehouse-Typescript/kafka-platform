export interface KafkaProduceFailurePoint {
  readonly phase: 'after-high-watermark';
  readonly nodeId: number;
  readonly topic: string;
  readonly partition: number;
  readonly baseOffset: bigint;
  readonly logEndOffset: bigint;
  readonly highWatermark: bigint;
  readonly signal: AbortSignal;
}

export type KafkaProduceFailureHook = (point: KafkaProduceFailurePoint) => void | Promise<void>;

export const kafkaProduceFailureHookTarget = Symbol('kafkaProduceFailureHookTarget');

const hooks = new WeakMap<object, Set<KafkaProduceFailureHook>>();

export function registerKafkaProduceFailureHook(
  broker: object,
  hook: KafkaProduceFailureHook,
): () => void {
  const target = (broker as { readonly [kafkaProduceFailureHookTarget]?: object })[
    kafkaProduceFailureHookTarget
  ] ?? broker;
  let registered = hooks.get(target);
  if (!registered) {
    registered = new Set();
    hooks.set(target, registered);
  }
  registered.add(hook);
  return () => {
    registered?.delete(hook);
    if (registered?.size === 0) {hooks.delete(target);}
  };
}

export async function runKafkaProduceFailureHooks(
  broker: object,
  point: KafkaProduceFailurePoint,
): Promise<void> {
  const registered = hooks.get(broker);
  if (!registered) {return;}
  for (const hook of registered) {await hook(point);}
}
