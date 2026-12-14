import { AsyncLocalStorage } from 'node:async_hooks';
import type { KafkaAuthorizerRequestContext } from './acl-authorizer.js';

const authorizerRequestContextStorage = new AsyncLocalStorage<KafkaAuthorizerRequestContext>();

export function withKafkaAuthorizerRequestContext<T>(
  context: KafkaAuthorizerRequestContext,
  callback: () => T,
): T {
  return authorizerRequestContextStorage.run(context, callback);
}

export function currentKafkaAuthorizerRequestContext(): KafkaAuthorizerRequestContext | undefined {
  return authorizerRequestContextStorage.getStore();
}
