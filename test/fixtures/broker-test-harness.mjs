import { KafkaBrokerServer } from '../../dist/broker/server.js';
import { kafkaProduceFailureHookTarget } from '../../dist/broker/produce-failure-hooks.js';

export function createTestBrokerServer(options) {
  const broker = new KafkaBrokerServer(options);
  const components = [broker.apiDispatcher, broker.runtime];
  return new Proxy(broker, {
    get(target, property) {
      if (property === kafkaProduceFailureHookTarget) {return target;}
      const descriptor = Reflect.getOwnPropertyDescriptor(target, property);
      if (descriptor?.configurable === false && 'value' in descriptor && descriptor.writable === false) {
        return descriptor.value;
      }
      if (Reflect.has(target, property)) {
        const value = Reflect.get(target, property, target);
        return typeof value === 'function' ? value.bind(target) : value;
      }
      for (const component of components) {
        if (Reflect.has(component, property)) {
          const value = Reflect.get(component, property, component);
          if (property === 'dispatch' && typeof value === 'function') {
            return (...args) => args.length === 7
              ? value.call(
                component,
                args[0], args[1], args[2], target.interBrokerListenerName,
                args[3], args[4], args[5], args[6],
              )
              : value.apply(component, args);
          }
          return typeof value === 'function' ? value.bind(component) : value;
        }
      }
      return undefined;
    },
    set(target, property, value) {
      if (Reflect.has(target, property)) {
        return Reflect.set(target, property, value, target);
      }
      for (const component of components) {
        if (Reflect.has(component, property)) {
          return Reflect.set(component, property, value, component);
        }
      }
      return Reflect.set(target, property, value, target);
    },
    defineProperty(target, property, descriptor) {
      for (const component of components) {
        if (Reflect.has(component, property)) {
          Reflect.defineProperty(component, property, {
            ...descriptor,
            configurable: true,
            ...('value' in descriptor ? { writable: true } : {}),
          });
        }
      }
      return Reflect.defineProperty(target, property, descriptor);
    },
  });
}
