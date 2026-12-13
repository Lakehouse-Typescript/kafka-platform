import { KafkaProtocolError } from '../errors.js';
import type { KafkaControllerEndpoint } from './bootstrap-snapshot.js';

export function parseKafkaControllerBootstrapServers(
  value: string,
  listenerName: string,
): KafkaControllerEndpoint[] {
  if (listenerName.trim().length === 0) {
    throw new KafkaProtocolError('Kafka controller bootstrap servers require a controller listener name');
  }
  const entries = value.split(',').map((entry) => entry.trim());
  if (entries.length === 0 || entries.some((entry) => entry.length === 0)) {
    throw new KafkaProtocolError('controller.quorum.bootstrap.servers must contain comma-separated host:port entries');
  }
  const endpoints = entries.map((entry): KafkaControllerEndpoint => {
    let host: string;
    let portText: string;
    if (entry.startsWith('[')) {
      const closingBracket = entry.indexOf(']');
      if (closingBracket < 2 || entry[closingBracket + 1] !== ':') {
        throw new KafkaProtocolError(`Invalid controller bootstrap server ${entry}`);
      }
      host = entry.slice(1, closingBracket);
      portText = entry.slice(closingBracket + 2);
    } else {
      const separator = entry.lastIndexOf(':');
      if (separator < 1 || entry.slice(0, separator).includes(':')) {
        throw new KafkaProtocolError(`Invalid controller bootstrap server ${entry}; bracket IPv6 hosts`);
      }
      host = entry.slice(0, separator);
      portText = entry.slice(separator + 1);
    }
    if (!host.trim() || !/^\d+$/u.test(portText)) {
      throw new KafkaProtocolError(`Invalid controller bootstrap server ${entry}`);
    }
    const port = Number(portText);
    if (!Number.isSafeInteger(port) || port < 1 || port > 0xffff) {
      throw new KafkaProtocolError(`Invalid port in controller bootstrap server ${entry}`);
    }
    return { name: listenerName, host: host.trim(), port };
  });
  const endpointKeys = endpoints.map(({ host, port }) => `${host.toLowerCase()}:${port}`);
  if (new Set(endpointKeys).size !== endpointKeys.length) {
    throw new KafkaProtocolError('controller.quorum.bootstrap.servers repeats a controller endpoint');
  }
  return endpoints;
}
