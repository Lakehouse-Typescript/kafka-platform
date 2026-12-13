import { KafkaProtocolError } from '../errors.js';
import type { KafkaStaticControllerVoter } from './bootstrap-snapshot.js';

export function parseKafkaStaticControllerVoters(
  value: string,
  listenerName: string,
): KafkaStaticControllerVoter[] {
  if (listenerName.trim().length === 0) {
    throw new KafkaProtocolError('Kafka static controller voters require a controller listener name');
  }
  const entries = value.split(',').map((entry) => entry.trim());
  if (entries.length === 0 || entries.some((entry) => entry.length === 0)) {
    throw new KafkaProtocolError('controller.quorum.voters must contain comma-separated id@host:port entries');
  }
  const voters = entries.map((entry): KafkaStaticControllerVoter => {
    const separator = entry.indexOf('@');
    if (separator < 1 || separator !== entry.lastIndexOf('@')) {
      throw new KafkaProtocolError(`Invalid static controller voter ${entry}; expected id@host:port`);
    }
    const nodeIdText = entry.slice(0, separator);
    if (!/^\d+$/u.test(nodeIdText)) {
      throw new KafkaProtocolError(`Invalid node ID in static controller voter ${entry}`);
    }
    const nodeId = Number(nodeIdText);
    if (!Number.isSafeInteger(nodeId) || nodeId > 0x7fff_ffff) {
      throw new KafkaProtocolError(`Invalid node ID in static controller voter ${entry}`);
    }
    const address = parseHostPort(entry.slice(separator + 1), entry);
    return {
      nodeId,
      endpoints: [{ name: listenerName, host: address.host, port: address.port }],
    };
  });
  if (new Set(voters.map(({ nodeId }) => nodeId)).size !== voters.length) {
    throw new KafkaProtocolError('controller.quorum.voters repeats a node ID');
  }
  return voters;
}

function parseHostPort(value: string, entry: string): { readonly host: string; readonly port: number } {
  let host: string;
  let portText: string;
  if (value.startsWith('[')) {
    const closingBracket = value.indexOf(']');
    if (closingBracket < 2 || value[closingBracket + 1] !== ':') {
      throw new KafkaProtocolError(`Invalid address in static controller voter ${entry}`);
    }
    host = value.slice(1, closingBracket);
    portText = value.slice(closingBracket + 2);
  } else {
    const separator = value.lastIndexOf(':');
    if (separator < 1 || value.slice(0, separator).includes(':')) {
      throw new KafkaProtocolError(`Invalid address in static controller voter ${entry}; bracket IPv6 hosts`);
    }
    host = value.slice(0, separator);
    portText = value.slice(separator + 1);
  }
  host = host.trim();
  if (!host || !/^\d+$/u.test(portText)) {
    throw new KafkaProtocolError(`Invalid address in static controller voter ${entry}`);
  }
  const port = Number(portText);
  if (!Number.isSafeInteger(port) || port < 1 || port > 0xffff) {
    throw new KafkaProtocolError(`Invalid port in static controller voter ${entry}`);
  }
  return { host, port };
}
