import type {
  KafkaBrokerListenerOptions,
  KafkaBrokerListenerSecurityProtocol,
  KafkaBrokerServerOptions,
  KafkaBrokerTlsOptions,
} from '../broker/server.js';
import { parseSaslMechanisms } from './sasl-options.js';
import type { KafkaSaslMechanismName } from '../broker/scram-authenticator.js';
import { isWildcardNetworkHost } from '../utils/network-address.js';

interface ListenerEndpoint {
  readonly name: string;
  readonly host: string;
  readonly port: number;
}

export interface KafkaBrokerListenerOverrides {
  readonly bindHost?: string;
  readonly bindPort?: number;
  readonly advertisedHost?: string;
  readonly advertisedPort?: number;
  readonly controllerBindHost?: string;
}

export function resolveKafkaBrokerListenerOptions(
  properties: ReadonlyMap<string, string>,
  tls: KafkaBrokerTlsOptions | undefined,
  globalSaslMechanisms: readonly KafkaSaslMechanismName[] | undefined,
  overrides: KafkaBrokerListenerOverrides = {},
  controllerRole = false,
  controllerTls: KafkaBrokerTlsOptions | undefined,
  controllerOverrides: Pick<KafkaBrokerListenerOverrides, 'controllerBindHost'> = {},
): Partial<Pick<KafkaBrokerServerOptions, 'listeners' | 'controllerListeners' | 'interBrokerListenerName'>> {
  const endpoints = configuredBrokerListenerEndpoints(properties);
  const interBrokerListenerName = configuredInterBrokerListenerName(properties, endpoints);
  const controllerListeners = configuredControllerListenerOptions(
    properties,
    controllerTls,
    globalSaslMechanisms,
    controllerOverrides,
    controllerRole,
  );
  if (endpoints.length === 0) {
    const controllerNames = new Set(controllerListenerNameList(properties));
    const advertisedBrokerListeners = configuredListenerEndpoints(
      properties.get('advertised.listeners'), 'advertised.listeners',
    ).filter(({ name }) => !controllerNames.has(name));
    if (advertisedBrokerListeners.length > 0) {
      throw new Error('advertised.listeners requires a matching broker endpoint in listeners');
    }
    return {
      ...(controllerListeners === undefined ? {} : { controllerListeners }),
      ...(properties.has('inter.broker.listener.name') ? { interBrokerListenerName } : {}),
    };
  }
  const protocols = configuredListenerSecurityProtocols(properties);
  const advertisedEndpoints = configuredAdvertisedListenerEndpoints(properties);
  validateAdvertisedListenerNames(advertisedEndpoints, endpoints);
  const advertisedByName = new Map(advertisedEndpoints.map((endpoint) => [endpoint.name, endpoint]));
  const listeners = endpoints.map((endpoint) => createBrokerListenerOption(
    endpoint,
    advertisedByName.get(endpoint.name),
    interBrokerListenerName,
    protocols,
    properties,
    tls,
    globalSaslMechanisms,
    overrides,
  ));
  return {
    listeners,
    interBrokerListenerName,
    ...(controllerListeners === undefined ? {} : { controllerListeners }),
  };
}

function configuredControllerListenerOptions(
  properties: ReadonlyMap<string, string>,
  inheritedTls: KafkaBrokerTlsOptions | undefined,
  globalSaslMechanisms: readonly KafkaSaslMechanismName[] | undefined,
  overrides: KafkaBrokerListenerOverrides,
  controllerRole: boolean,
): KafkaBrokerListenerOptions[] | undefined {
  const configuredNames = controllerListenerNameList(properties);
  const configuredEndpoints = configuredListenerEndpoints(properties.get('listeners'), 'listeners');
  assertUniqueListenerNames(configuredEndpoints, 'listeners');
  const configuredNameSet = new Set(configuredNames);
  const hasControllerListener = configuredEndpoints.some(({ name }) => configuredNameSet.has(name));
  if (!properties.has('controller.listener.names') && !hasControllerListener && !controllerRole) {
    return undefined;
  }
  const endpointsByName = new Map(configuredEndpoints.map((endpoint) => [endpoint.name, endpoint]));
  const advertisedByName = new Map(configuredListenerEndpoints(
    properties.get('advertised.listeners'), 'advertised.listeners',
  ).filter(({ name }) => configuredNameSet.has(name)).map((endpoint) => [endpoint.name, endpoint]));
  const protocols = configuredListenerSecurityProtocols(properties);
  return configuredNames.map((name, index) => {
    const endpoint = endpointsByName.get(name);
    if (controllerRole && !endpoint) {
      throw new Error(`controller.listener.names includes ${name}, but listeners has no matching controller endpoint`);
    }
    const protocol = listenerSecurityProtocol({ name, host: endpoint?.host ?? '127.0.0.1', port: endpoint?.port ?? 0 }, protocols);
    const saslMechanisms = configuredListenerSaslMechanisms(
      name,
      isSaslProtocol(protocol),
      properties,
      globalSaslMechanisms,
    );
    const listenerTls = resolveListenerTlsOptions(
      name,
      protocol,
      properties,
      index === 0 ? inheritedTls : undefined,
    );
    const advertised = advertisedByName.get(name);
    const bindHost = index === 0 && overrides.controllerBindHost !== undefined
      ? overrides.controllerBindHost
      : endpoint?.host;
    const bindPort = endpoint?.port;
    const advertisedHost = advertised?.host;
    const advertisedPort = advertised?.port;
    return {
      name,
      ...(bindHost === undefined ? {} : { host: bindHost }),
      ...(bindPort === undefined ? {} : { port: bindPort }),
      ...(advertisedHost === undefined ? {} : { advertisedHost }),
      ...(advertisedPort === undefined ? {} : { advertisedPort }),
      securityProtocol: protocol,
      ...(listenerTls === undefined ? {} : { tls: listenerTls }),
      saslMechanisms,
    };
  });
}

function controllerListenerNameList(properties: ReadonlyMap<string, string>): string[] {
  const value = properties.get('controller.listener.names') ?? 'CONTROLLER';
  const names = value.split(',').map((name) => name.trim().toUpperCase());
  if (names.length === 0 || names.some((name) => !/^[A-Z][A-Z0-9_-]*$/.test(name)) ||
    new Set(names).size !== names.length) {
    throw new Error('controller.listener.names must contain unique listener names');
  }
  return names;
}

export function configuredKafkaListenerBindHost(listeners: string | undefined, listenerName: string): string | undefined {
  const configuredListener = listeners?.split(',').map((entry) => entry.trim())
    .find((entry) => entry.toUpperCase().startsWith(`${listenerName.toUpperCase()}://`));
  if (!configuredListener) {
    return undefined;
  }
  const address = configuredListener.slice(configuredListener.indexOf('://') + 3);
  if (address.startsWith('[')) {
    const closingBracket = address.indexOf(']');
    return closingBracket > 1 && address[closingBracket + 1] === ':'
      ? address.slice(1, closingBracket)
      : undefined;
  }
  const separator = address.lastIndexOf(':');
  if (separator === 0 && /^\d+$/u.test(address.slice(1))) {
    return '0.0.0.0';
  }
  return separator > 0 && !address.slice(0, separator).includes(':') ? address.slice(0, separator) : undefined;
}

function configuredBrokerListenerEndpoints(properties: ReadonlyMap<string, string>): ListenerEndpoint[] {
  const controllerListeners = configuredControllerListenerNames(properties);
  const listeners = configuredListenerEndpoints(properties.get('listeners'), 'listeners')
    .filter(({ name }) => !controllerListeners.has(name));
  assertUniqueListenerNames(listeners, 'listeners');
  return listeners;
}

function configuredAdvertisedListenerEndpoints(properties: ReadonlyMap<string, string>): ListenerEndpoint[] {
  const controllerListeners = configuredControllerListenerNames(properties);
  const listeners = configuredListenerEndpoints(properties.get('advertised.listeners'), 'advertised.listeners')
    .filter(({ name }) => !controllerListeners.has(name));
  assertUniqueListenerNames(listeners, 'advertised.listeners');
  return listeners;
}

function configuredControllerListenerNames(properties: ReadonlyMap<string, string>): Set<string> {
  return new Set(controllerListenerNameList(properties));
}

function configuredInterBrokerListenerName(
  properties: ReadonlyMap<string, string>,
  listeners: readonly ListenerEndpoint[],
): string {
  const configured = properties.get('inter.broker.listener.name')?.trim();
  return (configured ?? listeners[0]?.name ?? 'BROKER').toUpperCase();
}

function assertUniqueListenerNames(listeners: readonly ListenerEndpoint[], propertyName: string): void {
  if (new Set(listeners.map(({ name }) => name)).size !== listeners.length) {
    throw new Error(`${propertyName} must not repeat listener names`);
  }
}

function configuredListenerEndpoints(value: string | undefined, propertyName: string): ListenerEndpoint[] {
  if (value === undefined) {
    return [];
  }
  return value.split(',').map((entry) => parseListenerEndpoint(entry, propertyName));
}

function parseListenerEndpoint(entry: string, propertyName: string): ListenerEndpoint {
  const separator = entry.indexOf('://');
  if (separator < 1 || entry.indexOf('://', separator + 3) !== -1) {
    throw new Error(`${propertyName} entries must use NAME://host:port`);
  }
  const name = entry.slice(0, separator).trim().toUpperCase();
  const address = entry.slice(separator + 3).trim();
  const [host, portText] = parseListenerAddress(address, propertyName);
  const port = Number(portText);
  if (name.length === 0 || !/^[A-Z][A-Z0-9_-]*$/.test(name) || host.includes(' ') ||
    (propertyName === 'advertised.listeners' && (host.length === 0 || isWildcardNetworkHost(host))) ||
    !/^\d+$/.test(portText) || !Number.isSafeInteger(port) || port < 0 || port > 65535 ||
    (propertyName === 'advertised.listeners' && port === 0)) {
    throw new Error(`${propertyName} contains an invalid listener address`);
  }
  return { name, host: host.length === 0 ? '0.0.0.0' : host, port };
}

function parseListenerAddress(address: string, propertyName: string): [string, string] {
  if (address.startsWith('[')) {
    const closingBracket = address.indexOf(']');
    if (closingBracket < 2 || address[closingBracket + 1] !== ':') {
      throw new Error(`${propertyName} contains an invalid IPv6 listener address`);
    }
    return [address.slice(1, closingBracket), address.slice(closingBracket + 2)];
  }
  const portSeparator = address.lastIndexOf(':');
  if (portSeparator < 0 || address.slice(0, portSeparator).includes(':')) {
    throw new Error(`${propertyName} contains an invalid listener address`);
  }
  return [address.slice(0, portSeparator), address.slice(portSeparator + 1)];
}

function validateAdvertisedListenerNames(
  advertisedListeners: readonly ListenerEndpoint[],
  brokerListeners: readonly ListenerEndpoint[],
): void {
  const brokerNames = new Set(brokerListeners.map(({ name }) => name));
  const unknownListener = advertisedListeners.find(({ name }) => !brokerNames.has(name));
  if (unknownListener) {
    throw new Error(`advertised.listeners includes unknown broker listener ${unknownListener.name}`);
  }
}

function createBrokerListenerOption(
  endpoint: ListenerEndpoint,
  advertisedEndpoint: ListenerEndpoint | undefined,
  interBrokerListenerName: string,
  protocols: ReadonlyMap<string, KafkaBrokerListenerSecurityProtocol>,
  properties: ReadonlyMap<string, string>,
  tls: KafkaBrokerTlsOptions | undefined,
  globalSaslMechanisms: readonly KafkaSaslMechanismName[] | undefined,
  overrides: KafkaBrokerListenerOverrides,
): KafkaBrokerListenerOptions {
  const securityProtocol = listenerSecurityProtocol(endpoint, protocols);
  const saslMechanisms = configuredListenerSaslMechanisms(
    endpoint.name,
    isSaslProtocol(securityProtocol),
    properties,
    globalSaslMechanisms,
  );
  const listenerTls = resolveListenerTlsOptions(endpoint.name, securityProtocol, properties, tls);
  const advertisedHost = overrides.advertisedHost ?? advertisedEndpoint?.host;
  const advertisedPort = overrides.advertisedPort ?? advertisedEndpoint?.port;
  return {
    name: endpoint.name,
    host: interBrokerListenerName === endpoint.name ? overrides.bindHost ?? endpoint.host : endpoint.host,
    port: interBrokerListenerName === endpoint.name ? overrides.bindPort ?? endpoint.port : endpoint.port,
    ...(listenerTls === undefined ? {} : { tls: listenerTls }),
    ...(advertisedHost === undefined ? {} : { advertisedHost }),
    ...(advertisedPort === undefined ? {} : { advertisedPort }),
    securityProtocol,
    saslMechanisms,
  };
}

function resolveListenerTlsOptions(
  listenerName: string,
  securityProtocol: KafkaBrokerListenerSecurityProtocol,
  properties: ReadonlyMap<string, string>,
  inheritedTls: KafkaBrokerTlsOptions | undefined,
): KafkaBrokerTlsOptions | undefined {
  if (!isTlsProtocol(securityProtocol)) {
    return undefined;
  }
  const prefix = `listener.name.${listenerName.toLowerCase()}.`;
  const certificate = properties.get(`${prefix}ssl.keystore.certificate.chain`) ??
    properties.get('ssl.keystore.certificate.chain');
  const privateKey = properties.get(`${prefix}ssl.keystore.key`) ?? properties.get('ssl.keystore.key');
  const trustCertificates = properties.get(`${prefix}ssl.truststore.certificates`) ??
    properties.get('ssl.truststore.certificates');
  if ((certificate === undefined) !== (privateKey === undefined)) {
    throw new Error(`SSL listener ${listenerName} requires both ssl.keystore.certificate.chain and ssl.keystore.key`);
  }
  const inlineTls = certificate === undefined || privateKey === undefined
    ? undefined
    : {
      cert: pemValue(certificate),
      key: pemValue(privateKey),
      ...(trustCertificates === undefined ? {} : { ca: pemValue(trustCertificates) }),
      ...tlsPassphrase(properties, prefix),
    };
  let tls = inlineTls ?? inheritedTls;
  if (tls !== undefined && inlineTls === undefined && trustCertificates !== undefined) {
    tls = { ...tls, ca: pemValue(trustCertificates) };
  }
  if (tls === undefined) {
    throw new Error(`SSL listener ${listenerName} requires --tls-cert-file and --tls-key-file`);
  }
  const authMode = properties.get(`${prefix}ssl.client.auth`) ?? properties.get('ssl.client.auth');
  if (authMode === undefined) {
    return tls;
  }
  if (authMode === 'none') {
    return { ...tls, requestCert: false, rejectUnauthorized: false };
  }
  if (authMode !== 'requested' && authMode !== 'required') {
    throw new Error(`listener ${listenerName} ssl.client.auth must be none, requested, or required`);
  }
  if (tls.ca === undefined) {
    throw new Error(`SSL listener ${listenerName} client authentication requires --tls-ca-file or ssl.truststore.certificates`);
  }
  return { ...tls, requestCert: true, rejectUnauthorized: authMode === 'required' };
}

function pemValue(value: string): string {
  return value.replaceAll('\\n', '\n');
}

function tlsPassphrase(
  properties: ReadonlyMap<string, string>,
  listenerPrefix: string,
): Pick<KafkaBrokerTlsOptions, 'passphrase'> | Record<never, never> {
  const passphrase = properties.get(`${listenerPrefix}ssl.key.password`) ??
    properties.get(`${listenerPrefix}ssl.keystore.password`) ??
    properties.get('ssl.key.password') ?? properties.get('ssl.keystore.password');
  return passphrase === undefined ? {} : { passphrase };
}

function configuredListenerSaslMechanisms(
  listenerName: string,
  saslEnabled: boolean,
  properties: ReadonlyMap<string, string>,
  globalSaslMechanisms: readonly KafkaSaslMechanismName[] | undefined,
): readonly KafkaSaslMechanismName[] {
  if (!saslEnabled) {
    return [];
  }
  const listenerProperty = properties.get(`listener.name.${listenerName.toLowerCase()}.sasl.enabled.mechanisms`);
  const mechanisms = parseSaslMechanisms(listenerProperty) ?? globalSaslMechanisms;
  if (mechanisms === undefined || mechanisms.length === 0) {
    throw new Error(`SASL listener ${listenerName} requires sasl.enabled.mechanisms`);
  }
  return mechanisms;
}

function configuredListenerSecurityProtocols(
  properties: ReadonlyMap<string, string>,
): ReadonlyMap<string, KafkaBrokerListenerSecurityProtocol> {
  const protocols = new Map<string, KafkaBrokerListenerSecurityProtocol>();
  for (const entry of properties.get('listener.security.protocol.map')?.split(',') ?? []) {
    const separator = entry.indexOf(':');
    if (separator < 1) {
      throw new Error('listener.security.protocol.map entries must use NAME:PROTOCOL');
    }
    const name = entry.slice(0, separator).trim().toUpperCase();
    const protocol = entry.slice(separator + 1).trim().toUpperCase();
    if (protocols.has(name)) {
      throw new Error(`listener.security.protocol.map repeats listener ${name}`);
    }
    if (protocol !== 'PLAINTEXT' && protocol !== 'SSL' && protocol !== 'SASL_PLAINTEXT' && protocol !== 'SASL_SSL') {
      throw new Error(`kafka-server does not support the ${protocol} listener security protocol`);
    }
    protocols.set(name, protocol);
  }
  return protocols;
}

function listenerSecurityProtocol(
  listener: ListenerEndpoint,
  protocols: ReadonlyMap<string, KafkaBrokerListenerSecurityProtocol>,
): KafkaBrokerListenerSecurityProtocol {
  const protocol = protocols.get(listener.name);
  if (protocol !== undefined) {
    return protocol;
  }
  if (listener.name === 'PLAINTEXT' || listener.name === 'SSL' ||
    listener.name === 'SASL_PLAINTEXT' || listener.name === 'SASL_SSL') {
    return listener.name;
  }
  throw new Error(`listener.security.protocol.map must define listener ${listener.name}`);
}

function isSaslProtocol(protocol: KafkaBrokerListenerSecurityProtocol): boolean {
  return protocol === 'SASL_PLAINTEXT' || protocol === 'SASL_SSL';
}

function isTlsProtocol(protocol: KafkaBrokerListenerSecurityProtocol): boolean {
  return protocol === 'SSL' || protocol === 'SASL_SSL';
}
