import { resolve } from 'node:path';
import { pathToFileURL } from 'node:url';
import type {
  KafkaOAuthBearerAuthenticator,
  KafkaPlainSaslAuthenticator,
  KafkaSaslMechanismName,
} from '../broker/scram-authenticator.js';
import type { KafkaSASLOptions } from '../client/sasl.js';

export type KafkaOAuthBearerTokenProvider = NonNullable<
  Extract<KafkaSASLOptions, { readonly mechanism: 'oauthbearer' }>['tokenProvider']
>;

export function parseSaslMechanisms(value: string | undefined): readonly KafkaSaslMechanismName[] | undefined {
  if (value === undefined || value.trim().length === 0) {
    return undefined;
  }
  const mechanisms = value.split(',').map((mechanism) => mechanism.trim().toUpperCase());
  if (mechanisms.some((mechanism) => mechanism !== 'SCRAM-SHA-256' && mechanism !== 'SCRAM-SHA-512' &&
    mechanism !== 'PLAIN' && mechanism !== 'OAUTHBEARER' && mechanism !== 'GSSAPI') ||
    new Set(mechanisms).size !== mechanisms.length) {
    throw new Error('--sasl-mechanisms accepts unique SCRAM-SHA-256, SCRAM-SHA-512, PLAIN, OAUTHBEARER, and GSSAPI values');
  }
  return mechanisms as KafkaSaslMechanismName[];
}

export async function loadSaslModuleExport(
  modulePath: string | undefined,
  exportName: string,
  optionName: string,
): Promise<unknown> {
  if (modulePath === undefined) {
    return undefined;
  }
  if (modulePath.trim().length === 0) {
    throw new Error(`${optionName} requires a module path`);
  }
  const absolutePath = resolve(modulePath);
  let imported: Record<string, unknown>;
  try {
    imported = await import(pathToFileURL(absolutePath).href) as Record<string, unknown>;
  } catch (cause) {
    throw new Error(
      `Could not load ${optionName} module ${absolutePath}: ${cause instanceof Error ? cause.message : String(cause)}`,
    );
  }
  const authenticator = imported[exportName] ?? imported.default;
  if (typeof authenticator !== 'function') {
    throw new Error(`${optionName} module must export ${exportName} or a default function`);
  }
  return authenticator;
}

export function parseInterBrokerSasl(
  mechanismValue: string | undefined,
  usernameValue: string | undefined,
  passwordValue: string | undefined,
  gssapiServiceName: string | undefined,
  gssapiKeytabPath: string | undefined,
  oauthTokenProvider: KafkaOAuthBearerTokenProvider | undefined,
  label = 'Inter-broker',
  jaasConfig?: string,
): KafkaSASLOptions | undefined {
  const mechanism = mechanismValue?.trim().toUpperCase();
  const username = usernameValue ?? jaasOption(jaasConfig, 'username');
  const password = passwordValue ?? jaasOption(jaasConfig, 'password');
  const keytabPath = gssapiKeytabPath ?? jaasOption(jaasConfig, 'keyTab');
  const principal = jaasOption(jaasConfig, 'principal');
  if (mechanismValue === undefined && usernameValue === undefined && passwordValue === undefined &&
    oauthTokenProvider === undefined && jaasConfig === undefined) {
    return undefined;
  }
  if (mechanism === 'GSSAPI') {
    return parseGssapiSasl(label, username, password, oauthTokenProvider, gssapiServiceName, principal, keytabPath);
  }
  if (mechanism === 'OAUTHBEARER') {
    return parseOauthSasl(label, username, password, oauthTokenProvider);
  }
  return parseUsernamePasswordSasl(label, mechanism, username, password);
}

function parseGssapiSasl(
  label: string,
  username: string | undefined,
  password: string | undefined,
  oauthTokenProvider: KafkaOAuthBearerTokenProvider | undefined,
  serviceName: string | undefined,
  principal: string | undefined,
  keytabPath: string | undefined,
): KafkaSASLOptions {
  if (username !== undefined || password !== undefined || oauthTokenProvider !== undefined) {
    throw new Error(`${label} GSSAPI does not use username/password or OAuth token provider options`);
  }
  return {
    mechanism: 'gssapi',
    ...(serviceName === undefined ? {} : { serviceName }),
    ...(principal === undefined ? {} : { principal }),
    ...(keytabPath === undefined ? {} : { keytabPath }),
  };
}

function parseOauthSasl(
  label: string,
  username: string | undefined,
  password: string | undefined,
  oauthTokenProvider: KafkaOAuthBearerTokenProvider | undefined,
): KafkaSASLOptions {
  if (username !== undefined || password !== undefined || oauthTokenProvider === undefined) {
    throw new Error(`${label} OAUTHBEARER requires an OAuth token provider module and no username/password`);
  }
  return { mechanism: 'oauthbearer', tokenProvider: oauthTokenProvider };
}

function parseUsernamePasswordSasl(
  label: string,
  mechanism: string | undefined,
  username: string | undefined,
  password: string | undefined,
): KafkaSASLOptions {
  if (!mechanism || !username || password === undefined) {
    throw new Error(`${label} SASL requires a mechanism, username, and password`);
  }
  switch (mechanism) {
    case 'PLAIN':
      return { mechanism: 'plain', username, password };
    case 'SCRAM-SHA-256':
      return { mechanism: 'scram-sha-256', username, password };
    case 'SCRAM-SHA-512':
      return { mechanism: 'scram-sha-512', username, password };
    default:
      throw new Error(`${label} SASL mechanism accepts SCRAM-SHA-256, SCRAM-SHA-512, PLAIN, OAUTHBEARER, or GSSAPI`);
  }
}

function jaasOption(jaasConfig: string | undefined, name: string): string | undefined {
  if (jaasConfig === undefined) {
    return undefined;
  }
  const escapedName = name.replace(/[.*+?^${}()|[\]\\]/gu, '\\$&');
  const match = new RegExp(`\\b${escapedName}\\s*=\\s*(?:"((?:\\\\.|[^"])*)"|([^\\s;]+))`, 'u')
    .exec(jaasConfig);
  const value = match?.[1] ?? match?.[2];
  return value === undefined ? undefined : value.replace(/\\(["\\])/gu, '$1');
}

export type { KafkaOAuthBearerAuthenticator, KafkaPlainSaslAuthenticator };
