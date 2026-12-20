import { createPrivateKey, randomUUID, sign as signJwt } from 'node:crypto';
import { request as httpRequest } from 'node:http';
import { request as httpsRequest } from 'node:https';
import { readFile } from 'node:fs/promises';
import { fileURLToPath } from 'node:url';
import { KafkaProtocolError } from '../errors.js';
import type { KafkaSASLOptions } from '../client/sasl.js';
import type { KafkaClientOptions } from '../client/kafka-client-shared.js';
import type { KafkaTLSOptions } from '../network/kafka-connection.js';
import { loadKafkaPropertiesFile } from '../storage/storage-tool.js';

const unretryableOAuthHttpStatuses = new Set([
  400, 401, 402, 403, 404, 405, 406, 407, 409, 410, 411, 412, 413, 414, 415, 501, 505,
]);
const maximumNodeTimerMs = 0x7fff_ffff;
const defaultOAuthJwtRetriever = 'org.apache.kafka.common.security.oauthbearer.DefaultJwtRetriever';
const clientCredentialsOAuthJwtRetriever = 'org.apache.kafka.common.security.oauthbearer.ClientCredentialsJwtRetriever';
const fileOAuthJwtRetriever = 'org.apache.kafka.common.security.oauthbearer.FileJwtRetriever';
const jwtBearerOAuthJwtRetriever = 'org.apache.kafka.common.security.oauthbearer.JwtBearerJwtRetriever';
const clientAssertionType = 'urn:ietf:params:oauth:client-assertion-type:jwt-bearer';
const jwtBearerGrantType = 'urn:ietf:params:oauth:grant-type:jwt-bearer';

type OAuthTokenRequest = {
  readonly headers: Readonly<Record<string, string>>;
  readonly body: string;
};

type OAuthAssertionTemplate = {
  readonly header: Readonly<Record<string, unknown>>;
  readonly payload: Readonly<Record<string, unknown>>;
};

class RetryableOAuthTokenEndpointError extends Error {
  constructor(message: string, options?: ErrorOptions) {
    super(message, options);
    this.name = 'RetryableOAuthTokenEndpointError';
  }
}

export async function loadKafkaCommandConnectionOptions(
  path: string | undefined,
): Promise<Pick<KafkaClientOptions, 'tls' | 'sasl'>> {
  return kafkaCommandConnectionOptions(await loadKafkaCommandProperties(path));
}

export async function loadKafkaCommandProperties(
  path: string | undefined,
  inlineProperties: readonly string[] = [],
): Promise<ReadonlyMap<string, string>> {
  const properties = new Map(path ? await loadKafkaPropertiesFile(path) : []);
  for (const entry of inlineProperties) {
    const separator = entry.indexOf('=');
    if (separator <= 0) {
      throw new KafkaProtocolError(`Kafka command property '${entry}' must use key=value format`);
    }
    const key = entry.slice(0, separator).trim();
    if (key.length === 0) {
      throw new KafkaProtocolError('Kafka command property names must not be empty');
    }
    properties.set(key, entry.slice(separator + 1).trim());
  }
  return properties;
}

export async function kafkaCommandConnectionOptions(
  properties: ReadonlyMap<string, string>,
): Promise<Pick<KafkaClientOptions, 'tls' | 'sasl'>> {
  const securityProtocol = (properties.get('security.protocol') ?? 'PLAINTEXT').toUpperCase();
  if (!['PLAINTEXT', 'SSL', 'SASL_PLAINTEXT', 'SASL_SSL'].includes(securityProtocol)) {
    throw new KafkaProtocolError(`Unsupported Kafka security.protocol ${securityProtocol}`);
  }
  const usesTls = securityProtocol === 'SSL' || securityProtocol === 'SASL_SSL';
  const usesSasl = securityProtocol === 'SASL_PLAINTEXT' || securityProtocol === 'SASL_SSL';
  const oauthEndpoint = properties.get('sasl.oauthbearer.token.endpoint.url');
  const usesOAuthEndpointTls = usesSasl && (properties.get('sasl.mechanism') ?? '').toUpperCase() === 'OAUTHBEARER' &&
    oauthEndpoint?.toLowerCase().startsWith('https://') === true;
  const tlsOptions = usesTls || usesOAuthEndpointTls ? await loadTlsOptions(properties) : undefined;
  const sasl = usesSasl ? loadSaslOptions(properties, tlsOptions) : undefined;
  return {
    ...(usesTls && tlsOptions !== undefined ? { tls: tlsOptions } : {}),
    ...(sasl === undefined ? {} : { sasl }),
  };
}

async function loadTlsOptions(properties: ReadonlyMap<string, string>): Promise<KafkaTLSOptions> {
  const caPath = properties.get('ssl.ca.location') ?? properties.get('ssl.truststore.location');
  const certificatePath = properties.get('ssl.certificate.location');
  const keyPath = properties.get('ssl.key.location');
  if ((certificatePath === undefined) !== (keyPath === undefined)) {
    throw new KafkaProtocolError('Kafka TLS client authentication requires both ssl.certificate.location and ssl.key.location');
  }
  const truststoreType = properties.get('ssl.truststore.type');
  const keystoreType = properties.get('ssl.keystore.type');
  if ((truststoreType && truststoreType.toUpperCase() !== 'PEM') ||
    (keystoreType && keystoreType.toUpperCase() !== 'PEM')) {
    throw new KafkaProtocolError('Kafka command TLS files must use PEM format');
  }
  const endpointIdentification = properties.get('ssl.endpoint.identification.algorithm');
  return {
    ...(caPath === undefined ? {} : { ca: await readConfigFile(caPath) }),
    ...(certificatePath === undefined ? {} : { cert: await readConfigFile(certificatePath) }),
    ...(keyPath === undefined ? {} : { key: await readConfigFile(keyPath) }),
    ...(properties.get('ssl.key.password') === undefined ? {} : { passphrase: properties.get('ssl.key.password') }),
    rejectUnauthorized: endpointIdentification !== 'none',
    ...(endpointIdentification === 'none' ? { checkServerIdentity: () => undefined } : {}),
  };
}

function loadSaslOptions(
  properties: ReadonlyMap<string, string>,
  tlsOptions: KafkaTLSOptions | undefined,
): KafkaSASLOptions {
  const mechanism = (properties.get('sasl.mechanism') ?? '').toUpperCase();
  switch (mechanism) {
    case 'PLAIN': {
      const { username, password } = saslCredentials(properties);
      return { mechanism: 'plain', username, password };
    }
    case 'SCRAM-SHA-256': {
      const { username, password } = saslCredentials(properties);
      return { mechanism: 'scram-sha-256', username, password };
    }
    case 'SCRAM-SHA-512': {
      const { username, password } = saslCredentials(properties);
      return { mechanism: 'scram-sha-512', username, password };
    }
    case 'OAUTHBEARER': {
      const token = properties.get('sasl.oauthbearer.token');
      if (token !== undefined && token.length > 0) {
        return { mechanism: 'oauthbearer', token };
      }
      return {
        mechanism: 'oauthbearer',
        tokenProvider: createOAuthBearerTokenProvider(properties, tlsOptions),
      };
    }
    case 'GSSAPI': {
      const useTicketCache = parseKafkaBoolean(jaasOption(properties, 'useTicketCache'), 'useTicketCache', false);
      const useKeyTab = parseKafkaBoolean(jaasOption(properties, 'useKeyTab'), 'useKeyTab', false);
      const credentialCache = useTicketCache
        ? nonBlank(properties.get('sasl.kerberos.ticket.cache') ?? jaasOption(properties, 'ticketCache'))
        : undefined;
      const keytabPath = useKeyTab
        ? nonBlank(properties.get('sasl.kerberos.keytab.path') ?? jaasOption(properties, 'keyTab'))
        : undefined;
      const serviceName = nonBlank(properties.get('sasl.kerberos.service.name') ?? jaasOption(properties, 'serviceName'));
      const serviceHost = nonBlank(properties.get('sasl.kerberos.service.host'));
      const principal = nonBlank(properties.get('sasl.kerberos.principal') ?? jaasOption(properties, 'principal'));
      const authorizationId = nonBlank(
        properties.get('sasl.kerberos.authorization.id') ?? jaasOption(properties, 'authzid'),
      );
      return {
        mechanism: 'gssapi',
        ...(serviceName === undefined ? {} : { serviceName }),
        ...(serviceHost === undefined ? {} : { serviceHost }),
        ...(principal === undefined ? {} : { principal }),
        ...(credentialCache === undefined ? {} : { credentialCache }),
        ...(keytabPath === undefined ? {} : { keytabPath }),
        ...(authorizationId === undefined ? {} : { authorizationId }),
      };
    }
    default:
      throw new KafkaProtocolError('Kafka command config supports PLAIN, SCRAM-SHA-256, SCRAM-SHA-512, OAUTHBEARER, or GSSAPI');
  }
}

function createOAuthBearerTokenProvider(
  properties: ReadonlyMap<string, string>,
  tlsOptions: KafkaTLSOptions | undefined,
): () => Promise<{ readonly token: string; readonly expiresInMs?: number }> {
  const endpointValue = properties.get('sasl.oauthbearer.token.endpoint.url');
  if (endpointValue === undefined || endpointValue.trim().length === 0) {
    throw new KafkaProtocolError(
      'Kafka OAUTHBEARER requires sasl.oauthbearer.token or sasl.oauthbearer.token.endpoint.url in the command config',
    );
  }
  let endpoint: URL;
  try {
    endpoint = new URL(endpointValue);
  } catch (cause) {
    throw new KafkaProtocolError('Kafka OAUTHBEARER token endpoint URL is invalid', { cause });
  }
  if (endpoint.username.length > 0 || endpoint.password.length > 0) {
    throw new KafkaProtocolError('Kafka OAUTHBEARER token endpoint URL must not contain user information');
  }
  const retriever = oauthJwtRetriever(properties);
  if (endpoint.protocol === 'file:') {
    if (retriever !== 'default' && retriever !== 'file') {
      throw new KafkaProtocolError('Kafka OAUTHBEARER file token endpoints require DefaultJwtRetriever or FileJwtRetriever');
    }
    if (endpoint.search.length > 0 || endpoint.hash.length > 0) {
      throw new KafkaProtocolError('Kafka OAUTHBEARER file token URL must not contain a query or fragment');
    }
    return async () => {
      let token: string;
      try {
        token = (await readFile(fileURLToPath(endpoint), 'utf8')).trim();
      } catch (cause) {
        throw new KafkaProtocolError('Kafka OAUTHBEARER token file could not be read', { cause });
      }
      validateOAuthAccessToken(token);
      return { token, ...tokenExpirationFromJwt(token) };
    };
  }
  if (endpoint.protocol !== 'http:' && endpoint.protocol !== 'https:') {
    throw new KafkaProtocolError('Kafka OAUTHBEARER token endpoint must use HTTP, HTTPS, or file');
  }
  if (retriever === 'file') {
    throw new KafkaProtocolError('Kafka OAUTHBEARER FileJwtRetriever requires a file:// token endpoint');
  }
  const scope = properties.get('sasl.oauthbearer.scope') ?? jaasOption(properties, 'scope');
  const timeouts = oauthRequestTimeouts(properties);
  const createRequest = retriever === 'jwt-bearer'
    ? createJwtBearerRequestBuilder(properties, scope)
    : createClientCredentialsRequestBuilder(properties, scope);
  const retryBackoff = oauthRequestRetryBackoff(properties);

  return async () => {
    const requestStartedAt = Date.now();
    const response = await retryOAuthTokenRequest(async () => {
      const request = await createRequest();
      const result = await requestOAuthToken(endpoint, request.headers, request.body, timeouts, tlsOptions);
      if (result.statusCode !== 200 && result.statusCode !== 201) {
        const message = `Kafka OAUTHBEARER token endpoint returned HTTP ${result.statusCode}`;
        if (unretryableOAuthHttpStatuses.has(result.statusCode)) {
          throw new KafkaProtocolError(message);
        }
        throw new RetryableOAuthTokenEndpointError(message);
      }
      return result;
    }, retryBackoff);
    let tokenResponse: unknown;
    try {
      tokenResponse = JSON.parse(response.body);
    } catch (cause) {
      throw new KafkaProtocolError('Kafka OAUTHBEARER token endpoint returned invalid JSON', { cause });
    }
    if (typeof tokenResponse !== 'object' || tokenResponse === null ||
      typeof (tokenResponse as { access_token?: unknown }).access_token !== 'string' ||
      (tokenResponse as { access_token: string }).access_token.length === 0) {
      throw new KafkaProtocolError('Kafka OAUTHBEARER token endpoint response must contain access_token');
    }
    const token = (tokenResponse as { access_token: string }).access_token;
    const tokenType = (tokenResponse as { token_type?: unknown }).token_type;
    if (tokenType !== undefined &&
      (typeof tokenType !== 'string' || tokenType.toLowerCase() !== 'bearer')) {
      throw new KafkaProtocolError('Kafka OAUTHBEARER token endpoint must return a Bearer token');
    }
    const expiresIn = (tokenResponse as { expires_in?: unknown }).expires_in;
    let expiresInMs = tokenExpirationFromJwt(token).expiresInMs;
    if (expiresIn !== undefined) {
      if (typeof expiresIn !== 'number' || !Number.isFinite(expiresIn) || expiresIn <= 0) {
        throw new KafkaProtocolError('Kafka OAUTHBEARER token endpoint expires_in must be a positive number');
      }
      const responseLifetimeMs = Math.floor(expiresIn * 1_000 - (Date.now() - requestStartedAt));
      if (responseLifetimeMs < 1) {
        throw new KafkaProtocolError('Kafka OAUTHBEARER token endpoint returned an expired access token');
      }
      expiresInMs = Math.min(expiresInMs ?? Number.MAX_SAFE_INTEGER, responseLifetimeMs);
    }
    return { token, ...(expiresInMs === undefined ? {} : { expiresInMs }) };
  };
}

function oauthJwtRetriever(
  properties: ReadonlyMap<string, string>,
): 'default' | 'client-credentials' | 'file' | 'jwt-bearer' {
  const configuredClass = properties.get('sasl.oauthbearer.jwt.retriever.class')?.trim();
  switch (configuredClass ?? defaultOAuthJwtRetriever) {
    case defaultOAuthJwtRetriever:
      return 'default';
    case clientCredentialsOAuthJwtRetriever:
      return 'client-credentials';
    case fileOAuthJwtRetriever:
      return 'file';
    case jwtBearerOAuthJwtRetriever:
      return 'jwt-bearer';
    default:
      throw new KafkaProtocolError(
        `Kafka OAUTHBEARER retriever ${configuredClass} is not supported by the TypeScript command client`,
      );
  }
}

function createClientCredentialsRequestBuilder(
  properties: ReadonlyMap<string, string>,
  scopeValue: string | undefined,
): () => Promise<OAuthTokenRequest> {
  const assertionFile = nonBlank(properties.get('sasl.oauthbearer.assertion.file'));
  const issuer = nonBlank(properties.get('sasl.oauthbearer.assertion.claim.iss'));
  const scope = nonBlank(scopeValue);
  if (assertionFile !== undefined) {
    const clientId = nonBlank(
      properties.get('sasl.oauthbearer.client.credentials.client.id') ?? jaasOption(properties, 'clientId'),
    );
    const assertionSupplier = createOAuthAssertionSupplier(properties, assertionFile);
    return async () => {
      const assertion = await assertionSupplier();
      const body = encodeOAuthForm([
        ['client_assertion_type', clientAssertionType],
        ['client_assertion', assertion],
        ['grant_type', 'client_credentials'],
        ...(clientId === undefined ? [] : [['client_id', clientId] as const]),
        ...(scope === undefined ? [] : [['scope', scope] as const]),
      ], true);
      return { headers: oauthTokenRequestHeaders(body), body };
    };
  }
  if (issuer !== undefined) {
    const clientId = nonBlank(
      properties.get('sasl.oauthbearer.client.credentials.client.id') ?? jaasOption(properties, 'clientId'),
    );
    const assertionSupplier = createOAuthAssertionSupplier(properties, undefined, issuer);
    return async () => {
      const assertion = await assertionSupplier();
      const body = encodeOAuthForm([
        ['client_assertion_type', clientAssertionType],
        ['client_assertion', assertion],
        ['grant_type', 'client_credentials'],
        ...(clientId === undefined ? [] : [['client_id', clientId] as const]),
        ...(scope === undefined ? [] : [['scope', scope] as const]),
      ], true);
      return { headers: oauthTokenRequestHeaders(body), body };
    };
  }

  const clientId = properties.get('sasl.oauthbearer.client.credentials.client.id') ?? jaasOption(properties, 'clientId');
  const clientSecret = properties.get('sasl.oauthbearer.client.credentials.client.secret') ??
    jaasOption(properties, 'clientSecret');
  if (clientId === undefined || clientId.trim().length === 0 ||
    clientSecret === undefined || clientSecret.trim().length === 0) {
    throw new KafkaProtocolError(
      'Kafka OAUTHBEARER client credentials require sasl.oauthbearer.client.credentials.client.id and .client.secret',
    );
  }
  const urlEncodeCredentials = parseKafkaBoolean(
    properties.get('sasl.oauthbearer.header.urlencode'),
    'sasl.oauthbearer.header.urlencode',
    false,
  );
  const normalizedClientId = clientId.trim();
  const normalizedClientSecret = clientSecret.trim();
  const encodedClientId = urlEncodeCredentials ? formEncode(normalizedClientId) : normalizedClientId;
  const encodedClientSecret = urlEncodeCredentials ? formEncode(normalizedClientSecret) : normalizedClientSecret;
  const normalizedScope = nonBlank(scopeValue);
  const body = encodeOAuthForm([
    ['grant_type', 'client_credentials'],
    ...(normalizedScope === undefined ? [] : [['scope', normalizedScope] as const]),
  ], urlEncodeCredentials);
  const headers = oauthTokenRequestHeaders(body, {
    Authorization: `Basic ${Buffer.from(`${encodedClientId}:${encodedClientSecret}`, 'utf8').toString('base64')}`,
  });
  return async () => ({ headers, body });
}

function createJwtBearerRequestBuilder(
  properties: ReadonlyMap<string, string>,
  scopeValue: string | undefined,
): () => Promise<OAuthTokenRequest> {
  const assertionFile = nonBlank(properties.get('sasl.oauthbearer.assertion.file'));
  const assertionSupplier = createOAuthAssertionSupplier(properties, assertionFile);
  const scope = nonBlank(scopeValue);
  return async () => {
    const assertion = await assertionSupplier();
    const body = encodeOAuthForm([
      ['grant_type', jwtBearerGrantType],
      ['assertion', assertion],
      ...(scope === undefined ? [] : [['scope', scope] as const]),
    ], true);
    return { headers: oauthTokenRequestHeaders(body), body };
  };
}

function createOAuthAssertionSupplier(
  properties: ReadonlyMap<string, string>,
  assertionFile: string | undefined,
  selectedIssuer?: string,
): () => Promise<string> {
  if (assertionFile !== undefined) {
    return async () => {
      try {
        return (await readFile(assertionFile, 'utf8')).trim();
      } catch (cause) {
        throw new KafkaProtocolError('Kafka OAUTHBEARER assertion file could not be read', { cause });
      }
    };
  }

  const privateKeyPath = nonBlank(properties.get('sasl.oauthbearer.assertion.private.key.file'));
  if (privateKeyPath === undefined) {
    throw new KafkaProtocolError(
      'Kafka OAUTHBEARER local assertions require sasl.oauthbearer.assertion.private.key.file',
    );
  }
  const algorithmValue = (properties.get('sasl.oauthbearer.assertion.algorithm') ?? 'RS256').trim().toUpperCase();
  if (algorithmValue !== 'RS256' && algorithmValue !== 'ES256') {
    throw new KafkaProtocolError('sasl.oauthbearer.assertion.algorithm must be RS256 or ES256');
  }
  const expiresInSeconds = parseOAuthAssertionSeconds(
    properties.get('sasl.oauthbearer.assertion.claim.exp.seconds'),
    'sasl.oauthbearer.assertion.claim.exp.seconds',
    300,
    86_400,
  );
  const notBeforeSeconds = parseOAuthAssertionSeconds(
    properties.get('sasl.oauthbearer.assertion.claim.nbf.seconds'),
    'sasl.oauthbearer.assertion.claim.nbf.seconds',
    60,
    3_600,
  );
  const includeJti = parseKafkaBoolean(
    properties.get('sasl.oauthbearer.assertion.claim.jti.include'),
    'sasl.oauthbearer.assertion.claim.jti.include',
    false,
  );
  const configuredClaims: Record<string, unknown> = {};
  const claims = [
    ['aud', properties.get('sasl.oauthbearer.assertion.claim.aud')],
    ['iss', selectedIssuer ?? properties.get('sasl.oauthbearer.assertion.claim.iss')],
    ['sub', properties.get('sasl.oauthbearer.assertion.claim.sub')],
  ] as const;
  for (const [name, value] of claims) {
    const normalized = nonBlank(value);
    if (normalized !== undefined) {
      configuredClaims[name] = normalized;
    }
  }
  const templatePath = nonBlank(properties.get('sasl.oauthbearer.assertion.template.file'));
  const passphrase = properties.get('sasl.oauthbearer.assertion.private.key.passphrase');

  return async () => {
    let keyContents: Buffer;
    try {
      keyContents = await readFile(privateKeyPath);
    } catch (cause) {
      throw new KafkaProtocolError('Kafka OAUTHBEARER assertion private key file could not be read', { cause });
    }
    let privateKey: ReturnType<typeof createPrivateKey>;
    try {
      privateKey = createPrivateKey({
        key: keyContents,
        ...(passphrase === undefined ? {} : { passphrase }),
      });
    } catch (cause) {
      throw new KafkaProtocolError('Kafka OAUTHBEARER assertion private key is invalid', { cause });
    }
    if (algorithmValue === 'RS256' && privateKey.asymmetricKeyType !== 'rsa') {
      throw new KafkaProtocolError('RS256 assertions require an RSA private key');
    }
    if (algorithmValue === 'ES256' && (privateKey.asymmetricKeyType !== 'ec' ||
      privateKey.asymmetricKeyDetails?.namedCurve !== 'prime256v1')) {
      throw new KafkaProtocolError('ES256 assertions require a P-256 EC private key');
    }
    const template = templatePath === undefined ? { header: {}, payload: {} } : await readOAuthAssertionTemplate(templatePath);
    const nowSeconds = Math.floor(Date.now() / 1_000);
    const header = { ...template.header, alg: algorithmValue, typ: 'JWT' };
    const payload = {
      ...configuredClaims,
      ...template.payload,
      iat: nowSeconds,
      exp: nowSeconds + expiresInSeconds,
      nbf: nowSeconds - notBeforeSeconds,
      ...(includeJti ? { jti: randomUUID() } : {}),
    };
    const signingInput = `${Buffer.from(JSON.stringify(header), 'utf8').toString('base64url')}.` +
      Buffer.from(JSON.stringify(payload), 'utf8').toString('base64url');
    let signature: Buffer;
    try {
      const signingInputBytes = Buffer.from(signingInput, 'utf8');
      signature = algorithmValue === 'ES256'
        ? signJwt('sha256', signingInputBytes, { key: privateKey, dsaEncoding: 'ieee-p1363' })
        : signJwt('sha256', signingInputBytes, privateKey);
    } catch (cause) {
      throw new KafkaProtocolError('Kafka OAUTHBEARER assertion could not be signed', { cause });
    }
    return `${signingInput}.${signature.toString('base64url')}`;
  };
}

async function readOAuthAssertionTemplate(path: string): Promise<OAuthAssertionTemplate> {
  let contents: string;
  try {
    contents = await readFile(path, 'utf8');
  } catch (cause) {
    throw new KafkaProtocolError('Kafka OAUTHBEARER assertion template file could not be read', { cause });
  }
  let template: unknown;
  try {
    template = JSON.parse(contents);
  } catch (cause) {
    throw new KafkaProtocolError('Kafka OAUTHBEARER assertion template must contain valid JSON', { cause });
  }
  if (!isRecord(template)) {
    throw new KafkaProtocolError('Kafka OAUTHBEARER assertion template must be a JSON object');
  }
  const header = template.header ?? {};
  const payload = template.payload ?? {};
  if (!isRecord(header) || !isRecord(payload)) {
    throw new KafkaProtocolError('Kafka OAUTHBEARER assertion template header and payload must be JSON objects');
  }
  return { header, payload };
}

function oauthTokenRequestHeaders(
  body: string,
  additionalHeaders: Readonly<Record<string, string>> = {},
): Readonly<Record<string, string>> {
  return {
    Accept: 'application/json',
    'Cache-Control': 'no-cache',
    'Content-Type': 'application/x-www-form-urlencoded',
    'Content-Length': String(Buffer.byteLength(body)),
    ...additionalHeaders,
  };
}

function encodeOAuthForm(entries: readonly (readonly [string, string])[], encodeValues: boolean): string {
  return entries.map(([key, value]) => `${key}=${encodeValues ? formEncode(value) : value}`).join('&');
}

function parseOAuthAssertionSeconds(
  value: string | undefined,
  name: string,
  fallback: number,
  maximum: number,
): number {
  const configured = value ?? String(fallback);
  if (!/^\d+$/u.test(configured)) {
    throw new KafkaProtocolError(`${name} must be an integer from 0 to ${maximum}`);
  }
  const seconds = Number(configured);
  if (!Number.isSafeInteger(seconds) || seconds < 0 || seconds > maximum) {
    throw new KafkaProtocolError(`${name} must be an integer from 0 to ${maximum}`);
  }
  return seconds;
}

function nonBlank(value: string | undefined): string | undefined {
  if (value === undefined || value.trim().length === 0) {
    return undefined;
  }
  return value.trim();
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}

function jaasOption(properties: ReadonlyMap<string, string>, name: string): string | undefined {
  const jaas = properties.get('sasl.jaas.config');
  if (jaas === undefined) {
    return undefined;
  }
  const escapedName = name.replace(/[.*+?^${}()|[\]\\]/gu, '\\$&');
  const match = new RegExp(`\\b${escapedName}\\s*=\\s*(?:"((?:\\\\.|[^"])*)"|([^\\s;]+))`, 'u').exec(jaas);
  const value = match?.[1] ?? match?.[2];
  return value === undefined ? undefined : unescapeJaasValue(value);
}

function formEncode(value: string): string {
  return new URLSearchParams({ value }).toString().slice('value='.length);
}

function parseKafkaBoolean(value: string | undefined, name: string, fallback: boolean): boolean {
  if (value === undefined) {
    return fallback;
  }
  if (value.toLowerCase() === 'true') {
    return true;
  }
  if (value.toLowerCase() === 'false') {
    return false;
  }
  throw new KafkaProtocolError(`${name} must be true or false`);
}

function oauthRequestTimeouts(properties: ReadonlyMap<string, string>): {
  readonly connectTimeoutMs: number | undefined;
  readonly readTimeoutMs: number | undefined;
} {
  const connectTimeoutMs = parseTimeout(
    properties.get('sasl.login.connect.timeout.ms'),
    'sasl.login.connect.timeout.ms',
  );
  const readTimeoutMs = parseTimeout(
    properties.get('sasl.login.read.timeout.ms'),
    'sasl.login.read.timeout.ms',
  );
  return { connectTimeoutMs, readTimeoutMs };
}

function parseTimeout(value: string | undefined, name: string): number | undefined {
  const configured = value ?? '10000';
  if (!/^\d+$/u.test(configured)) {
    throw new KafkaProtocolError(`${name} must be a non-negative integer`);
  }
  const timeoutMs = Number(configured);
  if (!Number.isSafeInteger(timeoutMs) || timeoutMs > 0x7fff_ffff) {
    throw new KafkaProtocolError(`${name} must be a non-negative INT32`);
  }
  return timeoutMs === 0 ? undefined : timeoutMs;
}

function oauthRequestRetryBackoff(properties: ReadonlyMap<string, string>): {
  readonly initialMs: number;
  readonly maximumMs: number;
} {
  const initialMs = parseRetryBackoff(
    properties.get('sasl.login.retry.backoff.ms'),
    'sasl.login.retry.backoff.ms',
    100,
  );
  const maximumMs = parseRetryBackoff(
    properties.get('sasl.login.retry.backoff.max.ms'),
    'sasl.login.retry.backoff.max.ms',
    10_000,
  );
  if (maximumMs < initialMs) {
    throw new KafkaProtocolError('sasl.login.retry.backoff.max.ms must be at least sasl.login.retry.backoff.ms');
  }
  return { initialMs, maximumMs };
}

function parseRetryBackoff(value: string | undefined, name: string, fallback: number): number {
  const configured = value ?? String(fallback);
  if (!/^\d+$/u.test(configured)) {
    throw new KafkaProtocolError(`${name} must be a non-negative safe integer`);
  }
  const backoffMs = Number(configured);
  if (!Number.isSafeInteger(backoffMs)) {
    throw new KafkaProtocolError(`${name} must be a non-negative safe integer`);
  }
  return backoffMs;
}

async function retryOAuthTokenRequest<T>(
  request: () => Promise<T>,
  backoff: { readonly initialMs: number; readonly maximumMs: number },
): Promise<T> {
  const startedAt = Date.now();
  let attempt = 0;
  let firstError: RetryableOAuthTokenEndpointError | undefined;
  while (true) {
    attempt += 1;
    try {
      return await request();
    } catch (cause) {
      if (!(cause instanceof RetryableOAuthTokenEndpointError)) {
        throw cause;
      }
      firstError ??= cause;
      const remainingMs = backoff.maximumMs - (Date.now() - startedAt);
      const delayMs = Math.min(backoff.initialMs * 2 ** (attempt - 1), remainingMs);
      if (delayMs <= 0) {
        throw firstError;
      }
      await waitForOAuthRetry(delayMs);
      if (Date.now() - startedAt > backoff.maximumMs) {
        throw firstError;
      }
    }
  }
}

async function waitForOAuthRetry(delayMs: number): Promise<void> {
  let remainingMs = delayMs;
  while (remainingMs > 0) {
    const currentDelayMs = Math.min(remainingMs, maximumNodeTimerMs);
    await new Promise<void>((resolve) => setTimeout(resolve, currentDelayMs));
    remainingMs -= currentDelayMs;
  }
}

function tokenExpirationFromJwt(token: string): { readonly expiresInMs?: number } {
  const payload = token.split('.')[1];
  if (payload === undefined) {
    return {};
  }
  try {
    const claims: unknown = JSON.parse(Buffer.from(payload, 'base64url').toString('utf8'));
    if (typeof claims !== 'object' || claims === null ||
      typeof (claims as { exp?: unknown }).exp !== 'number' ||
      !Number.isFinite((claims as { exp: number }).exp)) {
      return {};
    }
    const expiresInMs = Math.floor((claims as { exp: number }).exp * 1_000 - Date.now());
    return expiresInMs > 0 ? { expiresInMs } : {};
  } catch {
    return {};
  }
}

function validateOAuthAccessToken(token: string): void {
  const segments = token.split('.');
  if (segments.length !== 3 || segments[0] === undefined || segments[0].length === 0 ||
    segments[1] === undefined || segments[1].length === 0 || segments[2] === undefined || token.includes('..')) {
    throw new KafkaProtocolError('Kafka OAUTHBEARER token file must contain a serialized JWT');
  }
  for (const segment of segments.slice(0, 2)) {
    if (!/^[A-Za-z0-9_-]+={0,2}$/u.test(segment)) {
      throw new KafkaProtocolError('Kafka OAUTHBEARER token file contains an invalid JWT encoding');
    }
    let json: unknown;
    try {
      json = JSON.parse(Buffer.from(segment, 'base64url').toString('utf8'));
    } catch (cause) {
      throw new KafkaProtocolError('Kafka OAUTHBEARER token file contains an invalid JWT JSON section', { cause });
    }
    if (!isRecord(json)) {
      throw new KafkaProtocolError('Kafka OAUTHBEARER token file JWT header and payload must be JSON objects');
    }
  }
  if (segments[2] !== '' && !/^[A-Za-z0-9_-]+={0,2}$/u.test(segments[2])) {
    throw new KafkaProtocolError('Kafka OAUTHBEARER token file contains an invalid JWT signature encoding');
  }
}

function requestOAuthToken(
  endpoint: URL,
  headers: Readonly<Record<string, string>>,
  body: string,
  timeouts: { readonly connectTimeoutMs: number | undefined; readonly readTimeoutMs: number | undefined },
  tlsOptions: KafkaTLSOptions | undefined,
): Promise<{ readonly statusCode: number; readonly body: string }> {
  const requester = endpoint.protocol === 'https:' ? httpsRequest : httpRequest;
  const tlsRequestOptions = endpoint.protocol === 'https:' && tlsOptions !== undefined
    ? {
      ...(tlsOptions.ca === undefined ? {} : { ca: tlsOptions.ca }),
      ...(tlsOptions.cert === undefined ? {} : { cert: tlsOptions.cert }),
      ...(tlsOptions.key === undefined ? {} : { key: tlsOptions.key }),
      ...(tlsOptions.passphrase === undefined ? {} : { passphrase: tlsOptions.passphrase }),
      ...(tlsOptions.rejectUnauthorized === undefined
        ? {}
        : { rejectUnauthorized: tlsOptions.rejectUnauthorized }),
      ...(tlsOptions.checkServerIdentity === undefined
        ? {}
        : { checkServerIdentity: tlsOptions.checkServerIdentity }),
    }
    : {};
  return new Promise((resolve, reject) => {
    let connectTimer: NodeJS.Timeout | undefined;
    const request = requester(endpoint, {
      method: 'POST',
      headers,
      ...tlsRequestOptions,
    }, (response) => {
      const chunks: Buffer[] = [];
      let size = 0;
      response.on('data', (chunk: Buffer | string) => {
        const data = Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk);
        size += data.byteLength;
        if (size > 1_048_576) {
          response.destroy(new KafkaProtocolError('Kafka OAUTHBEARER token response exceeds 1 MiB'));
          return;
        }
        chunks.push(data);
      });
      response.on('end', () => resolve({
        statusCode: response.statusCode ?? 0,
        body: Buffer.concat(chunks).toString('utf8'),
      }));
      response.on('error', (cause: Error) => reject(asRetryableOAuthEndpointError(cause)));
    });
    if (timeouts.connectTimeoutMs !== undefined) {
      connectTimer = setTimeout(() => {
        request.destroy(new RetryableOAuthTokenEndpointError('Kafka OAUTHBEARER token endpoint connection timed out'));
      }, timeouts.connectTimeoutMs);
    }
    request.setTimeout(timeouts.readTimeoutMs ?? 0, () => {
      if (timeouts.readTimeoutMs !== undefined) {
        request.destroy(new RetryableOAuthTokenEndpointError('Kafka OAUTHBEARER token endpoint response timed out'));
      }
    });
    request.on('socket', (socket) => {
      const connected = (): void => {
        if (connectTimer !== undefined) {
          clearTimeout(connectTimer);
          connectTimer = undefined;
        }
      };
      const secureHandshakePending = endpoint.protocol === 'https:' &&
        'secureConnecting' in socket && socket.secureConnecting;
      if (socket.connecting || secureHandshakePending) {
        socket.once(endpoint.protocol === 'https:' ? 'secureConnect' : 'connect', connected);
      } else {
        connected();
      }
    });
    request.on('close', () => {
      if (connectTimer !== undefined) {
        clearTimeout(connectTimer);
      }
    });
    request.on('error', (cause: Error) => reject(asRetryableOAuthEndpointError(cause)));
    request.end(body);
  });
}

function asRetryableOAuthEndpointError(cause: Error): Error {
  if (cause instanceof KafkaProtocolError || cause instanceof RetryableOAuthTokenEndpointError) {
    return cause;
  }
  return new RetryableOAuthTokenEndpointError('Kafka OAUTHBEARER token endpoint request failed', { cause });
}

function saslCredentials(properties: ReadonlyMap<string, string>): { readonly username: string; readonly password: string } {
  const username = properties.get('sasl.username');
  const password = properties.get('sasl.password');
  if (username && password) {
    return { username, password };
  }
  const jaas = properties.get('sasl.jaas.config') ?? '';
  const jaasUsername = /\busername\s*=\s*"((?:\\.|[^"])*)"/u.exec(jaas)?.[1];
  const jaasPassword = /\bpassword\s*=\s*"((?:\\.|[^"])*)"/u.exec(jaas)?.[1];
  if (!jaasUsername || !jaasPassword) {
    throw new KafkaProtocolError('Kafka SASL command config requires sasl.username and sasl.password');
  }
  return { username: unescapeJaasValue(jaasUsername), password: unescapeJaasValue(jaasPassword) };
}

function unescapeJaasValue(value: string): string {
  return value.replace(/\\(["\\])/gu, '$1');
}

async function readConfigFile(path: string): Promise<Buffer> {
  try {
    return await readFile(path);
  } catch (cause) {
    throw new KafkaProtocolError(`Kafka connection file ${path} could not be read`, { cause });
  }
}
