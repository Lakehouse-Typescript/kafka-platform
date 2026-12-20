import { illegalSaslState, invalidRequest, saslAuthenticationFailed, unsupportedSaslMechanism } from '../protocol/error-codes.js';
import { createHash, createHmac, pbkdf2Sync, randomBytes, timingSafeEqual } from 'node:crypto';
import { KafkaProtocolError } from '../errors.js';
import {
  decodeSaslAuthenticateRequest,
  decodeSaslAuthenticateResponseV0,
  decodeSaslHandshakeRequest,
  encodeSaslAuthenticateResponse,
  encodeSaslAuthenticateResponseV0,
  encodeSaslHandshakeResponse,
} from '../protocol/sasl.js';
import type { KafkaLogManager } from '../storage/log-manager.js';
import type { KafkaUserScramCredentialRecord } from '../protocol/metadata-record.js';
import type { KafkaScramMechanismName } from '../protocol/scram-admin.js';
import type {
  KafkaGssapiAuthenticator,
  KafkaGssapiServerContext,
  KafkaGssapiServerProvider,
} from '../security/gssapi.js';

export type { KafkaScramMechanismName } from '../protocol/scram-admin.js';
export type KafkaSaslMechanismName = KafkaScramMechanismName | 'PLAIN' | 'OAUTHBEARER' | 'GSSAPI';

export interface KafkaPlainSaslCredentials {
  readonly username: string;
  readonly password: string;
  readonly authorizationId: string;
  readonly clientHost: string;
}

export type KafkaPlainSaslAuthenticator = (
  credentials: KafkaPlainSaslCredentials,
) => string | null | undefined | Promise<string | null | undefined>;

export interface KafkaOAuthBearerAuthenticationResult {
  readonly principal: string;
  readonly sessionLifetimeMs?: number;
}

export interface KafkaOAuthBearerCredentials {
  readonly token: string;
  readonly authorizationId: string;
  readonly extensions: Readonly<Record<string, string>>;
  readonly clientHost: string;
}

export type KafkaOAuthBearerAuthenticator = (
  credentials: KafkaOAuthBearerCredentials,
) => string | KafkaOAuthBearerAuthenticationResult | null | undefined |
  Promise<string | KafkaOAuthBearerAuthenticationResult | null | undefined>;

interface ScramMechanism {
  readonly id: 1 | 2;
  readonly digest: 'sha256' | 'sha512';
  readonly keyLength: number;
}

interface ScramServerExchange {
  readonly user: string;
  readonly clientFirstBare: string;
  readonly serverFirst: string;
  readonly serverNonce: string;
  readonly mechanism: ScramMechanism;
  readonly credential: KafkaUserScramCredentialRecord;
  readonly credentialExists: boolean;
  readonly principal: string;
  readonly tokenAuthenticated: boolean;
}

export interface KafkaSaslSession {
  readonly mechanisms: readonly KafkaSaslMechanismName[];
  readonly required: boolean;
  authenticated: boolean;
  principal: string;
  tlsAuthenticated: boolean;
  tlsEncrypted: boolean;
  failed: boolean;
  selectedMechanism: KafkaSaslMechanismName | undefined;
  tokenAuthenticated: boolean;
  scramExchange: ScramServerExchange | undefined;
  oauthBearerError: string | undefined;
  clientSoftwareName: string | null;
  clientSoftwareVersion: string | null;
  reauthenticating: boolean;
  sessionLifetimeMs: number;
  credentialSessionLifetimeMs: number | undefined;
  reauthenticationDeadlineMs: number | undefined;
  gssapiContext: KafkaGssapiServerContext | undefined;
  gssapiPhase: 'context' | 'layer' | undefined;
}

const minimumScramIterations = 4_096;
const utf8Decoder = new TextDecoder('utf-8', { fatal: true });
const utf8Encoder = new TextEncoder();

export function createKafkaSaslSession(mechanisms: readonly KafkaSaslMechanismName[] = []): KafkaSaslSession {
  return {
    mechanisms,
    required: mechanisms.length > 0,
    authenticated: mechanisms.length === 0,
    principal: 'User:ANONYMOUS',
    tlsAuthenticated: false,
    tlsEncrypted: false,
    failed: false,
    selectedMechanism: undefined,
    tokenAuthenticated: false,
    scramExchange: undefined,
    oauthBearerError: undefined,
    clientSoftwareName: null,
    clientSoftwareVersion: null,
    reauthenticating: false,
    sessionLifetimeMs: 0,
    credentialSessionLifetimeMs: undefined,
    reauthenticationDeadlineMs: undefined,
    gssapiContext: undefined,
    gssapiPhase: undefined,
  };
}

export function handleSaslHandshake(
  session: KafkaSaslSession,
  apiVersion: number,
  body: Uint8Array,
): Uint8Array {
  let mechanism: string;
  try {
    mechanism = decodeSaslHandshakeRequest(apiVersion, body);
  } catch {
    session.failed = true;
    return encodeSaslHandshakeResponse(Math.max(0, Math.min(apiVersion, 1)), {
      errorCode: invalidRequest,
      mechanisms: session.mechanisms,
    });
  }
  if (session.authenticated && session.required) {
    session.authenticated = false;
    session.reauthenticating = true;
    session.selectedMechanism = undefined;
    session.failed = false;
    session.scramExchange = undefined;
    session.oauthBearerError = undefined;
    session.sessionLifetimeMs = 0;
    session.credentialSessionLifetimeMs = undefined;
    session.reauthenticationDeadlineMs = undefined;
    session.gssapiContext = undefined;
    session.gssapiPhase = undefined;
  }
  if (session.selectedMechanism !== undefined) {
    session.failed = true;
    return encodeSaslHandshakeResponse(apiVersion, {
      errorCode: illegalSaslState,
      mechanisms: session.mechanisms,
    });
  }
  if (!session.mechanisms.includes(mechanism as KafkaSaslMechanismName)) {
    session.failed = true;
    return encodeSaslHandshakeResponse(apiVersion, {
      errorCode: unsupportedSaslMechanism,
      mechanisms: session.mechanisms,
    });
  }
  session.selectedMechanism = mechanism as KafkaSaslMechanismName;
  return encodeSaslHandshakeResponse(apiVersion, { errorCode: 0, mechanisms: session.mechanisms });
}

export function handleSaslAuthenticate(
  session: KafkaSaslSession,
  apiVersion: number,
  body: Uint8Array,
  logManager: KafkaLogManager,
  delegationTokenSecretKey?: string,
  plainAuthenticator?: KafkaPlainSaslAuthenticator,
  clientHost = '',
  oauthBearerAuthenticator?: KafkaOAuthBearerAuthenticator,
  maxReauthenticationMs = 0,
  gssapiServerProvider?: KafkaGssapiServerProvider,
  gssapiAuthenticator?: KafkaGssapiAuthenticator,
): Uint8Array | Promise<Uint8Array> {
  if (apiVersion < 0 || apiVersion > 2) {
    return encodeSaslAuthenticateResponseV0({
      errorCode: invalidRequest,
      errorMessage: `SaslAuthenticate API version ${apiVersion} is not supported`,
      authBytes: new Uint8Array(0),
    });
  }
  if (!Number.isSafeInteger(maxReauthenticationMs) || maxReauthenticationMs < 0) {
    return encodeSaslAuthenticateResponseV0({
      errorCode: invalidRequest,
      errorMessage: 'SASL re-authentication lifetime must be a non-negative safe integer.',
      authBytes: new Uint8Array(0),
    });
  }
  const formatResponse = (body: Uint8Array): Uint8Array => {
    const response = decodeSaslAuthenticateResponseV0(body);
    const sessionLifetimeMs = response.errorCode === 0 && session.authenticated
      ? Math.min(maxReauthenticationMs, session.credentialSessionLifetimeMs ?? maxReauthenticationMs)
      : 0;
    session.sessionLifetimeMs = sessionLifetimeMs;
    if (response.errorCode === 0 && session.authenticated) {
      session.reauthenticating = false;
    }
    return encodeSaslAuthenticateResponse(apiVersion, {
      ...response,
      sessionLifetimeMs: BigInt(sessionLifetimeMs),
    });
  };
  if (session.selectedMechanism === undefined || session.failed || session.authenticated) {
    session.failed = true;
    return formatResponse(encodeSaslAuthenticateResponseV0({
      errorCode: illegalSaslState,
      errorMessage: 'SaslAuthenticate requires one successful SaslHandshake on this connection.',
      authBytes: new Uint8Array(0),
    }));
  }

  let authBytes: Uint8Array;
  try {
    authBytes = decodeSaslAuthenticateRequest(apiVersion, body);
  } catch {
    session.failed = true;
    return formatResponse(encodeSaslAuthenticateResponseV0({
      errorCode: invalidRequest,
      errorMessage: 'SaslAuthenticate request is malformed.',
      authBytes: new Uint8Array(0),
    }));
  }

  if (session.selectedMechanism === 'PLAIN') {
    if (!plainAuthenticator) {
      authBytes.fill(0);
      return formatResponse(authenticationFailure(session, 'PLAIN authentication failed.'));
    }
    return mapSaslResponse(finishPlainExchange(session, authBytes, plainAuthenticator, clientHost), formatResponse);
  }
  if (session.selectedMechanism === 'OAUTHBEARER') {
    if (!oauthBearerAuthenticator) {
      authBytes.fill(0);
      return formatResponse(authenticationFailure(session, 'OAUTHBEARER authentication failed.'));
    }
    return mapSaslResponse(finishOAuthBearerExchange(session, authBytes, oauthBearerAuthenticator, clientHost), formatResponse);
  }
  if (session.selectedMechanism === 'GSSAPI') {
    if (gssapiServerProvider === undefined) {
      authBytes.fill(0);
      return formatResponse(authenticationFailure(session, 'GSSAPI authentication is unavailable.'));
    }
    return mapSaslResponse(
      finishGssapiExchange(session, authBytes, gssapiServerProvider, gssapiAuthenticator, clientHost),
      formatResponse,
    );
  }
  const mechanism = scramMechanism(session.selectedMechanism);
  if (!session.scramExchange) {
    return mapSaslResponse(
      beginScramExchange(session, mechanism, authBytes, logManager, delegationTokenSecretKey),
      formatResponse,
    );
  }
  return mapSaslResponse(finishScramExchange(session, session.scramExchange, authBytes), formatResponse);
}

async function finishGssapiExchange(
  session: KafkaSaslSession,
  authBytes: Uint8Array,
  provider: KafkaGssapiServerProvider,
  authenticator: KafkaGssapiAuthenticator | undefined,
  clientHost: string,
): Promise<Uint8Array> {
  const respond = (authBytes: Uint8Array): Uint8Array => encodeSaslAuthenticateResponseV0({
    errorCode: 0,
    errorMessage: null,
    authBytes,
  });
  const fail = async (): Promise<Uint8Array> => {
    const activeContext = session.gssapiContext;
    session.gssapiContext = undefined;
    session.gssapiPhase = undefined;
    await activeContext?.close().catch(() => undefined);
    return authenticationFailure(session, 'GSSAPI authentication failed.');
  };
  try {
    if (session.gssapiPhase === undefined) {
      session.gssapiContext = provider.createContext();
      session.gssapiPhase = 'context';
    }
    const context = session.gssapiContext;
    if (context === undefined) {
      return fail();
    }
    if (session.gssapiPhase === 'context') {
      if (context.complete) {
        if (authBytes.byteLength !== 0) {
          return fail();
        }
        session.gssapiPhase = 'layer';
        return respond(await context.wrap(Uint8Array.of(0x01, 0x01, 0x00, 0x00)));
      }
      const token = await context.step(authBytes);
      if (!context.complete || token.byteLength > 0) {
        return respond(token);
      }
      session.gssapiPhase = 'layer';
      return respond(await context.wrap(Uint8Array.of(0x01, 0x01, 0x00, 0x00)));
    }

    const selection = await context.unwrap(authBytes);
    if (selection.byteLength < 4 || selection[0] !== 0x01 ||
      selection[1] !== 0 || selection[2] !== 0 || selection[3] !== 0) {
      return fail();
    }
    let authorizationId: string;
    try {
      authorizationId = utf8Decoder.decode(selection.subarray(4));
    } catch {
      return fail();
    }
    const principal = context.principal;
    if (principal === undefined || principal.length === 0) {
      return fail();
    }
    let authorizedPrincipal: string | null | undefined;
    if (authenticator !== undefined) {
      authorizedPrincipal = await authenticator({ principal, authorizationId, clientHost });
    } else if (authorizationId.length === 0 || authorizationId === principal) {
      authorizedPrincipal = `User:${principal}`;
    }
    if (typeof authorizedPrincipal !== 'string' || authorizedPrincipal.length === 0) {
      return fail();
    }
    await context.close();
    session.gssapiContext = undefined;
    session.gssapiPhase = undefined;
    session.authenticated = true;
    session.principal = authorizedPrincipal;
    session.tokenAuthenticated = false;
    return respond(new Uint8Array(0));
  } catch {
    return fail();
  } finally {
    authBytes.fill(0);
  }
}

function mapSaslResponse(
  response: Uint8Array | Promise<Uint8Array>,
  transform: (body: Uint8Array) => Uint8Array,
): Uint8Array | Promise<Uint8Array> {
  return response instanceof Promise ? response.then(transform) : transform(response);
}

async function finishPlainExchange(
  session: KafkaSaslSession,
  authBytes: Uint8Array,
  authenticator: KafkaPlainSaslAuthenticator,
  clientHost: string,
): Promise<Uint8Array> {
  try {
    let authMessage: string;
    try {
      authMessage = utf8Decoder.decode(authBytes);
    } catch {
      return authenticationFailure(session, 'PLAIN authentication failed.');
    }
    const firstSeparator = authMessage.indexOf('\0');
    const secondSeparator = authMessage.indexOf('\0', firstSeparator + 1);
    if (firstSeparator < 0 || secondSeparator < 0 || authMessage.indexOf('\0', secondSeparator + 1) >= 0) {
      return authenticationFailure(session, 'PLAIN authentication failed.');
    }
    const credentials = {
      authorizationId: authMessage.slice(0, firstSeparator),
      username: authMessage.slice(firstSeparator + 1, secondSeparator),
      password: authMessage.slice(secondSeparator + 1),
      clientHost,
    };
    if (credentials.username.length === 0) {
      return authenticationFailure(session, 'PLAIN authentication failed.');
    }
    let principal: string | null | undefined;
    try {
      principal = await authenticator(credentials);
    } catch {
      return authenticationFailure(session, 'PLAIN authentication failed.');
    }
    if (typeof principal !== 'string' || principal.length === 0) {
      return authenticationFailure(session, 'PLAIN authentication failed.');
    }
    session.authenticated = true;
    session.principal = principal;
    session.tokenAuthenticated = false;
    session.scramExchange = undefined;
    return encodeSaslAuthenticateResponseV0({
      errorCode: 0,
      errorMessage: null,
      authBytes: new Uint8Array(0),
    });
  } finally {
    authBytes.fill(0);
  }
}

async function finishOAuthBearerExchange(
  session: KafkaSaslSession,
  authBytes: Uint8Array,
  authenticator: KafkaOAuthBearerAuthenticator,
  clientHost: string,
): Promise<Uint8Array> {
  try {
    if (session.oauthBearerError !== undefined) {
      const errorMessage = session.oauthBearerError;
      session.oauthBearerError = undefined;
      if (authBytes.byteLength === 1 && authBytes[0] === 1) {
        return authenticationFailure(session, errorMessage);
      }
      return authenticationFailure(session, 'OAUTHBEARER authentication failed.');
    }

    let message: string;
    try {
      message = utf8Decoder.decode(authBytes);
    } catch {
      return authenticationFailure(session, 'OAUTHBEARER client response is not valid UTF-8.');
    }
    const parsed = parseOAuthBearerClientResponse(message);
    if (!parsed) {
      return authenticationFailure(session, 'OAUTHBEARER client response is malformed.');
    }

    let authentication: string | KafkaOAuthBearerAuthenticationResult | null | undefined;
    try {
      authentication = await authenticator({ ...parsed, clientHost });
    } catch {
      return authenticationFailure(session, 'OAUTHBEARER authentication failed.');
    }
    let principal: string | undefined;
    if (typeof authentication === 'string') {
      principal = authentication;
    } else if (typeof authentication === 'object' && authentication !== null) {
      principal = authentication.principal;
    }
    if (typeof principal !== 'string' || principal.length === 0) {
      const challenge = '{"status":"invalid_token"}';
      session.oauthBearerError = challenge;
      return encodeSaslAuthenticateResponseV0({
        errorCode: 0,
        errorMessage: null,
        authBytes: utf8Encoder.encode(challenge),
      });
    }
    if (parsed.authorizationId.length > 0 && parsed.authorizationId !== principal) {
      return authenticationFailure(session, 'OAUTHBEARER authorization ID does not match the token principal.');
    }
    const sessionLifetimeMs = typeof authentication === 'object' && authentication !== null
      ? authentication.sessionLifetimeMs
      : undefined;
    if (sessionLifetimeMs !== undefined &&
      (!Number.isSafeInteger(sessionLifetimeMs) || sessionLifetimeMs < 1)) {
      return authenticationFailure(session, 'OAUTHBEARER authenticator returned an invalid session lifetime.');
    }
    session.authenticated = true;
    session.principal = principal;
    session.tokenAuthenticated = false;
    session.scramExchange = undefined;
    session.credentialSessionLifetimeMs = sessionLifetimeMs;
    return encodeSaslAuthenticateResponseV0({
      errorCode: 0,
      errorMessage: null,
      authBytes: new Uint8Array(0),
    });
  } finally {
    authBytes.fill(0);
  }
}

function parseOAuthBearerClientResponse(
  message: string,
): Omit<KafkaOAuthBearerCredentials, 'clientHost'> | undefined {
  const headerEnd = message.indexOf('\u0001');
  if (headerEnd < 0 || !message.endsWith('\u0001\u0001')) {
    return undefined;
  }
  const header = message.slice(0, headerEnd);
  let authorizationId = '';
  if (header !== 'n,,') {
    const authzid = /^n,a=([^,]*),$/u.exec(header)?.[1];
    if (authzid === undefined) {
      return undefined;
    }
    const decoded = decodeOAuthSaslName(authzid);
    if (decoded === undefined) {
      return undefined;
    }
    authorizationId = decoded;
  }

  const properties = new Map<string, string>();
  const fields = message.slice(headerEnd + 1, -1).split('\u0001');
  if (fields.at(-1) === '') {
    fields.pop();
  }
  for (const field of fields) {
    const separator = field.indexOf('=');
    const key = field.slice(0, separator);
    const value = field.slice(separator + 1);
    if (separator < 1 || !/^[A-Za-z]+$/u.test(key) || !isOAuthBearerValue(value) || properties.has(key)) {
      return undefined;
    }
    properties.set(key, value);
  }
  const auth = properties.get('auth');
  const token = auth === undefined ? undefined : /^Bearer +([A-Za-z0-9._~+/-]+=*)$/iu.exec(auth)?.[1];
  if (!token) {
    return undefined;
  }
  properties.delete('auth');
  return {
    token,
    authorizationId,
    extensions: Object.fromEntries(properties),
  };
}

function decodeOAuthSaslName(value: string): string | undefined {
  let decoded = '';
  for (let index = 0; index < value.length; index += 1) {
    const character = value[index] ?? '';
    if (character === '=') {
      const escape = value.slice(index + 1, index + 3);
      if (escape === '2C') {
        decoded += ',';
      } else if (escape === '3D') {
        decoded += '=';
      } else {
        return undefined;
      }
      index += 2;
      continue;
    }
    const code = character.charCodeAt(0);
    if (code < 1 || code > 0x7f || character === ',') {
      return undefined;
    }
    decoded += character;
  }
  return decoded;
}

function isOAuthBearerValue(value: string): boolean {
  return value.length > 0 && /^[\x20-\x7e\t\r\n]+$/u.test(value);
}

function beginScramExchange(
  session: KafkaSaslSession,
  mechanism: ScramMechanism,
  authBytes: Uint8Array,
  logManager: KafkaLogManager,
  delegationTokenSecretKey: string | undefined,
): Uint8Array {
  let message: string;
  try {
    message = utf8Decoder.decode(authBytes);
  } catch {
    return authenticationFailure(session, 'SCRAM client-first message is not valid UTF-8.');
  }
  if (!message.startsWith('n,,')) {
    return authenticationFailure(session, 'SCRAM requires the no-authentication GS2 header.');
  }
  const clientFirstBare = message.slice(3);
  let attributes: Map<string, string>;
  try {
    attributes = parseScramAttributes(clientFirstBare);
  } catch {
    return authenticationFailure(session, 'SCRAM client-first message has invalid attributes.');
  }
  const escapedUser = attributes.get('n');
  const clientNonce = attributes.get('r');
  const tokenAuthValue = attributes.get('tokenauth');
  if (!escapedUser || !clientNonce || !validScramNonce(clientNonce)) {
    return authenticationFailure(session, 'SCRAM client-first message has invalid user or nonce.');
  }
  const user = decodeScramUsername(escapedUser);
  if (user === null) {
    return authenticationFailure(session, 'SCRAM user name is invalid.');
  }
  const tokenAuthenticated = tokenAuthValue === 'true';
  const token = tokenAuthenticated ? logManager.getDelegationToken(user) : undefined;
  const tokenIsActive = token !== undefined && Number(token.expirationTimestamp) >= Date.now() &&
    Number(token.maxTimestamp) >= Date.now();
  const stored = tokenAuthenticated
    ? undefined
    : logManager.getScramCredential(user, mechanism.id);
  const tokenHmac = tokenIsActive && delegationTokenSecretKey !== undefined
    ? createHmac('sha512', delegationTokenSecretKey).update(user, 'utf8').digest()
    : undefined;
  const tokenCredential = tokenHmac
    ? scramCredentialFromPassword(user, mechanism, tokenHmac.toString('base64'))
    : undefined;
  const credential = tokenAuthenticated
    ? tokenCredential ?? fakeScramCredential(user, mechanism)
    : stored ?? fakeScramCredential(user, mechanism);
  const serverNonce = clientNonce + randomBytes(24).toString('base64');
  const serverFirst = `r=${serverNonce},s=${Buffer.from(credential.salt).toString('base64')},i=${credential.iterations}`;
  session.scramExchange = {
    user,
    clientFirstBare,
    serverFirst,
    serverNonce,
    mechanism,
    credential,
    credentialExists: tokenAuthenticated ? tokenCredential !== undefined : stored !== undefined,
    principal: tokenAuthenticated && tokenIsActive ? token?.owner ?? `User:${user}` : `User:${user}`,
    tokenAuthenticated,
  };
  return encodeSaslAuthenticateResponseV0({
    errorCode: 0,
    errorMessage: null,
    authBytes: utf8Encoder.encode(serverFirst),
  });
}

function finishScramExchange(
  session: KafkaSaslSession,
  exchange: ScramServerExchange,
  authBytes: Uint8Array,
): Uint8Array {
  let message: string;
  try {
    message = utf8Decoder.decode(authBytes);
  } catch {
    return authenticationFailure(session, 'SCRAM client-final message is not valid UTF-8.');
  }
  let attributes: Map<string, string>;
  try {
    attributes = parseScramAttributes(message);
  } catch {
    return authenticationFailure(session, 'SCRAM client-final message has invalid attributes.');
  }
  const channelBinding = attributes.get('c');
  const serverNonce = attributes.get('r');
  const proofText = attributes.get('p');
  if (attributes.size !== 3 || channelBinding !== 'biws' || serverNonce !== exchange.serverNonce || !proofText) {
    return authenticationFailure(session, 'SCRAM client-final message does not match the server challenge.');
  }
  const proof = decodeCanonicalBase64(proofText);
  if (!proof || proof.byteLength !== exchange.mechanism.keyLength) {
    return authenticationFailure(session, 'SCRAM client proof is invalid.');
  }
  const proofSeparator = message.lastIndexOf(',p=');
  if (proofSeparator < 0 || proofSeparator !== message.indexOf(',p=')) {
    return authenticationFailure(session, 'SCRAM client proof is invalid.');
  }
  const authMessage = `${exchange.clientFirstBare},${exchange.serverFirst},${message.slice(0, proofSeparator)}`;
  const clientSignature = hmac(exchange.credential.storedKey, authMessage, exchange.mechanism);
  const clientKey = Buffer.alloc(proof.byteLength);
  for (let index = 0; index < proof.byteLength; index += 1) {
    clientKey[index] = (proof[index] ?? 0) ^ (clientSignature[index] ?? 0);
  }
  const recoveredStoredKey = hash(clientKey, exchange.mechanism);
  const proofValid = exchange.credentialExists &&
    timingSafeEqual(recoveredStoredKey, exchange.credential.storedKey);
  clientKey.fill(0);
  if (!proofValid) {
    return authenticationFailure(session, 'SCRAM authentication failed.');
  }
  const serverSignature = hmac(exchange.credential.serverKey, authMessage, exchange.mechanism);
  session.scramExchange = undefined;
  session.authenticated = true;
  session.principal = exchange.principal;
  session.tokenAuthenticated = exchange.tokenAuthenticated;
  return encodeSaslAuthenticateResponseV0({
    errorCode: 0,
    errorMessage: null,
    authBytes: utf8Encoder.encode(`v=${serverSignature.toString('base64')}`),
  });
}

function authenticationFailure(session: KafkaSaslSession, message: string): Uint8Array {
  session.failed = true;
  return encodeSaslAuthenticateResponseV0({
    errorCode: saslAuthenticationFailed,
    errorMessage: message,
    authBytes: utf8Encoder.encode(`e=${message}`),
  });
}

function parseScramAttributes(message: string): Map<string, string> {
  const attributes = new Map<string, string>();
  for (const part of message.split(',')) {
    const separator = part.indexOf('=');
    const key = part.slice(0, separator);
    if (separator < 1 || !/^[A-Za-z]+$/u.test(key) || attributes.has(key)) {
      throw new KafkaProtocolError('SCRAM message has a malformed or duplicate attribute');
    }
    if (key === 'm') {
      throw new KafkaProtocolError('SCRAM message contains an unsupported mandatory extension');
    }
    attributes.set(key, part.slice(separator + 1));
  }
  return attributes;
}

function decodeScramUsername(value: string): string | null {
  if (/(?:^|[^=])=(?!2C|3D)/u.test(value) || /=.$/u.test(value)) {
    return null;
  }
  const username = value.replace(/=2C/gu, ',').replace(/=3D/gu, '=');
  if (username.length === 0 || username.includes('\0')) {
    return null;
  }
  return username;
}

function validScramNonce(value: string): boolean {
  return value.length > 0 && /^[\x21-\x2b\x2d-\x7e]+$/u.test(value);
}

function decodeCanonicalBase64(value: string): Buffer | null {
  if (!/^(?:[A-Za-z0-9+/]{4})*(?:[A-Za-z0-9+/]{2}==|[A-Za-z0-9+/]{3}=)?$/u.test(value)) {
    return null;
  }
  const decoded = Buffer.from(value, 'base64');
  return decoded.toString('base64') === value ? decoded : null;
}

function scramMechanism(name: KafkaScramMechanismName): ScramMechanism {
  return name === 'SCRAM-SHA-256'
    ? { id: 1, digest: 'sha256', keyLength: 32 }
    : { id: 2, digest: 'sha512', keyLength: 64 };
}

function fakeScramCredential(name: string, mechanism: ScramMechanism): KafkaUserScramCredentialRecord {
  const storedKey = randomBytes(mechanism.keyLength);
  const serverKey = randomBytes(mechanism.keyLength);
  return {
    type: 'user-scram-credential',
    name,
    mechanism: mechanism.id,
    salt: randomBytes(32),
    storedKey,
    serverKey,
    iterations: minimumScramIterations,
  };
}

function scramCredentialFromPassword(
  name: string,
  mechanism: ScramMechanism,
  password: string,
): KafkaUserScramCredentialRecord {
  const salt = randomBytes(32);
  const saltedPassword = pbkdf2Sync(password, salt, minimumScramIterations, mechanism.keyLength, mechanism.digest);
  const clientKey = createHmac(mechanism.digest, saltedPassword).update('Client Key', 'utf8').digest();
  const storedKey = createHash(mechanism.digest).update(clientKey).digest();
  const serverKey = createHmac(mechanism.digest, saltedPassword).update('Server Key', 'utf8').digest();
  saltedPassword.fill(0);
  clientKey.fill(0);
  return {
    type: 'user-scram-credential',
    name,
    mechanism: mechanism.id,
    salt,
    storedKey,
    serverKey,
    iterations: minimumScramIterations,
  };
}

function hash(value: Uint8Array, mechanism: ScramMechanism): Buffer {
  return createHash(mechanism.digest).update(value).digest();
}

function hmac(key: Uint8Array, value: string, mechanism: ScramMechanism): Buffer {
  return createHmac(mechanism.digest, key).update(value, 'utf8').digest();
}
