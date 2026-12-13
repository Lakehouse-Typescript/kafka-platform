import { KafkaProtocolError } from '../errors.js';

export interface KafkaGssapiOptions {
  readonly serviceName?: string;
  readonly serviceHost?: string;
  readonly principal?: string;
  readonly credentialCache?: string;
  readonly keytabPath?: string;
}

export type KafkaGssapiServerOptions = Pick<KafkaGssapiOptions, 'serviceName' | 'serviceHost' | 'keytabPath'>;

export interface KafkaGssapiClientContext {
  readonly complete: boolean;
  step(challenge: Uint8Array): Promise<Uint8Array>;
  wrap(message: Uint8Array): Promise<Uint8Array>;
  unwrap(token: Uint8Array): Promise<Uint8Array>;
  close(): Promise<void>;
}

export interface KafkaGssapiServerContext {
  readonly complete: boolean;
  readonly principal: string | undefined;
  step(token: Uint8Array): Promise<Uint8Array>;
  wrap(message: Uint8Array): Promise<Uint8Array>;
  unwrap(token: Uint8Array): Promise<Uint8Array>;
  close(): Promise<void>;
}

export interface KafkaGssapiServerProvider {
  createContext(): KafkaGssapiServerContext;
  close(): Promise<void>;
}

export interface KafkaGssapiAuthenticationCredentials {
  readonly principal: string;
  readonly authorizationId: string;
  readonly clientHost: string;
}

export type KafkaGssapiAuthenticator = (
  credentials: KafkaGssapiAuthenticationCredentials,
) => string | null | undefined | Promise<string | null | undefined>;

interface KoffiFunction {
  (...args: unknown[]): unknown;
  async(...args: unknown[]): void;
}

interface KoffiLibrary {
  func(name: string, result: unknown, parameters: readonly unknown[]): KoffiFunction;
}

interface KoffiRuntime {
  load(name: string): KoffiLibrary;
  struct(name: string, fields: Readonly<Record<string, unknown>>): unknown;
  opaque(name?: string): unknown;
  pointer(type: unknown, count?: number): unknown;
  pointer(name: string, type: unknown, count?: number): unknown;
  out(type: unknown): unknown;
  inout(type: unknown): unknown;
  decode(value: unknown, type: unknown, length?: number): unknown;
}

interface GssBuffer {
  length: number;
  value: unknown;
}

type NativePointer = bigint | number | null | undefined;

interface GssApi {
  readonly koffi: KoffiRuntime;
  readonly importName: KoffiFunction;
  readonly releaseName: KoffiFunction;
  readonly displayName: KoffiFunction;
  readonly acquireCred: KoffiFunction;
  readonly acquireCredFrom: KoffiFunction | undefined;
  readonly releaseCred: KoffiFunction;
  readonly releaseOidSet: KoffiFunction;
  readonly initSecContext: KoffiFunction;
  readonly acceptSecContext: KoffiFunction;
  readonly wrap: KoffiFunction;
  readonly unwrap: KoffiFunction;
  readonly deleteSecContext: KoffiFunction;
  readonly releaseBuffer: KoffiFunction;
  readonly kerberosOid: unknown;
  readonly hostbasedServiceOid: unknown;
  readonly userNameOid: unknown;
  readonly bufferType: unknown;
  readonly oidType: unknown;
  readonly credentialType: unknown;
  readonly nameType: unknown;
  readonly contextType: unknown;
  readonly oidSetType: unknown;
  readonly credentialStoreType: unknown;
}

const kerberosMechanismOidBytes = Buffer.from([0x2a, 0x86, 0x48, 0x86, 0xf7, 0x12, 0x01, 0x02, 0x02]);
const hostbasedServiceOidBytes = Buffer.from([0x2b, 0x06, 0x01, 0x05, 0x06, 0x02]);
const userNameOidBytes = Buffer.from([0x2a, 0x86, 0x48, 0x86, 0xf7, 0x12, 0x01, 0x02, 0x01, 0x01]);
const kerberosContinueNeeded = 1;
const gssInitiate = 1;
const gssAccept = 2;
const gssMutualFlag = 1 << 1;
const gssReplayFlag = 1 << 2;
const gssSequenceFlag = 1 << 3;
const gssIntegFlag = 1 << 5;
const gssIndefinite = 0xffff_ffff;
const gssNoHandle = 0n;
const utf8Decoder = new TextDecoder('utf-8', { fatal: true });

let gssApiPromise: Promise<GssApi> | undefined;

export async function createKafkaGssapiClientContext(
  options: KafkaGssapiOptions,
): Promise<KafkaGssapiClientContext> {
  validateGssapiOptions(options, 'client');
  const gss = await getGssApi();
  const serviceName = options.serviceName ?? 'kafka';
  const serviceHost = options.serviceHost ?? '';
  if (serviceHost.length === 0) {
    throw new KafkaProtocolError('Kafka SASL/GSSAPI requires the broker hostname');
  }
  const targetName = await importGssName(gss, `${serviceName}@${serviceHost}`, gss.hostbasedServiceOid);
  let credential: NativePointer = gssNoHandle;
  try {
    if (options.credentialCache !== undefined || options.keytabPath !== undefined || options.principal !== undefined) {
      const principalName = options.principal === undefined
        ? gssNoHandle
        : await importGssName(gss, options.principal, gss.userNameOid);
      try {
        credential = await acquireCredential(gss, {
          desiredName: principalName,
          usage: gssInitiate,
          ...((options.credentialCache === undefined && options.keytabPath === undefined) ? {} : {
            credentialStores: [
              ...(options.credentialCache === undefined ? [] : [{ key: 'ccache', value: options.credentialCache }]),
              ...(options.keytabPath === undefined ? [] : [{ key: 'client_keytab', value: options.keytabPath }]),
            ],
          }),
        });
      } finally {
        if (principalName !== gssNoHandle) {
          await releaseGssName(gss, principalName);
        }
      }
    }
  } catch (cause) {
    await releaseGssName(gss, targetName);
    throw cause;
  }
  return new GssapiClientContext(gss, targetName, credential);
}

export async function createKafkaGssapiServerProvider(
  options: KafkaGssapiServerOptions,
): Promise<KafkaGssapiServerProvider> {
  validateGssapiOptions(options, 'server');
  const gss = await getGssApi();
  const serviceName = options.serviceName ?? 'kafka';
  if (!options.serviceHost) {
    throw new KafkaProtocolError('Kafka SASL/GSSAPI requires saslKerberosServiceHost or advertisedHost');
  }
  const acceptorName = await importGssName(gss, `${serviceName}@${options.serviceHost}`, gss.hostbasedServiceOid);
  let credential: NativePointer;
  try {
    credential = await acquireCredential(gss, {
      desiredName: acceptorName,
      usage: gssAccept,
      ...(options.keytabPath === undefined ? {} : {
        credentialStores: [{ key: 'keytab', value: options.keytabPath }],
      }),
    });
  } finally {
    await releaseGssName(gss, acceptorName);
  }
  return new GssapiServerProvider(gss, credential);
}

function validateGssapiOptions(options: KafkaGssapiOptions, side: 'client' | 'server'): void {
  if (options === null || typeof options !== 'object') {
    throw new KafkaProtocolError('Kafka SASL/GSSAPI options must be an object');
  }
  for (const [name, value] of Object.entries(options)) {
    if (name !== 'serviceName' && name !== 'serviceHost' && name !== 'principal' &&
      name !== 'credentialCache' && name !== 'keytabPath') {
      throw new KafkaProtocolError(`Kafka SASL/GSSAPI option ${name} is not supported`);
    }
    if (value !== undefined && (typeof value !== 'string' || value.length === 0 || value.includes('\0'))) {
      throw new KafkaProtocolError(`Kafka SASL/GSSAPI ${name} must be a non-empty string without NUL characters`);
    }
  }
  if (options.serviceName !== undefined && /[@/]/u.test(options.serviceName)) {
    throw new KafkaProtocolError('Kafka SASL/GSSAPI serviceName must be a Kerberos service component');
  }
  if (side === 'server' && options.credentialCache !== undefined) {
    throw new KafkaProtocolError('Kafka SASL/GSSAPI credentialCache is only available to clients');
  }
}

interface AcquireCredentialOptions {
  readonly desiredName: NativePointer;
  readonly usage: number;
  readonly credentialStores?: readonly { readonly key: string; readonly value: string }[];
}

async function acquireCredential(gss: GssApi, options: AcquireCredentialOptions): Promise<NativePointer> {
  const minor: number[] = [0];
  const credential: NativePointer[] = [null];
  const actualMechanisms: NativePointer[] = [null];
  const lifetime: number[] = [0];
  let status: number;
  const credentialStores = options.credentialStores ?? [];
  if (credentialStores.length > 0 && gss.acquireCredFrom !== undefined) {
    const store = {
      count: credentialStores.length,
      elements: credentialStores,
    };
    status = await callAsync<number>(gss.acquireCredFrom, [
      minor,
      options.desiredName,
      gssIndefinite,
      null,
      options.usage,
      store,
      credential,
      actualMechanisms,
      lifetime,
    ]);
  } else if (credentialStores.length > 0) {
    throw new KafkaProtocolError(
      'The system GSSAPI library does not support per-connection credential stores; configure KRB5CCNAME or KRB5_KTNAME before starting the process',
    );
  } else {
    status = await callAsync<number>(gss.acquireCred, [
      minor,
      options.desiredName,
      gssIndefinite,
      null,
      options.usage,
      credential,
      actualMechanisms,
      lifetime,
    ]);
  }
  if (status !== 0) {
    const cleanup: Promise<void>[] = [];
    if (actualMechanisms[0] !== null) {
      cleanup.push(releaseGssOidSet(gss, actualMechanisms[0]));
    }
    if (credential[0] !== null) {
      cleanup.push(releaseGssCredential(gss, credential[0]));
    }
    await Promise.allSettled(cleanup);
    throw gssFailure('credential acquisition', status, minor[0] ?? 0);
  }
  if (actualMechanisms[0] !== null) {
    try {
      await releaseGssOidSet(gss, actualMechanisms[0]);
    } catch (cause) {
      if (credential[0] !== null) {
        await releaseGssCredential(gss, credential[0]);
      }
      throw cause;
    }
  }
  if (credential[0] === null) {
    throw new KafkaProtocolError('The system GSSAPI library returned no Kerberos credential handle');
  }
  return credential[0];
}

class GssapiClientContext implements KafkaGssapiClientContext {
  private readonly context: NativePointer[] = [null];
  private completeValue = false;
  private queue: Promise<void> = Promise.resolve();
  private closed = false;
  private closeTask: Promise<void> | undefined;

  constructor(
    private readonly gss: GssApi,
    private readonly targetName: NativePointer,
    private readonly credential: NativePointer,
  ) {}

  get complete(): boolean {
    return this.completeValue;
  }

  step(challenge: Uint8Array): Promise<Uint8Array> {
    return this.enqueue(async () => {
      if (this.completeValue || this.closed) {
        throw new KafkaProtocolError('Kafka SASL/GSSAPI client context is already complete');
      }
      const minor: number[] = [0];
      const actualMechanism: NativePointer[] = [null];
      const output = emptyGssBuffer();
      const returnFlags: number[] = [0];
      const input = gssBuffer(challenge);
      const status = await callAsync<number>(this.gss.initSecContext, [
        minor,
        this.credential,
        this.context,
        this.targetName,
        this.gss.kerberosOid,
        gssMutualFlag | gssReplayFlag | gssSequenceFlag | gssIntegFlag,
        gssIndefinite,
        null,
        input,
        actualMechanism,
        output,
        returnFlags,
        null,
      ]);
      if (status !== 0 && status !== kerberosContinueNeeded) {
        await releaseGssBuffer(this.gss, output);
        throw gssFailure('client context step', status, minor[0] ?? 0);
      }
      try {
        if (actualMechanism[0] !== null) {
          assertKerberosMechanism(this.gss, actualMechanism[0]);
        }
      } catch (cause) {
        await releaseGssBuffer(this.gss, output);
        throw cause;
      }
      if (status === 0 && ((returnFlags[0] ?? 0) & gssIntegFlag) === 0) {
        await releaseGssBuffer(this.gss, output);
        throw new KafkaProtocolError('The system GSSAPI library did not establish an integrity-capable context');
      }
      this.completeValue = status === 0;
      return takeGssBuffer(this.gss, output);
    });
  }

  wrap(message: Uint8Array): Promise<Uint8Array> {
    return this.enqueue(() => wrapGssMessage(this.gss, this.context[0], message));
  }

  unwrap(token: Uint8Array): Promise<Uint8Array> {
    return this.enqueue(() => unwrapGssMessage(this.gss, this.context[0], token));
  }

  close(): Promise<void> {
    this.closeTask ??= this.enqueue(async () => {
      if (this.closed) {
        return;
      }
      this.closed = true;
      try {
        await releaseGssContext(this.gss, this.context);
      } finally {
        try {
          await releaseGssName(this.gss, this.targetName);
        } finally {
          if (this.credential !== gssNoHandle) {
            await releaseGssCredential(this.gss, this.credential);
          }
        }
      }
    });
    return this.closeTask;
  }

  private enqueue<T>(operation: () => Promise<T>): Promise<T> {
    const result = this.queue.then(operation);
    this.queue = result.then(() => undefined, () => undefined);
    return result;
  }
}

class GssapiServerProvider implements KafkaGssapiServerProvider {
  private closed = false;
  private closeTask: Promise<void> | undefined;
  private readonly contexts = new Set<GssapiServerContext>();

  constructor(private readonly gss: GssApi, private readonly credential: NativePointer) {}

  createContext(): KafkaGssapiServerContext {
    if (this.closed) {
      throw new KafkaProtocolError('Kafka SASL/GSSAPI server provider is closed');
    }
    const context = new GssapiServerContext(this.gss, this.credential, (closedContext) => {
      this.contexts.delete(closedContext);
    });
    this.contexts.add(context);
    return context;
  }

  close(): Promise<void> {
    this.closeTask ??= (async () => {
      this.closed = true;
      const results = await Promise.allSettled([...this.contexts].map((context) => context.close()));
      let failure = results.find((result): result is PromiseRejectedResult => result.status === 'rejected')?.reason;
      try {
        await releaseGssCredential(this.gss, this.credential);
      } catch (cause) {
        failure ??= cause;
      }
      if (failure !== undefined) {
        throw failure;
      }
    })();
    return this.closeTask;
  }
}

class GssapiServerContext implements KafkaGssapiServerContext {
  private readonly context: NativePointer[] = [null];
  private completeValue = false;
  private principalValue: string | undefined;
  private queue: Promise<void> = Promise.resolve();
  private closed = false;
  private closeTask: Promise<void> | undefined;

  constructor(
    private readonly gss: GssApi,
    private readonly credential: NativePointer,
    private readonly onClose: (context: GssapiServerContext) => void,
  ) {}

  get complete(): boolean {
    return this.completeValue;
  }

  get principal(): string | undefined {
    return this.principalValue;
  }

  step(token: Uint8Array): Promise<Uint8Array> {
    return this.enqueue(async () => {
      if (this.completeValue || this.closed) {
        throw new KafkaProtocolError('Kafka SASL/GSSAPI server context is already complete');
      }
      const minor: number[] = [0];
      const sourceName: NativePointer[] = [null];
      const actualMechanism: NativePointer[] = [null];
      const output = emptyGssBuffer();
      const returnFlags: number[] = [0];
      const contextLifetime: number[] = [0];
      const delegatedCredential: NativePointer[] = [null];
      const status = await callAsync<number>(this.gss.acceptSecContext, [
        minor,
        this.context,
        this.credential,
        gssBuffer(token),
        null,
        sourceName,
        actualMechanism,
        output,
        returnFlags,
        contextLifetime,
        delegatedCredential,
      ]);
      if (status !== 0 && status !== kerberosContinueNeeded) {
        await releaseGssBuffer(this.gss, output);
        await releaseGssName(this.gss, sourceName[0]);
        await releaseGssCredential(this.gss, delegatedCredential[0]);
        throw gssFailure('server context step', status, minor[0] ?? 0);
      }
      try {
        if (actualMechanism[0] !== null) {
          assertKerberosMechanism(this.gss, actualMechanism[0]);
        }
        if (status === 0) {
          if (((returnFlags[0] ?? 0) & gssIntegFlag) === 0) {
            throw new KafkaProtocolError('The system GSSAPI library did not establish an integrity-capable context');
          }
          this.completeValue = true;
          if (sourceName[0] === null) {
            throw new KafkaProtocolError('The system GSSAPI library returned no authenticated client principal');
          }
          this.principalValue = await displayGssName(this.gss, sourceName[0]);
        }
        return await takeGssBuffer(this.gss, output);
      } catch (cause) {
        await releaseGssBuffer(this.gss, output);
        throw cause;
      } finally {
        await releaseGssName(this.gss, sourceName[0]);
        await releaseGssCredential(this.gss, delegatedCredential[0]);
      }
    });
  }

  wrap(message: Uint8Array): Promise<Uint8Array> {
    return this.enqueue(() => wrapGssMessage(this.gss, this.context[0], message));
  }

  unwrap(token: Uint8Array): Promise<Uint8Array> {
    return this.enqueue(() => unwrapGssMessage(this.gss, this.context[0], token));
  }

  close(): Promise<void> {
    this.closeTask ??= this.enqueue(async () => {
      if (this.closed) {
        return;
      }
      this.closed = true;
      try {
        await releaseGssContext(this.gss, this.context);
      } finally {
        this.onClose(this);
      }
    });
    return this.closeTask;
  }

  private enqueue<T>(operation: () => Promise<T>): Promise<T> {
    const result = this.queue.then(operation);
    this.queue = result.then(() => undefined, () => undefined);
    return result;
  }
}

async function wrapGssMessage(gss: GssApi, context: NativePointer, message: Uint8Array): Promise<Uint8Array> {
  if (context === null || context === undefined || context === gssNoHandle) {
    throw new KafkaProtocolError('Kafka SASL/GSSAPI context has not been established');
  }
  const minor: number[] = [0];
  const confidential: number[] = [0];
  const output = emptyGssBuffer();
  const status = await callAsync<number>(gss.wrap, [
    minor,
    context,
    0,
    0,
    gssBuffer(message),
    confidential,
    output,
  ]);
  if (status !== 0) {
    await releaseGssBuffer(gss, output);
    throw gssFailure('security-layer wrap', status, minor[0] ?? 0);
  }
  if (confidential[0] !== 0) {
    await releaseGssBuffer(gss, output);
    throw new KafkaProtocolError('The system GSSAPI library unexpectedly enabled confidentiality');
  }
  return takeGssBuffer(gss, output);
}

async function unwrapGssMessage(gss: GssApi, context: NativePointer, token: Uint8Array): Promise<Uint8Array> {
  if (context === null || context === undefined || context === gssNoHandle) {
    throw new KafkaProtocolError('Kafka SASL/GSSAPI context has not been established');
  }
  const minor: number[] = [0];
  const confidential: number[] = [0];
  const output = emptyGssBuffer();
  const status = await callAsync<number>(gss.unwrap, [
    minor,
    context,
    gssBuffer(token),
    output,
    confidential,
    null,
  ]);
  if (status !== 0) {
    await releaseGssBuffer(gss, output);
    throw gssFailure('security-layer unwrap', status, minor[0] ?? 0);
  }
  if (confidential[0] !== 0) {
    await releaseGssBuffer(gss, output);
    throw new KafkaProtocolError('Kafka SASL/GSSAPI received a confidential security-layer token');
  }
  return takeGssBuffer(gss, output);
}

async function importGssName(gss: GssApi, value: string, nameType: unknown): Promise<NativePointer> {
  const minor: number[] = [0];
  const name: NativePointer[] = [null];
  const input = gssBuffer(Buffer.from(value, 'utf8'));
  const status = await callAsync<number>(gss.importName, [minor, input, nameType, name]);
  if (status !== 0 || name[0] === null) {
    throw gssFailure('name import', status, minor[0] ?? 0);
  }
  return name[0];
}

async function displayGssName(gss: GssApi, name: NativePointer): Promise<string> {
  const minor: number[] = [0];
  const output = emptyGssBuffer();
  const status = await callAsync<number>(gss.displayName, [minor, name, output, null]);
  if (status !== 0) {
    await releaseGssBuffer(gss, output);
    throw gssFailure('principal display', status, minor[0] ?? 0);
  }
  const bytes = await takeGssBuffer(gss, output);
  try {
    return utf8Decoder.decode(bytes);
  } catch (cause) {
    throw new KafkaProtocolError('The system GSSAPI library returned an invalid principal name', { cause });
  }
}

function assertKerberosMechanism(gss: GssApi, actual: NativePointer): void {
  const descriptor = gss.koffi.decode(actual, gss.oidType) as { length?: number; elements?: unknown };
  const length = descriptor.length;
  if (!Number.isSafeInteger(length) || length !== kerberosMechanismOidBytes.byteLength || descriptor.elements === null) {
    throw new KafkaProtocolError('The system GSSAPI library selected a mechanism other than Kerberos V5');
  }
  const actualBytes = Buffer.from(gss.koffi.decode(descriptor.elements, 'uint8_t', length) as Uint8Array);
  if (!actualBytes.equals(kerberosMechanismOidBytes)) {
    throw new KafkaProtocolError('The system GSSAPI library selected a mechanism other than Kerberos V5');
  }
}

function gssBuffer(bytes: Uint8Array): GssBuffer {
  return { length: bytes.byteLength, value: Buffer.from(bytes) };
}

function emptyGssBuffer(): GssBuffer {
  return { length: 0, value: null };
}

async function takeGssBuffer(gss: GssApi, output: GssBuffer): Promise<Uint8Array> {
  try {
    if (output.length === 0 || isNativeNull(output.value)) {
      return new Uint8Array(0);
    }
    const bytes = gss.koffi.decode(output.value, 'uint8_t', output.length) as Uint8Array;
    return Uint8Array.from(bytes);
  } finally {
    await releaseGssBuffer(gss, output);
  }
}

async function releaseGssBuffer(gss: GssApi, buffer: GssBuffer): Promise<void> {
  if (isNativeNull(buffer.value)) {
    return;
  }
  const minor: number[] = [0];
  await callAsync<number>(gss.releaseBuffer, [minor, buffer]);
  buffer.length = 0;
  buffer.value = null;
}

async function releaseGssName(gss: GssApi, name: NativePointer): Promise<void> {
  if (name !== null && name !== undefined && name !== gssNoHandle) {
    const minor: number[] = [0];
    const handle: NativePointer[] = [name];
    await callAsync<number>(gss.releaseName, [minor, handle]);
  }
}

async function releaseGssCredential(gss: GssApi, credential: NativePointer): Promise<void> {
  if (credential !== null && credential !== undefined && credential !== gssNoHandle) {
    const minor: number[] = [0];
    const handle: NativePointer[] = [credential];
    await callAsync<number>(gss.releaseCred, [minor, handle]);
  }
}

async function releaseGssOidSet(gss: GssApi, oidSet: NativePointer): Promise<void> {
  if (oidSet !== null && oidSet !== undefined && oidSet !== gssNoHandle) {
    const minor: number[] = [0];
    const handle: NativePointer[] = [oidSet];
    await callAsync<number>(gss.releaseOidSet, [minor, handle]);
  }
}

async function releaseGssContext(gss: GssApi, context: NativePointer[]): Promise<void> {
  if (context[0] !== null && context[0] !== undefined && context[0] !== gssNoHandle) {
    const minor: number[] = [0];
    const output = emptyGssBuffer();
    await callAsync<number>(gss.deleteSecContext, [minor, context, output]);
    await releaseGssBuffer(gss, output);
    context[0] = null;
  }
}

function callAsync<T>(fn: KoffiFunction, args: readonly unknown[]): Promise<T> {
  return new Promise<T>((resolve, reject) => {
    try {
      fn.async(...args, (error: unknown, result: unknown) => {
        if (error !== null && error !== undefined) {
          reject(error);
        } else {
          resolve(result as T);
        }
      });
    } catch (cause) {
      reject(cause);
    }
  });
}

function isNativeNull(value: unknown): boolean {
  return value === null || value === undefined || value === 0 || value === 0n;
}

function gssFailure(operation: string, major: number, minor: number): KafkaProtocolError {
  return new KafkaProtocolError(`Kafka SASL/GSSAPI ${operation} failed (GSS status ${major}, ${minor})`);
}

async function getGssApi(): Promise<GssApi> {
  if (gssApiPromise === undefined) {
    gssApiPromise = loadGssApi().catch((cause: unknown) => {
      gssApiPromise = undefined;
      if (cause instanceof KafkaProtocolError) {
        throw cause;
      }
      throw new KafkaProtocolError(
        'Kafka SASL/GSSAPI requires the optional koffi dependency and a system GSSAPI library',
        { cause },
      );
    });
  }
  return gssApiPromise;
}

async function loadGssApi(): Promise<GssApi> {
  const packageName: string = 'koffi';
  const loaded = await import(packageName) as unknown as { readonly default?: KoffiRuntime } & KoffiRuntime;
  const koffi = loaded.default ?? loaded;
  if (typeof koffi.load !== 'function') {
    throw new KafkaProtocolError('The optional koffi package is unavailable');
  }
  const configuredLibraryValue = process.env.KAFKA_GSSAPI_LIBRARY;
  const configuredLibrary = configuredLibraryValue?.trim();
  if (configuredLibraryValue !== undefined && configuredLibrary === '') {
    throw new KafkaProtocolError('KAFKA_GSSAPI_LIBRARY must name a GSSAPI library');
  }
  if (process.platform === 'win32' && process.arch !== 'x64' && configuredLibrary === undefined) {
    throw new KafkaProtocolError('Kafka SASL/GSSAPI on Windows requires a 64-bit GSSAPI library');
  }
  let candidates: readonly string[];
  if (configuredLibrary !== undefined) {
    candidates = [configuredLibrary];
  } else if (process.platform === 'darwin') {
    candidates = ['/System/Library/Frameworks/GSS.framework/GSS', '/usr/lib/libgssapi_krb5.dylib', 'libgssapi_krb5.dylib'];
  } else if (process.platform === 'win32') {
    candidates = ['gssapi64.dll'];
  } else {
    candidates = ['libgssapi_krb5.so.2', 'libgssapi_krb5.so', 'libgssapi.so.3', 'libgssapi.so'];
  }
  let library: KoffiLibrary | undefined;
  for (const candidate of candidates) {
    try {
      library = koffi.load(candidate);
      break;
    } catch {
      // Try the next system library name.
    }
  }
  if (!library) {
    if (process.platform === 'win32') {
      throw new KafkaProtocolError(
        'No Windows GSSAPI library was found; install MIT Kerberos for Windows x64 and add gssapi64.dll to PATH or set KAFKA_GSSAPI_LIBRARY',
      );
    }
    throw new KafkaProtocolError('No system GSSAPI library was found');
  }

  const bufferType = koffi.struct('KafkaGssBuffer', { length: 'size_t', value: 'void *' });
  const oidType = koffi.struct('KafkaGssOid', { length: 'uint32_t', elements: 'void *' });
  const oidSetElementType = koffi.struct('KafkaGssOidSetElement', { length: 'uint32_t', elements: 'void *' });
  const oidSetType = koffi.struct('KafkaGssOidSet', {
    count: 'size_t',
    elements: koffi.pointer(oidSetElementType),
  });
  const keyValueElementType = koffi.struct('KafkaGssKeyValueElement', { key: 'str', value: 'str' });
  const credentialStoreType = koffi.struct('KafkaGssCredentialStore', {
    count: 'uint32_t',
    elements: koffi.pointer(keyValueElementType),
  });
  const nameType = koffi.pointer('KafkaGssName', koffi.opaque());
  const contextType = koffi.pointer('KafkaGssContext', koffi.opaque());
  const credentialType = koffi.pointer('KafkaGssCredential', koffi.opaque());
  const oidPointerType = koffi.pointer('KafkaGssOidPointer', oidType);
  const bufferPointerType = koffi.pointer('KafkaGssBufferPointer', bufferType);
  const oidSetPointerType = koffi.pointer('KafkaGssOidSetPointer', oidSetType);
  const credentialStorePointerType = koffi.pointer('KafkaGssCredentialStorePointer', credentialStoreType);
  const uint32Pointer = koffi.pointer('uint32_t');
  const nameOutput = koffi.out(koffi.pointer(nameType));
  const contextInOut = koffi.inout(koffi.pointer(contextType));
  const credentialOutput = koffi.out(koffi.pointer(credentialType));
  const oidSetOutput = koffi.out(koffi.pointer(oidSetPointerType));
  const oidOutput = koffi.out(koffi.pointer(oidPointerType));
  const nameHandleInOut = koffi.inout(koffi.pointer(nameType));
  const contextHandleInOut = koffi.inout(koffi.pointer(contextType));
  const credentialHandleInOut = koffi.inout(koffi.pointer(credentialType));
  const oidSetHandleInOut = koffi.inout(koffi.pointer(oidSetPointerType));
  const bufferOutput = koffi.out(bufferPointerType);
  const bufferInOut = koffi.inout(bufferPointerType);
  const name = (name: string, result: unknown, parameters: readonly unknown[]): KoffiFunction =>
    library!.func(name, result, parameters);
  const optionalName = (functionName: string, result: unknown, parameters: readonly unknown[]): KoffiFunction | undefined => {
    try {
      return name(functionName, result, parameters);
    } catch {
      return undefined;
    }
  };
  const api: GssApi = {
    koffi,
    bufferType,
    oidType,
    credentialType,
    nameType,
    contextType,
    oidSetType,
    credentialStoreType,
    kerberosOid: oidDescriptor(kerberosMechanismOidBytes),
    hostbasedServiceOid: oidDescriptor(hostbasedServiceOidBytes),
    userNameOid: oidDescriptor(userNameOidBytes),
    importName: name('gss_import_name', 'uint32_t', [uint32Pointer, bufferPointerType, oidPointerType, nameOutput]),
    releaseName: name('gss_release_name', 'uint32_t', [uint32Pointer, nameHandleInOut]),
    displayName: name('gss_display_name', 'uint32_t', [uint32Pointer, nameType, bufferOutput, 'void *']),
    acquireCred: name('gss_acquire_cred', 'uint32_t', [
      uint32Pointer, nameType, 'uint32_t', oidSetPointerType, 'int', credentialOutput, oidSetOutput, koffi.out(uint32Pointer),
    ]),
    acquireCredFrom: optionalName('gss_acquire_cred_from', 'uint32_t', [
      uint32Pointer,
      nameType,
      'uint32_t',
      oidSetPointerType,
      'int',
      credentialStorePointerType,
      credentialOutput,
      oidSetOutput,
      koffi.out(uint32Pointer),
    ]),
    releaseCred: name('gss_release_cred', 'uint32_t', [uint32Pointer, credentialHandleInOut]),
    releaseOidSet: name('gss_release_oid_set', 'uint32_t', [uint32Pointer, oidSetHandleInOut]),
    initSecContext: name('gss_init_sec_context', 'uint32_t', [
      uint32Pointer,
      credentialType,
      contextInOut,
      nameType,
      oidPointerType,
      'uint32_t',
      'uint32_t',
      'void *',
      bufferPointerType,
      oidOutput,
      bufferInOut,
      koffi.out(uint32Pointer),
      koffi.out(uint32Pointer),
    ]),
    acceptSecContext: name('gss_accept_sec_context', 'uint32_t', [
      uint32Pointer,
      contextInOut,
      credentialType,
      bufferPointerType,
      'void *',
      nameOutput,
      oidOutput,
      bufferInOut,
      koffi.out(uint32Pointer),
      koffi.out(uint32Pointer),
      credentialOutput,
    ]),
    wrap: name('gss_wrap', 'uint32_t', [
      uint32Pointer,
      contextType,
      'int',
      'uint32_t',
      bufferPointerType,
      koffi.out(koffi.pointer('int')),
      bufferInOut,
    ]),
    unwrap: name('gss_unwrap', 'uint32_t', [
      uint32Pointer,
      contextType,
      bufferPointerType,
      bufferInOut,
      koffi.out(koffi.pointer('int')),
      koffi.out(uint32Pointer),
    ]),
    deleteSecContext: name('gss_delete_sec_context', 'uint32_t', [uint32Pointer, contextHandleInOut, bufferInOut]),
    releaseBuffer: name('gss_release_buffer', 'uint32_t', [uint32Pointer, bufferInOut]),
  };
  return api;
}

function oidDescriptor(bytes: Buffer): unknown {
  return { length: bytes.byteLength, elements: bytes };
}
