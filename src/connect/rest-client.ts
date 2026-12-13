export type KafkaConnectConnectorConfig = Readonly<Record<string, string>>;

export type KafkaConnectConnectorState =
  | 'FAILED'
  | 'PAUSED'
  | 'RESTARTING'
  | 'RUNNING'
  | 'STOPPED'
  | 'UNASSIGNED';

export interface KafkaConnectRestClientOptions {
  readonly baseUrl: string | URL;
  readonly headers?: HeadersInit;
  readonly fetch?: typeof globalThis.fetch;
}

export interface KafkaConnectRequestOptions {
  readonly signal?: AbortSignal;
}

export interface KafkaConnectWorkerInfo {
  readonly version: string;
  readonly commit?: string;
  readonly kafka_cluster_id?: string;
  readonly worker_id?: string;
}

export type KafkaConnectWorkerHealthStatus = 'healthy' | 'starting' | 'unhealthy';

export interface KafkaConnectWorkerHealth {
  readonly status: KafkaConnectWorkerHealthStatus;
  readonly message: string;
}

export interface KafkaConnectCreateConnectorRequest {
  readonly name: string;
  readonly config: KafkaConnectConnectorConfig;
  readonly initial_state?: 'PAUSED' | 'RUNNING' | 'STOPPED';
}

export interface KafkaConnectConnectorInfo {
  readonly name: string;
  readonly config: KafkaConnectConnectorConfig;
  readonly tasks: readonly KafkaConnectTaskId[];
  readonly type: 'sink' | 'source';
}

export interface KafkaConnectTaskId {
  readonly connector: string;
  readonly task: number;
}

export interface KafkaConnectTaskInfo {
  readonly id: KafkaConnectTaskId;
  readonly config: KafkaConnectConnectorConfig;
}

export interface KafkaConnectWorkerState {
  readonly state: KafkaConnectConnectorState;
  readonly worker_id: string | null;
  readonly trace?: string;
  readonly version?: string;
}

export interface KafkaConnectTaskStatus extends KafkaConnectWorkerState {
  readonly id: number;
}

export interface KafkaConnectConnectorStatus {
  readonly name: string;
  readonly connector: KafkaConnectWorkerState;
  readonly tasks: readonly KafkaConnectTaskStatus[];
  readonly type: 'sink' | 'source';
}

export interface KafkaConnectPluginInfo {
  readonly class: string;
  readonly type: 'sink' | 'source' | 'converter' | 'header_converter' | 'transformation' | 'predicate';
  readonly version?: string;
}

export interface KafkaConnectPluginConfigDefinition {
  readonly name: string;
  readonly type: string;
  readonly required: boolean;
  readonly default_value: string | null;
  readonly importance: string;
  readonly documentation: string | null;
  readonly group: string | null;
  readonly order_in_group: number;
  readonly width: string;
  readonly display_name: string;
  readonly dependents: readonly string[];
}

export interface KafkaConnectPluginListOptions extends KafkaConnectRequestOptions {
  readonly connectorsOnly?: boolean;
}

export type KafkaConnectConnectorExpansion = 'info' | 'status';

export interface KafkaConnectExpandedConnectorInfo {
  readonly info?: KafkaConnectConnectorInfo;
  readonly status?: KafkaConnectConnectorStatus;
}

export interface KafkaConnectExpandedConnectorListOptions extends KafkaConnectRequestOptions {
  readonly expand: readonly KafkaConnectConnectorExpansion[];
}

export interface KafkaConnectMessage {
  readonly message: string;
}

export interface KafkaConnectLoggerLevel {
  readonly level: string;
  readonly last_modified: number | null;
}

export type KafkaConnectLoggerLevels = Readonly<Record<string, KafkaConnectLoggerLevel>>;

export type KafkaConnectLoggerScope = 'worker' | 'cluster';

export interface KafkaConnectSetLoggerLevelOptions extends KafkaConnectRequestOptions {
  readonly scope?: KafkaConnectLoggerScope;
}

export type KafkaConnectConfigValidationResponse =
  | {
    readonly name: string;
    readonly error_count: number;
    readonly groups: readonly string[];
    readonly configs: readonly KafkaConnectConfigValidationItem[];
  }
  | {
    readonly class: string;
    readonly valid: boolean;
    readonly errors: readonly KafkaConnectConfigValidationError[];
    readonly fields: readonly KafkaConnectConfigValidationField[];
  };

export interface KafkaConnectConfigValidationItem {
  readonly definition: KafkaConnectPluginConfigDefinition;
  readonly value: KafkaConnectConfigValidationValue;
}

export interface KafkaConnectConfigValidationValue {
  readonly name: string;
  readonly value: string | null;
  readonly recommended_values: readonly string[] | null;
  readonly errors: readonly string[];
  readonly visible: boolean;
}

export interface KafkaConnectConfigValidationError {
  readonly name: string;
  readonly value?: unknown;
  readonly message: string;
}

export interface KafkaConnectConfigValidationField {
  readonly name: string;
  readonly type: string;
  readonly required: boolean;
  readonly defaultValue?: unknown;
  readonly documentation?: string;
  readonly group?: string;
  readonly importance?: string;
  readonly value?: unknown;
  readonly errors: readonly string[];
}

export interface KafkaConnectOffsetEntry {
  readonly partition: Readonly<Record<string, unknown>>;
  readonly offset: Readonly<Record<string, unknown>> | null;
}

/** @deprecated Use KafkaConnectOffsetEntry for source and sink connector offsets. */
export type KafkaConnectSourceOffsetEntry = KafkaConnectOffsetEntry;

export interface KafkaConnectConfigPatch {
  readonly [name: string]: string | null;
}

export interface KafkaConnectRestartOptions extends KafkaConnectRequestOptions {
  readonly includeTasks?: boolean;
  readonly onlyFailed?: boolean;
}

export class KafkaConnectRestError extends Error {
  readonly status: number;
  readonly statusText: string;
  readonly method: string;
  readonly url: string;
  readonly responseBody: unknown;
  readonly errorCode?: number;

  constructor(options: {
    readonly status: number;
    readonly statusText: string;
    readonly method: string;
    readonly url: string;
    readonly responseBody: unknown;
  }) {
    const body = asRecord(options.responseBody);
    const bodyMessage = body?.['message'];
    let message: string;
    if (typeof bodyMessage === 'string') {
      message = bodyMessage;
    } else if (typeof options.responseBody === 'string' && options.responseBody.length > 0) {
      message = options.responseBody;
    } else {
      const statusText = options.statusText.length === 0 ? '' : ` ${options.statusText}`;
      message = `${options.method} ${options.url} returned HTTP ${options.status}${statusText}`;
    }
    super(message);
    this.name = 'KafkaConnectRestError';
    this.status = options.status;
    this.statusText = options.statusText;
    this.method = options.method;
    this.url = options.url;
    this.responseBody = options.responseBody;
    if (typeof body?.['error_code'] === 'number') {
      this.errorCode = body['error_code'];
    }
  }
}

/** HTTP client for managing connectors on a Kafka Connect REST worker. */
export class KafkaConnectRestClient {
  private readonly baseUrl: URL;
  private readonly headers: Headers;
  private readonly fetcher: typeof globalThis.fetch;

  constructor(options: KafkaConnectRestClientOptions) {
    const baseUrl = new URL(options.baseUrl);
    if (baseUrl.protocol !== 'http:' && baseUrl.protocol !== 'https:') {
      throw new TypeError('Kafka Connect baseUrl must use HTTP or HTTPS');
    }
    if (baseUrl.username.length > 0 || baseUrl.password.length > 0) {
      throw new TypeError('Pass Kafka Connect credentials through headers');
    }
    if (baseUrl.search.length > 0 || baseUrl.hash.length > 0) {
      throw new TypeError('Kafka Connect baseUrl must not include a query or fragment');
    }
    baseUrl.pathname = `${baseUrl.pathname.replace(/\/+$/, '')}/`;
    this.baseUrl = baseUrl;
    this.headers = new Headers(options.headers);
    if (!this.headers.has('accept')) {
      this.headers.set('accept', 'application/json');
    }
    this.fetcher = options.fetch ?? globalThis.fetch;
  }

  getWorkerInfo(options: KafkaConnectRequestOptions = {}): Promise<KafkaConnectWorkerInfo> {
    return this.request('GET', [], undefined, options);
  }

  async getWorkerHealth(options: KafkaConnectRequestOptions = {}): Promise<KafkaConnectWorkerHealth> {
    try {
      const health = parseWorkerHealth(await this.request<unknown>('GET', ['health'], undefined, options));
      if (health.status !== 'healthy') {
        throw new TypeError('Kafka Connect returned an unexpected worker health status for HTTP 200');
      }
      return health;
    } catch (cause) {
      if (!(cause instanceof KafkaConnectRestError) || (cause.status !== 500 && cause.status !== 503)) {
        throw cause;
      }
      let health: KafkaConnectWorkerHealth;
      try {
        health = parseWorkerHealth(cause.responseBody);
      } catch {
        throw cause;
      }
      if ((cause.status === 503 && health.status === 'starting') ||
        (cause.status === 500 && health.status === 'unhealthy')) {
        return health;
      }
      throw cause;
    }
  }

  listConnectors(options: KafkaConnectRequestOptions = {}): Promise<readonly string[]> {
    return this.request('GET', ['connectors'], undefined, options);
  }

  listConnectorsExpanded(
    options: KafkaConnectExpandedConnectorListOptions,
  ): Promise<Readonly<Record<string, KafkaConnectExpandedConnectorInfo>>> {
    if (!Array.isArray(options.expand) || options.expand.length === 0 ||
      options.expand.some((value) => value !== 'info' && value !== 'status')) {
      throw new TypeError('Kafka Connect expand must include info, status, or both');
    }
    const query = new URLSearchParams();
    for (const value of options.expand) {
      query.append('expand', value);
    }
    return this.request('GET', ['connectors'], undefined, options, query);
  }

  createConnector(
    request: KafkaConnectCreateConnectorRequest,
    options: KafkaConnectRequestOptions = {},
  ): Promise<KafkaConnectConnectorInfo> {
    validateConnectorName(request.name);
    return this.request('POST', ['connectors'], request, options);
  }

  getConnector(name: string, options: KafkaConnectRequestOptions = {}): Promise<KafkaConnectConnectorInfo> {
    return this.request('GET', ['connectors', validateConnectorName(name)], undefined, options);
  }

  getConnectorConfig(name: string, options: KafkaConnectRequestOptions = {}): Promise<KafkaConnectConnectorConfig> {
    return this.request('GET', ['connectors', validateConnectorName(name), 'config'], undefined, options);
  }

  replaceConnectorConfig(
    name: string,
    config: KafkaConnectConnectorConfig,
    options: KafkaConnectRequestOptions = {},
  ): Promise<KafkaConnectConnectorInfo> {
    return this.request('PUT', ['connectors', validateConnectorName(name), 'config'], config, options);
  }

  patchConnectorConfig(
    name: string,
    patch: KafkaConnectConfigPatch,
    options: KafkaConnectRequestOptions = {},
  ): Promise<KafkaConnectConnectorInfo> {
    return this.request('PATCH', ['connectors', validateConnectorName(name), 'config'], patch, options);
  }

  deleteConnector(name: string, options: KafkaConnectRequestOptions = {}): Promise<void> {
    return this.request<void>('DELETE', ['connectors', validateConnectorName(name)], undefined, options);
  }

  getConnectorStatus(name: string, options: KafkaConnectRequestOptions = {}): Promise<KafkaConnectConnectorStatus> {
    return this.request('GET', ['connectors', validateConnectorName(name), 'status'], undefined, options);
  }

  listConnectorTasks(name: string, options: KafkaConnectRequestOptions = {}): Promise<readonly KafkaConnectTaskInfo[]> {
    return this.request('GET', ['connectors', validateConnectorName(name), 'tasks'], undefined, options);
  }

  getConnectorTaskStatus(
    name: string,
    taskId: number,
    options: KafkaConnectRequestOptions = {},
  ): Promise<KafkaConnectTaskStatus> {
    validateTaskId(taskId);
    return this.request('GET', ['connectors', validateConnectorName(name), 'tasks', String(taskId), 'status'], undefined, options);
  }

  async getConnectorTopics(name: string, options: KafkaConnectRequestOptions = {}): Promise<readonly string[]> {
    const response = await this.request<Readonly<Record<string, {
      readonly connector: string;
      readonly topics: readonly string[];
    }>>>(
      'GET',
      ['connectors', validateConnectorName(name), 'topics'],
      undefined,
      options,
    );
    const activeTopics = response[name]?.topics;
    if (!Array.isArray(activeTopics) || activeTopics.some((topic) => typeof topic !== 'string')) {
      throw new TypeError('Kafka Connect returned an invalid active topics response');
    }
    return activeTopics;
  }

  resetConnectorTopics(name: string, options: KafkaConnectRequestOptions = {}): Promise<void> {
    return this.request<void>(
      'PUT',
      ['connectors', validateConnectorName(name), 'topics', 'reset'],
      undefined,
      options,
    );
  }

  async getConnectorOffsets(
    name: string,
    options: KafkaConnectRequestOptions = {},
  ): Promise<readonly KafkaConnectOffsetEntry[]> {
    const response = await this.request<{ readonly offsets: readonly KafkaConnectOffsetEntry[] }>(
      'GET',
      ['connectors', validateConnectorName(name), 'offsets'],
      undefined,
      options,
    );
    return response.offsets;
  }

  async alterConnectorOffsets(
    name: string,
    offsets: readonly KafkaConnectOffsetEntry[],
    options: KafkaConnectRequestOptions = {},
  ): Promise<KafkaConnectMessage> {
    return this.request<KafkaConnectMessage>(
      'PATCH',
      ['connectors', validateConnectorName(name), 'offsets'],
      { offsets },
      options,
    );
  }

  async resetConnectorOffsets(
    name: string,
    options: KafkaConnectRequestOptions = {},
  ): Promise<KafkaConnectMessage> {
    return this.request<KafkaConnectMessage>(
      'DELETE',
      ['connectors', validateConnectorName(name), 'offsets'],
      undefined,
      options,
    );
  }

  pauseConnector(name: string, options: KafkaConnectRequestOptions = {}): Promise<void> {
    return this.request<void>('PUT', ['connectors', validateConnectorName(name), 'pause'], undefined, options);
  }

  resumeConnector(name: string, options: KafkaConnectRequestOptions = {}): Promise<void> {
    return this.request<void>('PUT', ['connectors', validateConnectorName(name), 'resume'], undefined, options);
  }

  stopConnector(name: string, options: KafkaConnectRequestOptions = {}): Promise<void> {
    return this.request<void>('PUT', ['connectors', validateConnectorName(name), 'stop'], undefined, options);
  }

  restartConnector(name: string, options: KafkaConnectRestartOptions = {}): Promise<KafkaConnectConnectorStatus | void> {
    const query = new URLSearchParams();
    if (options.includeTasks !== undefined) {
      query.set('includeTasks', String(options.includeTasks));
    }
    if (options.onlyFailed !== undefined) {
      query.set('onlyFailed', String(options.onlyFailed));
    }
    return this.request<KafkaConnectConnectorStatus | void>(
      'POST',
      ['connectors', validateConnectorName(name), 'restart'],
      undefined,
      options,
      query,
    );
  }

  restartTask(name: string, taskId: number, options: KafkaConnectRequestOptions = {}): Promise<void> {
    validateTaskId(taskId);
    return this.request<void>('POST', ['connectors', validateConnectorName(name), 'tasks', String(taskId), 'restart'], undefined, options);
  }

  listConnectorPlugins(options: KafkaConnectPluginListOptions = {}): Promise<readonly KafkaConnectPluginInfo[]> {
    const query = options.connectorsOnly === false
      ? new URLSearchParams({ connectorsOnly: 'false' })
      : undefined;
    return this.request('GET', ['connector-plugins'], undefined, options, query);
  }

  getLoggerLevels(options: KafkaConnectRequestOptions = {}): Promise<KafkaConnectLoggerLevels> {
    return this.request('GET', ['admin', 'loggers'], undefined, options);
  }

  getLoggerLevel(
    loggerName: string,
    options: KafkaConnectRequestOptions = {},
  ): Promise<KafkaConnectLoggerLevel> {
    return this.request('GET', ['admin', 'loggers', validateLoggerName(loggerName)], undefined, options);
  }

  setLoggerLevel(
    loggerName: string,
    level: string,
    options: KafkaConnectSetLoggerLevelOptions = {},
  ): Promise<readonly string[] | void> {
    validateLoggerName(loggerName);
    validateLoggerLevel(level);
    const query = options.scope === undefined
      ? undefined
      : new URLSearchParams({ scope: options.scope });
    return this.request<readonly string[] | void>(
      'PUT',
      ['admin', 'loggers', loggerName],
      { level },
      options,
      query,
    );
  }

  getConnectorPluginConfig(
    pluginClass: string,
    options: KafkaConnectRequestOptions = {},
  ): Promise<readonly KafkaConnectPluginConfigDefinition[]> {
    validatePluginClass(pluginClass);
    return this.request('GET', ['connector-plugins', pluginClass, 'config'], undefined, options);
  }

  validateConnectorConfig(
    pluginClass: string,
    config: KafkaConnectConnectorConfig,
    options: KafkaConnectRequestOptions = {},
  ): Promise<KafkaConnectConfigValidationResponse> {
    validatePluginClass(pluginClass);
    return this.request(
      'PUT',
      ['connector-plugins', pluginClass, 'config', 'validate'],
      config,
      options,
    );
  }

  private async request<T>(
    method: string,
    path: readonly string[],
    body: unknown,
    options: KafkaConnectRequestOptions,
    query?: URLSearchParams,
  ): Promise<T> {
    const url = this.endpoint(path, query);
    const headers = new Headers(this.headers);
    const init: RequestInit = {
      method,
      headers,
      ...(options.signal === undefined ? {} : { signal: options.signal }),
    };
    if (body !== undefined) {
      headers.set('content-type', 'application/json');
      const serializedBody = JSON.stringify(body);
      if (serializedBody === undefined) {
        throw new TypeError('Kafka Connect request body must serialize to JSON');
      }
      init.body = serializedBody;
    }
    const response = await this.fetcher(url, init);
    const responseBody = await readResponseBody(response);
    if (!response.ok) {
      throw new KafkaConnectRestError({
        status: response.status,
        statusText: response.statusText,
        method,
        url,
        responseBody,
      });
    }
    return responseBody as T;
  }

  private endpoint(path: readonly string[], query?: URLSearchParams): string {
    const url = new URL(this.baseUrl);
    const suffix = path.map((segment) => {
      if (segment === '.' || segment === '..') {
        throw new TypeError('Kafka Connect REST path segments cannot be dot segments');
      }
      return encodeURIComponent(segment);
    }).join('/');
    url.pathname = `${url.pathname}${suffix}`;
    url.search = query?.toString() ?? '';
    return url.toString();
  }
}

async function readResponseBody(response: Response): Promise<unknown> {
  const text = await response.text();
  if (text.length === 0) {
    return undefined;
  }
  try {
    return JSON.parse(text) as unknown;
  } catch {
    return text;
  }
}

function validateConnectorName(name: string): string {
  if (typeof name !== 'string' || name.trim().length === 0) {
    throw new TypeError('Kafka Connect connector name must not be empty');
  }
  return name;
}

function validateTaskId(taskId: number): void {
  if (!Number.isSafeInteger(taskId) || taskId < 0) {
    throw new TypeError('Kafka Connect task ID must be a non-negative safe integer');
  }
}

function validatePluginClass(pluginClass: string): string {
  if (typeof pluginClass !== 'string' || pluginClass.trim().length === 0) {
    throw new TypeError('Kafka Connect plugin class must not be empty');
  }
  return pluginClass;
}

function validateLoggerName(loggerName: string): string {
  if (typeof loggerName !== 'string' || loggerName.trim().length === 0) {
    throw new TypeError('Kafka Connect logger name must not be empty');
  }
  return loggerName;
}

function validateLoggerLevel(level: string): void {
  if (typeof level !== 'string' || level.trim().length === 0) {
    throw new TypeError('Kafka Connect logger level must not be empty');
  }
}

function asRecord(value: unknown): Record<string, unknown> | undefined {
  if (typeof value !== 'object' || value === null || Array.isArray(value)) {
    return undefined;
  }
  return value as Record<string, unknown>;
}

function parseWorkerHealth(value: unknown): KafkaConnectWorkerHealth {
  const health = asRecord(value);
  if (health === undefined ||
    (health['status'] !== 'healthy' && health['status'] !== 'starting' && health['status'] !== 'unhealthy') ||
    typeof health['message'] !== 'string') {
    throw new TypeError('Kafka Connect returned an invalid worker health response');
  }
  return { status: health['status'], message: health['message'] };
}
