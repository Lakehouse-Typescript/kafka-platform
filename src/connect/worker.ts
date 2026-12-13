import { spawn, type ChildProcess, type StdioOptions } from 'node:child_process';
import { accessSync, constants, statSync } from 'node:fs';
import { isAbsolute, join, resolve } from 'node:path';

export type KafkaConnectWorkerMode = 'distributed' | 'standalone' | 'mirror-maker';

export interface KafkaConnectWorkerLaunchOptions {
  readonly mode: KafkaConnectWorkerMode;
  readonly config: string;
  readonly home?: string;
  readonly args?: readonly string[];
  readonly cwd?: string;
  readonly env?: Readonly<Record<string, string>>;
  readonly stdio?: StdioOptions;
}

const launcherNames: Readonly<Record<KafkaConnectWorkerMode, string>> = {
  distributed: 'connect-distributed',
  standalone: 'connect-standalone',
  'mirror-maker': 'connect-mirror-maker',
};

function assertReadableFile(path: string, description: string): void {
  try {
    accessSync(path, constants.R_OK);
    if (!statSync(path).isFile()) {
      throw new Error();
    }
  } catch {
    throw new Error(`${description} is not a readable file: ${path}`);
  }
}

function resolveLauncher(home: string, mode: KafkaConnectWorkerMode): string {
  const launcherName = launcherNames[mode];
  const candidates = process.platform === 'win32'
    ? [
      join(home, 'bin', 'windows', `${launcherName}.bat`),
      join(home, 'bin', `${launcherName}.bat`),
    ]
    : [join(home, 'bin', `${launcherName}.sh`)];
  const launcher = candidates.find((candidate) => {
    try {
      accessSync(candidate, process.platform === 'win32' ? constants.R_OK : constants.X_OK);
      return statSync(candidate).isFile();
    } catch {
      return false;
    }
  });
  if (launcher === undefined) {
    throw new Error(
      `Kafka Connect ${mode} launcher was not found under ${home}; ` +
      `expected ${process.platform === 'win32' ? `${launcherName}.bat` : `${launcherName}.sh`} in the Kafka distribution bin directory`,
    );
  }
  return launcher;
}

function windowsCommandArgument(value: string): string {
  if ([...value].some((character) => {
    const code = character.codePointAt(0) ?? 0;
    return code < 0x20 || '"%&|<>^!()'.includes(character);
  })) {
    throw new Error(
      'Kafka Connect arguments on Windows cannot contain quotes, control characters, or cmd.exe metacharacters',
    );
  }
  return `"${value}"`;
}

/**
 * Starts an Apache Kafka Connect worker from an installed Kafka distribution.
 * Relative configuration paths are resolved from the caller's working directory.
 */
export function launchKafkaConnectWorker(options: KafkaConnectWorkerLaunchOptions): ChildProcess {
  if (!Object.hasOwn(launcherNames, options.mode)) {
    throw new Error(`Unsupported Kafka Connect worker mode: ${String(options.mode)}`);
  }
  if (typeof options.config !== 'string' || options.config.trim().length === 0) {
    throw new Error('Kafka Connect worker configuration path must not be empty');
  }
  const configuredHome = options.home ?? process.env['KAFKA_CONNECT_HOME'];
  if (configuredHome === undefined || configuredHome.trim().length === 0) {
    throw new Error('Set KAFKA_CONNECT_HOME or pass home to locate the Apache Kafka distribution');
  }
  const home = resolve(configuredHome);
  const launcher = resolveLauncher(home, options.mode);
  const configPath = isAbsolute(options.config) ? options.config : resolve(options.config);
  assertReadableFile(configPath, 'Kafka Connect worker configuration');
  const args = [configPath, ...(options.args ?? [])];
  if (args.some((argument) => argument.includes('\0'))) {
    throw new Error('Kafka Connect arguments cannot contain a null character');
  }

  const spawnOptions = {
    ...(options.cwd === undefined ? {} : { cwd: options.cwd }),
    env: { ...process.env, ...options.env },
    stdio: options.stdio ?? 'inherit',
  };

  if (process.platform === 'win32') {
    const command = [windowsCommandArgument(launcher), ...args.map(windowsCommandArgument)].join(' ');
    return spawn(command, { ...spawnOptions, shell: true });
  }
  return spawn(launcher, args, { ...spawnOptions, shell: false });
}
