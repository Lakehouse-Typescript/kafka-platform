import { commandName, printVersion } from './cli-arguments.js';
import type { KafkaConnectWorkerMode } from '../connect/worker.js';
import { launchKafkaConnectWorker } from '../connect/worker.js';

function showHelp(mode: KafkaConnectWorkerMode): void {
  const tail = mode === 'standalone' ? ' [connector-config ...]' : ' [options]';
  const example = {
    standalone: './connect-standalone.properties ./orders.properties',
    distributed: './connect-distributed.properties',
    'mirror-maker': './mirror-maker.properties',
  }[mode];
  process.stdout.write(
    `Usage: ${commandName} <worker-config>${tail}\n\n` +
    `Example:\n  ${commandName} ${example}\n\n` +
    'Start the Apache Kafka Connect worker from the Kafka distribution in KAFKA_CONNECT_HOME.\n' +
    'All arguments after the worker config are passed to the distribution launcher.\n\n' +
    '  -h, --help  Show this help\n' +
    '  --version   Print the installed version\n',
  );
}

export function runKafkaConnectWorkerCommand(mode: KafkaConnectWorkerMode, args: readonly string[]): void {
  if (args.length === 0 || args[0] === '--help' || args[0] === '-h') {
    showHelp(mode);
    return;
  }
  if (args.length === 1 && args[0] === '--version') {
    printVersion();
    return;
  }
  if (args[0]?.startsWith('-')) {
    process.stderr.write(`${commandName}: Unknown option ${args[0]}\nRun ${commandName} --help for usage.\n`);
    process.exitCode = 1;
    return;
  }
  const [config, ...workerArgs] = args;
  if (config === undefined) {
    showHelp(mode);
    process.exitCode = 2;
    return;
  }

  let child: ReturnType<typeof launchKafkaConnectWorker> | undefined;
  let launchFailed = false;
  const forwardInterrupt = (): void => {
    child?.kill('SIGINT');
  };
  const forwardTermination = (): void => {
    child?.kill('SIGTERM');
  };
  const cleanup = (): void => {
    process.off('SIGINT', forwardInterrupt);
    process.off('SIGTERM', forwardTermination);
  };
  process.once('SIGINT', forwardInterrupt);
  process.once('SIGTERM', forwardTermination);
  try {
    child = launchKafkaConnectWorker({ mode, config, args: workerArgs });
  } catch (cause) {
    cleanup();
    process.stderr.write(`${cause instanceof Error ? cause.message : String(cause)}\n`);
    process.exitCode = 1;
    return;
  }
  child.once('error', (cause) => {
    launchFailed = true;
    cleanup();
    process.stderr.write(`${cause.message}\n`);
    process.exitCode = 1;
  });
  child.once('close', (code, signal) => {
    cleanup();
    if (launchFailed) {
      return;
    }
    if (code !== null) {
      process.exitCode = code;
    } else if (signal === 'SIGINT') {
      process.exitCode = 130;
    } else if (signal === 'SIGTERM') {
      process.exitCode = 143;
    } else {
      process.exitCode = 1;
    }
  });
}
