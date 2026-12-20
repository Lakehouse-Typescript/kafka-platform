import assert from 'node:assert/strict';
import { execFile } from 'node:child_process';
import test from 'node:test';
import { fileURLToPath } from 'node:url';
import { promisify } from 'node:util';

const execute = promisify(execFile);

const cases = [
  ['topics', ['--create', '--topic=orders', '--replica-assignment=0:0'], /invalid partition 0/u],
  ['topics', ['--create', '--topic=orders', '--replica-assignment=0:1,2'], /same replication factor/u],
  ['topics', ['--create', '--topic=orders', '--partitions=2', '--replica-assignment=0'], /cannot be combined/u],
  ['topics', ['--alter', '--topic=orders'], /--alter requires --partitions/u],
  ['topics', ['--list', '--config=x=1'], /--config is available with --create/u],
  ['topics', ['--describe', '--topic=orders', '--partitions=1'], /--partitions is available/u],
  ['topics', ['--create', '--topic=orders', '--partitions=0'], /--partitions must be between/u],
  ['topics', ['--create', '--topic=orders', '--config=bad'], /Invalid --config/u],
  ['topics', ['--create', '--topic=orders', '--config=x=1', '--config=x=2'], /duplicate name/u],
  ['topics', ['--list', '--validate-only'], /--validate-only is available/u],
  ['features', ['upgrade', '--release-version=4.4', '--feature=transaction.version=2'], /cannot be combined/u],
  ['features', ['upgrade', '--feature=invalid'], /must use feature=level/u],
  ['features', ['upgrade', '--feature=example=32768'], /invalid INT16 level/u],
  ['features', ['describe', '--dry-run'], /--dry-run is not supported/u],
  ['features', ['upgrade', '--unsafe'], /--unsafe is not supported/u],
  ['get-offsets', ['unexpected'], /does not accept positional/u],
  ['get-offsets', ['--topic-partitions=orders:0', '--topic=orders'], /cannot be used/u],
  ['get-offsets', ['--time=-999'], /supported negative Kafka offset mode/u],
  ['get-offsets', ['--time=9223372036854775808'], /exceeds the Kafka INT64 range/u],
  ['get-offsets', [], /requires at least one --bootstrap-server/u],
  ['streams-application-reset', ['--application-id=app', '--to-earliest', '--to-latest'], /Choose one input offset target/u],
  ['streams-application-reset', ['--application-id=app', '--input-topics=orders', '--intermediate-topics=orders',
    '--to-earliest'], /both an input topic and an intermediate topic/u],
  ['streams-application-reset', ['--application-id=app', '--to-offset=-1'], /must not be negative/u],
  ['streams-application-reset', ['--application-id=app', '--shift-by=9223372036854775808'], /outside the supported INT64 range/u],
  ['streams-application-reset', ['--application-id=app', '--to-datetime=invalid'], /valid date and time/u],
  ['streams-application-reset', ['--application-id=app', '--by-duration=invalid'], /--by-duration/u],
  ['streams-application-reset', ['--application-id=app', '--command-config=a', '--config-file=b'], /Choose either --command-config/u],
  ['streams-application-reset', ['--application-id=app', '--input-topics=orders,orders'], /non-empty and unique/u],
  ['producer-perf-test', [], /--topic is required/u],
  ['producer-perf-test', ['--topic=orders'], /--num-records is required/u],
  ['producer-perf-test', ['--topic=orders', '--num-records=1'], /--throughput is required/u],
  ['producer-perf-test', ['--topic=orders', '--num-records=1', '--throughput=-1'], /Choose exactly one/u],
  ['producer-perf-test', ['--topic=orders', '--num-records=1', '--throughput=-1', '--payload-monotonic',
    '--key-distribution=invalid'], /--key-distribution must be/u],
  ['producer-perf-test', ['--topic=orders', '--num-records=1', '--throughput=-1', '--payload-monotonic',
    '--key-distribution=range'], /--record-key-range is required/u],
  ['producer-perf-test', ['--topic=orders', '--num-records=1', '--throughput=-1', '--payload-monotonic',
    '--record-key-range=5'], /--record-key-range requires/u],
  ['transactions', ['find-hanging'], /requires either --topic or --broker-id/u],
  ['transactions', ['find-hanging', '--broker-id=1', '--partition=0'], /--partition requires --topic/u],
  ['transactions', ['find-hanging', '--topic=orders', '--partition=bad'], /--partition must be an integer/u],
  ['transactions', ['list', '--state-filter='], /--state-filter values must not be empty/u],
  ['transactions', ['list', '--producer-id-filter=bad'], /--producer-id-filter must be an integer/u],
  ['console-consumer', ['--bootstrap-server=localhost:9092', '--topic=orders', '--include='], /--include must contain/u],
  ['console-consumer', ['--bootstrap-server=localhost:9092', '--topic=orders', '--offset=1'], /--offset requires --partition/u],
  ['console-consumer', ['--bootstrap-server=localhost:9092', '--topic=orders', '--partition=0', '--offset=1',
    '--from-beginning'], /Choose either --from-beginning or --offset/u],
  ['console-producer', ['--bootstrap-server=,', '--topic=orders'], /--bootstrap-server must include/u],
];

test('command line validation reports invalid options before connecting', { timeout: 120_000 }, async () => {
  let next = 0;
  const failures = [];
  await Promise.all(Array.from({ length: 4 }, async () => {
    for (;;) {
      const entry = cases[next++];
      if (!entry) {return;}
      const [command, args, expected] = entry;
      const path = fileURLToPath(new URL(`../dist/bin/kafka-${command}.js`, import.meta.url));
      const connection = command === 'transactions' ? ['--bootstrap-server=localhost:9092'] : [];
      try {
        await assert.rejects(execute(process.execPath, [path, ...connection, ...args], { timeout: 10_000 }), (error) => {
          assert.equal(error.code, 1, `${command} ${args.join(' ')}: ${error.stderr}`);
          assert.match(error.stderr, expected, `${command} ${args.join(' ')}`);
          return true;
        });
      } catch (error) {
        failures.push(`${command} ${args.join(' ')}: ${error.message}`);
      }
    }
  }));
  assert.deepEqual(failures, []);
});
