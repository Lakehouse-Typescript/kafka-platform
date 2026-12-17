import { execFileSync } from 'node:child_process';
import { mkdtemp, readdir, rm, writeFile } from 'node:fs/promises';
import { delimiter, join, resolve } from 'node:path';
import { tmpdir } from 'node:os';
import { fileURLToPath } from 'node:url';

const distributionPath = process.argv[2];
if (!distributionPath) {
  throw new Error('Usage: node scripts/update-kafka-schema-vectors.mjs <apache-kafka-4.4.0-distribution>');
}

const librariesPath = resolve(distributionPath, 'libs');
if (!(await readdir(librariesPath)).includes('kafka-clients-4.4.0.jar')) {
  throw new Error('The distribution must contain kafka-clients-4.4.0.jar');
}

const repositoryRoot = fileURLToPath(new URL('..', import.meta.url));
const sourcePath = resolve(repositoryRoot, 'scripts/reference/Kafka44SchemaVectors.java');
const outputPath = resolve(repositoryRoot, 'test/fixtures/kafka-4.4.0-schema-vectors.json');
const classPath = librariesPath + '/*';
const temporaryDirectory = await mkdtemp(join(tmpdir(), 'kafka-schema-reference-'));

try {
  execFileSync('javac', ['-classpath', classPath, '-d', temporaryDirectory, sourcePath], { stdio: 'pipe' });
  const output = execFileSync(
    'java',
    ['-classpath', classPath + delimiter + temporaryDirectory, 'Kafka44SchemaVectors'],
    { encoding: 'utf8' },
  );
  const seen = new Set();
  const vectors = output.trim().split(/\r?\n/u).map((line) => {
    const [key, version, direction, hex, ...extra] = line.split('\t');
    const identity = [key, version, direction].join(':');
    if (extra.length || !/^\d+$/u.test(key) || !/^\d+$/u.test(version) ||
        !['request', 'response'].includes(direction) || !/^(?:[0-9a-f]{2})*$/u.test(hex) || seen.has(identity)) {
      throw new Error('Kafka schema-vector generator returned an invalid row');
    }
    seen.add(identity);
    return [Number(key), Number(version), direction, hex];
  });
  const reference = {
    source: 'Apache Kafka 4.4.0 kafka-clients',
    revision: '1156b2752aaa28eafc0b4c4d387e63356793268d',
    serializer: 'Kafka schema values read by generated messages and serialized with MessageUtil',
  };
  const header = JSON.stringify(reference, null, 2).slice(0, -2);
  const rows = vectors.map((vector) => '    ' + JSON.stringify(vector)).join(',\n');
  await writeFile(outputPath, header + ',\n  "vectors": [\n' + rows + '\n  ]\n}\n');
  process.stdout.write('Wrote Kafka 4.4.0 schema vectors to ' + outputPath + '\n');
} finally {
  await rm(temporaryDirectory, { recursive: true, force: true });
}
