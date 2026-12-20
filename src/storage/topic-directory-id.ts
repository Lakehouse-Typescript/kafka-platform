import { randomBytes } from 'node:crypto';
import { link, mkdir, open, readFile, readdir, unlink } from 'node:fs/promises';
import { dirname, join } from 'node:path';
import { KafkaProtocolError } from '../errors.js';
import { encodeKafkaUuid } from '../protocol/uuid.js';
import { syncDirectory } from './filesystem.js';

const markerName = '.topic-id';

export async function inspectTopicDirectory(directory: string): Promise<{
  readonly exists: boolean;
  readonly topicId: string | undefined;
}> {
  try {
    const topicId = await readFile(join(directory, markerName), 'utf8');
    encodeKafkaUuid(topicId, 'Kafka topic directory ID');
    return { exists: true, topicId };
  } catch (cause) {
    if ((cause as NodeJS.ErrnoException).code !== 'ENOENT') {
      throw cause;
    }
  }
  try {
    await readdir(directory);
    return { exists: true, topicId: undefined };
  } catch (cause) {
    if ((cause as NodeJS.ErrnoException).code === 'ENOENT') {
      return { exists: false, topicId: undefined };
    }
    throw cause;
  }
}

export async function ensureTopicDirectoryId(directory: string, topicId: string): Promise<void> {
  encodeKafkaUuid(topicId, 'Kafka topic directory ID');
  await mkdir(directory, { recursive: true });
  const existing = await inspectTopicDirectory(directory);
  if (existing.topicId !== undefined) {
    if (existing.topicId !== topicId) {
      throw new KafkaProtocolError(`Kafka topic directory ${directory} belongs to another topic ID`);
    }
    return;
  }

  const marker = join(directory, markerName);
  const temporary = join(directory, `${markerName}.${randomBytes(8).toString('hex')}.tmp`);
  const file = await open(temporary, 'wx', 0o600);
  try {
    try {
      await file.writeFile(topicId);
      await file.sync();
    } finally {
      await file.close();
    }
    try {
      await link(temporary, marker);
    } catch (cause) {
      if ((cause as NodeJS.ErrnoException).code !== 'EEXIST') {
        throw cause;
      }
      if ((await inspectTopicDirectory(directory)).topicId !== topicId) {
        throw new KafkaProtocolError(`Kafka topic directory ${directory} belongs to another topic ID`);
      }
    }
  } finally {
    await unlink(temporary).catch(() => undefined);
  }
  await syncDirectory(directory);
  await syncDirectory(dirname(directory));
  await syncDirectory(dirname(dirname(directory)));
}
