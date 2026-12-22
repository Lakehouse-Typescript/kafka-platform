import { randomBytes } from 'node:crypto';
import { link, rename, rm } from 'node:fs/promises';

export interface KafkaDelayedFileDeletion {
  readonly path: string;
  readonly deleteAfterMs: bigint;
}

const maximumTimeoutMs = 0x7fff_ffff;
const pendingDeletions = new Map<string, KafkaDelayedFileDeletion>();
const deletionHeap: KafkaDelayedFileDeletion[] = [];
let deletionTimer: NodeJS.Timeout | undefined;

function compareDeletions(left: KafkaDelayedFileDeletion, right: KafkaDelayedFileDeletion): number {
  if (left.deleteAfterMs < right.deleteAfterMs) {
    return -1;
  }
  if (left.deleteAfterMs > right.deleteAfterMs) {
    return 1;
  }
  return 0;
}

function pushDeletion(deletion: KafkaDelayedFileDeletion): void {
  deletionHeap.push(deletion);
  let index = deletionHeap.length - 1;
  while (index > 0) {
    const parentIndex = Math.floor((index - 1) / 2);
    const parent = deletionHeap[parentIndex];
    const current = deletionHeap[index];
    if (!parent || !current || compareDeletions(parent, current) <= 0) {
      break;
    }
    deletionHeap[parentIndex] = current;
    deletionHeap[index] = parent;
    index = parentIndex;
  }
}

function popDeletion(): KafkaDelayedFileDeletion | undefined {
  const first = deletionHeap[0];
  const last = deletionHeap.pop();
  if (!first || !last || deletionHeap.length === 0) {
    return first;
  }
  deletionHeap[0] = last;
  let index = 0;
  while (true) {
    const leftIndex = index * 2 + 1;
    const rightIndex = leftIndex + 1;
    const left = deletionHeap[leftIndex];
    const right = deletionHeap[rightIndex];
    let smallestIndex = index;
    const smallest = deletionHeap[smallestIndex];
    if (left && smallest && compareDeletions(left, smallest) < 0) {
      smallestIndex = leftIndex;
    }
    const currentSmallest = deletionHeap[smallestIndex];
    if (right && currentSmallest && compareDeletions(right, currentSmallest) < 0) {
      smallestIndex = rightIndex;
    }
    if (smallestIndex === index) {
      break;
    }
    const current = deletionHeap[index];
    const next = deletionHeap[smallestIndex];
    if (!current || !next) {
      break;
    }
    deletionHeap[index] = next;
    deletionHeap[smallestIndex] = current;
    index = smallestIndex;
  }
  return first;
}

function discardStaleDeletions(): void {
  while (deletionHeap[0] && pendingDeletions.get(deletionHeap[0].path) !== deletionHeap[0]) {
    popDeletion();
  }
}

function armDeletionTimer(): void {
  discardStaleDeletions();
  const next = deletionHeap[0];
  if (!next) {
    if (deletionTimer) {
      clearTimeout(deletionTimer);
      deletionTimer = undefined;
    }
    return;
  }
  if (deletionTimer) {
    clearTimeout(deletionTimer);
  }
  const remainingMs = next.deleteAfterMs - BigInt(Date.now());
  const timeoutMs = remainingMs <= 0n
    ? 0
    : Number(remainingMs > BigInt(maximumTimeoutMs) ? BigInt(maximumTimeoutMs) : remainingMs);
  deletionTimer = setTimeout(() => {
    deletionTimer = undefined;
    void deleteDueFiles();
  }, timeoutMs);
  deletionTimer.unref();
}

async function deleteDueFiles(): Promise<void> {
  const now = BigInt(Date.now());
  const due: KafkaDelayedFileDeletion[] = [];
  while (due.length < 256) {
    discardStaleDeletions();
    const next = deletionHeap[0];
    if (!next || next.deleteAfterMs > now) {
      break;
    }
    const deletion = popDeletion();
    if (deletion && pendingDeletions.get(deletion.path) === deletion) {
      pendingDeletions.delete(deletion.path);
      due.push(deletion);
    }
  }
  const results = await Promise.allSettled(due.map(({ path }) => rm(path, { force: true, recursive: true })));
  for (const [index, result] of results.entries()) {
    const deletion = due[index];
    if (result.status === 'rejected' && deletion) {
      scheduleDelayedDeletion(deletion.path, BigInt(Date.now()) + 1000n);
    }
  }
  armDeletionTimer();
}

export function scheduleDelayedDeletion(path: string, deleteAfterMs: bigint): void {
  const deletion = { path, deleteAfterMs };
  pendingDeletions.set(path, deletion);
  pushDeletion(deletion);
  armDeletionTimer();
}

export async function moveToDelayedDeletion(
  path: string,
  delayMs: bigint,
): Promise<KafkaDelayedFileDeletion | undefined> {
  if (delayMs < 0n) {
    throw new RangeError('Kafka file deletion delay must be non-negative');
  }
  const deleteAfterMs = BigInt(Date.now()) + delayMs;
  const tombstonePath = `${path}.deleted.${deleteAfterMs}.${randomBytes(8).toString('hex')}`;
  try {
    await rename(path, tombstonePath);
  } catch (cause) {
    if ((cause as NodeJS.ErrnoException).code === 'ENOENT') {
      return undefined;
    }
    throw cause;
  }
  return { path: tombstonePath, deleteAfterMs };
}

export async function linkToDelayedDeletion(
  path: string,
  delayMs: bigint,
): Promise<KafkaDelayedFileDeletion> {
  if (delayMs < 0n) {
    throw new RangeError('Kafka file deletion delay must be non-negative');
  }
  const deleteAfterMs = BigInt(Date.now()) + delayMs;
  const tombstonePath = `${path}.deleted.${deleteAfterMs}.${randomBytes(8).toString('hex')}`;
  await link(path, tombstonePath);
  return { path: tombstonePath, deleteAfterMs };
}

export function delayedDeletionDeadline(pathName: string): bigint | undefined {
  const delayedSuffix = /\.deleted\.(\d+)\.[0-9a-f]{16}$/u.exec(pathName);
  if (delayedSuffix?.[1] !== undefined) {
    try {
      return BigInt(delayedSuffix[1]);
    } catch {
      return undefined;
    }
  }
  return /\.deleted\.[0-9a-f]{16}$/u.test(pathName) ? 0n : undefined;
}
