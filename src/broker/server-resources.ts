export async function closeResourcesInOrder(
  closeActions: readonly (() => void | Promise<void>)[],
): Promise<void> {
  let failed = false;
  let lastFailure: unknown;
  for (const close of closeActions) {
    try {
      await close();
    } catch (cause) {
      failed = true;
      lastFailure = cause;
    }
  }
  if (failed) {
    throw lastFailure;
  }
}

export async function waitForAllClosures(operations: Iterable<Promise<void>>): Promise<void> {
  const results = await Promise.allSettled(operations);
  const failure = results.find((result) => result.status === 'rejected');
  if (failure?.status === 'rejected') {
    throw failure.reason;
  }
}
