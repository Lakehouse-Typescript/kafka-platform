import assert from 'node:assert/strict';
import { test } from 'node:test';
import {
  KafkaBrokerError, isKafkaBrokerError,
} from 'kafka-platform/errors';
import { isKafkaBrokerError as fromRoot } from 'kafka-platform';

test('isKafkaBrokerError matches the public class and errorCode', () => {
  assert.equal(fromRoot, isKafkaBrokerError);
  const error = new KafkaBrokerError(3, 'Unknown topic or partition');
  assert.ok(isKafkaBrokerError(error));
  assert.ok(isKafkaBrokerError(error, 3));
  assert.ok(isKafkaBrokerError(error, -1, 3));
  assert.equal(isKafkaBrokerError(error, -1), false);
  assert.equal(isKafkaBrokerError({ errorCode: 3 }), false);
  assert.equal(isKafkaBrokerError(null), false);
});
