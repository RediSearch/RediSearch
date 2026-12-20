/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
 */
import assert from 'node:assert/strict';
import { test } from 'node:test';
import { countTokens, PRESSURE, sizeBand, sizeLimits, sizePressure } from '../size.ts';

test('syntax counts ignore layout and comments, keep literals atomic, and recover errors', async () => {
  for (const source of ['fn f() { 1 }', '/* words */ fn long_name ( ) {\n 1 // more words\n}'])
    assert.equal(await countTokens(source, 'lib.rs'), 7);
  assert.equal(await countTokens('let s = r###"a long /* literal */"###;', 'lib.rs'), 5);
  assert.equal(await countTokens('x = "# not a comment" # a comment', 'test.py'), 3);
  assert.equal(await countTokens('int x; // a comment', 'lib.c'), 3);
  assert.equal(await countTokens('int x; /* a comment */', 'test.cpp'), 3);
  assert.equal(await countTokens('@@@@', 'broken.rs'), 4);
  // The recovered C tree includes its synthetic missing semicolon.
  assert.equal(await countTokens('int value', 'broken.h'), 3);
  assert.equal(await countTokens('key = "value" # comment', 'Cargo.toml'), 3);
  assert.equal(await countTokens('binary\0data', 'image.bin'), 0);
});

test('pressure uses the calibrated boundaries plus fixed room for tiny ports', () => {
  assert.deepEqual(
    [4480, 4481, 6550, 6551, 9220, 9221].map((n) => sizeBand(n, 1000)),
    ['quiet', 'large', 'large', 'over', 'over', 'far'],
  );
  // Accepted small ports: IDF, query term, empty iterator, then a much larger candidate.
  assert.deepEqual(
    [
      [1266, 103],
      [1062, 149],
      [1072, 155],
      [2300, 103],
    ].map(([n, c]) => sizeBand(n, c)),
    ['quiet', 'quiet', 'quiet', 'far'],
  );
});

test('granted tokens raise every size limit alike', () => {
  assert.deepEqual(sizeLimits(1000, 500), { quiet: 4980, large: 7050, over: 9720 });
  assert.deepEqual(
    [4980, 4981, 7051, 9721].map((n) => sizeBand(n, 1000, 500)),
    ['quiet', 'large', 'over', 'far'],
  );
});

test('pressure names the largest growers without leaking measurements and sharpens on repeats', () => {
  const files = ['src/lib.rs', 'tests/test.py'];
  assert.equal(sizePressure(files, 'quiet', 0), '');
  for (const band of ['large', 'over', 'far'] as const) {
    const messages = PRESSURE[band].map((_, i) => sizePressure(files, band, i));
    assert.equal(new Set(messages).size, 4);
    for (const message of messages) {
      assert.match(message, /`src\/lib.rs`.*`tests\/test.py`/);
      assert.doesNotMatch(message, /\d|token|budget|band|\[[^\]]+\]/i);
      assert.equal(message, message.toLowerCase());
    }
    assert.equal(sizePressure(files, band, 99), messages.at(-1));
  }
});
