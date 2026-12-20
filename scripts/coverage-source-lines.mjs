const base64 = 'ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/';

function readVlq(segment, cursor) {
  let value = 0;
  let factor = 1;
  let digit;
  do {
    digit = base64.indexOf(segment[cursor.index++] ?? '');
    if (digit < 0 || cursor.index > segment.length) {
      throw new Error('Invalid source map mapping.');
    }
    value += (digit & 31) * factor;
    factor *= 32;
  } while (digit & 32);
  return value & 1 ? -(value >> 1) : value >> 1;
}

export function mappedSourceLines(mappings) {
  const linesBySource = new Map();
  let source = 0;
  let line = 0;
  // Source indices and lines are deltas across generated segments.
  for (const generatedLine of mappings.split(';')) {
    for (const segment of generatedLine.split(',')) {
      if (!segment) {continue;}
      const cursor = { index: 0 };
      readVlq(segment, cursor);
      if (cursor.index === segment.length) {continue;}
      source += readVlq(segment, cursor);
      line += readVlq(segment, cursor);
      const lines = linesBySource.get(source) ?? new Set();
      lines.add(line + 1);
      linesBySource.set(source, lines);
    }
  }
  return linesBySource;
}
