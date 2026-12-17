const [table0, table1, table2, table3, table4, table5, table6, table7,
  table8, table9, table10, table11, table12, table13, table14, table15] = createTables();

function createTables(): Uint32Array[] {
  const values = Array.from({ length: 16 }, () => new Uint32Array(256));
  for (let value = 0; value < 256; value += 1) {
    let crc = value;
    for (let bit = 0; bit < 8; bit += 1) {
      crc = (crc & 1) === 1 ? (crc >>> 1) ^ 0x82f6_3b78 : crc >>> 1;
    }
    values[0]![value] = crc >>> 0;
  }
  for (let tableIndex = 1; tableIndex < values.length; tableIndex += 1) {
    const previous = values[tableIndex - 1]!;
    const current = values[tableIndex]!;
    const first = values[0]!;
    for (let value = 0; value < 256; value += 1) {
      const crc = previous[value]!;
      current[value] = (first[crc & 0xff]! ^ (crc >>> 8)) >>> 0;
    }
  }
  return values;
}

export function crc32c(bytes: Uint8Array, previousChecksum = 0): number {
  let crc = (previousChecksum ^ 0xffff_ffff) >>> 0;
  let offset = 0;
  if (bytes.length >= 8) {
    const view = new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength);
    while (offset + 16 <= bytes.length) {
      const first = view.getUint32(offset, true) ^ crc;
      const second = view.getUint32(offset + 4, true);
      const third = view.getUint32(offset + 8, true);
      const fourth = view.getUint32(offset + 12, true);
      crc = (table15![first & 0xff]! ^ table14![(first >>> 8) & 0xff]! ^
        table13![(first >>> 16) & 0xff]! ^ table12![first >>> 24]! ^
        table11![second & 0xff]! ^ table10![(second >>> 8) & 0xff]! ^
        table9![(second >>> 16) & 0xff]! ^ table8![second >>> 24]! ^
        table7![third & 0xff]! ^ table6![(third >>> 8) & 0xff]! ^
        table5![(third >>> 16) & 0xff]! ^ table4![third >>> 24]! ^
        table3![fourth & 0xff]! ^ table2![(fourth >>> 8) & 0xff]! ^
        table1![(fourth >>> 16) & 0xff]! ^ table0![fourth >>> 24]!) >>> 0;
      offset += 16;
    }
    if (offset + 8 <= bytes.length) {
      const first = view.getUint32(offset, true) ^ crc;
      const second = view.getUint32(offset + 4, true);
      crc = (table7![first & 0xff]! ^ table6![(first >>> 8) & 0xff]! ^
        table5![(first >>> 16) & 0xff]! ^ table4![first >>> 24]! ^
        table3![second & 0xff]! ^ table2![(second >>> 8) & 0xff]! ^
        table1![(second >>> 16) & 0xff]! ^ table0![second >>> 24]!) >>> 0;
      offset += 8;
    }
  }
  while (offset < bytes.length) {
    crc = (crc >>> 8) ^ (table0![(crc ^ bytes[offset]!) & 0xff] ?? 0);
    offset += 1;
  }
  return (crc ^ 0xffff_ffff) >>> 0;
}
