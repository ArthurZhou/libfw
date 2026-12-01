/**
 * Minimal, dependency-free ZIP writer for the browser-download fallback.
 *
 * When the File System Access API is unavailable, folder downloads are
 * buffered in memory and packed into a single `.zip` archive via
 * {@link createZip}. The archive uses the STORE method (no compression) —
 * the SDK stays dependency-free (no deflate implementation) and CPU cost is
 * negligible. Entries carry the full virtual path (with `/` separators), so
 * extractors recreate the folder structure automatically. Entry names are
 * UTF-8 encoded and the EFS general purpose flag (bit 11) is set in both the
 * local and central headers, so non-ASCII names survive extraction on any
 * platform instead of being decoded with the local OEM code page.
 *
 * @module libfw/zip
 */

/** CRC-32 (IEEE 802.3, reflected) table, generated once. */
const CRC_TABLE = (() => {
  const table = new Uint32Array(256);
  for (let n = 0; n < 256; n += 1) {
    let c = n;
    for (let k = 0; k < 8; k += 1) {
      c = c & 1 ? 0xedb88320 ^ (c >>> 1) : c >>> 1;
    }
    table[n] = c >>> 0;
  }
  return table;
})();

/**
 * Update a running CRC-32 state with a chunk of bytes.
 * Start with `crc = 0xffffffff` and finalize with {@link crc32Final}.
 * @param {number} crc running CRC-32 state
 * @param {Uint8Array} bytes chunk bytes
 * @returns {number} updated CRC-32 state
 */
export function crc32Update(crc, bytes) {
  let c = crc >>> 0;
  for (let i = 0; i < bytes.length; i += 1) {
    c = CRC_TABLE[(c ^ bytes[i]) & 0xff] ^ (c >>> 8);
  }
  return c >>> 0;
}

/**
 * Finalize a running CRC-32 state into an unsigned 32-bit checksum.
 * @param {number} crc running CRC-32 state
 * @returns {number} unsigned 32-bit CRC
 */
export function crc32Final(crc) {
  return (crc ^ 0xffffffff) >>> 0;
}

/**
 * Compute the CRC-32 checksum of a byte array.
 * @param {Uint8Array} bytes
 * @returns {number} unsigned 32-bit CRC
 */
function crc32(bytes) {
  return crc32Final(crc32Update(0xffffffff, bytes));
}

/**
 * Pack a list of files into a ZIP `Blob` (STORE method).
 *
 * Each entry may supply either a contiguous `data: Uint8Array` or a list of
 * `chunks: Uint8Array[]` (optionally with precomputed `size` and `crc`) so
 * callers avoid concatenating large files in memory.
 *
 * @param {Array<{name: string, data?: Uint8Array, chunks?: Uint8Array[], size?: number, crc?: number}>} entries
 *        `name` is the virtual path inside the archive (`/` separators).
 * @returns {Blob} `application/zip` blob
 */
export function createZip(entries) {
  const encoder = new TextEncoder();
  const body = [];
  const central = [];
  let offset = 0;

  // Classic 32-bit ZIP fields (no ZIP64): fail loudly if any limit is exceeded.
  const MAX_U32 = 0xffffffff;
  const MAX_U16 = 0xffff;
  if (entries.length > MAX_U16) {
    throw new Error(`too many zip entries: ${entries.length} > ${MAX_U16}`);
  }

  for (const entry of entries) {
    const nameBytes = encoder.encode(entry.name);
    if (nameBytes.length > MAX_U16) {
      throw new Error(`zip entry name too long: ${entry.name.slice(0, 64)}…`);
    }

    let chunks;
    let size;
    let crc;
    if (Array.isArray(entry.chunks)) {
      chunks = entry.chunks;
      size = entry.size !== undefined ? entry.size : chunks.reduce((n, c) => n + c.length, 0);
      if (entry.crc !== undefined) {
        crc = entry.crc >>> 0;
      } else {
        let running = 0xffffffff;
        for (const chunk of chunks) {
          running = crc32Update(running, chunk);
        }
        crc = crc32Final(running);
      }
    } else {
      const data = entry.data || new Uint8Array(0);
      chunks = data.length > 0 ? [data] : [];
      size = data.length;
      crc = entry.crc !== undefined ? entry.crc >>> 0 : crc32(data);
    }

    if (size > MAX_U32) {
      throw new Error('zip entry exceeds the 4 GiB limit of this writer');
    }

    // Local file header (30 bytes + name).
    const local = new Uint8Array(30 + nameBytes.length);
    const dv = new DataView(local.buffer);
    dv.setUint32(0, 0x04034b50, true); // "PK\x03\x04"
    dv.setUint16(4, 20, true); // version needed to extract
    dv.setUint16(6, 0x0800, true); // general purpose flags (bit 11 = EFS, UTF-8)
    dv.setUint16(8, 0, true); // compression method: STORE
    dv.setUint16(10, 0, true); // last mod time
    dv.setUint16(12, 0x0021, true); // last mod date (1980-01-01)
    dv.setUint32(14, crc, true);
    dv.setUint32(18, size, true); // compressed size
    dv.setUint32(22, size, true); // uncompressed size
    dv.setUint16(26, nameBytes.length, true);
    dv.setUint16(28, 0, true); // extra field length
    local.set(nameBytes, 30);

    body.push(local);
    for (const chunk of chunks) {
      body.push(chunk);
    }
    central.push({ nameBytes, crc, size, offset });
    offset += local.length + size;
    if (offset > MAX_U32) {
      throw new Error('zip archive exceeds the 4 GiB limit of this writer');
    }
  }

  // Central directory.
  const dir = [];
  let cdSize = 0;
  for (const c of central) {
    const cd = new Uint8Array(46 + c.nameBytes.length);
    const dv = new DataView(cd.buffer);
    dv.setUint32(0, 0x02014b50, true); // "PK\x01\x02"
    dv.setUint16(4, 20, true); // version made by
    dv.setUint16(6, 20, true); // version needed to extract
    dv.setUint16(8, 0x0800, true); // flags (bit 11 = EFS, UTF-8 names)
    dv.setUint16(10, 0, true); // method: STORE
    dv.setUint16(12, 0, true); // mod time
    dv.setUint16(14, 0x0021, true); // mod date
    dv.setUint32(16, c.crc, true);
    dv.setUint32(20, c.size, true); // compressed size
    dv.setUint32(24, c.size, true); // uncompressed size
    dv.setUint16(28, c.nameBytes.length, true);
    dv.setUint16(30, 0, true); // extra field length
    dv.setUint16(32, 0, true); // comment length
    dv.setUint16(34, 0, true); // disk number start
    dv.setUint16(36, 0, true); // internal file attributes
    dv.setUint32(38, 0, true); // external file attributes
    dv.setUint32(42, c.offset, true); // local header offset
    cd.set(c.nameBytes, 46);
    dir.push(cd);
    cdSize += cd.length;
  }
  if (cdSize > MAX_U32) {
    throw new Error('zip central directory exceeds the 4 GiB limit of this writer');
  }

  const cdOffset = offset;

  // End of central directory record (22 bytes).
  const eocd = new Uint8Array(22);
  const edv = new DataView(eocd.buffer);
  edv.setUint32(0, 0x06054b50, true); // "PK\x05\x06"
  edv.setUint16(4, 0, true); // disk number
  edv.setUint16(6, 0, true); // disk with central dir
  edv.setUint16(8, central.length, true); // entries on this disk
  edv.setUint16(10, central.length, true); // total entries
  edv.setUint32(12, cdSize, true); // central dir size
  edv.setUint32(16, cdOffset, true); // central dir offset
  edv.setUint16(20, 0, true); // comment length

  return new Blob([...body, ...dir, eocd], { type: 'application/zip' });
}
