// Verify an operator-selected file. A registry URI never selects what to read.
// Only a digest-matched manifest can nominate sibling files. Never load a model.
import { createHash } from 'node:crypto';
import { constants } from 'node:fs';
import { lstat, open, realpath } from 'node:fs/promises';
import { dirname, join, resolve } from 'node:path';

const sha256 = value => typeof value === 'string' && /^[0-9a-f]{64}$/.test(value);
const object = value => value !== null && typeof value === 'object' && !Array.isArray(value);
const maxManifest = 1024 * 1024;

async function readLocal(path, manifest = false) {
  const stat = await lstat(path);
  if (!stat.isFile() || !stat.size || (manifest && stat.size > maxManifest)) return null;
  const handle = await open(path, constants.O_RDONLY | constants.O_NOFOLLOW | constants.O_NONBLOCK);
  try {
    const opened = await handle.stat();
    if (!opened.isFile() || opened.dev !== stat.dev || opened.ino !== stat.ino) return null;
    const hash = createHash('sha256');
    const chunks = [];
    let size = 0;
    for await (const bytes of handle.createReadStream({ autoClose: false })) {
      size += bytes.length;
      if (size > stat.size) return null;
      hash.update(bytes);
      if (manifest) chunks.push(bytes);
    }
    if (size !== stat.size) return null;
    return { digest: hash.digest('hex'), size, data: manifest ? Buffer.concat(chunks) : undefined };
  } finally {
    await handle.close();
  }
}

export async function verifyModelBytes(expectedDigest, input) {
  const { kind, path } = input ?? {};
  let digest = null;
  const result = status => ({ status, kind, digest });
  if (!['file', 'manifest'].includes(kind)) return { status: 'invalid', kind: null, digest };
  if (!sha256(expectedDigest) || typeof path !== 'string' || !path || path.split('/').includes('..')
    || path.includes('\0') || path.includes('://')) return result('invalid');
  try {
    const file = resolve(path);
    const dir = dirname(file);
    if (await realpath(dir) !== dir) return result('invalid');
    const top = await readLocal(file, kind === 'manifest');
    if (!top) return result('invalid');
    digest = top.digest;
    if (digest !== expectedDigest) return result('mismatch');
    if (kind === 'file') return result('verified');

    const manifest = JSON.parse(new TextDecoder('utf-8', { fatal: true }).decode(top.data));
    if (!object(manifest) || !object(manifest.files) || typeof manifest.study_id !== 'string'
      || !/^[A-Za-z0-9][A-Za-z0-9_.:-]{0,255}$/.test(manifest.study_id)) return result('invalid');
    const entries = Object.entries(manifest.files);
    if (!entries.length) return result('invalid');
    for (const [name, record] of entries) {
      if (!/^[A-Za-z0-9_][A-Za-z0-9_.-]*$/.test(name) || !object(record) || !sha256(record.sha256)
        || !Number.isSafeInteger(record.size_bytes) || record.size_bytes < 1) return result('invalid');
      const member = await readLocal(join(dir, name));
      if (!member) return result('invalid');
      if (member.size !== record.size_bytes || member.digest !== record.sha256) return result('mismatch');
    }
    return { ...result('verified'), studyId: manifest.study_id, members: entries.length };
  } catch (error) {
    // Never return local paths, parser diagnostics or raw bytes.
    return result(['ENOENT', 'EACCES', 'EPERM', 'EIO'].includes(error.code) ? 'unavailable' : 'invalid');
  }
}
