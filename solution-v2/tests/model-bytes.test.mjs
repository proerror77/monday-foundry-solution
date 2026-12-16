import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import { mkdtempSync, realpathSync, rmSync, symlinkSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { verifyModelBytes } from '../integrations/model-bytes.mjs';

const sha = bytes => createHash('sha256').update(bytes).digest('hex');
const bytes = Buffer.from([0, 255, 42]);
const record = { size_bytes: bytes.length, sha256: sha(bytes) };

function files(t) {
  const dir = mkdtempSync(join(realpathSync(tmpdir()), 'verify-bytes-'));
  t.after(() => rmSync(dir, { recursive: true, force: true }));
  const write = (name, data) => {
    const path = join(dir, name);
    writeFileSync(path, data);
    return path;
  };
  const check = (files, study_id = 'synthetic-study') => {
    const text = JSON.stringify({ study_id, files });
    return verifyModelBytes(sha(text), { kind: 'manifest', path: write('manifest.json', text) });
  };
  return { dir, write, check };
}

test('checks binary bytes and returns no local path or archive payload', async t => {
  const { dir, write } = files(t);
  const input = { kind: 'file', path: write('bundle.tar.gz', bytes) };
  assert.deepEqual(await verifyModelBytes(sha(bytes), input), { kind: 'file', status: 'verified', digest: sha(bytes) });
  assert.equal((await verifyModelBytes(sha('other'), input)).status, 'mismatch');
  assert.equal((await verifyModelBytes('bad', input)).status, 'invalid');
  for (const path of [dir, write('empty', ''), 'https://example.invalid/model', dir + '/../file']) {
    assert.equal((await verifyModelBytes(sha(''), { kind: 'file', path })).status, 'invalid');
  }
  assert.deepEqual(await verifyModelBytes(sha(bytes), { kind: 'file', path: join(dir, 'absent') }),
    { status: 'unavailable', digest: null, kind: 'file' });
});

test('checks the manifest before siblings and requires all sizes and digests to match', async t => {
  const { write, check } = files(t);
  const filesMap = { 'a.bin': record, 'b.bin': record };
  const text = JSON.stringify({ study_id: 'synthetic-study', files: filesMap });
  const path = write('manifest.json', text);
  assert.equal((await verifyModelBytes(sha('other'), { kind: 'manifest', path })).status, 'mismatch');
  write('a.bin', bytes);
  assert.equal((await check(filesMap)).status, 'unavailable');
  write('b.bin', bytes);
  assert.deepEqual(await check(filesMap), {
    status: 'verified', digest: sha(text), kind: 'manifest', studyId: 'synthetic-study', members: 2,
  });
  assert.equal((await check({ b: { ...record, size_bytes: 0 } })).status, 'invalid');
  assert.equal((await check({ 'b.bin': { ...record, size_bytes: 7 } })).status, 'mismatch');
  write('b.bin', Buffer.from([0, 255, 1]));
  assert.equal((await check(filesMap)).status, 'mismatch');
});

test('rejects malformed JSON, unsafe member names, symlinks, missing data and empty manifests', async t => {
  const { dir, write, check } = files(t);
  const path = write('target.bin', bytes);
  const link = join(dir, 'symlink');
  symlinkSync(path, link);
  assert.equal((await verifyModelBytes(sha(bytes), { kind: 'file', path: link })).status, 'invalid');
  for (const name of ['symlink', '../target.bin', 'sub/target.bin', '..\\target.bin', path]) {
    assert.equal((await check({ [name]: record })).status, 'invalid');
  }
  for (const value of [{}, [], null, { key: {} }, { key: { ...record, sha256: 'bad' } }]) {
    assert.equal((await check(value)).status, 'invalid');
  }
  assert.equal((await check({ 'target.bin': record }, '/local/path')).status, 'invalid');
  const raw = 'private invalid text';
  assert.deepEqual(await verifyModelBytes(sha(raw), { kind: 'manifest', path: write('invalid.json', raw) }),
    { kind: 'manifest', status: 'invalid', digest: sha(raw) });
});
