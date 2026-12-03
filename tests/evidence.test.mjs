import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import { createHash } from 'node:crypto';
import { existsSync, readFileSync } from 'node:fs';
import { resolve } from 'node:path';
import { test } from 'node:test';
import { daysBetween } from '../src/implementation.mjs';
import { artifacts } from '../scripts/build.mjs';
import { evidence } from '../scripts/import-studies.mjs';

test('imported studies refer only to what is recorded, on real days', () => {
  const ids = key => new Set(evidence[key].map(item => item.id));
  const hypotheses = ids('hypotheses'), costs = ids('costModels'), seen = new Set(), datasets = new Set();
  for (const study of evidence.studies) {
    for (const id of study.tests) assert.ok(hypotheses.has(id), id);
    for (const id of study.buildsOn) assert.ok(seen.has(id), `${study.id} builds on a later or unknown study`);
    for (const d of study.datasets) { if (d.title) datasets.add(d.id); assert.ok(datasets.has(d.id), d.id); }
    const looks = new Map(study.exposures.map(e => [e.id, e]));
    for (const e of study.exposures) assert.ok(daysBetween(e.firstDay, e.lastDay), e.id);
    for (const f of study.findings) {
      assert.ok(looks.has(f.exposure) && hypotheses.has(f.hypothesis) && costs.has(f.costModel), f.id);
      const needed = { walk_forward_oos: 'FOLD_VALIDATION', out_of_sample: 'FOLD_VALIDATION', diagnostic: 'FOLD_VALIDATION', holdout_scored: 'SEALED_HOLDOUT' }[looks.get(f.exposure).role];
      assert.ok(!needed || f.markings.includes(needed), f.id);
    }
    seen.add(study.id);
  }
});

test('only studies whose reports are merged are committed to this public repository', () => {
  for (const study of evidence.studies) {
    assert.equal(study.basis, 'merged_report', study.id);
    assert.match(study.commitSha, /^[a-f0-9]{40}$/, study.id);
    assert.ok(study.evidence.some(e => e.kind === 'report' && e.committed), study.id);
  }
  assert.match(readFileSync(new URL('../.gitignore', import.meta.url), 'utf8'), /^evidence\/local\/$/m);
});

test('no fact about a real host, account, wallet or address is committed to this public repository', () => {
  const root = new URL('../', import.meta.url);
  const files = execFileSync('git', ['ls-files', '--cached', '--others', '--exclude-standard'], { cwd: root, encoding: 'utf8' }).trim().split('\n')
    .filter(file => !/^(vendor\/|package-lock\.json$)/.test(file));
  assert.ok(files.includes('scripts/trading.mjs') && files.length > 20, 'or this check proves nothing');
  assert.equal(execFileSync('git', ['check-ignore', '.local/trading/Position.json'], { cwd: root, encoding: 'utf8' }).trim(), '.local/trading/Position.json');
  // Addresses of no one: reserved for examples, private, loopback, and two public resolvers the isolation test must not reach.
  const nobody = /^(0\.0\.0\.0|127\.|10\.|172\.(?:1[6-9]|2\d|3[01])\.|192\.168\.|192\.0\.2\.|198\.51\.100\.|203\.0\.113\.|1\.1\.1\.1$)/;
  const found = [];
  for (const file of files) {
    const text = readFileSync(new URL(file, root), 'utf8');
    for (const [pattern, real] of [
      [/(?<![\w.])\d{1,3}(?:\.\d{1,3}){3}(?![\w.])/g, address => !nobody.test(address)],
      [/\b(?:i|d|sg|sgr|vpc|vsw|eip|eni|s|rg)-[a-z0-9]{18,24}\b/g, () => true], [/(?<![\w-])\d{16}(?![\w-])/g, () => true], [/(?<![\w-])\d{18,20}(?![\w-])/g, () => true],
      [/\b0x[a-fA-F0-9]{40}\b/g, () => true],
      [/[\w.+-]+@[\w-]+(?:\.[\w-]+)+/g, email => !/@(example\.invalid|users\.noreply\.github\.com)$/.test(email) && !/^[\w-]+@v?\d/.test(email)],
    ]) for (const match of text.match(pattern) ?? []) if (real(match)) found.push(`${file}: ${match}`);
  }
  assert.deepEqual(found, []);
});

test('the committed installation matches its sources', () => {
  for (const [name, bytes] of Object.entries(artifacts()))
    assert.ok(readFileSync(new URL(`../solution/${name}`, import.meta.url)).equals(bytes), `solution/${name} is stale; run npm run build`);
});

const monday = resolve(process.env.MONDAY_REPO ?? new URL('../../monday', import.meta.url).pathname);
test('committed reports have exactly the recorded bytes', { skip: !existsSync(`${monday}/.git`) && 'the Monday repository is not here' }, () => {
  let checked = 0;
  for (const study of evidence.studies) for (const item of study.evidence) {
    if (!item.committed) continue;
    const [path, commit] = item.location.split('@');
    const bytes = execFileSync('git', ['-C', monday, 'show', `${commit}:${path}`], { maxBuffer: 1 << 26 });
    assert.equal(createHash('sha256').update(bytes).digest('hex'), item.id, path);
    assert.equal(execFileSync('git', ['-C', monday, 'cat-file', '-t', study.commitSha], { encoding: 'utf8' }).trim(), 'commit');
    checked += 1;
  }
  assert.ok(checked >= 2);
});

test('a look dated before its study merged is shown by a merged report', { skip: !existsSync(`${monday}/.git`) && 'the Monday repository is not here' }, () => {
  let checked = 0;
  for (const study of evidence.studies) for (const look of study.exposures.filter(e => e.exposedSince)) {
    const item = study.evidence.find(e => e.id === look.shownBy.report);
    const [path, commit] = item.location.split('@');
    const text = execFileSync('git', ['-C', monday, 'show', `${commit}:${path}`], { encoding: 'utf8', maxBuffer: 1 << 26 });
    const row = text.split('\n').find(line => line.includes(`\`${look.shownBy.commit}\``) && line.includes(look.exposedSince.slice(0, 16).replace('T', ' ')));
    assert.ok(row, `${look.id}: no row names ${look.shownBy.commit} at ${look.exposedSince}`);
    assert.ok(Date.parse(look.exposedSince) < Date.parse(study.exposedSince), look.id);
    checked += 1;
  }
  assert.equal(checked, 2);
});

test('the figures are quoted from the committed reports', { skip: !existsSync(`${monday}/.git`) && 'the Monday repository is not here' }, () => {
  const report = item => { const [path, commit] = item.location.split('@'); return execFileSync('git', ['-C', monday, 'show', `${commit}:${path}`], { encoding: 'utf8', maxBuffer: 1 << 26 }); };
  for (const study of evidence.studies) {
    const committed = study.evidence.find(e => e.kind === 'report' && e.committed);
    if (!committed) continue;
    const text = report(committed);
    for (const f of study.findings) {
      if (f.netBps !== undefined) assert.ok(text.includes(`${f.netBps > 0 ? '+' : ''}${f.netBps}`), `${f.id}: ${f.netBps}`);
      if (f.sampleCount !== undefined) assert.ok(new RegExp(`\\b${f.sampleCount.toLocaleString('en-US')}\\b`).test(text), `${f.id}: N = ${f.sampleCount}`);
    }
    for (const d of study.datasets) assert.ok(text.includes(d.id), d.id);
    for (const e of study.evidence.filter(e => !e.committed)) assert.ok(text.includes(e.id), e.title);
  }
});
