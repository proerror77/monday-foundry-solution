import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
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

test('the committed installation matches its sources', () => {
  for (const [name, bytes] of Object.entries(artifacts()))
    assert.ok(readFileSync(new URL(`../solution/${name}`, import.meta.url)).equals(bytes), `solution/${name} is stale; run npm run build`);
});

const monday = resolve(process.env.MONDAY_REPO ?? new URL('../../monday', import.meta.url).pathname);
const skip = !existsSync(`${monday}/.git`) && 'the Monday repository is not here';
const git = (...args) => spawnSync('git', ['-C', monday, ...args], { maxBuffer: 1 << 26 });
/** The report's bytes, or undefined when this clone lacks a commit that is not on main. CI has them all. */
function committedBytes(item, study) {
  const [path, commit] = item.location.split('@');
  const shown = git('show', `${commit}:${path}`);
  if (shown.status === 0) return shown.stdout;
  assert.ok(commit !== study.commitSha && !process.env.CI, `${commit}:${path} is missing`);
}

test('committed reports have exactly the recorded bytes', { skip }, () => {
  let checked = 0;
  for (const study of evidence.studies) {
    assert.equal(git('cat-file', '-t', study.commitSha).stdout.toString().trim(), 'commit', study.id);
    for (const item of study.evidence.filter(e => e.committed)) {
      const bytes = committedBytes(item, study);
      if (!bytes) continue;
      assert.equal(createHash('sha256').update(bytes).digest('hex'), item.id, item.location);
      checked += 1;
    }
  }
  assert.ok(checked >= (process.env.CI ? 4 : 2), `${checked} checked`);
});

test('a look dated before its study merged names the pull-request report that shows it', { skip }, () => {
  for (const study of evidence.studies) for (const look of study.exposures.filter(e => e.exposedSince)) {
    const report = study.evidence.find(e => e.id === look.report);
    assert.ok(report?.committed, look.id);
    const commit = report.location.split('@')[1];
    assert.notEqual(commit, study.commitSha, look.id);
    const date = git('show', '--no-patch', '--format=%cI', commit);
    if (date.status !== 0) { assert.ok(!process.env.CI, commit); continue; }
    assert.equal(Date.parse(date.stdout.toString().trim()), Date.parse(look.exposedSince), look.id);
  }
});

test('the figures are quoted from the committed reports', { skip }, () => {
  for (const study of evidence.studies) {
    const committed = study.evidence.find(e => e.kind === 'report' && e.committed);
    if (!committed) continue;
    const merged = committedBytes(committed, study).toString();
    for (const f of study.findings) {
      const text = f.report ? committedBytes(study.evidence.find(e => e.id === f.report), study)?.toString() : merged;
      if (text === undefined) continue;
      if (f.netBps !== undefined) assert.ok(text.includes(`${f.netBps > 0 ? '+' : ''}${f.netBps}`), `${f.id}: ${f.netBps}`);
      if (f.sampleCount !== undefined) assert.ok(new RegExp(`\\b${f.sampleCount.toLocaleString('en-US')}\\b`).test(text), `${f.id}: N = ${f.sampleCount}`);
    }
    for (const d of study.datasets) assert.ok(merged.includes(d.id), d.id);
    for (const e of study.evidence.filter(e => !e.committed)) assert.ok(merged.includes(e.id), e.title);
  }
});
