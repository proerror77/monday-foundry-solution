import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import { createHash } from 'node:crypto';
import { existsSync, readFileSync } from 'node:fs';
import { resolve } from 'node:path';
import { test } from 'node:test';
import { daysBetween } from '../src/implementation.mjs';
import { artifacts } from '../scripts/build.mjs';
import { evidence, importStudies } from '../scripts/import-studies.mjs';

test('imported studies refer only to what is recorded, on real days', () => {
  const ids = key => new Set(evidence[key].map(item => item.id));
  const markets = new Set([evidence.market, ...(evidence.markets ?? [])].filter(Boolean).map(item => item.id));
  assert.ok(markets.has(evidence.market.id), 'default market must be recorded');
  const hypotheses = ids('hypotheses'), costs = ids('costModels'), seen = new Set(), datasets = new Set();
  for (const study of evidence.studies) {
    if (study.market !== undefined) assert.ok(markets.has(study.market), `${study.id}: unknown market ${study.market}`);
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

test('importStudies registers deduplicated markets and routes each study to its market', async () => {
  const calls = [], objects = new Map();
  const client = {
    async object(type, id) { return objects.get(`${type}:${id}`); },
    async linked() { return []; },
    async apply(action, input) {
      calls.push({ action, input });
      if (action === 'RegisterStudy') objects.set(`Study:${input.id}`, { ref: { type: 'Study', id: input.id }, revision: 1, properties: input });
    },
  };
  const withDupMarket = { ...evidence, markets: [evidence.market, ...(evidence.markets ?? [])] };
  await importStudies(client, withDupMarket);
  const registeredMarkets = calls.filter(c => c.action === 'RegisterMarket').map(c => c.input.id);
  assert.deepEqual(registeredMarkets, ['binance-usdm', 'bybit-linear']);
  const byId = action => new Map(calls.filter(c => c.action === action).map(c => [c.input.id, c.input]));
  const datasets = byId('RegisterDataset');
  const exposures = byId('ImportExposure');
  const claims = byId('RecordDisputedClaim');
  assert.equal(datasets.get('cc7213f64c9271e6d4a2a04882e61a65df30eea7368552bd653c86fa35d47598').market.id, 'binance-usdm');
  assert.equal(datasets.get('ab8290ad87b251ad3ad3adec840b4511794772938a7376db4c6be8fa9efb3ba1').market.id, 'bybit-linear');
  assert.equal(exposures.get('oi-fast-trend-nov').market.id, 'binance-usdm');
  assert.equal(exposures.get('r28-item212-train').market.id, 'bybit-linear');
  assert.equal(exposures.get('r28-item212-inner-dev').market.id, 'bybit-linear');
  assert.equal(claims.get('oi-vol-sequence-nov-untouched').market.id, 'binance-usdm');
});

test('only studies whose reports are merged are committed to this public repository', () => {
  for (const study of evidence.studies) {
    assert.equal(study.basis, 'merged_report', study.id);
    assert.match(study.commitSha, /^[a-f0-9]{40}$/, study.id);
    assert.ok(study.evidence.some(e => e.kind === 'report' && e.committed), study.id);
  }
  assert.match(readFileSync(new URL('../.gitignore', import.meta.url), 'utf8'), /^evidence\/local\/$/m);
});

test('r28-item212-nonsealed-factor-factory contains no private cloud URIs, buckets, or host paths', () => {
  const r28Study = evidence.studies.find(s => s.id === 'r28-item212-nonsealed-factor-factory');
  assert.ok(r28Study, 'r28-item212-nonsealed-factor-factory must be registered');
  const serialized = JSON.stringify(r28Study);
  for (const forbidden of [
    /\b(?:gs|s3|r2|az|abfs):\/\//i,
    /storage\.googleapis\.com/i,
    /monday-oi-research-2026/i,
    /non-sealed-exports\//i,
    /r28-bybit-1h-20260601-/i,
    /(?:\/Users\/|\/home\/|\/opt\/monday-|\/var\/lib\/monday-)/i,
  ]) assert.doesNotMatch(serialized, forbidden);
  const uncommitted = r28Study.evidence.filter(item => !item.committed);
  assert.ok(uncommitted.length > 0);
  for (const item of uncommitted) {
    assert.match(item.location, /^(?:archive:r28-item212\/|proerror77\/monday-foundry-solution:)/, item.title);
  }
  const manifest = r28Study.evidence.find(item => item.title === 'export_manifest.json');
  assert.ok(manifest);
  assert.equal(manifest.id, 'e4cdc32243733f35988cd4f5fc6d503b53a49333cc8c157e17350dc212d05abe');
  assert.equal(manifest.location, 'archive:r28-item212/export_manifest.json');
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
  assert.ok(checked >= 5);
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
