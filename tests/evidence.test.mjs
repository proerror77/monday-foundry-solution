import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import { createHash } from 'node:crypto';
import { existsSync, readFileSync } from 'node:fs';
import { resolve } from 'node:path';
import { test } from 'node:test';
import { daysBetween, register } from '../src/implementation.mjs';
import { artifacts } from '../scripts/build.mjs';
import { evidence, importStudies } from '../scripts/import-studies.mjs';

const FORBIDDEN_PUBLIC_PATTERNS = [
  /\b(?:gs|s3|r2|az|abfs|gcs|file|ssh|sftp):\/\//i,
  /storage\.googleapis\.com|s3\.amazonaws\.com|blob\.core\.windows\.net/i,
  /(?:^|[\s"'`])(?:\/Users\/|\/home\/|\/opt\/|\/var\/|\/tmp\/|\/etc\/|[A-Za-z]:\\)/,
];
const ALLOWED_UNCOMMITTED_LOCATION = /^(?:archive:[a-z0-9._-]+\/[a-z0-9._-]+|proerror77\/monday-foundry-solution:[a-zA-Z0-9._/-]+@[a-f0-9]{40})$/;

function assertPublicStudySanitized(study) {
  const serialized = JSON.stringify(study);
  for (const forbidden of FORBIDDEN_PUBLIC_PATTERNS) {
    assert.doesNotMatch(serialized, forbidden, `${study.id}: matched forbidden pattern ${forbidden}`);
  }
  for (const item of (study.evidence ?? []).filter(entry => !entry.committed)) {
    assert.match(item.location, ALLOWED_UNCOMMITTED_LOCATION, `${study.id}: disallowed uncommitted location for ${item.title}`);
  }
}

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
  assert.equal(exposures.get('r28-item212-warmup').market.id, 'bybit-linear');
  assert.equal(exposures.get('r28-item212-train').market.id, 'bybit-linear');
  assert.equal(exposures.get('r28-item212-inner-dev-context').market.id, 'bybit-linear');
  assert.equal(exposures.get('r28-item212-inner-dev').market.id, 'bybit-linear');
  assert.equal(claims.get('oi-vol-sequence-nov-untouched').market.id, 'binance-usdm');
});

test('V1 day-level readback marks R28 warmup and July 31 context exposed, keeps August 31+ untouched, and preserves market isolation', async () => {
  const { handlers } = register();
  const store = new Map();
  const links = [];
  const key = ref => `${ref.type}\0${ref.id}`;
  const graph = {
    async read(ref) { return store.get(key(ref)); },
    async readBatch(refs) { return refs.map(r => store.get(key(r))).filter(Boolean); },
    async query({ type, where = {} }) {
      const items = [...store.values()].filter(o => o.ref.type === type && Object.entries(where).every(([k, v]) => o.properties[k] === v));
      return { items };
    },
    async follow(ref, nav) {
      const fromKey = key(ref);
      const navToLink = {
        study: ['ExposureStudy', 'ClaimStudy'],
        exposures: ['ExposureMonths'],
        holdoutClaims: ['ClaimMonths'],
        scoredBy: ['ClaimScoring'],
      };
      const allowed = navToLink[nav] ?? [];
      return links
        .filter(e => allowed.includes(e.type) && (key(e.from) === fromKey || key(e.to) === fromKey))
        .map(e => store.get(key(key(e.from) === fromKey ? e.to : e.from)))
        .filter(Boolean);
    },
    async create(ref, properties) { store.set(key(ref), { ref, revision: 1, properties: structuredClone(properties) }); },
    async edit(ref, revision, patch) {
      const cur = store.get(key(ref));
      assert.equal(cur.revision, revision);
      store.set(key(ref), { ref, revision: revision + 1, properties: { ...cur.properties, ...structuredClone(patch) } });
    },
    async link(edge) { links.push(edge); },
    async linkBatch(batch) { links.push(...batch); },
  };
  const client = {
    async object(type, id) { return store.get(key({ type, id })); },
    async linked() { return []; },
    async apply(action, input) {
      if (action === 'ImportExposure' || action === 'RecordDisputedClaim') {
        let write;
        await handlers.get(action)(input, { edit(res, fn) { write = fn; return res; } });
        await write(graph);
      } else if (action.startsWith('Register')) {
        const type = action.slice('Register'.length);
        await graph.create({ type, id: input.id }, input);
      }
    },
  };
  await importStudies(client, evidence);

  const report = (marketId, firstDay, lastDay) =>
    handlers.get('MarketDayReport')({ market: { type: 'Market', id: marketId }, firstDay, lastDay }, { objects: graph });
  const untouched = (marketId, firstDay, lastDay) =>
    handlers.get('MarketDaysAreUntouched')({ market: { type: 'Market', id: marketId }, firstDay, lastDay }, { objects: graph });

  const warmup = await report('bybit-linear', '2026-06-01', '2026-06-07');
  assert.equal(warmup.untouched, false);
  assert.deepEqual(warmup.days, { untouched: 0, reserved: 0, exposed: 7 });
  assert.equal(await untouched('bybit-linear', '2026-06-01', '2026-06-07'), false);

  const jul31 = await report('bybit-linear', '2026-07-31', '2026-07-31');
  assert.equal(jul31.untouched, false);
  assert.deepEqual(jul31.days, { untouched: 0, reserved: 0, exposed: 1 });
  assert.equal(await untouched('bybit-linear', '2026-07-31', '2026-07-31'), false);

  const fullShard = await report('bybit-linear', '2026-06-01', '2026-08-30');
  assert.equal(fullShard.untouched, false);
  assert.deepEqual(fullShard.days, { untouched: 0, reserved: 0, exposed: 91 });

  const aug31 = await report('bybit-linear', '2026-08-31', '2026-08-31');
  assert.equal(aug31.untouched, true);
  assert.deepEqual(aug31.days, { untouched: 1, reserved: 0, exposed: 0 });
  assert.equal(await untouched('bybit-linear', '2026-08-31', '2026-08-31'), true);

  const sepHoldout = await report('bybit-linear', '2026-09-01', '2026-09-30');
  assert.equal(sepHoldout.untouched, true);
  assert.deepEqual(sepHoldout.days, { untouched: 30, reserved: 0, exposed: 0 });
  assert.equal(await untouched('bybit-linear', '2026-09-01', '2026-09-30'), true);

  const binanceJunWarmup = await report('binance-usdm', '2026-06-01', '2026-06-07');
  assert.equal(binanceJunWarmup.untouched, true);
  assert.deepEqual(binanceJunWarmup.days, { untouched: 7, reserved: 0, exposed: 0 });

  const binanceJul31 = await report('binance-usdm', '2026-07-31', '2026-07-31');
  assert.equal(binanceJul31.untouched, true);
  assert.deepEqual(binanceJul31.days, { untouched: 1, reserved: 0, exposed: 0 });
  assert.equal(await untouched('binance-usdm', '2026-07-31', '2026-07-31'), true);

  const bybitNov = await report('bybit-linear', '2026-11-01', '2026-11-30');
  assert.equal(bybitNov.untouched, true);
  assert.deepEqual(bybitNov.days, { untouched: 30, reserved: 0, exposed: 0 });
});

test('only studies whose reports are merged are committed to this public repository', () => {
  for (const study of evidence.studies) {
    assert.equal(study.basis, 'merged_report', study.id);
    assert.match(study.commitSha, /^[a-f0-9]{40}$/, study.id);
    assert.ok(study.evidence.some(e => e.kind === 'report' && e.committed), study.id);
  }
  assert.match(readFileSync(new URL('../.gitignore', import.meta.url), 'utf8'), /^evidence\/local\/$/m);
});

test('r28-item212-nonsealed-factor-factory uses sanitized logical archive paths and rejects private URIs or host paths', () => {
  const r28Study = evidence.studies.find(s => s.id === 'r28-item212-nonsealed-factor-factory');
  assert.ok(r28Study, 'r28-item212-nonsealed-factor-factory must be registered');
  assertPublicStudySanitized(r28Study);
  const manifest = r28Study.evidence.find(item => item.title === 'export_manifest.json');
  assert.ok(manifest);
  assert.equal(manifest.id, 'e4cdc32243733f35988cd4f5fc6d503b53a49333cc8c157e17350dc212d05abe');
  assert.equal(manifest.location, 'archive:r28-item212/export_manifest.json');

  for (const badLocation of [
    'gs://example-bucket/example-export/manifest.json',
    's3://example-bucket/prefix/file.json',
    'https://storage.googleapis.com/example/manifest.json',
    '/Users/example/export.json',
    '/opt/service/data.json',
    'relative/path/without-prefix.json',
  ]) {
    assert.throws(() => assertPublicStudySanitized({
      id: 'example-fictional-study',
      evidence: [{ title: 'example.json', committed: false, location: badLocation }],
    }), `expected sanitizer to reject ${badLocation}`);
  }
  assert.throws(() => assertPublicStudySanitized({
    id: 'example-fictional-study',
    question: 'References gs://example-private-bucket/exports/sample.json in prose',
    evidence: [],
  }), 'expected sanitizer to reject private URI outside evidence locations');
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
