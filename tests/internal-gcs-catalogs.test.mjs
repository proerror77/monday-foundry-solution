import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import { mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { Ontology, validator } from '@mdn-foundry/engine/packages/ontology/model.js';
import { Actions } from '@mdn-foundry/engine/packages/runtime/actions.js';
import { document } from '../solution-v3/ontology/index.mjs';
import { edits, guards } from '../solution-v3/package/implementation.mjs';
import { buildInternalGcsCatalog } from '../research-pipeline/gcs-lake/internal-gcs-catalogs.mjs';
import { parseCatalogArgs, syncInternalGcsCatalogs } from '../scripts/sync-internal-gcs-catalogs.mjs';

const model = new Ontology(document);
const sha = bytes => createHash('sha256').update(bytes).digest('hex');
const clocks = {
  coverageStartUtc: '2025-01-01T00:00:00.000Z', coverageEndUtc: '2025-01-01T10:00:00.000Z',
  upstreamUpdatedAt: '2025-01-01T11:00:00.000Z', knownAt: '2025-01-01T12:00:00.000Z',
};
// Synthetic *manifest* fixtures only, never market rows or purported live evidence.
const venues = ['bybit', 'bitget', 'binance', 'okx', 'example-venue'];
const rawBytes = Buffer.from(JSON.stringify(clocks) + '\n');
const fundingBytes = Buffer.from(JSON.stringify({ ...clocks, venues }) + '\n');
const archive = {
  schema: 'monday.nba_quote_archive.v1', tail_sha256: sha('test-tail'), frame_count: 2,
  parts: [{ day: '2025-01-01', first_ms: Date.parse(clocks.coverageStartUtc),
    last_ms: Date.parse(clocks.coverageEndUtc), sha256: sha('test-partition') }],
};
const nbaBytes = Buffer.from(JSON.stringify(archive, null, 2) + '\n');
const raw = {
  ...clocks, sourceSlug: 'monday-cex-market-raw', manifestSha256: sha(rawBytes),
  manifestUri: 'gs://monday-market-raw-tyo-2026/market_raw/index.json',
};
const funding = {
  ...clocks, sourceSlug: 'monday-cex-funding-lake', manifestSha256: sha(fundingBytes), venues,
  manifestUri: 'gs://monday-oi-research-2026/funding_lake/index.json',
};
const nba = {
  ...clocks, sourceSlug: 'monday-nba-quote-archive-v1', manifestSha256: sha(nbaBytes),
  manifestUri: 'gs://monday-oi-research-2026/nba_prediction_lake/quote_archive/v1/' + sha(nbaBytes) + '.json',
};
const pointers = [raw, funding, nba];

function file(t, bytes) {
  const dir = mkdtempSync(join(tmpdir(), 'gcs-catalog-'));
  t.after(() => rmSync(dir, { recursive: true, force: true }));
  const path = join(dir, 'manifest.json');
  writeFileSync(path, bytes);
  return path;
}

// Use the pinned engine's action contract, submission evaluator and object
// validator with MondayV3's compiled functions and an in-memory source sink.
function engine() {
  const store = new Map();
  const calls = [];
  const objects = {
    model, access: { principal: { role: 'operator', organizationRole: 'admin' } },
    async read(ref) { return store.get(ref.id); },
    async query({ type, where }) {
      if (type === 'ValidationSplit') return { items: [] };
      assert.equal(type, 'HistoricalDataSource');
      return { items: [store.get(where.sourceId)].filter(Boolean) };
    },
    async ingestBatch(rows, source) {
      assert.equal(source, 'historical-catalog');
      for (const { ref, properties } of rows) store.set(ref.id, { ref, properties: model.parseObject(ref, properties) });
    },
  };
  const actions = new Actions(null, {
    invoke: (model, fn, args, ctx) => guards[fn](validator(model.functions.get(fn).parameters).parse(args), ctx),
  });
  return {
    store, calls, query: objects.query,
    async apply(name, input) {
      assert.equal(name, 'RegisterHistoricalDataSource');
      const action = model.action(name);
      const params = validator(action.parameters).parse(input);
      await actions.checkInput(objects, name, params, new AbortController().signal);
      await edits[action.function](params, { objects, edit: (_ref, fn) => fn(objects) });
      calls.push(input.sourceId);
    },
  };
}

test('dry-run previews all three IDs offline and never substitutes placeholder digests', async t => {
  const offline = { getClient: () => assert.fail('unexpected connection') };
  const preview = await syncInternalGcsCatalogs(parseCatalogArgs([], {}), offline);
  assert.equal(preview.requiresManifest, true);
  assert.deepEqual(preview.sources.map(s => s.sourceId), pointers.map(p => 'gov:hist-src:' + p.sourceSlug));
  assert.ok(preview.sources.every(p => !p.indexSha256));
  const args = ['--manifest-file', file(t, JSON.stringify(pointers)), '--token', 'test-secret'];
  const result = await syncInternalGcsCatalogs(parseCatalogArgs(args, {}), offline);
  assert.equal(result.dryRun, true);
  assert.deepEqual(result.sources, pointers.map(p => buildInternalGcsCatalog(p)));
  assert.ok(!JSON.stringify(result).includes('test-secret'));
  await assert.rejects(syncInternalGcsCatalogs(parseCatalogArgs(['--apply'], {}), offline), /manifest evidence/);
  assert.throws(() => parseCatalogArgs(['--apply', '--dry-run']), /Choose/);
});

test('three real MondayV3 action submissions, exact readback, zero-write replay and causal update', async t => {
  const client = engine();
  const opts = parseCatalogArgs(['--apply', '--manifest-file', file(t, JSON.stringify(pointers))], {});
  const run = () => syncInternalGcsCatalogs(opts, { getClient: () => client });
  const first = await run();
  assert.deepEqual(first.registered, pointers.map(p => 'gov:hist-src:' + p.sourceSlug));
  assert.equal(client.store.size, 3);
  for (const [i, { properties: p }] of [...client.store.values()].entries()) {
    assert.equal(p.indexSha256, pointers[i].manifestSha256);
    assert.equal(p.indexUrl, pointers[i].manifestUri.replace('gs://', 'https://storage.googleapis.com/'));
    assert.ok(p.attributionTerms.includes(pointers[i].manifestUri));
    assert.ok(p.changelogRevision.includes(p.datasetFamily));
    assert.equal(p.supportedVenues.length, [4, 5, 3][i]);
    assert.ok(JSON.parse(p.knownIssuesJson).length > 0);
    const partition = JSON.parse(p.partitioningSpecJson);
    assert.equal(partition.crossMarketSubstitutionAllowed, false);
    assert.equal(partition.forbidMixedProtectedBundle, true);
    assert.equal(partition.minPurgeGapSeconds, 86_400);
    for (const s of JSON.parse(p.supportedSeriesJson)) {
      assert.ok(s.seriesPath.startsWith('gs://'));
      assert.equal(new URL(s.urlTemplate).origin, new URL(p.indexUrl).origin);
      assert.deepEqual(s.columns.sort(), Object.keys(s.physicalUnits).sort());
    }
    assert.doesNotMatch(p.supportedSeriesJson, /"(?:rows|records|quotes|ticks|bars|rawPayload|parquetBytes|seriesData)":/);
  }
  assert.deepEqual((await run()).unchanged, first.registered);
  assert.equal(client.calls.length, 3);
  const next = { ...raw, manifestSha256: sha('test update') };
  opts.manifestFile = file(t, JSON.stringify([next]));
  await assert.rejects(run(), /operator/); // changed digest at identical knownAt
  opts.manifestFile = file(t, JSON.stringify([{ ...next, knownAt: '2025-01-02T00:00:00.000Z' }]));
  assert.deepEqual((await run()).registered, [first.registered[0]]);
  assert.equal(client.store.get(first.registered[0]).properties.createdAt, clocks.knownAt);
  assert.deepEqual((await run()).unchanged, [first.registered[0]]);
  client.store.get(first.registered[0]).properties.status = 'quarantined';
  await assert.rejects(run(), /reactivate/);
  assert.equal(client.calls.length, 4);
});

test('NBA raw manifest file hashes original bytes, derives coverage, checks digest filename and UTC days', async t => {
  const args = ['--source', nba.sourceSlug, '--manifest-uri', nba.manifestUri, '--manifest-file', file(t, nbaBytes),
    '--known-at', clocks.knownAt, '--upstream-updated-at', clocks.upstreamUpdatedAt];
  const result = await syncInternalGcsCatalogs(parseCatalogArgs(args, {}));
  assert.deepEqual(result.sources, [buildInternalGcsCatalog(nba)]);
  assert.doesNotMatch(JSON.stringify(result), new RegExp(archive.tail_sha256 + '|' + archive.parts[0].sha256));
  assert.throws(() => buildInternalGcsCatalog(nba, nbaBytes.subarray(0, -1)), /SHA-256/);
  assert.throws(() => buildInternalGcsCatalog({ ...nba, manifestSha256: sha('different') }), /filename/);
  const invalid = Buffer.from(JSON.stringify({ ...archive, parts: [{ ...archive.parts[0], day: '2025-02-01' }] }));
  assert.throws(() => buildInternalGcsCatalog({
    ...nba, manifestSha256: sha(invalid), manifestUri: nba.manifestUri.replace(sha(nbaBytes), sha(invalid)),
  }, invalid), /partition/);
});

test('CEX metadata uses both ADR-0009 regions at the cutover and preserves distinct funding venues', () => {
  const end = '2026-12-29T00:00:00.000Z';
  const p = buildInternalGcsCatalog({ ...raw, knownAt: end, upstreamUpdatedAt: end, coverageEndUtc: end });
  const bybit = JSON.parse(p.supportedSeriesJson).filter(s => s.venue === 'bybit');
  assert.deepEqual(bybit.map(s => s.seriesPath.split('/')[2]), ['monday-oi-research-2026', 'monday-market-raw-tyo-2026']);
  assert.equal(Date.parse(bybit[0].coverageEndUtc) + 1, Date.parse(bybit[1].coverageStartUtc));
  assert.deepEqual(buildInternalGcsCatalog({ ...funding, venues: undefined }, fundingBytes), buildInternalGcsCatalog(funding));
  assert.throws(() => buildInternalGcsCatalog({ ...funding, venues: venues.slice(1) }), /five/);
  assert.throws(() => buildInternalGcsCatalog({ ...raw, knownAt: clocks.coverageStartUtc }), /chronology/);
  assert.throws(() => buildInternalGcsCatalog({ ...raw, manifestSha256: undefined }), /SHA-256/);
  assert.throws(() => buildInternalGcsCatalog({ ...raw, manifestUri: funding.manifestUri }), /URI/);
  assert.throws(() => buildInternalGcsCatalog({ ...raw, manifestUri: raw.manifestUri + '?signature=x' }), /URI/);
  assert.throws(() => buildInternalGcsCatalog({ ...raw, coverageStartUtc: clocks.coverageEndUtc }, rawBytes), /disagrees/);
});

test('digest-only CLI validates evidence before contacting Foundry and requires post-write readback', async () => {
  const args = ['--source', raw.sourceSlug, '--manifest-uri', raw.manifestUri, '--manifest-sha256', raw.manifestSha256,
    '--coverage-start', clocks.coverageStartUtc, '--coverage-end', clocks.coverageEndUtc, '--known-at', clocks.knownAt,
    '--upstream-updated-at', clocks.upstreamUpdatedAt, '--org', 'monday', '--ontology', 'MondayV3'];
  assert.deepEqual((await syncInternalGcsCatalogs(parseCatalogArgs(args, {}))).sources, [buildInternalGcsCatalog(raw)]);
  const client = { query: async () => ({ items: [] }), apply: async () => ({ ok: true }) };
  await assert.rejects(syncInternalGcsCatalogs(parseCatalogArgs([...args, '--apply'], {}), { getClient: () => client }), /Readback/);
});
