import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import { createHash } from 'node:crypto';
import { mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { dirname, join } from 'node:path';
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
const rawVenues = ['binance', 'bitget', 'bybit', 'okx'];
const bytes = data => Buffer.from(JSON.stringify(data) + '\n');
const rawParts = (day, bucket, hour, codec) => rawVenues.map(venue => ({
  uri: 'gs://' + bucket + '/market_raw/' + day + '/' + venue + '_trades_' + hour + '.ndjson.' + codec,
  sha256: sha(day + venue + hour), venues: [venue],
  first_ms: Date.parse(day + 'T' + hour + ':00:00Z'), last_ms: Date.parse(day + 'T' + hour + ':59:59.999Z'),
}));
const rawManifest = {
  schema: 'monday.market_raw.v1', ...clocks, venues: rawVenues,
  parts: [...rawParts('2025-01-01', 'monday-oi-research-2026', '00', 'gz'),
    ...rawParts('2025-01-01', 'monday-oi-research-2026', '10', 'gz')
      .map(p => ({ ...p, last_ms: p.first_ms }))],
};
const fundingManifest = {
  schema: 'monday.funding_lake.v1', ...clocks, venues,
  parts: [{ uri: 'gs://monday-oi-research-2026/funding_lake/2025-01-01.ndjson.gz',
    sha256: sha('funding-part'), venues, first_ms: Date.parse(clocks.coverageStartUtc),
    last_ms: Date.parse(clocks.coverageEndUtc) }],
};
const rawBytes = bytes(rawManifest);
const fundingBytes = bytes(fundingManifest);
const archive = {
  schema: 'monday.nba_quote_archive.v1', tail_sha256: sha('test-tail'), frame_count: 2,
  parts: [{ day: '2025-01-01', first_ms: Date.parse(clocks.coverageStartUtc),
    last_ms: Date.parse(clocks.coverageEndUtc), sha256: sha('test-partition'), frames: 2,
    market_rows: 4, acquisition_errors: 0, empty_frames: 0, ambiguous_rows: 0 }],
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

function bundle(t, entries = pointers.map((pointer, i) => [pointer, [rawBytes, fundingBytes, nbaBytes][i]])) {
  const path = file(t, '[]');
  const list = entries.map(([pointer, content], i) => {
    const manifestFile = 'index-' + i + '.json';
    writeFileSync(join(dirname(path), manifestFile), content);
    return { ...pointer, manifestFile };
  });
  writeFileSync(path, JSON.stringify(list));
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
  const args = ['--manifest-file', bundle(t), '--token', 'test-secret'];
  const result = await syncInternalGcsCatalogs(parseCatalogArgs(args, {}), offline);
  assert.equal(result.dryRun, true);
  assert.deepEqual(result.sources, pointers.map((p, i) => buildInternalGcsCatalog(p, [rawBytes, fundingBytes, nbaBytes][i])));
  assert.ok(!JSON.stringify(result).includes('test-secret'));
  await assert.rejects(syncInternalGcsCatalogs(parseCatalogArgs(['--apply'], {}), offline), /manifest evidence/);
  assert.throws(() => parseCatalogArgs(['--apply', '--dry-run']), /Choose/);
});

test('three real MondayV3 action submissions, exact readback, zero-write replay and causal update', async t => {
  const client = engine();
  const opts = parseCatalogArgs(['--apply', '--manifest-file', bundle(t)], {});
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
  const changed = structuredClone(rawManifest);
  changed.parts[0].sha256 = sha('corrected partition');
  const update = () => bundle(t, [[{ ...raw, knownAt: changed.knownAt, manifestSha256: sha(bytes(changed)) }, bytes(changed)]]);
  opts.manifestFile = update();
  await assert.rejects(run(), /operator/); // changed digest at identical knownAt
  changed.knownAt = '2025-01-02T00:00:00.000Z';
  opts.manifestFile = update();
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
  assert.deepEqual(result.sources, [buildInternalGcsCatalog(nba, nbaBytes)]);
  assert.doesNotMatch(JSON.stringify(result), new RegExp(archive.tail_sha256 + '|' + archive.parts[0].sha256));
  assert.throws(() => buildInternalGcsCatalog(nba, nbaBytes.subarray(0, -1)), /SHA-256/);
  assert.throws(() => buildInternalGcsCatalog({ ...nba, manifestUri: nba.manifestUri.replace(sha(nbaBytes), sha('different')) }, nbaBytes), /filename/);
  const invalid = Buffer.from(JSON.stringify({ ...archive, parts: [{ ...archive.parts[0], day: '2025-02-01' }] }));
  assert.throws(() => buildInternalGcsCatalog({
    ...nba, manifestSha256: sha(invalid), manifestUri: nba.manifestUri.replace(sha(nbaBytes), sha(invalid)),
  }, invalid), /partition/);
});

test('CEX metadata uses both ADR-0009 regions at the cutover and preserves distinct funding venues', () => {
  const end = '2026-12-29T00:00:00.000Z';
  const cutover = { ...rawManifest, knownAt: end, upstreamUpdatedAt: end,
    coverageStartUtc: '2026-12-27T23:00:00.000Z', coverageEndUtc: '2026-12-28T00:59:59.999Z',
    parts: [...rawParts('2026-12-27', 'monday-oi-research-2026', '23', 'gz'),
      ...rawParts('2026-12-28', 'monday-market-raw-tyo-2026', '00', 'zst')] };
  const p = buildInternalGcsCatalog({ sourceSlug: raw.sourceSlug, manifestUri: raw.manifestUri,
    manifestSha256: sha(bytes(cutover)) }, bytes(cutover));
  const bybit = JSON.parse(p.supportedSeriesJson).filter(s => s.venue === 'bybit');
  assert.deepEqual(bybit.map(s => s.seriesPath.split('/')[2]), ['monday-oi-research-2026', 'monday-market-raw-tyo-2026']);
  assert.equal(Date.parse(bybit[0].coverageEndUtc) + 1, Date.parse(bybit[1].coverageStartUtc));
  assert.deepEqual(buildInternalGcsCatalog({ ...funding, venues: undefined }, fundingBytes), buildInternalGcsCatalog(funding, fundingBytes));
  assert.throws(() => buildInternalGcsCatalog({ ...funding, venues: venues.slice(1) }, fundingBytes), /venue/i);
  assert.throws(() => buildInternalGcsCatalog({ ...raw, knownAt: clocks.coverageStartUtc }, rawBytes), /disagrees/);
  assert.throws(() => buildInternalGcsCatalog({ ...raw, manifestSha256: undefined }, rawBytes), /SHA-256/);
  assert.throws(() => buildInternalGcsCatalog({ ...raw, manifestUri: funding.manifestUri }, rawBytes), /URI/);
  assert.throws(() => buildInternalGcsCatalog({ ...raw, manifestUri: raw.manifestUri + '?signature=x' }, rawBytes), /URI/);
  assert.throws(() => buildInternalGcsCatalog({ ...raw, coverageStartUtc: clocks.coverageEndUtc }, rawBytes), /disagrees/);
});

test('digest-only CLI refuses registration before contacting Foundry and verified writes require readback', async t => {
  const args = ['--source', raw.sourceSlug, '--manifest-uri', raw.manifestUri, '--manifest-sha256', raw.manifestSha256,
    '--coverage-start', clocks.coverageStartUtc, '--coverage-end', clocks.coverageEndUtc, '--known-at', clocks.knownAt,
    '--upstream-updated-at', clocks.upstreamUpdatedAt, '--org', 'monday', '--ontology', 'MondayV3'];
  const offline = { getClient: () => assert.fail('unexpected connection') };
  await assert.rejects(syncInternalGcsCatalogs(parseCatalogArgs([...args, '--apply'], {}), offline), /manifest file/i);
  await assert.rejects(syncInternalGcsCatalogs(parseCatalogArgs(['--apply', '--manifest-file',
    file(t, JSON.stringify(pointers))], {}), offline), /manifest file/i);
  args.push('--manifest-file', file(t, rawBytes));
  assert.deepEqual((await syncInternalGcsCatalogs(parseCatalogArgs(args, {}))).sources, [buildInternalGcsCatalog(raw, rawBytes)]);
  const client = { query: async () => ({ items: [] }), apply: async () => ({ ok: true }) };
  await assert.rejects(syncInternalGcsCatalogs(parseCatalogArgs([...args, '--apply'], {}), { getClient: () => client }), /Readback/);
});

test('no digest-only, trivial, sentinel or mismatched manifest evidence is admitted', () => {
  assert.throws(() => buildInternalGcsCatalog(raw), /manifest file/i);
  for (const digest of ['0'.repeat(64), 'a'.repeat(64), 'deadbeef'.repeat(8), '0123456789abcdef'.repeat(4),
    sha(''), sha('{}'), sha('placeholder'), sha('unrelated')]) {
    assert.throws(() => buildInternalGcsCatalog({ ...raw, manifestSha256: digest }, rawBytes), /SHA-256/);
  }
});

test('CEX indexes enforce lake identity, closed metadata, partition locations, venue coverage and actual bounds', () => {
  for (const [pointer, source] of [[raw, rawManifest], [funding, fundingManifest]]) {
    const rejects = value => {
      const content = bytes(value);
      assert.throws(() => buildInternalGcsCatalog({ ...pointer, manifestSha256: sha(content) }, content));
    };
    for (const bad of [null, {}, [], clocks, { ...source, schema: 'monday.other.v1' }, { ...source, rows: [] },
      { ...source, venues: [] }, { ...source, parts: [] }, { ...source, upstreamUpdatedAt: undefined },
      { ...source, knownAt: 'invalid' }, { ...source, parts: [...source.parts, source.parts[0]] },
      { ...source, coverageStartUtc: '2024-12-31T23:59:59.000Z' }]) rejects(bad);
    for (const patch of [
      { sha256: 'f'.repeat(64) }, { sha256: sha('placeholder') }, { venues: [] }, { venues: ['unknown'] },
      { first_ms: 0 }, { last_ms: null }, { uri: 'gs://other/elsewhere.ndjson.gz' }, { quotes: [] },
    ]) {
      const bad = structuredClone(source);
      Object.assign(bad.parts[0], patch);
      rejects(bad);
    }
    rejects({ ...source, parts: source.parts.filter(p => !p.venues.includes('binance')) });
  }
});

test('NBA manifests match the writer schema, frame counts, partition evidence and calendar bounds', () => {
  const rejects = data => {
    const content = bytes(data), digest = sha(content);
    assert.throws(() => buildInternalGcsCatalog({ ...nba, manifestSha256: digest,
      manifestUri: nba.manifestUri.replace(nba.manifestSha256, digest) }, content));
  };
  for (const bad of [null, {}, { ...archive, schema: 'v2' }, { ...archive, tail_sha256: '0'.repeat(64) },
    { ...archive, frame_count: 3 }, { ...archive, parts: [] }, { ...archive, quotes: [] }]) rejects(bad);
  for (const patch of [{ frames: 0 }, { sha256: '1234'.repeat(16) }, { first_ms: 0 }, { market_rows: -1 },
    { empty_frames: 2, market_rows: 0 }, { empty_frames: 3 }, { acquisition_errors: null }, { ambiguous_rows: 5 }, { rawPayload: 'bad' }]) {
    rejects({ ...archive, parts: [{ ...archive.parts[0], ...patch }] });
  }
});

test('a single NBA frame can only cover its capture instant, including in a multi-day archive', async t => {
  const first = { ...archive.parts[0], frames: 1, market_rows: 2 };
  const second = { ...first, day: '2025-01-02', sha256: sha('second'),
    first_ms: first.first_ms + 86_400_000, last_ms: first.first_ms + 86_400_000 };
  const client = engine();
  const register = parts => {
    const content = bytes({ ...archive, frame_count: parts.reduce((n, p) => n + p.frames, 0), parts });
    const args = ['--apply', '--source', nba.sourceSlug, '--manifest-file', file(t, content),
      '--manifest-uri', nba.manifestUri.replace(nba.manifestSha256, sha(content)),
      '--known-at', '2025-01-02T12:00:00Z', '--upstream-updated-at', '2025-01-02T11:00:00Z'];
    return syncInternalGcsCatalogs(parseCatalogArgs(args, {}), { getClient: () => client });
  };
  await assert.rejects(register([first]), /partition/);
  await assert.rejects(register([first, second]), /partition/);
  await assert.rejects(register([{ ...archive.parts[0], first_ms: first.last_ms, last_ms: first.first_ms }]), /partition/);
  assert.deepEqual(client.calls, []);
  await register([{ ...first, last_ms: first.first_ms }]);
  const [{ properties }] = client.store.values();
  assert.equal(properties.coverageStartUtc, clocks.coverageStartUtc);
  assert.equal(properties.coverageEndUtc, properties.coverageStartUtc);
});

test('invalid last manifest fails a whole batch before contacting Foundry', async t => {
  const bad = bytes({});
  const path = bundle(t, [[raw, rawBytes], [{ ...funding, manifestSha256: sha(bad) }, bad]]);
  await assert.rejects(syncInternalGcsCatalogs(parseCatalogArgs(['--manifest-file', path, '--apply'], {}), {
    getClient: () => assert.fail('unexpected connection'),
  }), /manifest/i);
});

test('catalog CLI errors never print option values or file paths', () => {
  for (const args of [['--token=private-value'], ['--key=private-value'], ['private-value'], ['--manifest-file', 'private-value']]) {
    const result = spawnSync(process.execPath, ['scripts/sync-internal-gcs-catalogs.mjs', ...args], { encoding: 'utf8' });
    assert.equal(result.status, 1);
    assert.doesNotMatch(result.stderr + result.stdout, /private-value/);
    if (args[0].startsWith('--')) assert.ok(result.stderr.includes(args[0].split('=')[0]));
  }
});
