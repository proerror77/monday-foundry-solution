// V2 P4 unit tests: remaining Business Domain read-only collectors (Research, Data, Strategy, Portfolio, Risk, Trading),
// redaction, schema validation, completeness-invariant reconciliation, DOMAIN_RELATIONS parity, and RelateDomainRecords.
import assert from 'node:assert/strict';
import { mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { Ontology } from '@mdn-foundry/engine/packages/ontology/model.js';
import { parseDomainArgs } from '../../scripts/sync-domains.mjs';
import {
  assertNoSecrets, collectDataDomain, collectDomain, collectPortfolioDomain, collectResearchDomain,
  collectRiskDomain, collectStrategyDomain, collectTradingDomain, loadDomainManifestFromDir, redactDomainText,
} from '../integrations/domain-collectors.mjs';
import { buildWriteDomainRunSql, reconcileDomainSyncRun, validateDomainRows } from '../integrations/domain-store.mjs';
import { collectAndSyncDomains, domainQueryFor } from '../integrations/domain-sync.mjs';
import { document, DOMAIN_RELATIONS as ONTOLOGY_DOMAIN_RELATIONS } from '../ontology/index.mjs';
import { DOMAIN_RELATIONS, register } from '../package/implementation.mjs';
import { DOMAIN_SOURCE_DOMAINS, DOMAIN_SOURCE_TYPES } from '../resources/domains.mjs';
import { DEFAULT_AT as AT, makeCompleteDomainsFixture } from './fixtures/domains-fixture.mjs';

const model = new Ontology(document);

test('all 6 remaining Business Domain collectors normalize and validate all 36 source types with zero secrets', () => {
  const fixture = makeCompleteDomainsFixture();
  const collectors = {
    Data: collectDataDomain,
    Research: collectResearchDomain,
    Strategy: collectStrategyDomain,
    Portfolio: collectPortfolioDomain,
    Risk: collectRiskDomain,
    Trading: collectTradingDomain,
  };
  const seenKinds = new Set();
  for (const domain of DOMAIN_SOURCE_DOMAINS) {
    const run = collectors[domain](fixture.domains[domain], { at: AT });
    assert.equal(run.complete, true, `${domain} completes cleanly`);
    assert.ok(run.rows.length > 0, `${domain} emits rows`);
    validateDomainRows(run.rows, domain);
    for (const r of run.rows) {
      seenKinds.add(r.kind);
      assert.equal(r.properties[model.object(r.kind).primaryKey], r.key);
      model.objectValidators.get(r.kind).parse(r.properties);
    }
  }
  assert.deepEqual([...seenKinds].sort(), [...DOMAIN_SOURCE_TYPES].sort(), 'all 36 domain source types exercised');
  // Verify forbidden apiKey / apiSecret on TradingAccount were stripped silently.
  const pfRun = collectPortfolioDomain(fixture.domains.Portfolio, { at: AT });
  const acct = pfRun.rows.find(r => r.kind === 'TradingAccount');
  assert.equal(acct.properties.apiKey, undefined);
  assert.equal(acct.properties.apiSecret, undefined);
  assert.ok(!JSON.stringify(pfRun).includes('super-secret-value'));
});

test('redaction strips emails, tokens, private keys, credentialed URIs, SSH keys and rejects unredacted payloads', () => {
  const dirty = [
    'owner trader@fund.example',
    'Bearer eyJhbGciOi.secretpayload',
    'ya29.a0AfH6SM_tokenvalue',
    'postgres://admin:topsecret@db.internal:5432/prod',
    'ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAIexamplekey',
    '-----BEGIN PRIVATE KEY-----\nabc123\n-----END PRIVATE KEY-----',
  ].join(' | ');
  const cleaned = redactDomainText(dirty);
  for (const leak of ['trader@fund.example', 'eyJhbGciOi', 'ya29.', 'topsecret', 'AAAAC3Nza', 'BEGIN PRIVATE KEY']) {
    assert.ok(!cleaned.includes(leak), `redacted text must not contain ${leak}`);
  }
  assertNoSecrets(cleaned, 'cleaned text');
  assert.throws(() => assertNoSecrets('leak: ops@example.com', 'test'), /email address/);
  assert.throws(() => assertNoSecrets('postgres://u:pw@host:5432/db', 'test'), /credentialed URI/);
  assert.throws(() => assertNoSecrets('Bearer abcdefgh123456', 'test'), /bearer token/);
});

test('incomplete or malformed domain manifests force complete: false and NEVER mark existing records unknown', () => {
  const fixture = makeCompleteDomainsFixture();
  const initialTrading = collectTradingDomain(fixture.domains.Trading, { at: AT });
  const existing = initialTrading.rows.map(r => ({ ...r, sourceName: initialTrading.sourceName, missingSince: null }));

  // 1. Explicit complete: false (partial sync missing TradingRuntime) preserves existing TradingRuntime as healthy.
  const partialManifest = {
    scope: 'trading-ledger:partial',
    complete: false,
    records: { ExecutionVenue: fixture.domains.Trading.records.ExecutionVenue },
  };
  const partialRun = collectTradingDomain(partialManifest, { at: '2026-12-07T03:00:00.000Z' });
  assert.equal(partialRun.complete, false);
  const partialRec = reconcileDomainSyncRun(existing, partialRun);
  assert.deepEqual(partialRec.unknowns, []);
  assert.ok(!buildWriteDomainRunSql(partialRun).includes('missing_since = COALESCE'), 'SQL skips unknown reconciliation when complete: false');

  // 2. Malformed record inside a section forces complete: false and yields no corrupt rows for that section.
  const brokenManifest = {
    scope: 'trading-ledger:broken',
    records: {
      ExecutionVenue: [{ venueId: 'venue:bad', title: 'Bad Venue', kind: 'INVALID_KIND' }],
      TradingRuntime: fixture.domains.Trading.records.TradingRuntime,
    },
  };
  const brokenRun = collectTradingDomain(brokenManifest, { at: '2026-12-07T03:30:00.000Z' });
  assert.equal(brokenRun.complete, false);
  assert.equal(brokenRun.rows.filter(r => r.kind === 'ExecutionVenue').length, 0);
  assert.equal(brokenRun.inputs.find(i => i.name === 'ExecutionVenue').status, 'validation_error');

  // 3. Complete sync with TradingRuntime and Instrument absent marks ONLY standing types unknown; Order/Fill stay untouched!
  const removedManifest = {
    scope: 'trading-ledger:complete-removed',
    records: {
      ExecutionVenue: fixture.domains.Trading.records.ExecutionVenue,
      Instrument: [],
      TradingRuntime: [],
      Order: [],
      Fill: [],
    },
  };
  const completeRun = collectTradingDomain(removedManifest, { at: '2026-12-07T04:00:00.000Z' });
  assert.equal(completeRun.complete, true);
  const rec = reconcileDomainSyncRun(existing, completeRun);
  assert.deepEqual(rec.unknowns.map(u => u.kind).sort(), ['Instrument', 'TradingRuntime']);
  assert.equal(rec.unknowns.find(u => u.kind === 'Instrument').properties.status, 'unknown');
  assert.equal(rec.unknowns.find(u => u.kind === 'TradingRuntime').properties.health, 'unknown');
  assert.ok(!rec.unknowns.some(u => u.kind === 'Order' || u.kind === 'Fill'), 'immutable Order/Fill summaries are never marked unknown');

  // 4. Re-running the same complete sync after unknown transition is idempotent.
  const after = [...rec.upserts, ...rec.unknowns, ...rec.unchanged];
  const repeat = reconcileDomainSyncRun(after, collectTradingDomain(removedManifest, { at: '2026-12-07T05:00:00.000Z' }));
  assert.deepEqual(repeat.unknowns, []);
});

test('DOMAIN_RELATIONS matches Ontology 1:1 and RelateDomainRecords is idempotent and respects cross-domain 403 boundaries', async () => {
  assert.deepEqual(DOMAIN_RELATIONS, ONTOLOGY_DOMAIN_RELATIONS);
  const { handlers, sources } = register();
  assert.ok(handlers.has('RelateDomainRecords'));
  await assert.rejects(() => handlers.get('ReadDomainSource')(), /Data Connections/);
  await assert.rejects(() => sources.get('OrderSource').apply(), /Data Connections/);
  assert.throws(() => domainQueryFor('Study'), /Unknown Business Domain source type/);

  const fixture = makeCompleteDomainsFixture();
  const dataRows = collectDataDomain(fixture.domains.Data, { at: AT }).rows;
  const store = new Map();
  for (const r of dataRows) {
    const bucket = store.get(r.kind) ?? [];
    bucket.push({ ref: { type: r.kind, id: r.key }, properties: r.properties });
    store.set(r.kind, bucket);
  }
  // Seed a stale intra-Data edge AND a cross-domain Study edge (which data-agent cannot read).
  const edges = [
    { type: 'DataSourceProvides', from: { type: 'Dataset', id: 'dataset:binance-usdm-5m' }, to: { type: 'DataSource', id: 'ds:OLD' } },
    { type: 'DataExposureRecordStudy', from: { type: 'DataExposureRecord', id: 'exp:usdm-oct-dev' }, to: { type: 'Study', id: 'study-cross' } },
  ];
  const ops = [];
  const makeGraph = (forbiddenTypes = new Set()) => ({
    async query({ type }) {
      if (forbiddenTypes.has(type)) {
        const err = new Error('Permission denied');
        err.status = 403;
        throw err;
      }
      return { items: store.get(type) ?? [] };
    },
    async follow(ref, name) {
      const rel = DOMAIN_RELATIONS.find(r => r.type === ref.type && r.name === name);
      return edges.filter(e => e.type === rel.link && e.from.type === ref.type && e.from.id === ref.id).map(e => ({ ref: e.to }));
    },
    async unlink(edge) {
      ops.push(['unlink', edge.type, edge.from.id, edge.to.id]);
      const idx = edges.findIndex(e => e.type === edge.type && e.from.id === edge.from.id && e.to.id === edge.to.id);
      if (idx >= 0) edges.splice(idx, 1);
    },
    async linkBatch(batch) {
      for (const edge of batch) {
        ops.push(['link', edge.type, edge.from.id, edge.to.id]);
        edges.push(edge);
      }
    },
  });

  const relate = handlers.get('RelateDomainRecords');
  const runAs = async (domain, forbiddenTypes) => {
    let write;
    const anchor = await relate({ domain }, { edit(res, fn) { write = fn; return res; } });
    assert.deepEqual(anchor, { type: 'DomainSync', id: domain });
    await write(makeGraph(forbiddenTypes));
  };

  // data-agent cannot read Study or Experiment (403) -> reconciles Data relations without touching Study edge!
  await runAs('Data', new Set(['Study', 'Experiment']));
  assert.equal(ops[0][0], 'unlink', 'stale intra-Data link unlinked before new links');
  assert.ok(edges.some(e => e.type === 'DataSourceProvides' && e.to.id === 'ds:binance-vision'));
  assert.ok(!edges.some(e => e.to.id === 'ds:OLD'));
  assert.ok(edges.some(e => e.type === 'DataExposureRecordStudy' && e.to.id === 'study-cross'), 'unreadable cross-domain edge preserved');

  // Re-running is idempotent: zero operations.
  ops.length = 0;
  await runAs('Data', new Set(['Study', 'Experiment']));
  assert.deepEqual(ops, []);

  // Calling on an unreadable Domain throws 403.
  await assert.rejects(() => runAs('Trading', new Set(['TradingRuntime', 'Instrument', 'Fill'])), /Permission denied/);
});

test('sync-domains CLI arg parser, manifest-dir loader, and dry-run orchestrator work deterministically', async () => {
  const parsed = parseDomainArgs(['--domain', 'Data', '--domain', 'Risk', '--dry-run', '--port', '3395']);
  assert.deepEqual(parsed.domains, ['Data', 'Risk']);
  assert.equal(parsed.dryRun, true);
  assert.equal(parsed.port, 3395);

  const fixture = makeCompleteDomainsFixture();
  const summary = await collectAndSyncDomains({ domains: DOMAIN_SOURCE_DOMAINS, fixture, dryRun: true });
  assert.equal(summary.mode, 'dry-run');
  assert.equal(summary.runs.length, 6);
  assert.ok(summary.runs.every(r => r.complete === true && r.rowCount > 0));

  // Missing manifest in manifestDir marks complete: false safely rather than crashing.
  const dir = mkdtempSync(join(tmpdir(), 'monday-domain-manifests-'));
  try {
    writeFileSync(join(dir, 'risk.json'), JSON.stringify(fixture.domains.Risk));
    const okManifest = loadDomainManifestFromDir(dir, 'Risk');
    assert.equal(collectDomain('Risk', okManifest, { at: AT }).complete, true);
    const missingManifest = loadDomainManifestFromDir(dir, 'Trading');
    assert.equal(collectDomain('Trading', missingManifest, { at: AT }).complete, false);
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
});
