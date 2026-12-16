// V2 P4 unit tests: remaining Business Domain read-only collectors (Research, Data, Strategy, Portfolio, Risk, Trading),
// redaction, schema validation, completeness-invariant reconciliation, DOMAIN_RELATIONS parity, and RelateDomainRecords.
import assert from 'node:assert/strict';
import { mkdtempSync, rmSync, symlinkSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { Ontology } from '@mdn-foundry/engine/packages/ontology/model.js';
import { parseDomainArgs } from '../../scripts/sync-domains.mjs';
import {
  assertNoSecrets, collectDataDomain, collectDomain, collectInfrastructureDomain, collectPortfolioDomain, collectResearchDomain,
  collectRiskDomain, collectStrategyDomain, collectTradingDomain, loadDomainManifestFromDir, redactDomainText,
} from '../integrations/domain-collectors.mjs';
import { buildWriteDomainRunSql, reconcileDomainSyncRun, validateDomainRows } from '../integrations/domain-store.mjs';
import { collectAndSyncDomains, domainQueryFor } from '../integrations/domain-sync.mjs';
import { document, DOMAIN_RELATIONS as ONTOLOGY_DOMAIN_RELATIONS } from '../ontology/index.mjs';
import { DOMAIN_RELATIONS, register } from '../package/implementation.mjs';
import { DOMAIN_SOURCE_DOMAINS, DOMAIN_SOURCE_TYPES } from '../resources/domains.mjs';
import { DEFAULT_AT as AT, makeCompleteDomainsFixture } from './fixtures/domains-fixture.mjs';

const model = new Ontology(document);

test('all 7 Business Domain collectors normalize and validate all 56 source types with zero secrets', () => {
  const fixture = makeCompleteDomainsFixture();
  const collectors = {
    Data: collectDataDomain,
    Research: collectResearchDomain,
    Strategy: collectStrategyDomain,
    Portfolio: collectPortfolioDomain,
    Risk: collectRiskDomain,
    Trading: collectTradingDomain,
    Infrastructure: collectInfrastructureDomain,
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
  assert.deepEqual([...seenKinds].sort(), [...DOMAIN_SOURCE_TYPES].sort(), 'all 56 domain source types exercised');
  // Verify forbidden apiKey / apiSecret on TradingAccount were stripped silently.
  const pfRun = collectPortfolioDomain(fixture.domains.Portfolio, { at: AT });
  const acct = pfRun.rows.find(r => r.kind === 'TradingAccount');
  assert.equal(acct.properties.apiKey, undefined);
  assert.equal(acct.properties.apiSecret, undefined);
  assert.ok(!JSON.stringify(pfRun).includes('super-secret-value'));
});

test('redaction strips emails, tokens, private keys, credentialed URIs, SSH keys, private IPs and preserves quant/ML terms', () => {
  const dirty = [
    'owner trader@fund.example',
    'Bearer eyJhbGciOi.secretpayload',
    'Bearer abcdefg==',
    'ya29.a0AfH6SM_tokenvalue',
    'AIzaSyD12345678901234567890',
    'sk-proj-1234567890abcdef',
    'sk-ant-api03-1234567890abcdef',
    'ghp_1234567890abcdef',
    'github_pat_1234567890_abcdefghijkl',
    'glpat-1234567890abcdef',
    'AKIAIOSFODNN7EXAMPLE',
    'xoxb-1234567890-abcdef',
    'postgres://admin:topsecret@db.internal:5432/prod',
    'rediss://default:redispass@redis:6379/0',
    'amqps://mq:mqpass@broker:5671',
    'clickhouse://ch:chpass@clickhouse:8123',
    'ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAIexamplekey',
    'ecdsa-sha2-nistp256 AAAAE2VjZHNhLXNoYTItbmlzdHAyNTY=',
    'sk-ssh-ed25519@openssh.com AAAAGnNrLXNzaC1lZDI1NTE5QG9wZW5zc2guY29t',
    '10.0.1.5 172.16.4.2 192.168.1.9 127.0.0.1 169.254.169.254',
    '-----BEGIN RSA PRIVATE KEY-----\nabc123\n-----END RSA PRIVATE KEY-----',
    '-----BEGIN OPENSSH PRIVATE KEY-----',
    'features: skewness_2h sklearn-1.5',
  ].join(' | ');
  const cleaned = redactDomainText(dirty);
  for (const leak of [
    'trader@fund.example', 'eyJhbGciOi', 'abcdefg==', 'ya29.', 'AIzaSyD', 'sk-proj-', 'sk-ant-',
    'ghp_', 'github_pat_', 'glpat-', 'AKIAIOSFODNN7EXAMPLE', 'xoxb-',
    'topsecret', 'redispass', 'mqpass', 'chpass', 'AAAAC3Nza', 'AAAAE2VjZH', 'AAAAGnNr',
    '10.0.1.5', '172.16.4.2', '192.168.1.9', '127.0.0.1', '169.254.169.254',
    'BEGIN RSA PRIVATE KEY', 'BEGIN OPENSSH PRIVATE KEY',
  ]) {
    assert.ok(!cleaned.includes(leak), `redacted text must not contain ${leak}`);
  }
  // Legitimate quant/ML identifiers must never be corrupted.
  assert.ok(cleaned.includes('skewness_2h'), 'skewness_2h must remain intact');
  assert.ok(cleaned.includes('sklearn-1.5'), 'sklearn-1.5 must remain intact');
  assertNoSecrets(cleaned, 'cleaned text');
  assertNoSecrets(redactDomainText('Authorization: Bearer abcdefg=='), 'padded bearer');

  // F-03.3: Truncated encrypted PEM with RFC 1421 headers + blank line before base64 body must redact body completely.
  const truncatedEncryptedPem = [
    '-----BEGIN RSA PRIVATE KEY-----',
    'Proc-Type: 4,ENCRYPTED',
    'DEK-Info: AES-128-CBC,0123456789ABCDEF0123456789ABCDEF',
    '',
    'MIIEpAIBAAKCAQEA1234567890abcdef',
    'QWERTYUIOPASDFGHJKLZXCVBNM123456==',
    'features: skewness_2h sklearn-1.5',
  ].join('\n');
  const redactedEncrypted = redactDomainText(truncatedEncryptedPem);
  for (const leak of ['BEGIN RSA PRIVATE KEY', 'Proc-Type', 'DEK-Info', 'MIIEpAIBAAKCAQEA', 'QWERTYUIOPASDFGH']) {
    assert.ok(!redactedEncrypted.includes(leak), `truncated encrypted PEM must not leak ${leak}`);
  }
  assert.ok(redactedEncrypted.includes('features: skewness_2h sklearn-1.5'), 'trailing non-PEM line stays intact');
  assertNoSecrets(redactedEncrypted, 'truncated encrypted PEM');
  assert.throws(() => assertNoSecrets('leak: ops@example.com', 'test'), /email address/);
  assert.throws(() => assertNoSecrets('postgres://u:pw@host:5432/db', 'test'), /credentialed URI/);
  assert.throws(() => assertNoSecrets('rediss://u:pw@redis:6379', 'test'), /credentialed URI/);
  assert.throws(() => assertNoSecrets('Bearer abcdefg==', 'test'), /bearer token/);
  assert.throws(() => assertNoSecrets('-----BEGIN PKCS8 PRIVATE KEY-----', 'test'), /private key block/);
  assert.throws(() => assertNoSecrets('host 192.168.0.5', 'test'), /private IPv4/);
  assert.throws(() => assertNoSecrets('key sk-proj-abcdefghijklm', 'test'), /API key/);
  assert.throws(() => assertNoSecrets('pat github_pat_1234567890_abcdefghijkl', 'test'), /GitHub PAT/);
  assert.throws(() => assertNoSecrets('gl glpat-1234567890abcdef', 'test'), /GitLab token/);

  // buildWriteDomainRunSql rejects unredacted secrets in scope.
  const fixture = makeCompleteDomainsFixture();
  const riskRun = collectRiskDomain(fixture.domains.Risk, { at: AT });
  assert.throws(
    () => buildWriteDomainRunSql({ ...riskRun, scope: 'risk:rediss://u:pw@redis:6379' }),
    /Redaction violation/,
  );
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
      Instrument: fixture.domains.Trading.records.Instrument.filter(i => i.instrumentId !== 'inst:binance:BTCUSDT'),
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
  assert.match(domainQueryFor('Order'), /FROM "sources"\.records/);
  for (const badSchema of ['sources; DROP TABLE x; --', 'sources" OR 1=1--', 'UPPER', '1bad', '']) {
    assert.throws(() => domainQueryFor('Order', badSchema), /Invalid SQL schema identifier/);
  }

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
  assert.equal(summary.runs.length, 7);
  assert.ok(summary.runs.every(r => r.complete === true && r.rowCount > 0));

  // Missing manifest in manifestDir marks complete: false safely; unknown domains & symlinks are rejected (F-05).
  const dir = mkdtempSync(join(tmpdir(), 'monday-domain-manifests-'));
  const outsideDir = mkdtempSync(join(tmpdir(), 'monday-domain-outside-'));
  try {
    writeFileSync(join(dir, 'risk.json'), JSON.stringify(fixture.domains.Risk));
    const okManifest = loadDomainManifestFromDir(dir, 'Risk');
    assert.equal(collectDomain('Risk', okManifest, { at: AT }).complete, true);
    const missingManifest = loadDomainManifestFromDir(dir, 'Trading');
    assert.equal(collectDomain('Trading', missingManifest, { at: AT }).complete, false);

    assert.throws(() => loadDomainManifestFromDir(dir, '../etc/passwd'), /Unknown Business Domain/);
    const outsideFile = join(outsideDir, 'data.json');
    writeFileSync(outsideFile, JSON.stringify(fixture.domains.Data));
    symlinkSync(outsideFile, join(dir, 'data.json'));
    assert.throws(() => loadDomainManifestFromDir(dir, 'Data'), /symbolic link/);
  } finally {
    rmSync(dir, { recursive: true, force: true });
    rmSync(outsideDir, { recursive: true, force: true });
  }
});
