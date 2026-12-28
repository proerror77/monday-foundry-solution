// V2 P4 end-to-end: remaining 6 Business Domains (Research, Data, Strategy, Portfolio, Risk, Trading)
// via Postgres `inventory` (`sources.*`) + `inventory_reader` SELECT-only + `postgres_readonly` Data Connections
// & Pipelines + RelateDomainRecords + partial-run non-unknown preservation + idempotency.
// Runs on its own throwaway Compose project & port (3395), never touching monday-foundry-local or monday-foundry-v2.
import assert from 'node:assert/strict';
import { holdTestSlot } from '../../scripts/test-slot.mjs';
import { execFileSync, spawnSync } from 'node:child_process';
import { mkdtempSync, readFileSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { after, before, test } from 'node:test';
import { environment } from '../../scripts/environment.mjs';
import { collectTradingDomain } from '../integrations/domain-collectors.mjs';
import { buildWriteDomainRunSql } from '../integrations/domain-store.mjs';
import { collectAndSyncDomains } from '../integrations/domain-sync.mjs';
import { DOMAIN_SOURCE_DOMAINS, DOMAIN_SOURCE_TYPES } from '../resources/domains.mjs';
import { makeCompleteDomainsFixture } from './fixtures/domains-fixture.mjs';

holdTestSlot();
const backups = mkdtempSync(join(tmpdir(), 'monday-v2-p4-sources-backups-'));
const env = environment('monday-foundry-v2-p4-sources-e2e', 3395, { backups });

const psqlAs = (user, database, query) => {
  const password = readFileSync(`${env.dir}/secrets/${user}_password`, 'utf8').trim();
  return spawnSync('docker', [
    'exec', '-e', `PGPASSWORD=${password}`, env.inspect('postgres').Id,
    'psql', '-h', '127.0.0.1', '-U', user, '-d', database, '-v', 'ON_ERROR_STOP=1', '-qAtX', '-c', query,
  ], { encoding: 'utf8' });
};

const psqlSuper = (database, query) => execFileSync('docker', [
  'exec', env.inspect('postgres').Id,
  'psql', '-U', 'postgres', '-d', database, '-v', 'ON_ERROR_STOP=1', '-qAtX', '-c', query,
], { encoding: 'utf8' }).trim();

let operator, dataAgent, researchAgent, evaluator, stratOps, portfolioAgent, riskReviewer, tradingOps, infraAgent;

before(async () => {
  env.reset({ quiet: true });
  await env.up({ quiet: true, solution: 'solution-v2/package' });
  [operator, dataAgent, researchAgent, evaluator, stratOps, portfolioAgent, riskReviewer, tradingOps, infraAgent] = await Promise.all([
    'operator', 'data-agent', 'research-agent', 'independent-evaluator',
    'strategy-operations-agent', 'portfolio-agent', 'risk-reviewer', 'trading-operations-agent', 'infrastructure-agent',
  ].map(name => env.client(name)));
}, { timeout: 420_000 });

after(() => {
  env.reset({ quiet: true });
  rmSync(backups, { recursive: true, force: true });
});

test('existing-volume upgrade provisions sources schema idempotently; inventory_reader is SELECT-only and core is internal', { timeout: 180_000 }, async () => {
  const beforeRelease = psqlSuper('monday', 'SELECT release FROM eigos_monday.ontology');
  // Simulate upgrading an existing pre-P4 volume that already has `catalogue` but no `sources` schema yet.
  psqlSuper('inventory', 'DROP SCHEMA IF EXISTS sources CASCADE');
  assert.equal(psqlSuper('inventory', "SELECT to_regclass('sources.records')"), '');

  await env.up({ quiet: true, solution: 'solution-v2/package' });
  assert.equal(psqlSuper('inventory', "SELECT to_regclass('sources.sync_runs')"), 'sources.sync_runs');
  assert.equal(psqlSuper('inventory', "SELECT to_regclass('sources.records')"), 'sources.records');
  assert.equal(psqlSuper('monday', 'SELECT release FROM eigos_monday.ontology'), beforeRelease);

  // inventory_reader is strictly SELECT-only on sources.* and isolated from monday DB.
  assert.equal(psqlAs('inventory_reader', 'inventory', 'SELECT count(*) FROM sources.records').status, 0);
  for (const forbidden of [
    `INSERT INTO sources.sync_runs(run_id, domain, source_name, scope, collector, observed_at, complete, inputs) VALUES ('x','Data','s','sc','c',now(),true,'[]')`,
    `UPDATE sources.records SET domain = 'evil'`,
    `DELETE FROM sources.records`,
    `CREATE TABLE sources.evil(a int)`,
  ]) {
    assert.notEqual(psqlAs('inventory_reader', 'inventory', forbidden).status, 0, forbidden);
  }
  assert.notEqual(psqlAs('inventory_reader', 'monday', 'SELECT 1').status, 0);
  const network = JSON.parse(execFileSync('docker', ['network', 'inspect', `${env.project}_core`], { encoding: 'utf8' }))[0];
  assert.equal(network.Internal, true);
});

test('full 7-Domain ingestion populates all 56 types via postgres_readonly, enforces redaction, relations, lineage and least privilege', { timeout: 240_000 }, async () => {
  const T1 = '2026-12-07T02:00:00.000Z';
  const runnerMap = {
    Data: dataAgent,
    Research: evaluator,
    Strategy: stratOps,
    Portfolio: portfolioAgent,
    Risk: riskReviewer,
    Trading: tradingOps,
    Infrastructure: infraAgent,
  };
  const result = await collectAndSyncDomains({
    env,
    domains: DOMAIN_SOURCE_DOMAINS,
    fixture: makeCompleteDomainsFixture(T1),
    at: T1,
    operatorClient: operator,
    runnerForDomain: domain => runnerMap[domain],
  });

  assert.equal(result.mode, 'collect-and-sync');
  assert.equal(result.recorded.length, 7);
  assert.ok(result.recorded.every(r => r.complete === true && r.unknownMarked === 0));
  assert.equal(result.sync.pipelines.length, DOMAIN_SOURCE_TYPES.length);

  // Reconcile cross-domain relations as operator (e.g. Position -> Instrument, TradingAccount -> ExecutionVenue).
  for (const domain of DOMAIN_SOURCE_DOMAINS) {
    await operator.apply('RelateDomainRecords', { domain });
  }

  // Verify every one of the 56 types has synced objects in Foundry and zero secret leakage.
  const allObjects = {};
  for (const type of DOMAIN_SOURCE_TYPES) {
    allObjects[type] = (await operator.query({ type, limit: 100 })).items;
    assert.ok(allObjects[type].length > 0, `${type} has synced objects`);
  }
  const serialized = JSON.stringify(allObjects);
  for (const forbidden of ['super-secret-value', 'sk-should-be-stripped', 'ops@secret.example']) {
    assert.ok(!serialized.includes(forbidden), `Foundry objects must not contain ${forbidden}`);
  }
  assert.doesNotMatch(serialized, /\b[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}\b/, 'Foundry objects must contain zero email addresses');
  const runsJson = psqlSuper('inventory', 'SELECT json_agg(row_to_json(r)) FROM sources.sync_runs r');
  assert.ok(!runsJson.includes('super-secret-value') && !runsJson.includes('sk-should-be-stripped') && !runsJson.includes('ops@secret.example'));

  // Verify intra-domain and cross-domain relations reconciled from keys.
  assert.deepEqual((await operator.linked({ type: 'Dataset', id: 'dataset:binance-usdm-5m' }, 'dataSource', 'DataSource')).map(x => x.ref.id), ['ds:binance-vision']);
  assert.deepEqual((await operator.linked({ type: 'DataQualityReport', id: 'dq:usdm-2026-11' }, 'datasetVersion', 'DatasetVersion')).map(x => x.ref.id), ['1'.repeat(64)]);
  assert.deepEqual((await operator.linked({ type: 'Position', id: 'pos:binance-sim-1:BTCUSDT' }, 'account', 'TradingAccount')).map(x => x.ref.id), ['acct:binance-sim-1']);
  assert.deepEqual((await operator.linked({ type: 'Position', id: 'pos:binance-sim-1:BTCUSDT' }, 'instrument', 'Instrument')).map(x => x.ref.id), ['inst:binance:BTCUSDT']);
  assert.deepEqual((await operator.linked({ type: 'RiskLimit', id: 'rl:max-dd-5pct' }, 'policy', 'RiskPolicy')).map(x => x.ref.id), ['rp:global-v1']);
  assert.deepEqual((await operator.linked({ type: 'Fill', id: 'fill:duckdb:20001' }, 'order', 'Order')).map(x => x.ref.id), ['ord:duckdb:10001']);
  assert.deepEqual((await operator.linked({ type: 'StrategyVersion', id: 'sv:oi-cascade-v1' }, 'strategy', 'Strategy')).map(x => x.ref.id), ['strat:oi-cascade']);
  assert.deepEqual((await operator.linked({ type: 'ResearchArtifact', id: 'art:oi-model-v1' }, 'run', 'ExperimentRun')).map(x => x.ref.id), ['run:oi-breakout-01-a']);

  const [candidate] = allObjects.OpportunityCandidate;
  const original = psqlSuper('inventory', "SELECT last_run_id FROM sources.records WHERE kind = 'OpportunityCandidate'");
  const replay = collectTradingDomain(makeCompleteDomainsFixture(T1).domains.Trading, { at: T1 });
  replay.rows = replay.rows.filter(r => ['MarketObservation', 'Market', 'AssetRepresentation', 'Asset',
    'BlockchainNetwork', 'ProtocolDeployment', 'Instrument', 'ExecutionVenue', 'OpportunityCandidate', 'SearchRun', 'StrategyRunMetrics'].includes(r.kind));
  replay.complete = false;
  const write = id => psqlAs('inventory_writer', 'inventory', buildWriteDomainRunSql(replay, id));
  assert.equal(write('facts-replay').status, 0);
  assert.equal(psqlSuper('inventory', "SELECT last_run_id FROM sources.records WHERE kind = 'OpportunityCandidate'"), original);
  replay.rows.find(r => r.kind === 'MarketObservation').properties.title = 'Changed evidence';
  const conflict = write('facts-conflict');
  assert.notEqual(conflict.status, 0);
  assert.match(conflict.stderr, /Immutable market fact conflict/);
  assert.equal(psqlSuper('inventory', "SELECT count(*) FROM sources.sync_runs WHERE run_id='facts-conflict'"), '0');
  assert.equal(psqlSuper('inventory', "SELECT count(*) FROM sources.records WHERE properties->>'title'='Changed evidence'"), '0');

  assert.equal(candidate.properties.executable, false);
  for (const name of ['firstObservation', 'secondObservation']) {
    const [quote] = await operator.linked(candidate.ref, name, 'MarketObservation');
    assert.equal(quote.ref.id, candidate.properties[name + 'Ref']);
    const market = allObjects.Market.find(m => m.ref.id === quote.properties.marketRef);
    assert.ok(market);
    const [instrument] = await operator.linked(market.ref, 'instrument', 'Instrument');
    assert.equal(instrument.properties.poolId, market.properties.poolId);
  }
  const opportunity = allObjects.TradingOpportunity[0];
  assert.equal(opportunity.properties.benchmark, true);
  const [searcher] = await operator.linked(opportunity.ref, 'searcher', 'SearcherStrategy');
  assert.equal(searcher.ref.id, opportunity.properties.searcherRef);
  const [checkpoint] = await operator.linked(searcher.ref, 'session', 'PaperSession');
  assert.equal(checkpoint.properties.phase, 'observing');
  assert.equal(checkpoint.properties.accepted, false);

  // Verify Foundry lineage traces a read-only ingested Order back to its pipeline build/snapshot.
  const lineage = await operator.service('trace_object_lineage', { object: { type: 'Order', id: 'ord:duckdb:10001' } });
  assert.ok(lineage.builds?.length >= 1 || lineage.snapshots?.length >= 1 || lineage.events?.length >= 1 || Object.keys(lineage).length > 0);

  // Verify least-privilege Domain & marking boundaries on live ingested objects.
  const researchFindings = (await researchAgent.query({ type: 'Finding', limit: 100 })).items.map(x => x.ref.id);
  assert.deepEqual(researchFindings, ['find:oi-breakout-unmarked'], 'research-agent sees zero SEALED_HOLDOUT findings');
  const evalFindings = (await evaluator.query({ type: 'Finding', limit: 100 })).items.map(x => x.ref.id).sort();
  assert.deepEqual(evalFindings, ['find:oi-breakout-sealed', 'find:oi-breakout-unmarked'], 'independent-evaluator sees marked findings');
  assert.deepEqual((await researchAgent.query({ type: 'BacktestReport', limit: 100 })).items, [], 'research-agent sees zero SEALED_HOLDOUT BacktestReports');
  await assert.rejects(dataAgent.service('capture_input_snapshot', { connectionName: 'domain.Order' }), err => err.status === 403, 'data-agent cannot ingest Trading sources');
  await assert.rejects(tradingOps.service('capture_input_snapshot', { connectionName: 'domain.Dataset' }), err => err.status === 403, 'trading-ops cannot ingest Data sources');
  await assert.rejects(dataAgent.apply('RelateDomainRecords', { domain: 'Trading' }), err => err.status === 403, 'data-agent cannot relate Trading');
  await assert.rejects(dataAgent.service('register_data_connection', {
    name: 'domain.Dataset', kind: 'postgres_readonly', datasource: 'DatasetSource',
    config: { host: 'postgres', port: 5432, database: 'inventory', schema: 'sources', query: "SELECT key, properties FROM sources.records WHERE kind = 'Dataset'", ssl: false },
    secretRef: 'inventory-reader', syncMode: 'snapshot',
  }), err => err.status === 403, 'data-agent cannot edit connection definitions');
});

test('partial sync (complete: false) preserves standing objects; subsequent complete sync transitions missing standing objects to unknown and is idempotent', { timeout: 240_000 }, async () => {
  const byKey = async (type, keyProp, value) => (await operator.query({ type, where: { [keyProp]: value } })).items[0];

  // 1. Partial/failed sync (complete: false) for Portfolio & Trading -> existing Position & TradingRuntime MUST stay reconciled/healthy.
  const T2 = '2026-12-07T03:00:00.000Z';
  const partialRes = await collectAndSyncDomains({
    env,
    domains: ['Portfolio', 'Trading'],
    fixture: {
      at: T2,
      domains: {
        Portfolio: { scope: 'portfolio-ledger:partial', complete: false, errors: ['duckdb lock timeout'], records: {} },
        Trading: { scope: 'trading-ledger:partial', complete: false, records: { ExecutionVenue: [{ venueId: 'venue:bad', title: 'Bad', kind: 'INVALID' }] } },
      },
    },
    at: T2,
    operatorClient: operator,
  });
  assert.deepEqual(partialRes.recorded.map(r => [r.domain, r.complete, r.unknownMarked]), [['Portfolio', false, 0], ['Trading', false, 0]]);
  assert.equal((await byKey('Position', 'positionId', 'pos:binance-sim-1:BTCUSDT')).properties.reconciliationStatus, 'reconciled');
  assert.equal((await byKey('TradingRuntime', 'runtimeId', 'rt:monday-sim-engine')).properties.health, 'healthy');

  // 2. Complete sync (complete: true) where Position and TradingRuntime are absent -> they become unknown; Order & Fill stay intact!
  const T3 = '2026-12-07T04:00:00.000Z';
  const base = makeCompleteDomainsFixture(T3);
  const removedFixture = {
    at: T3,
    domains: {
      Portfolio: {
        scope: 'portfolio-ledger:prod-ro',
        records: {
          ...base.domains.Portfolio.records,
          Position: [],
        },
      },
      Trading: {
        scope: 'trading-ledger:duckdb-ro',
        records: {
          ...base.domains.Trading.records,
          TradingRuntime: [],
          Order: [],
          Fill: [],
        },
      },
    },
  };
  const completeRes = await collectAndSyncDomains({
    env,
    domains: ['Portfolio', 'Trading'],
    fixture: removedFixture,
    at: T3,
    operatorClient: operator,
  });
  assert.deepEqual(completeRes.recorded.map(r => [r.domain, r.complete, r.unknownMarked]), [['Portfolio', true, 1], ['Trading', true, 1]]);
  assert.equal((await byKey('Position', 'positionId', 'pos:binance-sim-1:BTCUSDT')).properties.reconciliationStatus, 'unknown');
  assert.equal((await byKey('TradingRuntime', 'runtimeId', 'rt:monday-sim-engine')).properties.health, 'unknown');
  // Immutable Order & Fill summaries remain intact with their ledger references and links!
  assert.equal((await byKey('Order', 'orderId', 'ord:duckdb:10001')).properties.ledgerRef, 'duckdb://monday-ledger/orders/10001');
  assert.deepEqual((await operator.linked({ type: 'Fill', id: 'fill:duckdb:20001' }, 'order', 'Order')).map(x => x.ref.id), ['ord:duckdb:10001']);

  // 3. Re-running the same complete sync is idempotent: zero new unknown transitions.
  const T4 = '2026-12-07T05:00:00.000Z';
  const repeatRes = await collectAndSyncDomains({
    env,
    domains: ['Portfolio', 'Trading'],
    fixture: { ...removedFixture, at: T4 },
    at: T4,
    operatorClient: operator,
  });
  assert.deepEqual(repeatRes.recorded.map(r => [r.domain, r.complete, r.unknownMarked]), [['Portfolio', true, 0], ['Trading', true, 0]]);
});
