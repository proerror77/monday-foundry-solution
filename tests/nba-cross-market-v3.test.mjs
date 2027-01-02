import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import { mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { DatabaseSync } from 'node:sqlite';
import test from 'node:test';
import { Ontology, parseOntologySql } from '@mdn-foundry/engine/packages/ontology/model.js';
import { streamBatchSchema } from '@mdn-foundry/engine/packages/runtime/inbound-listeners.js';
import { Indexing } from '@mdn-foundry/engine/packages/runtime/indexing.js';

import {
  buildNbaCrossMarketV3Batches,
  canonicalJsonPyCompatible,
  main as nbaMain,
  pullLocalNbaCrossMarketState,
  pushToLiveFoundry,
} from '../research-pipeline/paper_engine/nba_cross_market_to_v3.mjs';
import { document } from '../solution-v3/ontology/index.mjs';
import { queries } from '../solution-v3/package/implementation.mjs';

const model = new Ontology(document);

function makeSampleSnapshotDir(nowMs = 1_798_000_000_000, { missingBookOnDet = false } = {}) {
  const dir = mkdtempSync(join(tmpdir(), 'nba-v3-test-'));
  const body = {
    captured_utc_ms: nowMs - 15_000,
    date_iso: '2026-12-23',
    prev_frame_sha256: '0'.repeat(64),
    spec_sha256: '2'.repeat(64),
    spec_version: 'monday.nba_cross_market.v1',
    games: [
      {
        date_iso: '2026-12-23',
        away_team: 'OKC',
        home_team: 'NOP',
        poly_slug: 'nba-okc-nop-2026-12-23',
        kalshi_event_ticker: 'KXNBAGAME-26DEC23OKCNOP',
        clock_window: 'pre_game_safe',
        rule_verdict: {
          passed: true,
          poly_includes_overtime: true,
          kalshi_aligned: true,
          postponement_clause_note: 'poly_cancel_50_50_vs_kalshi_48h_fair_price',
          block_reason: null,
        },
        volume_24h_usd: 28_500,
        away_out_count: 5,
        home_out_count: 2,
        away_report: {
          team: 'OKC',
          token_id: '70011',
          poly_best_bid: 0.46,
          poly_best_ask: 0.47,
          poly_mid: 0.465,
          poly_top3_bid_usd: 6200,
          poly_top3_ask_usd: 2300,
          kalshi_mid: 0.475,
          sportsbook_prob: 0.4912,
          bpi_prob: 0.663,
          fair_prob_l2: 0.481,
          taker_vwap_ask: 0.47,
          taker_v2_fee: 0.012455,
          net_taker_edge: -0.001455,
          maker_bid_quote: 0.46,
          net_maker_edge: 0.021,
          action: 'maker_zero_fee_bid',
          recommended_usd: 29,
          reason: 'zero_fee_maker_edge=+0.0210>=0.0160',
        },
        home_report: {
          team: 'NOP',
          token_id: '70012',
          poly_best_bid: 0.53,
          poly_best_ask: 0.54,
          poly_mid: 0.535,
          poly_top3_bid_usd: 2500,
          poly_top3_ask_usd: 7700,
          kalshi_mid: 0.525,
          sportsbook_prob: 0.5088,
          bpi_prob: 0.337,
          fair_prob_l2: 0.5134,
          taker_vwap_ask: 0.54,
          taker_v2_fee: 0.01242,
          net_taker_edge: -0.03902,
          maker_bid_quote: 0.53,
          net_maker_edge: -0.0166,
          action: 'no_trade',
          recommended_usd: 0,
          reason: 'below_cost_matched_hurdle',
        },
      },
      {
        date_iso: '2026-12-23',
        away_team: 'DET',
        home_team: 'ATL',
        poly_slug: 'nba-det-atl-2026-12-23',
        kalshi_event_ticker: 'KXNBAGAME-26DEC23DETATL',
        clock_window: 'pre_game_safe',
        rule_verdict: {
          passed: true,
          poly_includes_overtime: true,
          kalshi_aligned: true,
          postponement_clause_note: 'poly_cancel_50_50_vs_kalshi_48h_fair_price',
          block_reason: null,
        },
        volume_24h_usd: 15_400,
        away_out_count: 3,
        home_out_count: 5,
        away_report: {
          team: 'DET',
          token_id: '70021',
          poly_best_bid: missingBookOnDet ? null : 0.49,
          poly_best_ask: missingBookOnDet ? null : 0.50,
          poly_mid: 0.50,
          poly_top3_bid_usd: 0,
          poly_top3_ask_usd: 0,
          kalshi_mid: missingBookOnDet ? 0.70 : 0.495,
          sportsbook_prob: missingBookOnDet ? 0.70 : 0.4758,
          bpi_prob: 0.473,
          fair_prob_l2: missingBookOnDet ? 0.66 : 0.486,
          taker_vwap_ask: null,
          taker_v2_fee: null,
          net_taker_edge: null,
          maker_bid_quote: null,
          net_maker_edge: null,
          action: missingBookOnDet ? 'taker_shock_snipe' : 'no_trade',
          recommended_usd: missingBookOnDet ? 200 : 0,
          reason: 'test',
        },
        home_report: {
          team: 'ATL',
          token_id: '70022',
          poly_best_bid: 0.50,
          poly_best_ask: 0.51,
          poly_mid: 0.505,
          poly_top3_bid_usd: 10000,
          poly_top3_ask_usd: 2700,
          kalshi_mid: 0.505,
          sportsbook_prob: 0.5242,
          bpi_prob: 0.527,
          fair_prob_l2: 0.515,
          taker_vwap_ask: 0.51,
          taker_v2_fee: 0.012495,
          net_taker_edge: -0.007495,
          maker_bid_quote: 0.50,
          net_maker_edge: 0.015,
          action: 'no_trade',
          recommended_usd: 0,
          reason: 'below_cost_matched_hurdle',
        },
      },
    ],
  };
  const frameHash = createHash('sha256').update(canonicalJsonPyCompatible(body)).digest('hex');
  writeFileSync(join(dir, 'snapshots.jsonl'), JSON.stringify({ ...body, frame_sha256: frameHash }) + '\n');
  writeFileSync(
    join(dir, 'shadow_ledger.json'),
    JSON.stringify({
      spec_version: 'monday.nba_cross_market.v1',
      spec_sha256: '2'.repeat(64),
      open_maker_quotes: {
        '2026-12-23:OKC@NOP': {
          game_key: '2026-12-23:OKC@NOP',
          team: 'OKC',
          bid_price: 0.46,
          target_usd: 29,
        },
      },
      filled_positions: [],
      canceled_quotes: [],
    }),
  );
  return dir;
}

test('NBA routine clocks do not imply a price jump or toxic flow and quotes do not rewrite Market terms', (t) => {
  const nowMs = 1_798_000_000_000;
  const dir = makeSampleSnapshotDir(nowMs);
  t.after(() => rmSync(dir, { recursive: true, force: true }));
  const loaded = pullLocalNbaCrossMarketState({ stateDir: dir });
  const batches = new Map(buildNbaCrossMarketV3Batches(loaded, nowMs).orderedBatches);
  const markets = batches.get('MarketSource');
  for (const { properties } of markets) {
    assert.ok(!Object.hasOwn(properties, 'spreadBpsSeries'));
    if (properties.venueRef === 'src:market:polymarket') assert.ok(!Object.hasOwn(properties, 'feePpm'));
  }
  for (const [clock, expected] of Object.entries({
    pre_game_safe: 'normal', live_dead_ball: 'normal',
    live_in_play_blocked: 'illiquid', InPlayLive: 'illiquid',
    pre_tipoff_freeze: 'illiquid', TipoffFreeze: 'illiquid', unknown: 'illiquid',
  })) {
    for (const game of loaded.latestFrame.games) game.clock_window = clock;
    const projected = new Map(buildNbaCrossMarketV3Batches(loaded, nowMs).orderedBatches);
    for (const venue of ['polymarket', 'kalshi', 'sportsbook']) {
      const regimes = projected.get('MarketRegimeSource').filter((row) => row.key.startsWith(`src:regime:${venue}:`));
      assert.deepEqual(regimes.map((row) => row.properties.regimeState), Array(4).fill(expected), `${venue} ${clock}`);
    }
  }
});

const quoteFields = ['bidPrice', 'askPrice', 'midPrice', 'spreadBps', 'pricingSurface'];

test('NBA CLI retains full quotes in research ETL and opts in to live quotes and time series independently', async (t) => {
  const dir = makeSampleSnapshotDir(Date.now());
  t.after(() => rmSync(dir, { recursive: true, force: true }));
  const tokenFile = join(dir, 'test-token');
  writeFileSync(tokenFile, 'test-token');
  const args = ['--state-dir', dir, `--etl-dir=${dir}`, '--token-file', tokenFile];
  const ingested = [];
  let submitted, result;
  t.mock.method(console, 'log', (json) => { result = JSON.parse(json); });
  t.mock.method(globalThis, 'fetch', async (url, init) => {
    const body = JSON.parse(init.body);
    if (url.endsWith('/read_object')) return Response.json({ ref: body.object });
    if (body.source === 'MarketRegimeSource') submitted = body.rows;
    if (url.endsWith('/ingest_time_series')) ingested.push(body);
    return Response.json({ id: 'tx', state: 'applied' });
  });
  await nbaMain(args);
  const snapshotRegimes = () => JSON.parse(readFileSync(result.shadowEtlReceipt.snapshotPath, 'utf8')).batches.MarketRegimeSource;
  const local = snapshotRegimes();
  assert.equal(local.length, 12);
  const poly = local.find((row) => row.key.startsWith('src:regime:polymarket:'));
  for (const key of quoteFields) assert.ok(Object.hasOwn(poly.properties, key), key);
  for (const flags of [[], ['--push-foundry-timeseries'], ['--push-foundry-market-quotes']]) {
    submitted = undefined;
    ingested.length = 0;
    await nbaMain([...args, '--push-foundry', ...flags]);
    assert.deepEqual(snapshotRegimes(), local);
    assert.equal(ingested.length, flags.includes('--push-foundry-timeseries') ? local.length : 0);
    assert.ok(ingested.every((body) => body.sync === 'market-mid-price' && body.datasource === 'MarketSource'));
    const expected = structuredClone(local);
    if (!flags.includes('--push-foundry-market-quotes')) {
      for (const { properties } of expected) for (const key of quoteFields) delete properties[key];
    }
    assert.deepEqual(submitted, expected);
  }
});

test('NBA confirms leg and parent deletions in order before any upserts and retries safely after a leg outage', async (t) => {
  const nowMs = 1_798_000_000_000;
  const dir = makeSampleSnapshotDir(nowMs);
  t.after(() => rmSync(dir, { recursive: true, force: true }));
  const loaded = pullLocalNbaCrossMarketState({ stateDir: dir });
  loaded.latestFrame.games[0].away_report.action = 'no_trade';
  const built = buildNbaCrossMarketV3Batches(loaded, nowMs);
  const parent = 'src:opp:nba:2026-12-23:OKC-NOP:OKC';
  const legs = [0, 1].map((slot) => `src:oppleg:nba:2026-12-23:OKC-NOP:OKC:${slot}`);
  const live = new Set([parent, ...legs]);
  const events = [];
  const txs = new Map();
  let outage = true;
  const fetchImpl = async (url, init) => {
    const body = JSON.parse(init.body);
    if (url.endsWith('/read_object')) return Response.json({ ref: body.object });
    if (url.endsWith('/submit_stream_batch')) {
      const { source, rows, deleted, batchId } = body;
      events.push(`${deleted.length ? 'delete' : 'upsert'} ${source}`);
      if (source === 'OpportunityLegSource' && outage) return Response.json({}, { status: 503 });
      assert.ok(!deleted.length || !rows.length, 'tombstones must be separate from upserts');
      txs.set(batchId, body);
      return Response.json({ transactionId: batchId, state: 'applied' });
    }
    if (url.endsWith('/index_status')) {
      const { source, deleted } = txs.get(body.id);
      events.push(`confirm ${source}`);
      for (const key of deleted) live.delete(key);
      return Response.json({ state: 'applied' });
    }
    return Response.json({ status: 'ok' });
  };
  const retry = () => pushToLiveFoundry({ foundryUrl: 'https://foundry.invalid', token: 'test-token', built, fetchImpl });
  await assert.rejects(retry(), /503/);
  assert.deepEqual([...live], [parent, ...legs]);
  assert.deepEqual(events, ['delete OpportunityLegSource']);

  events.length = 0;
  outage = false;
  await retry();
  assert.deepEqual(events.slice(0, 5), [
    'delete OpportunityLegSource', 'confirm OpportunityLegSource',
    'delete OpportunitySource', 'confirm OpportunitySource', 'upsert ExecutionVenueSource',
  ]);
  assert.equal(live.size, 0);
});

test('NBA stream submissions require a transaction ID before polling, further writes or reconciliation', async () => {
  const built = { nowIso: new Date().toISOString(), orderedBatches: [
    ['UnderlyingSource', [{ key: 'u', properties: {} }]], ['InstrumentSource', [{ key: 'i', properties: {} }]],
  ] };
  for (const response of [{}, { id: '   ' }, { transactionId: 9 }, { transaction: { id: 'nested' } }]) {
    const paths = [];
    await assert.rejects(pushToLiveFoundry({
      foundryUrl: 'https://foundry.invalid', token: 'test-token', built,
      fetchImpl: async (url) => {
        paths.push(new URL(url).pathname);
        return Response.json(url.endsWith('/submit_stream_batch') ? response : { state: 'applied' });
      },
    }), /transactionId|transaction ID/i);
    assert.deepEqual(paths, ['/ontology/services/submit_stream_batch']);
  }
});

test('NBA deletion requires applied index status even if the submission claims success', async () => {
  const built = {
    nowIso: new Date().toISOString(),
    orderedBatches: [
      ['OpportunitySource', [{ key: 'src:opp:nba:test', properties: { riskState: 'rejected' } }]],
      ['OpportunityLegSource', []],
      ['UnderlyingSource', [{ key: 'u', properties: {} }]],
    ],
  };
  for (const status of [{}, { state: 'failed' }, { state: 'canceled' }]) {
    const submitted = [];
    await assert.rejects(pushToLiveFoundry({
      foundryUrl: 'https://foundry.invalid', token: 'test-token', built,
      fetchImpl: async (url, init) => {
        if (url.endsWith('/index_status')) return Response.json(status);
        submitted.push(JSON.parse(init.body).source);
        return Response.json({ id: 'tx', state: 'applied' });
      },
    }), /OpportunityLegSource.*state=/);
    assert.deepEqual(submitted, ['OpportunityLegSource']);
  }
});

test('NBA stream removes a missing anchor under an eligible parent and retires both slots on rejection', async (t) => {
  const nowMs = 1_798_000_000_000;
  const dir = makeSampleSnapshotDir(nowMs);
  t.after(() => rmSync(dir, { recursive: true, force: true }));
  const loaded = pullLocalNbaCrossMarketState({ stateDir: dir });

  // Use the pinned Foundry stream parser and indexer with an in-memory graph
  // sink. Run the published SQL against its rows, without a freshness filter.
  const db = new DatabaseSync(':memory:');
  t.after(() => db.close());
  db.exec('CREATE TABLE objects (type TEXT, id TEXT, props TEXT, PRIMARY KEY (type, id))');
  const fields = Object.keys(model.object('Opportunity').properties)
    .map((key) => `json_extract(props, '$.${key}') AS "${key}"`);
  db.exec(`CREATE VIEW Opportunity AS SELECT ${fields.join(', ')} FROM objects WHERE type = 'Opportunity'`);
  const parity = db.prepare(document.functionTypes.find((f) => f.apiName === 'QueryPredictionParityOpportunities').implementation.sql);
  const legs = db.prepare("SELECT id FROM objects WHERE type = 'OpportunityLeg' ORDER BY id");
  const upsert = db.prepare('INSERT OR REPLACE INTO objects VALUES (?, ?, ?)');
  const remove = db.prepare('DELETE FROM objects WHERE type = ? AND id = ?');
  const indexing = new Indexing({ query: (sql) => db.exec(sql) });
  const batchIds = new Set();
  const graph = {
    model,
    async lockWrites() {},
    async ingestBatch(changes) {
      for (const { ref, properties } of changes) {
        if (properties === null) remove.run(ref.type, ref.id);
        else upsert.run(ref.type, ref.id, JSON.stringify(properties));
      }
    },
  };
  const fetchImpl = async (url, init) => {
    const { _organization, _ontology, ...body } = JSON.parse(init.body);
    if (url.endsWith('/read_object')) return Response.json({ ref: body.object });
    if (url.endsWith('/submit_stream_batch') && body.source.startsWith('Opportunity')) {
      const input = streamBatchSchema.parse(body);
      assert.ok(!batchIds.has(input.batchId), 'distinct frames must not reuse the same stream batch ID');
      batchIds.add(input.batchId);
      const count = await indexing.applyWithRowQuarantine(graph, input, input.batchId);
      assert.equal(count, input.rows.length + input.deleted.length);
    }
    return Response.json({ id: 'tx', state: 'applied' });
  };
  const push = (time) => pushToLiveFoundry({
    foundryUrl: 'https://foundry.invalid', token: 'test-token', fetchImpl, evaluateInEngine: false,
    built: buildNbaCrossMarketV3Batches(loaded, time),
  });

  // Three never-published outcomes are already ineligible on the first frame.
  await push(nowMs);
  assert.deepEqual(parity.all().map((r) => r.opportunityId), ['src:opp:nba:2026-12-23:OKC-NOP:OKC']);
  assert.equal(legs.all().length, 2);
  const away = loaded.latestFrame.games[0].away_report;
  away.kalshi_mid = null;
  await push(nowMs + 250);
  assert.deepEqual(parity.all().map((r) => r.opportunityId), ['src:opp:nba:2026-12-23:OKC-NOP:OKC']);
  assert.deepEqual(legs.all().map((r) => r.id), ['src:oppleg:nba:2026-12-23:OKC-NOP:OKC:0']);
  away.action = 'no_trade';
  for (const offset of [500, 750]) {
    const { submitted } = await push(nowMs + offset);
    assert.deepEqual(submitted.filter((b) => b.source.startsWith('Opportunity')).map((b) => b.deletedCount), [8, 4]);
    assert.deepEqual(parity.all(), []);
    assert.deepEqual(legs.all(), [], 'deleting absent keys again must be harmless');
  }
});

test('NBA cross-market projector bounds relations by month, preserves missing books and enforces knownAt PIT checks', async () => {
  const nowMs = 1_798_000_000_000;
  const dir = makeSampleSnapshotDir(nowMs, { missingBookOnDet: true });
  try {
    const loaded = pullLocalNbaCrossMarketState({ stateDir: dir });
    const builtA = buildNbaCrossMarketV3Batches(loaded, nowMs);
    // Second build 3 hours later on same game date must reuse standing Opportunity & MarketRegime keys (0 hourly fan-out!)
    const builtB = buildNbaCrossMarketV3Batches(loaded, nowMs + 3_600_000);

    assert.equal(builtA.ontologyVersion, '3.10.0');
    assert.equal(builtA.receiptId, 'src:receipt:nba-cross-market:latest');
    assert.equal(builtB.receiptId, 'src:receipt:nba-cross-market:latest');
    assert.equal(builtA.yearMonth, '2026-12');
    assert.equal(builtA.programId, 'src:program:nba-cross-market-l2-v1:2026-12');
    assert.equal(builtA.mandateId, 'src:mandate:nba-cross-market-shadow:2026-12');

    const oppKeysA = builtA.orderedBatches.find(([s]) => s === 'OpportunitySource')[1].map((r) => r.key);
    const oppKeysB = builtB.orderedBatches.find(([s]) => s === 'OpportunitySource')[1].map((r) => r.key);
    assert.deepEqual(oppKeysA, oppKeysB, 'Standing per-game Opportunity keys must not fan out across hours');

    // Missing bid/ask on DET must NOT be replaced by midpoint!
    const regimes = builtA.orderedBatches.find(([s]) => s === 'MarketRegimeSource')[1];
    const detPolyRegime = regimes.find((r) => r.key === 'src:regime:polymarket:nba-det-atl-2026-12-23:DET');
    assert.ok(detPolyRegime);
    assert.equal(detPolyRegime.properties.bidPrice, undefined);
    assert.equal(detPolyRegime.properties.askPrice, undefined);
    assert.equal(detPolyRegime.properties.midPrice, '0.5');

    // Simulated Shadow accounts, balances, portfolios, shadow mandates, receipts, and telemetry
    // MUST stay out of Ontology orderedBatches and live in shadowEtlBatches instead!
    const ontologySources = new Set(builtA.orderedBatches.map(([s]) => s));
    for (const forbidden of [
      'PortfolioSource',
      'MarginAccountSource',
      'BalanceSource',
      'TradingMandateSource',
      'ExecutionReceiptSource',
      'ExecutionTelemetrySource',
    ]) {
      assert.equal(ontologySources.has(forbidden), false, `${forbidden} must never enter MondayV3 Ontology batches`);
    }
    const shadowSources = new Set(builtA.shadowEtlBatches.map(([s]) => s));
    assert.deepEqual(
      [...shadowSources].sort(),
      [
        'BalanceSource',
        'ExecutionReceiptSource',
        'ExecutionTelemetrySource',
        'MarginAccountSource',
        'MarketRegimeSource',
        'PortfolioSource',
        'TradingMandateSource',
      ],
    );
    assert.ok(
      builtA.timeSeriesPoints.length > 0
      && builtA.timeSeriesPoints.every((pt) => pt.sync === 'market-mid-price' && pt.datasource === 'MarketSource'),
      'Market points must be available for opt-in ingestion independently of shadow equity/mandate series',
    );
    assert.equal(builtA.shadowTimeSeriesPoints.length, 2);

    // Validate all rows (both Ontology market/opportunity graph and Research ETL shadow schema) against MondayV3 schema & verify DataFusion SQL
    const dsToType = new Map(model.document.dataSources.map((ds) => [ds.apiName, ds.objectType]));
    const byType = new Map();
    for (const [sourceName, rows] of [...builtA.orderedBatches, ...builtA.shadowEtlBatches]) {
      const typeName = dsToType.get(sourceName);
      assert.ok(typeName);
      const objDef = model.object(typeName);
      const list = [];
      for (const row of rows) {
        assert.match(row.key, /^src:/);
        for (const [propName, propDef] of Object.entries(objDef.properties)) {
          if (propName === objDef.primaryKey || propDef.derived) continue;
          if (propDef.required) {
            assert.notEqual(row.properties[propName], undefined, `${typeName}(${row.key}) missing ${propName}`);
          }
        }
        list.push({ ref: { type: typeName, id: row.key }, properties: { [objDef.primaryKey]: row.key, ...row.properties } });
      }
      byType.set(typeName, list);
    }

    const sqlFn = model.document.functionTypes.find((f) => f.apiName === 'QueryPredictionParityOpportunities');
    assert.ok(parseOntologySql(sqlFn.implementation.sql, model).objectTypes.includes('Opportunity'));

    // Test built ScanCrossVenuePredictionOpportunities handler for:
    // 1) Midpoint-only DET (missing two-sided book) excluded even with 0.70 anchors!
    // 2) OKC zero-fee maker bid surfaces cleanly at asOf == observedIso!
    // 3) Future knownAt > asOf is excluded fail-closed (no look-ahead)!
    const simpleObjects = {
      async query({ type }) {
        return { items: byType.get(type) ?? [] };
      },
    };
    const scanOk = await queries.ScanCrossVenuePredictionOpportunities(
      { asOf: builtA.observedIso, includeRejected: false },
      { objects: simpleObjects },
    );
    assert.equal(scanOk.actionableCount, 1);
    assert.equal(scanOk.opportunities[0].outcomeId, 'OKC');
    assert.equal(scanOk.opportunities[0].action, 'maker_zero_fee_bid');

    // Shift knownAt 10 minutes into the future relative to `asOf` -> must exclude look-ahead rows!
    const futureKnownIso = new Date(Date.parse(builtA.observedIso) + 600_000).toISOString();
    for (const r of byType.get('MarketRegime')) {
      r.properties.knownAt = futureKnownIso;
    }
    const scanLookaheadBlocked = await queries.ScanCrossVenuePredictionOpportunities(
      { asOf: builtA.observedIso, includeRejected: true },
      { objects: simpleObjects },
    );
    assert.equal(scanLookaheadBlocked.scannedMarketCount, 0, 'knownAt > asOf must be excluded from historical scans');

    // Make the two exclusion rules independent. Only the original OKC signal should be sent.
    const opportunities = new Map(builtA.orderedBatches).get('OpportunitySource');
    opportunities[1].properties.isBenchmark = false;
    opportunities[2].properties.riskState = 'rule_basis_exposed';
    const calls = [];
    const fakeFetch = async (url, init) => {
      const body = JSON.parse(init.body);
      calls.push({ url, body });
      if (url.endsWith('/read_object')) return Response.json({ ref: body.object });
      if (url.endsWith('/submit_stream_batch')) {
        return new Response(JSON.stringify({ id: 'tx-1', state: 'applied' }), { status: 200 });
      }
      if (url.endsWith('/index_status')) {
        return new Response(JSON.stringify({ id: 'tx-1', state: 'applied' }), { status: 200 });
      }
      if (url.endsWith('/ingest_time_series')) {
        return new Response(JSON.stringify({ ok: true }), { status: 200 });
      }
      if (url.endsWith('/ontology/actions')) {
        return new Response(JSON.stringify({ status: 'ok' }), { status: 200 });
      }
      if (url.endsWith('/ontology/functions')) {
        return new Response(JSON.stringify({ actionableCount: 1 }), { status: 200 });
      }
      throw new Error(`Unexpected URL: ${url}`);
    };

    const etlDir = join(dir, 'shadow-etl-out');
    const pushed = await pushToLiveFoundry({
      foundryUrl: 'http://127.0.0.1:4780',
      token: 'test-token',
      built: builtA,
      fetchImpl: fakeFetch,
      etlDir,
    });
    assert.equal(pushed.timeSeriesIngested, 0);
    assert.ok(!calls.some((c) => c.url.endsWith('/ingest_time_series')));
    const submitted = new Map(calls.filter((c) => c.url.endsWith('/submit_stream_batch'))
      .map(({ body }) => [body.source, body.rows]));
    assert.deepEqual(submitted.get('OpportunitySource'), [opportunities[0]]);
    assert.deepEqual(submitted.get('OpportunityLegSource').map((r) => r.properties.opportunityRef),
      [opportunities[0].key, opportunities[0].key]);
    const opportunityBatches = () => calls.filter(({ body }) => body.source?.startsWith('Opportunity')).map(({ body }) => body);
    const allLegs = new Map(builtA.orderedBatches).get('OpportunityLegSource');
    assert.deepEqual(opportunityBatches().map((b) => b.source),
      ['OpportunityLegSource', 'OpportunitySource', 'OpportunitySource', 'OpportunityLegSource']);
    assert.deepEqual(opportunityBatches().map((b) => b.deleted), [
      allLegs.slice(2).map((r) => r.key), opportunities.slice(1).map((r) => r.key), [], [],
    ]);
    assert.ok(opportunityBatches().every((b) => !b.rows.length || !b.deleted.length));
    assert.equal(opportunities.length, 4, 'filtering live submissions must not mutate the research projection');
    const actions = calls.filter((c) => c.body.action === 'RelateV3DomainRecords').map((c) => c.body.input);
    const expected = {
      Underlying: 'Market', SettlementUnit: 'Market', Instrument: 'Market', Market: 'Market', MarketRegime: 'Market',
      Opportunity: 'Opportunity', OpportunityLeg: 'Opportunity', PlaybookProgram: 'Strategy',
    };
    assert.equal(actions.length, Object.keys(expected).length);
    for (const [type, domain] of Object.entries(expected)) {
      const input = actions.find((a) => a.objectTypes?.[0] === type);
      assert.deepEqual(input, { domain, objectTypes: [type], objectIds: submitted.get(`${type}Source`).map((r) => r.key) });
      assert.ok(input.objectIds.length > 0 && input.objectIds.length <= 32);
    }
    assert.ok(pushed.shadowEtlReceipt?.ok);
    assert.equal(pushed.shadowEtlReceipt.timeSeriesPointCount, 2);
    const saved = JSON.parse(readFileSync(pushed.shadowEtlReceipt.snapshotPath, 'utf8'));
    assert.deepEqual(saved.batches.MarketRegimeSource, regimes);
    for (const row of submitted.get('MarketRegimeSource')) {
      for (const key of quoteFields) assert.ok(!Object.hasOwn(row.properties, key), key);
    }
    const streamSourcesPushed = calls
      .filter((c) => c.url.endsWith('/submit_stream_batch'))
      .map((c) => c.body.source);
    assert.equal(streamSourcesPushed.includes('MarginAccountSource'), false);
    assert.equal(streamSourcesPushed.includes('PortfolioSource'), false);
    assert.equal(streamSourcesPushed.includes('TradingMandateSource'), false);
    assert.equal(streamSourcesPushed.includes('ExecutionTelemetrySource'), false);
    assert.equal(pushed.liveEngineScan.actionableCount, 1);

    calls.length = 0;
    opportunities[0].properties.riskState = 'rejected';
    await pushToLiveFoundry({ foundryUrl: 'https://foundry.invalid', token: 'test-token', built: builtA, fetchImpl: fakeFetch });
    assert.deepEqual(opportunityBatches().map(({ rows, deleted }) => ({ rows, deleted })), [
      { rows: [], deleted: allLegs.map((r) => r.key) },
      { rows: [], deleted: opportunities.map((r) => r.key) },
    ]);
    assert.ok(!calls.some(({ body }) => body.input?.domain === 'Opportunity'));

    // Fail-closed: attempting to sneak simulated shadow batches into orderedBatches must throw before any HTTP request
    await assert.rejects(
      pushToLiveFoundry({
        foundryUrl: 'http://127.0.0.1:4780',
        token: 'test-token',
        built: {
          ...builtA,
          orderedBatches: [...builtA.orderedBatches, ...builtA.shadowEtlBatches],
        },
        fetchImpl: fakeFetch,
      }),
      /Ontology storage boundary violation/,
    );
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
});
