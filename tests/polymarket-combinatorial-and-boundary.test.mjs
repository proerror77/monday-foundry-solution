import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import { existsSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { dirname, join } from 'node:path';
import test from 'node:test';
import { fileURLToPath } from 'node:url';
import { Ontology } from '@mdn-foundry/engine/packages/ontology/model.js';

import {
  SIMULATED_LEDGER_FORBIDDEN_SOURCES,
  assertControlPlaneV3Sanitized,
  assertShadowOntologyWriteBlocked,
  buildSanitizedControlPlaneV3Batches,
  normalizeBoundedLatestKey,
  preflightRelationTargets,
  pushSanitizedControlPlaneToV3,
} from '../research-pipeline/paper_engine/shadow_etl_boundary.mjs';
import {
  buildR36TsmomShadowV3Batches,
  STREAM_NAME as R36_STREAM_NAME,
} from '../research-pipeline/paper_engine/r36_tsmom_shadow_to_v3.mjs';
import {
  EXPECTED_SCHEMA,
  buildCombinatorialV3Batches,
  evaluateCombinatorialInLocalV3Engine,
  loadVerifiedCombinatorialSnapshots,
  main as combinatorialMain,
  sha256Canonical,
} from '../research-pipeline/paper_engine/polymarket_combinatorial_to_v3.mjs';
import { V3_DOMAIN_RELATIONS, document as v3Document } from '../solution-v3/ontology/index.mjs';
import { queries as v3Queries } from '../solution-v3/handlers/queries.mjs';

const v3Model = new Ontology(v3Document);

const REPO_ROOT = dirname(dirname(fileURLToPath(import.meta.url)));

function assertScopedRelations(posted) {
  const actions = posted.filter(({ body }) => body.action === 'RelateV3DomainRecords').map(({ body }) => body);
  const submitted = posted.filter(({ url }) => url.endsWith('/submit_stream_batch')).map(({ body }) => body);
  const expected = new Map();
  for (const { source, rows } of submitted) {
    const type = v3Document.dataSources.find((ds) => ds.apiName === source).objectType;
    const relation = V3_DOMAIN_RELATIONS.find((r) => r.type === type);
    if (relation) expected.set(type, { domain: relation.domain, keys: rows.map((r) => r.key) });
  }
  const seen = new Map();
  assert.equal(new Set(actions.map((a) => a.requestId)).size, actions.length);
  for (const { input } of actions) {
    assert.equal(input.objectTypes?.length, 1);
    const [type] = input.objectTypes;
    assert.equal(input.domain, expected.get(type).domain);
    assert.ok(input.objectIds.length > 0 && input.objectIds.length <= 32);
    seen.set(type, [...(seen.get(type) || []), ...input.objectIds]);
  }
  for (const [type, { keys }] of expected) assert.deepEqual(seen.get(type), keys, type);
}

function makeSampleR36Built() {
  return buildR36TsmomShadowV3Batches(
    {
      host: 'monday-control-plane-gcp',
      r36Shadow: {
        statusSha256: 'a'.repeat(64),
        codeSha256: 'b'.repeat(64),
        status: {
          schema: 'monday.r36_tsmom_shadow_status.v1',
          mode: 'SHADOW_ONLY_ZERO_REAL_MONEY',
          service: 'monday-r36-tsmom-shadow',
          study_id: 'gov:study:lowfreq-4h-72h-directional-carry-202612',
          sealed_review_id: 'gov:study:sealed-holdout-dual-engine-final-202612',
          universe: ['BTCUSDT', 'ETHUSDT'],
          rebal_hours: 12,
          target_vol_ann: 0.15,
          deadband_weight: 0.02,
          parity_proof_max_abs_err: 0,
          started_at: '2026-12-21T00:00:00.000Z',
          updated_at: '2026-12-21T00:15:00.000Z',
          tick_count: 2,
          rss_mb: 42,
          feed_health: {
            bybit_rest_ok: true,
            valid_syms: 2,
            total_syms: 2,
            min_bars_ready: 400,
            armed: true,
            bar_lag_sec: 120,
          },
          books: {
            book0_r36_tsmom_f1_majors: {
              started_at: '2026-12-21T00:00:00.000Z',
              equity_usd: 1004.25,
              ret_pct: 0.425,
              max_dd_pct: 0.12,
              rebalance_count: 1,
              trade_leg_count: 4,
              gross_leverage: 0.30,
              net_exposure: 0.05,
              halted_reason: null,
            },
          },
        },
        rebalances: [],
      },
    },
    Date.parse('2026-12-21T00:16:00.000Z'),
  );
}

test('Refined shadow_etl_boundary enforces 3-layer split: strips virtual ledger & navUsd, bounds O(1) :latest keys, blocks raw ontology-v3', async () => {
  const built = makeSampleR36Built();

  // 1. Raw unpartitioned ontology-v3 dump remains strictly rejected fail-closed
  assert.throws(
    () => assertShadowOntologyWriteBlocked(built, { sink: 'ontology-v3', stream: R36_STREAM_NAME }),
    /Ontology storage boundary violation/,
  );

  // 2. control-plane-v3 sanitizes batches cleanly:
  //    - ZERO MarginAccountSource / BalanceSource / PositionSource / PositionGroupSource
  //    - ZERO virtual navUsd / equitySeriesRef on shadow PortfolioSource
  //    - ZERO marginAccountRefs on shadow TradingMandateSource
  //    - Hourly receipt/telemetry keys collapsed to O(1) :latest
  //    - Simulated monetary TimeSeries stripped
  const check = assertShadowOntologyWriteBlocked(built, { sink: 'control-plane-v3', stream: R36_STREAM_NAME });
  assert.equal(check.mode, 'control-plane-v3');
  const { controlPlaneBatches, strippedLedgerSources, boundedKeyRewrites, marketTimeSeriesPoints } = check.sanitized;

  const keptSources = new Set(controlPlaneBatches.map(([s]) => s));
  for (const forbidden of SIMULATED_LEDGER_FORBIDDEN_SOURCES) {
    assert.equal(keptSources.has(forbidden), false, `forbidden simulated ledger ${forbidden} leaked`);
  }
  assert.ok(strippedLedgerSources.some((x) => x.source === 'MarginAccountSource' && x.count === 1));
  assert.ok(strippedLedgerSources.some((x) => x.source === 'BalanceSource' && x.count === 1));
  assert.equal(marketTimeSeriesPoints.length, 0, 'simulated portfolio-equity-usd / mandate-net-bps must not enter live Ontology');
  assert.ok(boundedKeyRewrites >= 0);

  // Verify legacy hourly-suffixed receipt/telemetry keys are also rewritten to O(1) :latest
  const hourlySanitized = buildSanitizedControlPlaneV3Batches({
    orderedBatches: [
      ['ExecutionReceiptSource', [{ key: 'src:receipt:legacy-shadow:2026-12-21T00', properties: { status: 'active' } }]],
      ['ExecutionTelemetrySource', [{ key: 'src:telemetry:legacy-shadow:book0:2026-12-21T00', properties: { environment: 'shadow' } }]],
      ['TradingMandateSource', [{
        key: 'src:mandate:legacy-shadow:book0',
        properties: {
          environment: 'shadow',
          marginAccountRefs: ['src:account:legacy:book0'],
          lastReceiptRef: 'src:receipt:legacy-shadow:2026-12-21T00',
          lastTelemetryRef: 'src:telemetry:legacy-shadow:book0:2026-12-21T00',
        },
      }]],
    ],
  });
  assert.equal(hourlySanitized.boundedKeyRewrites, 4);

  const cpMap = new Map(controlPlaneBatches);
  const portRow = cpMap.get('PortfolioSource')[0];
  assert.equal(portRow.properties.kind, 'shadow');
  assert.equal(portRow.properties.navUsd, undefined, 'shadow Portfolio must strip virtual navUsd');
  assert.equal(portRow.properties.equitySeriesRef, undefined);

  const mandateRow = cpMap.get('TradingMandateSource')[0];
  assert.deepEqual(mandateRow.properties.marginAccountRefs, []);
  assert.equal(mandateRow.properties.lastReceiptRef, 'src:receipt:r36-tsmom-shadow:latest');
  assert.equal(mandateRow.properties.lastTelemetryRef, 'src:telemetry:r36-tsmom-shadow:book0-r36-tsmom-f1-majors:latest');

  const receiptRow = cpMap.get('ExecutionReceiptSource')[0];
  assert.equal(receiptRow.key, 'src:receipt:r36-tsmom-shadow:latest');
  const telRow = cpMap.get('ExecutionTelemetrySource')[0];
  assert.equal(telRow.key, 'src:telemetry:r36-tsmom-shadow:book0-r36-tsmom-f1-majors:latest');

  assert.equal(normalizeBoundedLatestKey('src:receipt:foo:2026-12-24T09'), 'src:receipt:foo:latest');
  // Digest-based R30 receipt/telemetry keys must also collapse to O(1) :latest across successive digests
  assert.equal(normalizeBoundedLatestKey('src:receipt:r30-shadow:0123456789abcdef'), 'src:receipt:r30-shadow:latest');
  assert.equal(normalizeBoundedLatestKey('src:receipt:r30-shadow:fedcba9876543210'), 'src:receipt:r30-shadow:latest');
  assert.equal(
    normalizeBoundedLatestKey('src:telemetry:r30-shadow:book0-taker-c65:0123456789abcdef'),
    'src:telemetry:r30-shadow:book0-taker-c65:latest',
  );
  const r30LikeSanitized = buildSanitizedControlPlaneV3Batches({
    orderedBatches: [
      ['ExecutionReceiptSource', [{ key: 'src:receipt:r30-shadow:0123456789abcdef', properties: { status: 'active' } }]],
      ['ExecutionTelemetrySource', [{ key: 'src:telemetry:r30-shadow:book0:0123456789abcdef', properties: { environment: 'shadow' } }]],
      ['TradingMandateSource', [{
        key: 'src:mandate:r30-shadow:book0',
        properties: {
          environment: 'shadow',
          marginAccountRefs: ['src:account:bybit:r30:book0'],
          lastReceiptRef: 'src:receipt:r30-shadow:0123456789abcdef',
          lastTelemetryRef: 'src:telemetry:r30-shadow:book0:0123456789abcdef',
        },
      }]],
    ],
  });
  const r30Map = new Map(r30LikeSanitized.controlPlaneBatches);
  assert.equal(r30Map.get('ExecutionReceiptSource')[0].key, 'src:receipt:r30-shadow:latest');
  assert.equal(r30Map.get('ExecutionTelemetrySource')[0].key, 'src:telemetry:r30-shadow:book0:latest');
  assert.equal(r30Map.get('TradingMandateSource')[0].properties.lastReceiptRef, 'src:receipt:r30-shadow:latest');
  assert.equal(r30Map.get('TradingMandateSource')[0].properties.lastTelemetryRef, 'src:telemetry:r30-shadow:book0:latest');

  // 3. Defense-in-depth assertion catches tampered virtual navUsd or leaked MarginAccountSource
  assert.throws(
    () => assertControlPlaneV3Sanitized({
      controlPlaneBatches: [['PortfolioSource', [{ key: 'p1', properties: { kind: 'shadow', navUsd: 1000 } }]]],
    }, { stream: 'tampered' }),
    /must not write virtual navUsd/,
  );

  // 4. pushSanitizedControlPlaneToV3 writes full raw ledger to ETL and submits ONLY sanitized batches + Strategy relate
  const dir = mkdtempSync(join(tmpdir(), 'cp-v3-boundary-'));
  const posted = [];
  const fakeFetch = async (url, init) => {
    const body = JSON.parse(init.body);
    posted.push({ url, body });
    if (url.endsWith('/read_object')) return Response.json({ ref: body.object });
    if (url.endsWith('/submit_stream_batch')) {
      return { ok: true, status: 200, json: async () => ({ transactionId: `tx-${body.source}`, state: 'applied' }) };
    }
    if (url.endsWith('/index_status')) {
      return { ok: true, status: 200, json: async () => ({ state: 'applied' }) };
    }
    return { ok: true, status: 200, json: async () => ({ status: 'ok' }) };
  };
  try {
    const res = await pushSanitizedControlPlaneToV3({
      foundryUrl: 'http://127.0.0.1:4780',
      token: 'test-token',
      built,
      stream: R36_STREAM_NAME,
      etlDir: dir,
      host: 'monday-control-plane-gcp',
      fetchImpl: fakeFetch,
    });
    assert.equal(res.ok, true);
    assert.equal(res.sink, 'control-plane-v3');
    assert.ok(existsSync(res.etlReceipt.snapshotPath));
    const savedEtl = JSON.parse(readFileSync(res.etlReceipt.snapshotPath, 'utf8'));
    assert.equal(savedEtl.batches.MarginAccountSource.length, 1, 'raw MarginAccountSource must still be preserved in Research ETL');
    assert.equal(savedEtl.batches.BalanceSource.length, 1, 'raw BalanceSource must still be preserved in Research ETL');

    const submittedSources = posted
      .filter((p) => p.url.endsWith('/submit_stream_batch'))
      .map((p) => p.body.source);
    assert.equal(submittedSources.includes('MarginAccountSource'), false);
    assert.equal(submittedSources.includes('BalanceSource'), false);
    assert.equal(submittedSources.includes('TradingMandateSource'), true);
    assert.deepEqual(Object.keys(res.relateSummary), ['Strategy']);
    assertScopedRelations(posted);
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
});

test('control-plane pushes stop at the first stream receipt without a transaction ID', async (t) => {
  const dir = mkdtempSync(join(tmpdir(), 'cp-v3-receipt-'));
  t.after(() => rmSync(dir, { recursive: true, force: true }));
  const built = makeSampleR36Built();
  for (const response of [{}, { transactionId: ' ' }, { id: 9 }, { transaction: { id: 'nested' } }]) {
    const paths = [];
    await assert.rejects(pushSanitizedControlPlaneToV3({
      foundryUrl: 'https://foundry.invalid', token: 'test-token', stream: R36_STREAM_NAME, etlDir: dir, built,
      fetchImpl: async (url, init) => {
        if (url.endsWith('/read_object')) return Response.json({ ref: JSON.parse(init.body).object });
        paths.push(new URL(url).pathname);
        return Response.json(url.endsWith('/submit_stream_batch') ? response : { state: 'applied' });
      },
    }), /transactionId|transaction ID/i);
    assert.deepEqual(paths, ['/ontology/services/submit_stream_batch']);
  }
});

test('standalone preflight resolves the declared target type for every shadow domain binding', async () => {
  const bindings = V3_DOMAIN_RELATIONS.filter((r) => ['Market', 'Opportunity', 'Strategy'].includes(r.domain));
  const expected = [];
  const batches = bindings.map(({ type, key, to, many }) => {
    const id = `external:${type}:${key}`;
    expected.push({ type: to, id });
    return [`${type}Source`, [{ key: `src:${type}:${key}`, properties: { [key]: many ? [id] : id } }]];
  });
  const reads = [];
  await preflightRelationTargets({
    batches, foundryUrl: 'https://foundry.invalid', token: 'test-token',
    fetchImpl: async (url, init) => {
      assert.ok(url.endsWith('/read_object'));
      const { object } = JSON.parse(init.body);
      reads.push(object);
      return Response.json({ ref: object });
    },
  });
  assert.deepEqual(reads, expected);
});

test('R36 checks external targets before any writes and resolves same-push targets locally', async (t) => {
  const dir = mkdtempSync(join(tmpdir(), 'cp-v3-prerequisites-'));
  t.after(() => rmSync(dir, { recursive: true, force: true }));
  const built = makeSampleR36Built();
  const policy = { type: 'RiskPolicy', id: 'gov:risk:shadow-readonly-default' };
  const markets = new Map(built.orderedBatches).get('TradingMandateSource')[0].properties.targetMarketRefs;
  const posted = [];
  const push = (policyResponse, marketsPresent = true) => pushSanitizedControlPlaneToV3({
    foundryUrl: 'https://foundry.invalid', token: 'test-token', stream: R36_STREAM_NAME, etlDir: dir, built,
    org: 'test-org', ontology: 'test-ontology',
    fetchImpl: async (url, init) => {
      const body = JSON.parse(init.body);
      posted.push({ url, body });
      if (url.endsWith('/read_object')) {
        assert.equal(body._organization, 'test-org');
        assert.equal(body._ontology, 'test-ontology');
        if (body.object.type === 'RiskPolicy') return policyResponse;
        return marketsPresent ? Response.json({ ref: body.object }) : Response.json({}, { status: 404 });
      }
      return Response.json({ id: 'tx', state: 'applied' });
    },
  });
  for (const response of [
    Response.json({}, { status: 404 }),
    Response.json({}, { status: 403 }),
    Response.json({}, { status: 503 }),
    Response.json({ ref: { ...policy, id: 'wrong-id' } }),
  ]) {
    posted.length = 0;
    await assert.rejects(push(response), /prerequisite.*RiskPolicy.*gov:risk:shadow-readonly-default/i);
    assert.ok(posted.every(({ url }) => url.endsWith('/read_object')), 'no partial stream writes');
  }
  posted.length = 0;
  await assert.rejects(push(Response.json({}, { status: 404 }), false),
    (err) => [policy.id, ...markets].every((id) => err.message.includes(id)));
  assert.ok(posted.every(({ url }) => url.endsWith('/read_object')));
  posted.length = 0;
  assert.equal((await push(Response.json({ ref: policy }))).ok, true);
  const reads = posted.filter(({ url }) => url.endsWith('/read_object'));
  assert.deepEqual(reads.map(({ body }) => body.object).sort((a, b) => a.id.localeCompare(b.id)), [
    policy, ...markets.map((id) => ({ type: 'Market', id })),
  ]);
  assert.equal(posted.findIndex(({ url }) => url.endsWith('/submit_stream_batch')), reads.length);
  assertScopedRelations(posted);
});

test('shadow relation batches respect the target budget for multi-market mandates and skip empty sources', async (t) => {
  const dir = mkdtempSync(join(tmpdir(), 'cp-v3-keys-'));
  t.after(() => rmSync(dir, { recursive: true, force: true }));
  const targetMarketRefs = Array.from({ length: 36 }, (_, i) => `src:market:${i}`);
  const mandates = Array.from({ length: 8 }, (_, i) => ({ key: `src:mandate:${i}`, properties: { targetMarketRefs } }));
  const posted = [];
  const push = (rows) => pushSanitizedControlPlaneToV3({
    foundryUrl: 'https://foundry.invalid', token: 'test-token', stream: 'shadow', etlDir: dir,
    built: { orderedBatches: [['TradingMandateSource', rows], ['MarketSource', []]] },
    fetchImpl: async (url, init) => {
      const body = JSON.parse(init.body);
      posted.push({ url, body });
      if (url.endsWith('/read_object')) return Response.json({ ref: body.object });
      return Response.json({ id: 'tx', state: 'applied' });
    },
  });
  await assert.rejects(push([{ key: 'bad', properties: { targetMarketRefs: 'a' } }]), /Invalid relation targets/);
  const oversized = Array.from({ length: 257 }, (_, i) => `src:market:${i}`);
  await assert.rejects(push([{ key: 'large', properties: { targetMarketRefs: oversized } }]), /Too many relation targets/);
  assert.equal(posted.length, 0);
  await push(mandates);
  assertScopedRelations(posted);
  assert.equal(posted.filter(({ url }) => url.endsWith('/read_object')).length, 36, 'shared targets read once');
  for (const { body } of posted.filter(({ body }) => body.action === 'RelateV3DomainRecords')) {
    assert.ok(body.input.objectIds.length * targetMarketRefs.length <= 256);
  }
});

test('Polymarket CLI keeps research quotes locally, scopes live relations and independently opts in to quotes and series', async (t) => {
  const dir = mkdtempSync(join(tmpdir(), 'poly-live-'));
  t.after(() => rmSync(dir, { recursive: true, force: true }));
  const now = Date.now();
  const legs = Array.from({ length: 33 }, (_, i) => ({
    market_id: `m${i}`, question: `Outcome ${i}`, book_timestamp_ms: now - 1000,
    best_bid: 0.02, best_ask: 0.04, mid: 0.03, volume_24h_usd: 2500,
  }));
  const frame = {
    schema_version: EXPECTED_SCHEMA, mode: 'SHADOW_ONLY_ZERO_REAL_MONEY', captured_utc_ms: now,
    prev_frame_sha256: '0'.repeat(64), negrisk_baskets: [{ event_slug: 'basket', complete_exhaustive: true, legs }],
  };
  writeFileSync(join(dir, 'snapshots.jsonl'), JSON.stringify({ ...frame, frame_sha256: sha256Canonical(frame) }));
  const posted = [];
  let result;
  t.mock.method(console, 'log', (json) => { result = JSON.parse(json); });
  t.mock.method(globalThis, 'fetch', async (url, init) => {
    posted.push({ url, body: JSON.parse(init.body) });
    return Response.json({ id: 'tx', state: 'applied' });
  });
  const env = { MONDAY_POLY_COMB_STATE_DIR: dir, SHADOW_ETL_DIR: dir, FOUNDRY_TOKEN: 'test-token' };
  await combinatorialMain([], env);
  assert.equal(result.etlReceipt.sink, 'research-etl');
  assert.equal(posted.length, 0);
  for (const flag of [null, '--push-foundry-timeseries', '--push-foundry-market-quotes']) {
    posted.length = 0;
    await combinatorialMain(['--sink=control-plane-v3', ...(flag ? [flag] : [])], env);
    assertScopedRelations(posted);
    const saved = JSON.parse(readFileSync(result.etlReceipt.snapshotPath, 'utf8'));
    assert.equal(saved.timeSeriesPoints.length, legs.length);
    assert.equal(result.localScan.scannedMarketCount, legs.length);
    const series = posted.filter(({ url }) => url.endsWith('/ingest_time_series'));
    assert.equal(series.length, flag === '--push-foundry-timeseries' ? legs.length : 0);
    assert.ok(series.every(({ body }) => body.sync === 'market-mid-price'));
    const regimes = posted.find(({ body }) => body.source === 'MarketRegimeSource').body.rows;
    assert.equal(regimes.length, legs.length);
    for (const [i, row] of regimes.entries()) {
      const raw = saved.batches.MarketRegimeSource[i].properties;
      for (const key of ['bidPrice', 'askPrice', 'midPrice', 'spreadBps', 'pricingSurface']) {
        assert.ok(Object.hasOwn(raw, key));
        assert.deepEqual(row.properties[key], flag === '--push-foundry-market-quotes' ? raw[key] : undefined);
      }
      assert.equal(row.properties.eventAt, new Date(now - 1000).toISOString());
      v3Model.parseObject({ type: 'MarketRegime', id: row.key }, { ...row.properties, regimeId: row.key });
    }
  }
});

test('MondayV3 ScanCombinatorialPredictionOpportunities enforces NegRisk completeness, anti-spread-mirage, implication monotonicity, and PIT', async () => {
  const asOf = '2026-12-24T02:00:00.000Z';
  const eventAt = '2026-12-24T01:59:30.000Z';
  const knownAt = '2026-12-24T01:59:45.000Z';

  const mkMockObjects = (tables) => ({
    async query({ type }) {
      return { items: tables[type] || [], nextCursor: null };
    },
  });

  const tables = {
    ExecutionVenue: [
      { ref: { id: 'v:poly' }, properties: { venueId: 'v:poly', venueCode: 'polymarket', status: 'active' } },
    ],
    Underlying: [
      // 1. Complete 3-way NegRisk underround (sumAsk = 0.93 < 1.0 -> Taker arb clears V2 fee!)
      {
        ref: { id: 'u:fed:under' },
        properties: {
          underlyingId: 'u:fed:under',
          symbol: 'FED_UNDER',
          kind: 'world_event',
          eventOutcomeSpace: ['Cut', 'Hold', 'Hike'],
        },
      },
      // 2. Complete 3-way NegRisk efficient book with WIDE spread & 1bp dislocation (must NOT trigger maker mirage!)
      {
        ref: { id: 'u:wide:mirage' },
        properties: {
          underlyingId: 'u:wide:mirage',
          symbol: 'WIDE_MIRAGE',
          kind: 'world_event',
          eventOutcomeSpace: ['A', 'B', 'C'],
        },
      },
      // 3. Incomplete 4-way NegRisk with only 3 quoted legs (must FAIL CLOSED rule_basis_mismatch!)
      {
        ref: { id: 'u:incomplete' },
        properties: {
          underlyingId: 'u:incomplete',
          symbol: 'INCOMPLETE_NR',
          kind: 'world_event',
          eventOutcomeSpace: ['O1', 'O2', 'O3', 'O4_MISSING'],
        },
      },
      // 4. Implication dominance: BTC>=150k => BTC>=120k (same expiry, bid_A=0.35 > ask_B=0.28 -> Taker arb!)
      {
        ref: { id: 'u:btc:150k' },
        properties: {
          underlyingId: 'u:btc:150k',
          symbol: 'BTC_150K',
          kind: 'world_event',
          expectedResolutionAt: '2026-12-31T23:59:00.000Z',
          impliesRefs: ['u:btc:120k'],
        },
      },
      {
        ref: { id: 'u:btc:120k' },
        properties: {
          underlyingId: 'u:btc:120k',
          symbol: 'BTC_120K',
          kind: 'world_event',
          expectedResolutionAt: '2026-12-31T23:59:00.000Z',
          impliesRefs: [],
        },
      },
      // 5. Resolution-date mismatch implication: child expires AFTER parent -> must FAIL CLOSED!
      {
        ref: { id: 'u:bad:child' },
        properties: {
          underlyingId: 'u:bad:child',
          symbol: 'BAD_CHILD',
          kind: 'world_event',
          expectedResolutionAt: '2027-06-30T00:00:00.000Z',
          impliesRefs: ['u:bad:parent'],
        },
      },
      {
        ref: { id: 'u:bad:parent' },
        properties: {
          underlyingId: 'u:bad:parent',
          symbol: 'BAD_PARENT',
          kind: 'world_event',
          expectedResolutionAt: '2026-12-31T00:00:00.000Z',
          impliesRefs: [],
        },
      },
      // 6. Future-knownAt quote (PIT look-ahead leak -> must be excluded!)
      {
        ref: { id: 'u:pit:child' },
        properties: {
          underlyingId: 'u:pit:child',
          symbol: 'PIT_CHILD',
          kind: 'world_event',
          expectedResolutionAt: '2026-12-31T00:00:00.000Z',
          impliesRefs: ['u:pit:parent'],
        },
      },
      {
        ref: { id: 'u:pit:parent' },
        properties: {
          underlyingId: 'u:pit:parent',
          symbol: 'PIT_PARENT',
          kind: 'world_event',
          expectedResolutionAt: '2026-12-31T00:00:00.000Z',
          impliesRefs: [],
        },
      },
      // 7. Duplicate listings for outcome A + outcome B, missing outcome C (must NOT appear complete!)
      {
        ref: { id: 'u:dup:incomplete' },
        properties: {
          underlyingId: 'u:dup:incomplete',
          symbol: 'DUP_INCOMPLETE',
          kind: 'world_event',
          eventOutcomeSpace: ['A', 'B', 'C'],
        },
      },
      // 8. Per-market crypto_fees_v2 (72000 ppm = 0.072) must override 0.05 global default
      {
        ref: { id: 'u:fee:child' },
        properties: {
          underlyingId: 'u:fee:child',
          symbol: 'FEE_CHILD',
          kind: 'world_event',
          expectedResolutionAt: '2026-12-31T23:59:00.000Z',
          impliesRefs: ['u:fee:parent'],
        },
      },
      {
        ref: { id: 'u:fee:parent' },
        properties: {
          underlyingId: 'u:fee:parent',
          symbol: 'FEE_PARENT',
          kind: 'world_event',
          expectedResolutionAt: '2026-12-31T23:59:00.000Z',
          impliesRefs: [],
        },
      },
      // 9. NO-only implication listings must NOT invert A => B inequality
      {
        ref: { id: 'u:noonly:child' },
        properties: {
          underlyingId: 'u:noonly:child',
          symbol: 'NOONLY_CHILD',
          kind: 'world_event',
          expectedResolutionAt: '2026-12-31T23:59:00.000Z',
          impliesRefs: ['u:noonly:parent'],
        },
      },
      {
        ref: { id: 'u:noonly:parent' },
        properties: {
          underlyingId: 'u:noonly:parent',
          symbol: 'NOONLY_PARENT',
          kind: 'world_event',
          expectedResolutionAt: '2026-12-31T23:59:00.000Z',
          impliesRefs: [],
        },
      },
      // 10. Ranking check: taker plan with smaller taker edge (485bp) + huge wide-spread maker edge (4600bp)
      //     MUST rank by its selected taker edge (485bp), BELOW a better taker plan (1697bp)!
      {
        ref: { id: 'u:rank:wide_child' },
        properties: {
          underlyingId: 'u:rank:wide_child',
          symbol: 'RANK_WIDE_C',
          kind: 'world_event',
          expectedResolutionAt: '2026-12-31T23:59:00.000Z',
          impliesRefs: ['u:rank:wide_parent'],
        },
      },
      {
        ref: { id: 'u:rank:wide_parent' },
        properties: {
          underlyingId: 'u:rank:wide_parent',
          symbol: 'RANK_WIDE_P',
          kind: 'world_event',
          expectedResolutionAt: '2026-12-31T23:59:00.000Z',
          impliesRefs: [],
        },
      },
      {
        ref: { id: 'u:rank:strong_child' },
        properties: {
          underlyingId: 'u:rank:strong_child',
          symbol: 'RANK_STRONG_C',
          kind: 'world_event',
          expectedResolutionAt: '2026-12-31T23:59:00.000Z',
          impliesRefs: ['u:rank:strong_parent'],
        },
      },
      {
        ref: { id: 'u:rank:strong_parent' },
        properties: {
          underlyingId: 'u:rank:strong_parent',
          symbol: 'RANK_STRONG_P',
          kind: 'world_event',
          expectedResolutionAt: '2026-12-31T23:59:00.000Z',
          impliesRefs: [],
        },
      },
    ],
    Instrument: [],
    Market: [],
    MarketRegime: [],
  };

  const addLeg = (id, uId, outcomeId, bid, ask, { known = knownAt, vol = 50_000, tick = 0.01, feePpm = null } = {}) => {
    tables.Instrument.push({
      ref: { id: `i:${id}` },
      properties: {
        instrumentId: `i:${id}`,
        underlyingRef: uId,
        productKind: 'prediction_outcome',
        status: 'trading',
        predictionSpec: { outcomeId, ruleBasisRiskLevel: 'low' },
      },
    });
    tables.Market.push({
      ref: { id: `m:${id}` },
      properties: {
        marketId: `m:${id}`,
        instrumentRef: `i:${id}`,
        venueRef: 'v:poly',
        status: 'trading',
        ...(feePpm !== null ? { feePpm } : {}),
        precisionSpec: { tickSize: tick, minNotional: 5 },
      },
    });
    tables.MarketRegime.push({
      ref: { id: `r:${id}` },
      properties: {
        marketRef: `m:${id}`,
        regimeState: 'normal',
        bidPrice: bid,
        askPrice: ask,
        pricingSurface: { volume24hUsd: vol },
        eventAt,
        knownAt: known,
      },
    });
  };

  // Underround basket: sumAsk = 0.31 + 0.31 + 0.31 = 0.93 -> gross +700bp, fees ~320bp -> net ~+380bp Taker!
  addLeg('fu1', 'u:fed:under', 'Cut', 0.30, 0.31);
  addLeg('fu2', 'u:fed:under', 'Hold', 0.30, 0.31);
  addLeg('fu3', 'u:fed:under', 'Hike', 0.30, 0.31);

  // Wide-spread mirage: mids = 0.3333 + 0.3333 + 0.3333 = 0.9999 (1bp dislocation), wide 4c spreads
  addLeg('wm1', 'u:wide:mirage', 'A', 0.3133, 0.3533);
  addLeg('wm2', 'u:wide:mirage', 'B', 0.3133, 0.3533);
  addLeg('wm3', 'u:wide:mirage', 'C', 0.3133, 0.3533);

  // Incomplete basket (only 3 of 4 outcomes quoted, artificially low sumAsk = 0.60!)
  addLeg('inc1', 'u:incomplete', 'O1', 0.19, 0.20);
  addLeg('inc2', 'u:incomplete', 'O2', 0.19, 0.20);
  addLeg('inc3', 'u:incomplete', 'O3', 0.19, 0.20);

  // Implication dominance: child bid 0.35 > parent ask 0.28 -> gross +700bp, fees ~215bp -> net +485bp Taker!
  addLeg('b150', 'u:btc:150k', 'YES', 0.35, 0.36);
  addLeg('b120', 'u:btc:120k', 'YES', 0.27, 0.28);

  // Bad expiry implication
  addLeg('badc', 'u:bad:child', 'YES', 0.50, 0.51);
  addLeg('badp', 'u:bad:parent', 'YES', 0.20, 0.21);

  // Future knownAt (+5s after asOf) -> must be PIT-excluded completely
  addLeg('pitc', 'u:pit:child', 'YES', 0.60, 0.61, { known: '2026-12-24T02:00:05.000Z' });
  addLeg('pitp', 'u:pit:parent', 'YES', 0.20, 0.21);

  // Duplicate listings for A (x2) and B (x1), missing C -> MUST fail closed as incomplete!
  addLeg('dup_a1', 'u:dup:incomplete', 'A', 0.19, 0.20);
  addLeg('dup_a2', 'u:dup:incomplete', 'A', 0.19, 0.20);
  addLeg('dup_b1', 'u:dup:incomplete', 'B', 0.19, 0.20);

  // Per-market feePpm=72000 (0.072): child bid 0.31 vs parent ask 0.28 -> gross +300bp, fees 299.16bp -> net +0.84bp (< 50bp -> no_trade!)
  addLeg('feec', 'u:fee:child', 'YES', 0.31, 0.32, { feePpm: 72000 });
  addLeg('feep', 'u:fee:parent', 'YES', 0.27, 0.28, { feePpm: 72000 });

  // NO-only listings on A => B (NO_A=0.80, NO_B=0.40 is completely consistent with P(A)<=P(B)!)
  addLeg('noonly_c', 'u:noonly:child', 'NO', 0.79, 0.81);
  addLeg('noonly_p', 'u:noonly:parent', 'NO', 0.39, 0.41);

  // Ranking test: wide-spread taker yields ~485bp net taker (but 4600bp hypothetical mid), strong taker yields ~1697bp net taker
  addLeg('rw_c', 'u:rank:wide_child', 'YES', 0.35, 0.95);
  addLeg('rw_p', 'u:rank:wide_parent', 'YES', 0.10, 0.28);
  addLeg('rs_c', 'u:rank:strong_child', 'YES', 0.40, 0.41);
  addLeg('rs_p', 'u:rank:strong_parent', 'YES', 0.20, 0.21);

  const res = await v3Queries.ScanCombinatorialPredictionOpportunities(
    { asOf, executionVenueCode: 'polymarket', includeRejected: true },
    { objects: mkMockObjects(tables) },
  );

  assert.equal(res.governanceAirgapExecutable, false);
  const byKey = new Map(res.opportunities.map((o) => [o.opportunityKey, o]));

  assert.equal(
    byKey.has('comb:implies:u:noonly:child=>u:noonly:parent'),
    false,
    'NO-only quotes must NEVER be substituted as affirmative YES quotes in A => B implication check',
  );
  const rankWide = byKey.get('comb:implies:u:rank:wide_child=>u:rank:wide_parent');
  const rankStrong = byKey.get('comb:implies:u:rank:strong_child=>u:rank:strong_parent');
  assert.equal(rankWide.executionTier, 'taker_combinatorial_arb');
  assert.equal(rankStrong.executionTier, 'taker_combinatorial_arb');
  assert.equal(rankWide.effectiveNetEdgeBps, rankWide.netTakerEdgeBps, 'taker candidate must rank by netTakerEdgeBps');
  assert.ok(
    res.opportunities.indexOf(rankStrong) < res.opportunities.indexOf(rankWide),
    '1697bp taker plan must rank ahead of 485bp taker plan regardless of wide-spread maker edge',
  );

  const dupInc = byKey.get('comb:mutex:u:dup:incomplete');
  assert.equal(dupInc.completeExhaustive, false);
  assert.equal(dupInc.missingOutcomeCount, 1);
  assert.equal(dupInc.executionTier, 'blocked_by_gate');
  assert.equal(dupInc.rejectionReason, 'rule_basis_mismatch');

  const feeImp = byKey.get('comb:implies:u:fee:child=>u:fee:parent');
  assert.notEqual(
    feeImp.executionTier,
    'taker_combinatorial_arb',
    'per-market 72000 ppm (0.072) crypto fee must prevent false 0.05 taker arb',
  );
  assert.equal(feeImp.executionTier, 'maker_zero_fee_coherence');
  assert.ok(feeImp.netTakerEdgeBps < 5.0, `expected ~0.84bp net after 0.072 fees, got ${feeImp.netTakerEdgeBps}`);

  const fedUnder = byKey.get('comb:mutex:u:fed:under');
  assert.equal(fedUnder.executionTier, 'taker_combinatorial_arb');
  assert.equal(fedUnder.constraintKind, 'mutual_exclusion_underround');
  assert.ok(fedUnder.netTakerEdgeBps > 300);
  assert.equal(fedUnder.executable, false);

  const mirage = byKey.get('comb:mutex:u:wide:mirage');
  assert.equal(mirage.executionTier, 'no_trade', '1bp dislocation on wide 4c spread must NOT trigger maker coherence mirage');

  const inc = byKey.get('comb:mutex:u:incomplete');
  assert.equal(inc.executionTier, 'blocked_by_gate');
  assert.equal(inc.rejectionReason, 'rule_basis_mismatch');
  assert.equal(inc.missingOutcomeCount, 1);

  const imp = byKey.get('comb:implies:u:btc:150k=>u:btc:120k');
  assert.equal(imp.executionTier, 'taker_combinatorial_arb');
  assert.ok(imp.netTakerEdgeBps > 450);

  const badImp = byKey.get('comb:implies:u:bad:child=>u:bad:parent');
  assert.equal(badImp.executionTier, 'blocked_by_gate');
  assert.equal(badImp.rejectionReason, 'rule_basis_mismatch');

  assert.equal(byKey.has('comb:implies:u:pit:child=>u:pit:parent'), false, 'future knownAt quote must be excluded under strict PIT');
});

test('Python polymarket_combinatorial_l2_scanner -> JS polymarket_combinatorial_to_v3 -> MondayV3 ScanCombinatorialPredictionOpportunities E2E parity', async () => {
  const dir = mkdtempSync(join(tmpdir(), 'poly-comb-e2e-'));
  try {
    execFileSync('python3', ['-B', '-c', `
import sys
sys.path.insert(0, 'research-pipeline/paper_engine')
from polymarket_combinatorial_l2_scanner import (
    SCHEMA_VERSION, MODE_STAMP, append_hash_chained_snapshot,
    evaluate_negrisk_basket, evaluate_implication_ladders, parse_threshold_question,
    canonical_json,
)
assert parse_threshold_question("Will Bitcoin reach $130,000 by December 31, 2026?") == ("up", 130000.0)
assert parse_threshold_question("Will Bitcoin reach $150k by December 31, 2026?") == ("up", 150000.0)
assert parse_threshold_question("Will Bitcoin dip to $60,000 by December 31, 2026?") == ("down", 60000.0)
# RFC-8785 / ES6 numeric canonicalization must match JavaScript JSON.stringify across small/large exponents
assert canonical_json({"a": 0.00001, "b": 0.000001, "c": 1e-7, "d": 1.25e-7, "e": 50000.0, "f": -0.0, "g": 1e21}) == '{"a":0.00001,"b":0.000001,"c":1e-7,"d":1.25e-7,"e":50000,"f":0,"g":1e+21}'
# Mismatched settlement predicates ("reach by" vs "be above on") must NOT form an implication pair!
mixed_pred_legs = [
    {
        "market_id": "m_reach", "condition_id": "x1", "yes_token_id": "tx1",
        "question": "Will Bitcoin reach $150,000 by December 31, 2026?", "end_date": "2027-01-01T05:00:00Z", "volume_24h_usd": 50000.0,
        "fee_type": "crypto_fees_v2", "fee_rate": 0.072, "fee_exponent": 1.0, "book_timestamp_ms": 1798079980000,
        "bids": [(0.60, 1000.0)], "asks": [(0.61, 1000.0)], "best_bid": 0.60, "best_ask": 0.61, "mid": 0.605, "tick_size": 0.01, "min_order_size": 5.0,
    },
    {
        "market_id": "m_above", "condition_id": "x2", "yes_token_id": "tx2",
        "question": "Will Bitcoin be above $100,000 on December 31, 2026?", "end_date": "2027-01-01T05:00:00Z", "volume_24h_usd": 50000.0,
        "fee_type": "crypto_fees_v2", "fee_rate": 0.072, "fee_exponent": 1.0, "book_timestamp_ms": 1798079980000,
        "bids": [(0.30, 1000.0)], "asks": [(0.31, 1000.0)], "best_bid": 0.30, "best_ask": 0.31, "mid": 0.305, "tick_size": 0.01, "min_order_size": 5.0,
    },
]
assert evaluate_implication_ladders({"slug": "mixed-pred", "title": "Mixed", "end_date": "2027-01-01T05:00:00Z"}, mixed_pred_legs) == []

fed_legs = [
    {
        "market_id": "fed_cut", "condition_id": "c1", "yes_token_id": "t1",
        "question": "Fed Cut", "end_date": "2027-01-28T04:59:00Z", "volume_24h_usd": 50000.0,
        "fee_type": "economics_fees", "fee_rate": 0.044, "fee_exponent": 1.0,
        "book_timestamp_ms": 1798079990000,
        "bids": [(0.34, 5000.0)], "asks": [(0.35, 5000.0)],
        "best_bid": 0.34, "best_ask": 0.35, "mid": 0.345, "tick_size": 0.00001, "min_order_size": 5.0,
        "top3_bid_usd": 1700.0, "top3_ask_usd": 1750.0,
    },
    {
        "market_id": "fed_hold", "condition_id": "c2", "yes_token_id": "t2",
        "question": "Fed Hold", "end_date": "2027-01-28T04:59:00Z", "volume_24h_usd": 80000.0,
        "fee_type": "economics_fees", "fee_rate": 0.044, "fee_exponent": 1.0,
        "book_timestamp_ms": 1798079990000,
        "bids": [(0.36, 5000.0)], "asks": [(0.37, 5000.0)],
        "best_bid": 0.36, "best_ask": 0.37, "mid": 0.365, "tick_size": 0.01, "min_order_size": 5.0,
        "top3_bid_usd": 1800.0, "top3_ask_usd": 1850.0,
    },
    {
        "market_id": "fed_hike", "condition_id": "c3", "yes_token_id": "t3",
        "question": "Fed Hike", "end_date": "2027-01-28T04:59:00Z", "volume_24h_usd": 60000.0,
        "fee_type": "economics_fees", "fee_rate": 0.044, "fee_exponent": 1.0,
        "book_timestamp_ms": 1798079990000,
        "bids": [(0.35, 5000.0)], "asks": [(0.36, 5000.0)],
        "best_bid": 0.35, "best_ask": 0.36, "mid": 0.355, "tick_size": 0.01, "min_order_size": 5.0,
        "top3_bid_usd": 1750.0, "top3_ask_usd": 1800.0,
    },
]
nr = evaluate_negrisk_basket(
    {"slug": "fed-test", "title": "Fed Test", "end_date": "2027-01-28T04:59:00Z", "volume_24h_usd": 190000.0, "neg_risk": True, "neg_risk_augmented": False},
    fed_legs,
    total_market_count=3,
)
btc_legs = [
    {
        "market_id": "btc_150k", "condition_id": "b1", "yes_token_id": "tb1",
        "question": "Will Bitcoin reach $150,000 by December 31, 2026?", "end_date": "2027-01-01T05:00:00Z", "volume_24h_usd": 90000.0,
        "fee_type": "crypto_fees_v2", "fee_rate": 0.072, "fee_exponent": 1.0,
        "book_timestamp_ms": 1798079980000,
        "bids": [(0.26, 2000.0)], "asks": [(0.28, 2000.0)],
        "best_bid": 0.26, "best_ask": 0.28, "mid": 0.27, "tick_size": 0.01, "min_order_size": 5.0,
        "top3_bid_usd": 520.0, "top3_ask_usd": 560.0,
    },
    {
        "market_id": "btc_120k", "condition_id": "b2", "yes_token_id": "tb2",
        "question": "Will Bitcoin reach $120,000 by December 31, 2026?", "end_date": "2027-01-01T05:00:00Z", "volume_24h_usd": 120000.0,
        "fee_type": "crypto_fees_v2", "fee_rate": 0.072, "fee_exponent": 1.0,
        "book_timestamp_ms": 1798079980000,
        "bids": [(0.24, 2000.0)], "asks": [(0.25, 2000.0)],
        "best_bid": 0.24, "best_ask": 0.25, "mid": 0.245, "tick_size": 0.01, "min_order_size": 5.0,
        "top3_bid_usd": 480.0, "top3_ask_usd": 500.0,
    },
]
stale_legs = [
    {
        "market_id": "eth_stale_hi", "condition_id": "e1", "yes_token_id": "te1",
        "question": "Will Ethereum reach $6,000 by December 31, 2026?", "end_date": "2027-01-01T05:00:00Z", "volume_24h_usd": 90000.0,
        "fee_type": "crypto_fees_v2", "fee_rate": 0.072, "fee_exponent": 1.0,
        "book_timestamp_ms": 1798072000000,
        "bids": [(0.55, 2000.0)], "asks": [(0.56, 2000.0)],
        "best_bid": 0.55, "best_ask": 0.56, "mid": 0.555, "tick_size": 0.01, "min_order_size": 5.0,
        "top3_bid_usd": 1100.0, "top3_ask_usd": 1120.0,
    },
    {
        "market_id": "eth_stale_lo", "condition_id": "e2", "yes_token_id": "te2",
        "question": "Will Ethereum reach $4,000 by December 31, 2026?", "end_date": "2027-01-01T05:00:00Z", "volume_24h_usd": 90000.0,
        "fee_type": "crypto_fees_v2", "fee_rate": 0.072, "fee_exponent": 1.0,
        "book_timestamp_ms": 1798079980000,
        "bids": [(0.30, 2000.0)], "asks": [(0.31, 2000.0)],
        "best_bid": 0.30, "best_ask": 0.31, "mid": 0.305, "tick_size": 0.01, "min_order_size": 5.0,
        "top3_bid_usd": 600.0, "top3_ask_usd": 620.0,
    },
]
imps = evaluate_implication_ladders(
    {"slug": "btc-test", "title": "BTC Test", "end_date": "2027-01-01T05:00:00Z", "volume_24h_usd": 210000.0},
    btc_legs,
) + evaluate_implication_ladders(
    {"slug": "eth-stale-test", "title": "ETH Stale Test", "end_date": "2027-01-01T05:00:00Z", "volume_24h_usd": 180000.0},
    stale_legs,
)
append_hash_chained_snapshot(${JSON.stringify(dir)}, {
    "schema_version": SCHEMA_VERSION,
    "mode": MODE_STAMP,
    "captured_utc_ms": 1798080000000,
    "captured_iso": "2026-12-24T02:40:00Z",
    "scanned_gamma_events": 3,
    "walked_candidate_events": 3,
    "fetched_l2_books": 7,
    "negrisk_baskets": [nr],
    "implication_pairs": imps,
    "summary": {"negrisk_total": 1, "implication_pairs_total": 2},
})
`], { cwd: REPO_ROOT, encoding: 'utf8' });

    const { frameCount, latestFrame } = loadVerifiedCombinatorialSnapshots(dir);
    assert.equal(frameCount, 1);
    const built = buildCombinatorialV3Batches(latestFrame, 1798080005000);
    const batchSources = new Set(built.orderedBatches.map(([s]) => s));
    for (const forbidden of SIMULATED_LEDGER_FORBIDDEN_SOURCES) {
      assert.equal(batchSources.has(forbidden), false);
    }

    // Validate EVERY projected row against the real MondayV3 3.9.0 Ontology schema (`model.parseObject`)!
    const sourceToTypeAndPk = {
      ExecutionVenueSource: ['ExecutionVenue', 'venueId'],
      SettlementUnitSource: ['SettlementUnit', 'unitId'],
      UnderlyingSource: ['Underlying', 'underlyingId'],
      InstrumentSource: ['Instrument', 'instrumentId'],
      MarketSource: ['Market', 'marketId'],
      MarketRegimeSource: ['MarketRegime', 'regimeId'],
      PlaybookProgramSource: ['PlaybookProgram', 'programId'],
    };
    let validatedRowCount = 0;
    for (const [src, rows] of built.orderedBatches) {
      const [typeName, pk] = sourceToTypeAndPk[src] || [];
      assert.ok(typeName, `unexpected source ${src}`);
      for (const row of rows) {
        const parsed = v3Model.parseObject({ type: typeName, id: row.key }, { ...row.properties, [pk]: row.key });
        assert.equal(parsed[pk], row.key);
        validatedRowCount += 1;
      }
    }
    assert.ok(validatedRowCount >= 20, `expected >= 20 schema-validated V3 rows, got ${validatedRowCount}`);
    // Verify every MarketSource row binds priceSeriesRef matching emitted market-mid-price TimeSeries points
    const projectedMarkets = built.orderedBatches.find(([s]) => s === 'MarketSource')[1];
    const projectedMarketById = new Map(projectedMarkets.map((m) => [m.key, m]));
    for (const pt of built.timeSeriesPoints) {
      assert.equal(pt.sync, 'market-mid-price');
      const m = projectedMarketById.get(pt.seriesId);
      assert.ok(m, `missing MarketSource for TimeSeries point ${pt.seriesId}`);
      assert.deepEqual(m.properties.priceSeriesRef, {
        sync: 'market-mid-price',
        seriesId: pt.seriesId,
        valueKind: 'numeric',
        unit: 'quote_price',
      });
    }

    // Verify stale book (1798072000000 = 8000s old > 3600s maxAgeSeconds) retained its real eventAt and is rejected!
    const scan = await evaluateCombinatorialInLocalV3Engine(built, { maxAgeSeconds: 3600 });
    assert.equal(scan.governanceAirgapExecutable, false);
    assert.equal(scan.scannedMarketCount, 6, 'stale 8000s-old eth_stale_hi book must be excluded by freshness gate');
    assert.equal(
      scan.opportunities.some((o) => o.opportunityKey.includes('eth_stale_hi')),
      false,
      'stale book must NOT be refreshed with captured_utc_ms to create false implication arb',
    );
    assert.ok(scan.opportunities.some((o) => o.constraintKind === 'mutual_exclusion_overround_ctf_split' && o.executionTier === 'taker_combinatorial_arb'));
    assert.ok(scan.opportunities.some((o) => o.constraintKind === 'implication_dominance' && o.executionTier === 'maker_zero_fee_coherence'));

    // Long NegRisk slugs sharing >48-char prefix must produce distinct Underlying keys (no collision!)
    const longPrefixFrame = {
      ...latestFrame,
      negrisk_baskets: [
        { ...latestFrame.negrisk_baskets[0], event_slug: 'which-candidate-will-win-the-next-presidential-election-2028' },
        { ...latestFrame.negrisk_baskets[0], event_slug: 'which-candidate-will-win-the-next-presidential-election-2032' },
      ],
    };
    const longBuilt = buildCombinatorialV3Batches(longPrefixFrame, 1798080005000);
    const nrUnderlyings = longBuilt.orderedBatches
      .find(([s]) => s === 'UnderlyingSource')[1]
      .filter((r) => r.key.startsWith('src:underlying:poly:negrisk:'));
    assert.equal(nrUnderlyings.length, 2, 'long NegRisk slugs sharing a 48-char prefix must not collide');
    assert.notEqual(nrUnderlyings[0].key, nrUnderlyings[1].key);

    // Distinct NegRisk questions sharing an identical 130-char prefix must stay unique in eventOutcomeSpace & outcomeId
    const shared130 = 'Will the Federal Open Market Committee announce a specific benchmark interest rate decision following the scheduled policy meeting in ';
    const longQFrame = {
      ...latestFrame,
      negrisk_baskets: [{
        ...latestFrame.negrisk_baskets[0],
        event_slug: 'long-question-prefix-test',
        legs: latestFrame.negrisk_baskets[0].legs.map((leg, i) => ({
          ...leg,
          market_id: `lq_${i}`,
          question: `${shared130}outcome-variant-${i}?`,
        })),
      }],
      implication_pairs: [],
    };
    const longQBuilt = buildCombinatorialV3Batches(longQFrame, 1798080005000);
    const lqU = longQBuilt.orderedBatches
      .find(([s]) => s === 'UnderlyingSource')[1]
      .find((r) => r.key.includes('long-question-prefix-test'));
    assert.equal(new Set(lqU.properties.eventOutcomeSpace).size, 3, 'eventOutcomeSpace must have 3 unique labels');
    v3Model.parseObject({ type: 'Underlying', id: lqU.key }, { ...lqU.properties, underlyingId: lqU.key });
    const lqScan = await evaluateCombinatorialInLocalV3Engine(longQBuilt);
    assert.equal(lqScan.opportunities.length, 1);
    assert.equal(lqScan.opportunities[0].completeExhaustive, true);
    assert.equal(lqScan.opportunities[0].executionTier, 'taker_combinatorial_arb');
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
});

test('Shock-window adaptive L2 recorder and strict-PIT Maker markout replay unit suite + JS hash-chain parity', () => {
  execFileSync(
    'python3',
    ['-B', '-m', 'unittest', '-v', join(REPO_ROOT, 'research-pipeline/paper_engine/test_polymarket_shock_and_markout.py')],
    { encoding: 'utf8', stdio: 'pipe' },
  );

  // Verify JS hash-chain loader + MondayV3 schema validator accept daemon frames with shock_state & top_bids/top_asks
  const dir = mkdtempSync(join(tmpdir(), 'poly-shock-daemon-'));
  try {
    const pyScript = `
import sys
sys.path.insert(0, ${JSON.stringify(join(REPO_ROOT, 'research-pipeline/paper_engine'))})
import polymarket_combinatorial_l2_scanner as s
import test_polymarket_shock_and_markout as t

t0 = 1798200000000
idx = {"n": 0}
def fake_scan(*, prev_mids, prev_shock_hold_until_ms, shock_thresholds):
    k = idx["n"]
    idx["n"] += 1
    return t._make_comb_frame(
        t0 + k * 10000,
        leg_a_bid=0.25 if k == 1 else 0.29,
        leg_a_ask=0.27 if k == 1 else 0.31,
        leg_b_bid=0.49, leg_b_ask=0.51,
        leg_c_bid=0.19, leg_c_ask=0.21,
        btc_ret_5m_bps=65.0 if k == 1 else 4.0,
        prev_mids=prev_mids,
        prev_hold_until_ms=prev_shock_hold_until_ms,
    )

s.run_continuous_recorder(
    state_dir=${JSON.stringify(dir)},
    max_cycles=2,
    scan_fn=fake_scan,
    sleep_fn=lambda _: None,
)
`;
    execFileSync('python3', ['-B', '-c', pyScript], { encoding: 'utf8' });
    const verified = loadVerifiedCombinatorialSnapshots(dir);
    assert.equal(verified.frameCount, 2);
    assert.equal(verified.latestFrame.shock_state.shock_active, true);
    assert.ok(Array.isArray(verified.latestFrame.negrisk_baskets[0].legs[0].top_bids));

    const built = buildCombinatorialV3Batches(verified.latestFrame, 1798200015000);
    const TYPE_BY_SOURCE = {
      ExecutionVenueSource: ['ExecutionVenue', 'venueId'],
      SettlementUnitSource: ['SettlementUnit', 'unitId'],
      UnderlyingSource: ['Underlying', 'underlyingId'],
      InstrumentSource: ['Instrument', 'instrumentId'],
      MarketSource: ['Market', 'marketId'],
      MarketRegimeSource: ['MarketRegime', 'regimeId'],
      PlaybookProgramSource: ['PlaybookProgram', 'programId'],
    };
    for (const [source, rows] of built.orderedBatches) {
      const mapping = TYPE_BY_SOURCE[source];
      if (!mapping) continue;
      const [typeName, idField] = mapping;
      for (const row of rows) {
        v3Model.parseObject({ type: typeName, id: row.key }, { ...row.properties, [idField]: row.key });
      }
    }
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
});
