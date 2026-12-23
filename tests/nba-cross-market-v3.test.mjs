import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import { mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { Ontology, parseOntologySql } from '@mdn-foundry/engine/packages/ontology/model.js';

import {
  buildNbaCrossMarketV3Batches,
  canonicalJsonPyCompatible,
  evaluateBatchesInFoundryEngine,
  pullLocalNbaCrossMarketState,
} from '../research-pipeline/paper_engine/nba_cross_market_to_v3.mjs';
import { document } from '../solution-v3/ontology/index.mjs';

const model = new Ontology(document);

function makeSampleSnapshotDir(nowMs = 1_798_000_000_000) {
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
          recommended_usd: 29.0,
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
          poly_best_bid: 0.49,
          poly_best_ask: 0.50,
          poly_mid: 0.495,
          poly_top3_bid_usd: 2500,
          poly_top3_ask_usd: 10500,
          kalshi_mid: 0.495,
          sportsbook_prob: 0.4758,
          bpi_prob: 0.473,
          fair_prob_l2: 0.486,
          taker_vwap_ask: 0.50,
          taker_v2_fee: 0.0125,
          net_taker_edge: -0.0265,
          maker_bid_quote: 0.49,
          net_maker_edge: -0.004,
          action: 'no_trade',
          recommended_usd: 0,
          reason: 'below_cost_matched_hurdle',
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
          target_usd: 29.0,
        },
      },
      filled_positions: [],
      canceled_quotes: [],
    }),
  );
  return dir;
}

test('NBA cross-market projector validates hash chain, satisfies MondayV3 schemas, and executes in-engine Foundry pricing + Scenario counterfactuals', async () => {
  const nowMs = 1_798_000_000_000;
  const dir = makeSampleSnapshotDir(nowMs);
  try {
    const loaded = pullLocalNbaCrossMarketState({ stateDir: dir });
    const built = buildNbaCrossMarketV3Batches(loaded, nowMs);

    assert.equal(built.ontologyVersion, '3.5.9');
    assert.equal(built.gameCount, 2);
    assert.equal(built.opportunityCount, 4);
    assert.equal(built.actionableSignals, 1);

    // 1. Validate every projected batch row against MondayV3's compiled ObjectType property definitions
    const dsToType = new Map(model.document.dataSources.map((ds) => [ds.apiName, ds.objectType]));
    for (const [sourceName, rows] of built.orderedBatches) {
      const typeName = dsToType.get(sourceName);
      assert.ok(typeName, `DataSource ${sourceName} must exist in MondayV3`);
      const objDef = model.object(typeName);
      assert.ok(rows.length > 0, `Batch ${sourceName} must contain rows`);
      for (const row of rows) {
        assert.match(row.key, /^src:/, `${typeName} key ${row.key} must obey single-writer src: prefix`);
        for (const [propName, propDef] of Object.entries(objDef.properties)) {
          if (propName === objDef.primaryKey || propDef.derived) continue;
          if (propDef.required) {
            assert.notEqual(
              row.properties[propName],
              undefined,
              `${typeName}(${row.key}) missing required property ${propName}`,
            );
          }
        }
      }
    }

    // 2. Verify QueryPredictionParityOpportunities compiles cleanly in Foundry's DataFusion SQL parser
    const sqlFn = model.document.functionTypes.find((f) => f.apiName === 'QueryPredictionParityOpportunities');
    assert.ok(sqlFn);
    const parsedSql = parseOntologySql(sqlFn.implementation.sql, model);
    assert.ok(parsedSql.objectTypes.includes('Opportunity'));

    // 3. Execute in-engine Foundry `RelateV3DomainRecords` + `ScanCrossVenuePredictionOpportunities` + Scenario overlay
    const hourBucket = built.observedIso.slice(0, 13).replace(/[^0-9T]/g, '');
    const scenarioPatches = new Map([
      [
        `MarketRegime:src:regime:kalshi:KXNBAGAME-26DEC23DETATL-ATL:${hourBucket}`,
        { midPrice: '0.59', bidPrice: '0.585', askPrice: '0.595' },
      ],
      [
        `MarketRegime:src:regime:sportsbook:2026-12-23:DET-ATL:ATL:${hourBucket}`,
        { midPrice: '0.595', pricingSurface: { markPrice: '0.595' } },
      ],
    ]);

    const evaluated = await evaluateBatchesInFoundryEngine(built, {
      includeRejected: false,
      scenarioPatchMap: scenarioPatches,
    });
    assert.ok(evaluated.linkedEdgeCount >= 20, `expected graph links wired, got ${evaluated.linkedEdgeCount}`);

    // Base scan finds OKC zero-fee maker bid and rejects quiet DET@ATL
    assert.equal(evaluated.baseScan.actionableCount, 1);
    assert.equal(evaluated.baseScan.opportunities[0].outcomeId, 'OKC');
    assert.equal(evaluated.baseScan.opportunities[0].action, 'maker_zero_fee_bid');
    assert.equal(evaluated.baseScan.opportunities[0].executable, false);

    // Scenario counterfactual (breaking star injury repricing ATL on Kalshi/Sportsbook to ~0.59) triggers TAKER_SHOCK_SNIPE!
    assert.ok(evaluated.scenarioScan);
    const atlShock = evaluated.scenarioScan.opportunities.find((o) => o.outcomeId === 'ATL');
    assert.ok(atlShock, 'Scenario counterfactual must surface ATL shock opportunity');
    assert.equal(atlShock.action, 'taker_shock_snipe');
    assert.ok(atlShock.netTakerEdgeBps >= 180);

    // 4. Verify live-ball / toxic_flow_spike blocks resting makers fail-closed inside Foundry
    const toxicPatch = new Map([
      [
        `MarketRegime:src:regime:polymarket:nba-okc-nop-2026-12-23:OKC:${hourBucket}`,
        { regimeState: 'toxic_flow_spike' },
      ],
    ]);
    const toxicEval = await evaluateBatchesInFoundryEngine(built, {
      includeRejected: true,
      scenarioPatchMap: toxicPatch,
    });
    const okcBlocked = toxicEval.scenarioScan || toxicEval.baseScan;
    assert.ok(okcBlocked);
    const toxicWithOverlay = await evaluateBatchesInFoundryEngine(built, {
      includeRejected: false,
      scenarioPatchMap: toxicPatch,
    });
    assert.equal(toxicWithOverlay.scenarioScan.actionableCount, 0, 'toxic_flow_spike must block live-ball maker quotes');
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
});
