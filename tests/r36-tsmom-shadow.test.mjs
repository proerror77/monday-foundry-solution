import test from 'node:test';
import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import { mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';

import {
  buildR36TsmomShadowV3Batches,
  pullLocalR36Shadow,
  STREAM_NAME,
} from '../research-pipeline/paper_engine/r36_tsmom_shadow_to_v3.mjs';

const RUNNER_PATH = resolve('research-pipeline/paper_engine/r36_tsmom_shadow_runner.py');

function makeValidPayload(nowIso = '2026-12-21T00:15:00.000Z') {
  return {
    host: 'monday-control-plane-gcp',
    r36Shadow: {
      codeSha256: 'a'.repeat(64),
      status: {
        schema: 'monday.r36_tsmom_shadow_status.v1',
        service: 'monday-r36-tsmom-shadow',
        study_id: 'gov:study:lowfreq-4h-72h-directional-carry-202612',
        sealed_review_id: 'gov:study:sealed-holdout-dual-engine-final-202612',
        mode: 'SHADOW_ONLY_ZERO_REAL_MONEY',
        started_at: '2026-12-21T00:00:00.000Z',
        updated_at: nowIso,
        tick_count: 2,
        parity_proof_max_abs_err: 0.0,
        rss_mb: 18.4,
        universe: ['BTCUSDT', 'ETHUSDT', 'SOLUSDT', 'BNBUSDT', 'XRPUSDT', 'DOGEUSDT', 'ADAUSDT', 'AVAXUSDT'],
        rebal_hours: 12,
        target_vol_ann: 0.2,
        deadband_weight: 0.005,
        feed_health: {
          bybit_rest_ok: true,
          valid_syms: 8,
          total_syms: 8,
          min_bars_ready: 380,
          latest_closed_bar_utc: '2026-12-21T00:00:00.000Z',
          bar_lag_sec: 900.0,
          armed: true,
          errors: [],
        },
        books: {
          book0_r36_tsmom_f1_majors: {
            started_at: '2026-12-21T00:00:00.000Z',
            equity_usd: 1004.25,
            equity_taker_usd: 1003.90,
            ret_pct: 0.425,
            max_dd_pct: 0.12,
            rebalance_count: 1,
            trade_leg_count: 8,
            gross_leverage: 0.28,
            net_exposure: -0.14,
            halted_reason: null,
          },
          book1_r36_tsmom_f5_long_cash: {
            started_at: '2026-12-21T00:00:00.000Z',
            equity_usd: 1000.0,
            equity_taker_usd: 1000.0,
            ret_pct: 0.0,
            max_dd_pct: 0.0,
            rebalance_count: 1,
            trade_leg_count: 0,
            gross_leverage: 0.0,
            net_exposure: 0.0,
            halted_reason: null,
          },
        },
      },
      rebalances: [
        { event: 'rebalance', book: 'book0_r36_tsmom_f1_majors', turnover: 0.28 },
      ],
    },
  };
}

test('r36 python runner self-test and accounting invariants pass', () => {
  const out = execFileSync('python3', [RUNNER_PATH, 'self-test'], { encoding: 'utf8' });
  const parsed = JSON.parse(out);
  assert.equal(parsed.ok, true);
  assert.ok(parsed.parity_max_abs_err < 1e-12);

  // Verify mark-to-market, real funding accrual, and 12h idempotent rebalancing in Python
  const pyCheck = `
import json, math, sys
sys.path.insert(0, ${JSON.stringify(resolve('research-pipeline/paper_engine'))})
import r36_tsmom_shadow_runner as r

closes_up = [100.0 * math.exp(0.001 * i) for i in range(350)]
closes_dn = [100.0 * math.exp(-0.001 * i) for i in range(350)]
c_map = {s: (closes_up if i < 4 else closes_dn) for i, s in enumerate(r.MAJORS_8)}
p0 = {s: c_map[s][-1] for s in r.MAJORS_8}
b0 = r.init_book_state("book0_r36_tsmom_f1_majors", False, "2026-12-21T00:00:00Z")
b1 = r.init_book_state("book1_r36_tsmom_f5_long_cash", True, "2026-12-21T00:00:00Z")
t1 = 1797811200000  # 2026-12-21T00:00:00Z (divisible by 12h)
f0 = {s: [(t1 - 28800000, 0.0001)] for s in r.MAJORS_8}

ev0 = r.apply_mark_funding_and_maybe_rebalance(b0, c_map, p0, t1, f0, "2026-12-21T00:01:00Z")
ev1 = r.apply_mark_funding_and_maybe_rebalance(b1, c_map, p0, t1, f0, "2026-12-21T00:01:00Z")
assert ev0 is not None and ev1 is not None
assert b0["rebalance_count"] == 1 and b1["rebalance_count"] == 1
assert b0["gross_leverage"] <= 1.0 + 1e-9 and b1["gross_leverage"] <= 1.0 + 1e-9
assert all(b1["weights"][s] >= 0.0 for s in r.MAJORS_8)
assert any(b0["weights"][s] < 0.0 for s in r.MAJORS_8)

# Same 12h bucket tick (+1h) must NOT rebalance again, MUST mark price via fixed qty, and MUST be path-independent (100->110->100 == unchanged)!
p1 = {s: (p0[s] * 1.10 if i < 4 else p0[s] * 0.90) for i, s in enumerate(r.MAJORS_8)}
f_none = {s: [(t1 - 28800000, 0.0001)] for s in r.MAJORS_8}
eq_before = b0["equity_usd"]
ev0_same = r.apply_mark_funding_and_maybe_rebalance(b0, c_map, p1, t1 + 3600000, f_none, "2026-12-21T01:01:00Z")
assert ev0_same is None, "Must not rebalance twice in same 12h bucket"
assert b0["equity_usd"] > eq_before, f"Expected positive MTM PnL, got {b0['equity_usd']}"
ev0_back = r.apply_mark_funding_and_maybe_rebalance(b0, c_map, p0, t1 + 7200000, f_none, "2026-12-21T02:01:00Z")
assert ev0_back is None
assert abs(b0["equity_usd"] - eq_before) < 1e-3, f"Path-independence violated: {b0['equity_usd']} vs {eq_before}"

# Verify >12 funding settlements accrue at their exact historical settlement prices
f_many = {s: [(t1 + (k + 1) * 300000, 0.0001) for k in range(15)] for s in r.MAJORS_8}
hist_px = {s: [(t1 + 3600000, 110.0), (t1 + 7200000, 100.0)] for s in r.MAJORS_8}
b_fund = r.init_book_state("book0_r36_tsmom_f1_majors", False, "2026-12-21T00:00:00Z")
b_fund["rebalance_count"] = 1
b_fund["last_rebalance_bucket"] = (t1 + 7200000) // (12 * 3600000)
b_fund["last_mark_bar_ms"] = t1
b_fund["last_mark_prices"] = {s: 100.0 for s in r.MAJORS_8}
b_fund["position_qty"] = {"BTCUSDT": 5.0, **{s: 0.0 for s in r.MAJORS_8[1:]}}
b_fund["last_funding_ts_by_sym"] = {s: t1 for s in r.MAJORS_8}
r.apply_mark_funding_and_maybe_rebalance(
    b_fund, c_map, {s: 100.0 for s in r.MAJORS_8}, t1 + 7200000, f_many, "2026-12-21T02:01:00Z",
    bar_end_prices_by_sym=hist_px,
)
# All 15 events occur <= t1 + 4.5M ms (< t1 + 7.2M ms), so all 15 value at historical price 110.0 -> -5 * 110 * 0.0001 * 15 = -0.825
assert abs(b_fund["cumulative_funding_pnl_usd"] - (-0.825)) < 1e-6, f"Expected -0.825 historical-price funding, got {b_fund['cumulative_funding_pnl_usd']}"

# Verify post-fee <= 1.0x gross cap even when 4 legs are preserved by deadband and 4 legs flip!
b_cap = r.init_book_state("book0_r36_tsmom_f1_majors", False, "2026-12-21T00:00:00Z")
b_cap["rebalance_count"] = 1
b_cap["last_rebalance_bucket"] = (t1 // (12 * 3600000)) - 1
b_cap["last_mark_bar_ms"] = t1
b_cap["last_mark_prices"] = p0
b_cap["position_qty"] = {s: (125.0 / p0[s]) for s in r.MAJORS_8}
b_cap["position_qty_taker"] = {s: (125.0 / p0[s]) for s in r.MAJORS_8}
b_cap["last_funding_ts_by_sym"] = {s: t1 for s in r.MAJORS_8}
ev_cap = r.apply_mark_funding_and_maybe_rebalance(b_cap, c_map, p0, t1, f_none, "2026-12-21T00:01:00Z")
assert ev_cap is not None
assert b_cap["gross_leverage"] <= 1.0 + 1e-9, f"Post-fee gross cap violated with deadband legs: {b_cap['gross_leverage']}"

# Verify common bar endpoint alignment truncates leading symbols to the lagging symbol's bar
bars_skewed = {
    s: [(t1 - 7200000, 100.0), (t1 - 3600000, 105.0)] if s != "AVAXUSDT" else [(t1 - 7200000, 100.0)]
    for s in r.MAJORS_8
}
common_end, aligned_c, aligned_p, _ = r.align_bars_to_common_endpoint(bars_skewed)
assert common_end == t1 - 3600000, f"Expected common end {t1 - 3600000}, got {common_end}"
assert all(aligned_p[s] == 100.0 for s in r.MAJORS_8), f"Leading symbols were not truncated: {aligned_p}"
print(json.dumps({"ok": True, "eq0": b0["equity_usd"], "lev0": b0["gross_leverage"], "lev1": b1["gross_leverage"]}))
`;
  const checkOut = execFileSync('python3', ['-B', '-c', pyCheck], {
    encoding: 'utf8',
    env: { ...process.env, PYTHONDONTWRITEBYTECODE: '1' },
  });
  const checkParsed = JSON.parse(checkOut);
  assert.equal(checkParsed.ok, true);
  assert.ok(checkParsed.eq0 > 999.0 && checkParsed.eq0 <= 1000.0);
});

test('buildR36TsmomShadowV3Batches projects both books with valid MondayV3 TargetExposure schema', () => {
  const nowMs = Date.parse('2026-12-21T00:16:00.000Z');
  const built = buildR36TsmomShadowV3Batches(makeValidPayload('2026-12-21T00:15:00.000Z'), nowMs);
  assert.equal(STREAM_NAME, 'gcp-tokyo-r36-tsmom-shadow-v32');
  assert.equal(built.programId, 'src:program:r36-tsmom-majors-shadow');
  assert.equal(built.armed, true);
  assert.equal(built.validRebalEvents, 1);

  const bySource = Object.fromEntries(built.orderedBatches);
  assert.equal(bySource.PlaybookProgramSource.length, 1);
  assert.equal(bySource.PlaybookProgramSource[0].properties.archetype, 'TargetExposure');
  assert.equal(bySource.PlaybookProgramSource[0].properties.paradigm, 'trend_alpha');
  assert.equal(bySource.PortfolioSource.length, 2);
  assert.equal(bySource.TradingMandateSource.length, 2);
  assert.equal(bySource.ExecutionTelemetrySource.length, 2);
  assert.equal(built.receiptId, 'src:receipt:r36-tsmom-shadow:2026-12-21T00');
  assert.equal(built.timeSeriesPoints.length, 4);
  for (const p of bySource.PortfolioSource) {
    assert.deepEqual(p.properties.equitySeriesRef, {
      sync: 'portfolio-equity-usd',
      seriesId: p.key,
      valueKind: 'numeric',
      unit: 'base_asset',
    });
  }
  for (const m of bySource.TradingMandateSource) {
    assert.equal(m.properties.environment, 'shadow');
    assert.equal(m.properties.state, 'ShadowProbing');
    assert.equal(m.properties.observedState, 'active');
    assert.equal(m.properties.syncDriftStatus, 'in_sync');
    assert.equal(m.properties.observedDigest, m.properties.configDigest);
    assert.equal(m.properties.computeEndpointResourceId, 'gcp-tyo-control-plane');
    assert.equal(m.properties.targetMarketRefs.length, 8);
    assert.ok(m.properties.targetMarketRefs.includes('src:market:mkt:bybit:perp:BTCUSDT'));
    assert.ok(m.properties.lastTelemetryRef.endsWith(':2026-12-21T00'));
    assert.deepEqual(m.properties.netBpsSeriesRef, {
      sync: 'mandate-net-bps',
      seriesId: m.key,
      valueKind: 'numeric',
      unit: 'bps',
    });
  }
  // Bounded UTC hourly-bucket IDs stay stable across different status digests within the same hour
  const sameHourPayload = makeValidPayload('2026-12-21T00:30:00.000Z');
  sameHourPayload.r36Shadow.status.tick_count = 3;
  const sameHourBuilt = buildR36TsmomShadowV3Batches(sameHourPayload, nowMs + 900_000);
  assert.equal(sameHourBuilt.receiptId, built.receiptId);
  assert.equal(
    Object.fromEntries(sameHourBuilt.orderedBatches).ExecutionTelemetrySource[0].key,
    bySource.ExecutionTelemetrySource[0].key,
  );

  // existingMarketIds prefers :perp:, falls back to :perpetual:, and skips uningested symbols (0 dangling refs)
  const filteredBuilt = buildR36TsmomShadowV3Batches(makeValidPayload('2026-12-21T00:15:00.000Z'), nowMs, {
    existingMarketIds: new Set([
      'src:market:mkt:bybit:perp:BTCUSDT',
      'src:market:mkt:bybit:perpetual:ETHUSDT',
    ]),
  });
  const filteredMandate = Object.fromEntries(filteredBuilt.orderedBatches).TradingMandateSource[0];
  assert.deepEqual(filteredMandate.properties.targetMarketRefs, [
    'src:market:mkt:bybit:perp:BTCUSDT',
    'src:market:mkt:bybit:perpetual:ETHUSDT',
  ]);

  // Halted book must project fail-closed observedState='suspended' and syncDriftStatus='state_mismatch'
  const haltedPayload = makeValidPayload('2026-12-21T00:15:00.000Z');
  haltedPayload.r36Shadow.status.books.book0_r36_tsmom_f1_majors.halted_reason = 'max_drawdown';
  const haltedBuilt = buildR36TsmomShadowV3Batches(haltedPayload, nowMs);
  const haltedBySource = Object.fromEntries(haltedBuilt.orderedBatches);
  const haltedBook0 = haltedBySource.TradingMandateSource.find((m) => m.key.includes('book0'));
  assert.equal(haltedBook0.properties.observedState, 'suspended');
  assert.equal(haltedBook0.properties.syncDriftStatus, 'state_mismatch');
  assert.equal(haltedBook0.properties.observedDigest, haltedBook0.properties.configDigest);
});

test('buildR36TsmomShadowV3Batches fails closed on non-shadow mode, stale heartbeat, parity failure, or unknown host', () => {
  const nowMs = Date.parse('2026-12-21T00:16:00.000Z');

  const badHost = makeValidPayload();
  badHost.host = 'evil-host';
  assert.throws(() => buildR36TsmomShadowV3Batches(badHost, nowMs), /Unexpected R36 host/);

  const badMode = makeValidPayload();
  badMode.r36Shadow.status.mode = 'LIVE';
  assert.throws(() => buildR36TsmomShadowV3Batches(badMode, nowMs), /Refusing non-shadow/);

  const badParity = makeValidPayload();
  badParity.r36Shadow.status.parity_proof_max_abs_err = 1e-4;
  assert.throws(() => buildR36TsmomShadowV3Batches(badParity, nowMs), /parity self-check failed/);

  const stale = makeValidPayload('2026-12-20T23:00:00.000Z');
  assert.throws(() => buildR36TsmomShadowV3Batches(stale, nowMs), /heartbeat stale/);

  const future = makeValidPayload('2026-12-21T00:20:00.000Z');
  assert.throws(() => buildR36TsmomShadowV3Batches(future, nowMs), /clock ahead/);
});

test('pullLocalR36Shadow tolerates malformed JSONL lines cleanly', () => {
  const dir = mkdtempSync(join(tmpdir(), 'r36-shadow-test-'));
  try {
    const p = makeValidPayload();
    writeFileSync(join(dir, 'status.json'), JSON.stringify(p.r36Shadow.status));
    writeFileSync(
      join(dir, 'rebalances.jsonl'),
      `${JSON.stringify({ event: 'rebalance', book: 'book0_r36_tsmom_f1_majors' })}\n{broken json\n`,
    );
    const pulled = pullLocalR36Shadow({ stateDir: dir, runnerPath: RUNNER_PATH });
    assert.equal(pulled.host, 'monday-control-plane-gcp');
    assert.equal(pulled.r36Shadow.malformedJournalLines, 1);
    assert.equal(pulled.r36Shadow.rebalances.length, 1);
    assert.match(pulled.r36Shadow.codeSha256, /^[a-f0-9]{64}$/);
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
});
