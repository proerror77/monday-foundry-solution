import test from 'node:test';
import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import { mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { createHash } from 'node:crypto';
import {
  PINNED_STRATEGY_B_V2_SHA256,
  buildR31ShadowV3Batches,
  pullLocalR31Shadow,
} from '../research-pipeline/paper_engine/tokyo_r31_shadow_to_v3.mjs';

test('R31 6-book regime-sizing shadow runner: causal regime classification, P2/P6/P7/P4 slot sizing & depth routing, 250ms fills, and restart replay', () => {
  const py = `
import ast, json, pathlib, sys

src_path = pathlib.Path("research-pipeline/paper_engine/r31_regime_sizing_shadow_runner.py")
src = src_path.read_text()
tree = ast.parse(src, filename=str(src_path))
assert "SHADOW_ONLY_ZERO_REAL_MONEY" in src
assert "409dbab56900f6d5d5ff0d982baedb0107f7ce83a64da2bc2a9b85aa91cd01da" in src

# Stdlib-only execution of classify_causal_regime (runs on minimal CI hosts without numpy)
fn_node = next(n for n in tree.body if isinstance(n, ast.FunctionDef) and n.name == "classify_causal_regime")
ns = {}
mod_ast = ast.Module(body=[fn_node], type_ignores=[])
ast.fix_missing_locations(mod_ast)
exec(compile(mod_ast, str(src_path), "exec"), {}, ns)
clf = ns["classify_causal_regime"]
assert clf(25.0, -5.0, 0.10, 1) == "1_isolated"
assert clf(-80.0, -70.0, 0.65, 10) == "3_broad_sync"
assert clf(-10.0, -35.0, 0.30, 4) == "2_partial_sync"
assert clf(5.0, -10.0, 0.20, 3) == "2_partial_sync"

mode = "stdlib_only"
try:
    import numpy as np
    sys.path.insert(0, "research-pipeline/paper_engine")
    import r31_regime_sizing_shadow_runner as mod

    syms = ["BTCUSDT", "ETHUSDT", "SOLUSDT", "STRKUSDT"]
    bid1 = np.array([50000.0, 3000.0, 100.0, 1.0])
    ask1 = np.array([50002.0, 3000.5, 100.02, 1.001])
    valid_bbo = np.array([True, True, True, True])
    scores = {200.0: np.array([0.8, 0.8, 0.8, 0.8]), 120.0: np.array([0.8, 0.8, 0.8, 0.8])}
    thrs = {200.0: 0.5, 120.0: 0.5}
    t0 = 1797500000000

    books = {k: mod.R31ShadowBook(k, v, syms) for k, v in mod.BOOK_SPECS.items()}
    assert len(books) == 6
    assert "book4_r31_120bp_p1_anti_knife" not in books

    # 1. Isolated regime:
    #    - book3 P7 and book5 P6 arm ONLY 200bp at 0.25x
    #    - book4 P2 soft sizing arms BOTH {120, 200}bp at 0.25x (zero signals dropped)
    #    - book1 P4 arms 200bp at 0.50x
    for bk in books.values():
        bk.requote(t0, "1_isolated", {"btc_r60": 15.0}, False, scores, thrs, bid1, ask1, valid_bbo)
    assert [q["depth_bps"] for q in books["book3_r31_comb_p7_deep_iso025"].armed_quotes[3]] == [200.0]
    assert books["book3_r31_comb_p7_deep_iso025"].armed_quotes[3][0]["slot_mult"] == 0.25
    assert sorted([q["depth_bps"] for q in books["book4_r31_comb_p2_soft"].armed_quotes[3]]) == [120.0, 200.0]
    assert all(q["slot_mult"] == 0.25 for q in books["book4_r31_comb_p2_soft"].armed_quotes[3])
    assert [q["depth_bps"] for q in books["book5_r31_comb_p6_depth_route"].armed_quotes[3]] == [200.0]
    assert books["book5_r31_comb_p6_depth_route"].armed_quotes[3][0]["slot_mult"] == 0.25
    assert books["book1_r31_200bp_p4_sync1_other05"].armed_quotes[3][0]["slot_mult"] == 0.50
    assert sorted([q["depth_bps"] for q in books["book2_ctrl_sb_comb_120_200_1x"].armed_quotes[3]]) == [120.0, 200.0]

    # 2. Enforce 250ms placement latency before trade-through fill
    early = books["book5_r31_comb_p6_depth_route"].on_public_trade(3, t0 + 100, 0.97, 0.97)
    assert early == []
    # Strict trade-through below 200bp bid (~0.98049) after 250ms fills at 0.25x ($62.5 notional)
    fills_p6 = books["book5_r31_comb_p6_depth_route"].on_public_trade(3, t0 + 300, 0.97, 0.97)
    fills_ctrl = books["book0_ctrl_sb_200bp_1x"].on_public_trade(3, t0 + 300, 0.97, 0.97)
    assert len(fills_p6) == 1 and len(fills_ctrl) == 1
    assert abs(fills_p6[0]["notional_usd"] - 62.5) < 1e-3
    assert abs(fills_ctrl[0]["notional_usd"] - 250.0) < 1e-3

    # 3. Catastrophic SL (-800bp) closes both proportionally (P6 loses 1/4 of Ctrl!)
    sl_p6 = books["book5_r31_comb_p6_depth_route"].on_public_trade(3, t0 + 5000, 0.89, 0.89)
    sl_ctrl = books["book0_ctrl_sb_200bp_1x"].on_public_trade(3, t0 + 5000, 0.89, 0.89)
    assert sl_p6[0]["reason"] == "CATASTROPHIC_SL" and sl_ctrl[0]["reason"] == "CATASTROPHIC_SL"
    assert abs(sl_p6[0]["pnl_usd"] - 0.25 * sl_ctrl[0]["pnl_usd"]) < 0.02

    # 4. Restart replay restores exact closed + open state
    replayed = mod.R31ShadowBook("book5_r31_comb_p6_depth_route", mod.BOOK_SPECS["book5_r31_comb_p6_depth_route"], syms)
    replayed.reload_event(fills_p6[0])
    assert 3 in replayed.open_positions
    replayed.reload_event(sl_p6[0])
    assert 3 not in replayed.open_positions and len(replayed.closed_trades) == 1
    assert abs(replayed.equity_usd - books["book5_r31_comb_p6_depth_route"].equity_usd) < 0.01

    # 5a. Partial-sync regime: key differentiator between P6 vs P7/P2!
    #     - P6 blocks 120bp in partial_sync (arms ONLY 200bp at 0.50x)
    #     - P7 and P2 both arm {120, 200}bp at 0.50x
    t_part = t0 + 30_000
    for bk in books.values():
        bk.requote(t_part, "2_partial_sync", {"btc_r60": -15.0}, False, scores, thrs, bid1, ask1, valid_bbo)
    p6_part = [q for q in books["book5_r31_comb_p6_depth_route"].armed_quotes[3] if q["cancel_at_ms"] is None]
    assert [q["depth_bps"] for q in p6_part] == [200.0] and p6_part[0]["slot_mult"] == 0.50
    p2_part = [q for q in books["book4_r31_comb_p2_soft"].armed_quotes[3] if q["cancel_at_ms"] is None]
    assert sorted(q["depth_bps"] for q in p2_part) == [120.0, 200.0] and all(q["slot_mult"] == 0.50 for q in p2_part)
    p7_part = [q for q in books["book3_r31_comb_p7_deep_iso025"].armed_quotes[3] if q["cancel_at_ms"] is None]
    assert sorted(q["depth_bps"] for q in p7_part) == [120.0, 200.0] and all(q["slot_mult"] == 0.50 for q in p7_part)

    # 5b. Broad-sync regime unlocks full 1.0x and both 120bp + 200bp on P7, P2, and P6
    t1 = t0 + 60_000
    for bk in books.values():
        bk.requote(t1, "3_broad_sync", {"btc_r60": -75.0}, False, scores, thrs, bid1, ask1, valid_bbo)
    for bkey in ("book3_r31_comb_p7_deep_iso025", "book4_r31_comb_p2_soft", "book5_r31_comb_p6_depth_route"):
        active = [q for q in books[bkey].armed_quotes[3] if q["cancel_at_ms"] is None]
        assert sorted(q["depth_bps"] for q in active) == [120.0, 200.0], bkey
        assert all(q["slot_mult"] == 1.0 for q in active), bkey

    # 6. Midnight day rollover counts first post-midnight loss against pre-close equity (never swallows daily kill)
    bk_day = mod.R31ShadowBook("book0_ctrl_sb_200bp_1x", mod.BOOK_SPECS["book0_ctrl_sb_200bp_1x"], syms)
    bk_day.day_utc = "2026-12-16"
    bk_day.day_start_usd = 1000.0
    bk_day.equity_usd = 1000.0
    bk_day.peak_usd = 1000.0
    bk_day.open_positions[3] = {
        "symbol": "STRKUSDT", "sym_idx": 3, "sleeve": "bps_200__long_only", "depth_bps": 200.0,
        "regime": "1_isolated", "regime_ctx": {}, "slot_mult": 1.0, "score": 0.9, "thr": 0.5,
        "entry_ms": 1797465500000, "entry_utc": "2026-12-16T23:58:20Z", "fill_px": 1.0, "trigger_px": 0.99,
        "tp_px": 1.02, "sl_px": 0.92, "tp_active_ms": 1797465500250, "deadline_ms": 1797469100000,
        "notional_usd": 1000.0, "base_qty": 1000.0, "was_cancel_race": False,
    }
    midnight_plus_10s = 1797465610000  # 2026-12-17T00:00:10Z
    bk_day._close_position(3, midnight_plus_10s, 0.94, "CATASTROPHIC_SL", 0.0)
    assert bk_day.day_utc == "2026-12-17" and bk_day.day_start_usd == 1000.0
    assert bk_day.halted_reason and bk_day.halted_reason.startswith("DAILY_KILL_")

    # 7. Candle continuity check fails closed on any timestamp gap or symbol misalignment + restart restores started_at & cb cooldown
    import tempfile
    with tempfile.TemporaryDirectory() as td:
        td_p = pathlib.Path(td)
        st_p = td_p / "status.json"
        tr_p = td_p / "trades.jsonl"
        st_p.write_text(json.dumps({
            "model_sha256": "deadbeef" * 8,
            "started_at": "2026-12-15T00:00:00Z",
            "ws_health": {"cb_blocked_until_ms": 1797509999000},
            "books": {
                "book0_ctrl_sb_200bp_1x": {"n_trades": 1},
                "book1_r31_200bp_p4_sync1_other05": {"n_trades": 1, "started_at": "2026-12-15T01:00:00Z"},
                "book4_r31_120bp_p1_anti_knife": {"n_trades": 1},
            },
        }))
        tr_p.write_text(json.dumps({
            "event": "close", "book": "book4_r31_120bp_p1_anti_knife", "sym": "STRKUSDT",
            "entry_utc": "2026-12-16T00:00:00Z", "ts": "2026-12-16T00:10:00Z", "equity_usd": 995.0,
        }) + "\\n")
        d = object.__new__(mod.R31RegimeShadowDaemon)
        d.ns = 2
        d.btc_idx = 0
        d.cb_mode = "cb_moderate"
        d.cb_cooldown_ms = 3_600_000
        d.cb_blocked_until_ms = 0
        d.status_path = st_p
        d.trades_path = tr_p
        d.started_at = "2026-12-17T10:00:00Z"
        d.books = {k: mod.R31ShadowBook(k, v, syms, started_at="2026-12-17T10:00:00Z") for k, v in mod.BOOK_SPECS.items()}
        d.scorer = type("S", (), {"sha256": "deadbeef" * 8})()
        d._restore_persisted_daemon_state()
        d._reload_prior_trades()
        assert d.started_at == "2026-12-15T00:00:00Z"
        assert d.cb_blocked_until_ms == 1797509999000
        assert all(len(bk.closed_trades) == 0 for bk in d.books.values())
        # Pre-existing books inherit prior start time; newly introduced P2/P6 books retain their fresh inception time
        assert d.books["book0_ctrl_sb_200bp_1x"].started_at == "2026-12-15T00:00:00Z"
        assert d.books["book1_r31_200bp_p4_sync1_other05"].started_at == "2026-12-15T01:00:00Z"
        assert d.books["book4_r31_comb_p2_soft"].started_at == "2026-12-17T10:00:00Z"
        assert d.books["book5_r31_comb_p6_depth_route"].started_at == "2026-12-17T10:00:00Z"
        assert d.books["book5_r31_comb_p6_depth_route"].summary()["started_at"] == "2026-12-17T10:00:00Z"

        d.O = np.full((2, mod.RING_LEN), 100.0)
        d.H = np.full((2, mod.RING_LEN), 100.5)
        d.L = np.full((2, mod.RING_LEN), 99.5)
        d.C = np.full((2, mod.RING_LEN), 100.0)
        d.TV = np.full((2, mod.RING_LEN), 1000.0)
        d.bar_ts = np.zeros((2, mod.RING_LEN), np.int64)
        d.bar_len = np.zeros(2, np.int64)
        d.last_bar_ms = np.zeros(2, np.int64)
        d.needs_resync = False
        d.bars_contiguous = False
        base_ms = 1797500040000
        for i in range(mod.MIN_BARS_REQUIRED):
            ts_i = base_ms + i * 60_000
            d._append_bar(0, ts_i, 100.0, 100.5, 99.5, 100.0, 1000.0)
            d._append_bar(1, ts_i, 100.0, 100.5, 99.5, 100.0, 1000.0)
        now_ok = base_ms + mod.MIN_BARS_REQUIRED * 60_000
        assert d._extract_aligned_window(now_ok) is not None and d.bars_contiguous
        # Inject a 2-minute gap on symbol 1 -> must fail closed and flag needs_resync
        gap_ts = base_ms + (mod.MIN_BARS_REQUIRED + 1) * 60_000
        d._append_bar(0, gap_ts - 60_000, 100.0, 100.5, 99.5, 100.0, 1000.0)
        d._append_bar(0, gap_ts, 100.0, 100.5, 99.5, 100.0, 1000.0)
        d._append_bar(1, gap_ts, 100.0, 100.5, 99.5, 100.0, 1000.0)
        assert d.needs_resync is True
        assert d._extract_aligned_window(gap_ts + 60_000) is None and d.bars_contiguous is False
    mode = "full_numpy"
except ModuleNotFoundError:
    pass

print(json.dumps({"ok": True, "mode": mode}))
`;
  const out = execFileSync('python3', ['-B', '-c', py], { encoding: 'utf8' });
  assert.equal(JSON.parse(out.trim()).ok, true);
});

test('R31 Tokyo -> MondayV3 3.2.0 projector: schema parity, enum checks, selectivity invariants, and fail-closed gates', () => {
  const ops = JSON.parse(readFileSync('solution-v3/package/operations.json', 'utf8'));
  const validSources = new Set((ops.pipelines || ops.syncs || Object.values(ops).flat()).map((x) => x?.source).filter(Boolean));
  const pkg = JSON.parse(readFileSync('solution-v3/package/mondayv3.package.json', 'utf8'));
  const playbookDef = (pkg.objectTypes || []).find((t) => t.apiName === 'PlaybookProgram');
  const allowedRegimes = new Set(playbookDef?.properties?.applicableRegimes?.valueType?.itemType?.enum || ['normal', 'trending', 'mean_reverting', 'toxic_flow_spike', 'chain_congested', 'pre_resolution_jump']);

  const nowMs = Date.parse('2026-12-17T09:50:00Z');
  const statusSha = 'a'.repeat(64);
  const codeSha = 'b'.repeat(64);

  const makeRemote = (overrides = {}) => ({
    host: 'bybit-paper-tyo',
    r31Shadow: {
      statusSha256: statusSha,
      codeSha256: codeSha,
      modelSha256: PINNED_STRATEGY_B_V2_SHA256,
      status: {
        schema: 'monday.r31_regime_sizing_shadow_status.v1',
        service: 'bybit-r31-regime-shadow',
        mode: 'SHADOW_ONLY_ZERO_REAL_MONEY',
        study_id: 'gov:study:sync-flush-liquidity-gate-202612',
        directive_id: 'gov:dir:deep-wick-sync-liquidity-fee-vs-isolated-knife',
        model_id: 'strategy_b_gbdt_v2',
        model_sha256: PINNED_STRATEGY_B_V2_SHA256,
        parity_proof_max_abs_err: 0.0,
        circuit_breaker_mode: 'cb_moderate',
        catastrophic_sl_bps: 800.0,
        started_at: '2026-12-17T09:30:00Z',
        updated_at: '2026-12-17T09:49:30Z',
        rss_mb: 68.5,
        ws_health: {
          bybit_connected: true,
          bybit_msgs: 25000,
          ws_age_ms: 150,
          valid_bbo_syms: 36,
          symbols_tracked: 36,
          min_bars_ready: 1500,
          min_bars_required: 1445,
          armed: true,
          cb_active: false,
          current_regime: '3_broad_sync',
          requote_count: 20,
          last_infer_ms: 14.2,
        },
        books: {
          book0_ctrl_sb_200bp_1x: { depths_bps: [200], slot_mult: { '1_isolated': 1, '2_partial_sync': 1, '3_broad_sync': 1 }, min_depth_by_regime: {}, n_trades: 2, n_open: 1, signals_seen: 0, quotes_armed_total: 0, equity_usd: 1004.5, ret_pct: 0.45, max_dd_pct: 0.2, wr: 0.5, mean_net_bps: 45.0, w_mean_net_bps: 45.0 },
          book1_r31_200bp_p4_sync1_other05: { depths_bps: [200], slot_mult: { '1_isolated': 0.5, '2_partial_sync': 0.5, '3_broad_sync': 1 }, min_depth_by_regime: {}, n_trades: 2, n_open: 1, signals_seen: 5, quotes_armed_total: 4, equity_usd: 1006.0, ret_pct: 0.6, max_dd_pct: 0.1, wr: 0.5, mean_net_bps: 55.0, w_mean_net_bps: 60.0 },
          book2_ctrl_sb_comb_120_200_1x: { depths_bps: [200, 120], slot_mult: { '1_isolated': 1, '2_partial_sync': 1, '3_broad_sync': 1 }, min_depth_by_regime: {}, n_trades: 3, n_open: 0, signals_seen: 10, quotes_armed_total: 10, equity_usd: 1005.0, ret_pct: 0.5, max_dd_pct: 0.3, wr: 0.667, mean_net_bps: 30.0, w_mean_net_bps: 30.0 },
          book3_r31_comb_p7_deep_iso025: { depths_bps: [200, 120], slot_mult: { '1_isolated': 0.25, '2_partial_sync': 0.5, '3_broad_sync': 1 }, min_depth_by_regime: { '1_isolated': 200 }, n_trades: 3, n_open: 0, signals_seen: 8, quotes_armed_total: 8, equity_usd: 1007.2, ret_pct: 0.72, max_dd_pct: 0.09, wr: 0.667, mean_net_bps: 42.0, w_mean_net_bps: 54.0 },
          book4_r31_comb_p2_soft: { started_at: '2026-12-17T09:45:00Z', depths_bps: [200, 120], slot_mult: { '1_isolated': 0.25, '2_partial_sync': 0.5, '3_broad_sync': 1 }, min_depth_by_regime: {}, n_trades: 4, n_open: 0, signals_seen: 10, quotes_armed_total: 10, equity_usd: 1008.4, ret_pct: 0.84, max_dd_pct: 0.08, wr: 0.75, mean_net_bps: 51.8, w_mean_net_bps: 51.8 },
          book5_r31_comb_p6_depth_route: { started_at: '2026-12-17T09:45:00Z', depths_bps: [200, 120], slot_mult: { '1_isolated': 0.25, '2_partial_sync': 0.5, '3_broad_sync': 1 }, min_depth_by_regime: { '1_isolated': 200, '2_partial_sync': 200 }, n_trades: 2, n_open: 0, signals_seen: 6, quotes_armed_total: 6, equity_usd: 1009.1, ret_pct: 0.91, max_dd_pct: 0.06, wr: 1.0, mean_net_bps: 64.0, w_mean_net_bps: 64.0 },
        },
        ...overrides.status,
      },
      trades: overrides.trades || [],
      ...overrides.r31Shadow,
    },
    ...overrides.top,
  });

  const built = buildR31ShadowV3Batches(makeRemote({
    r31Shadow: { symbols: ['BTCUSDT', 'WIFUSDT', 'JUPUSDT'] },
    trades: [
      { event: 'close', sym: 'STRKUSDT', book: 'book4_r31_120bp_p1_anti_knife' },
      { event: 'close', sym: 'STRKUSDT', book: 'book5_r31_comb_p6_depth_route' },
    ],
  }), nowMs, {
    existingMarketIds: new Set([
      'src:market:mkt:bybit:perp:BTCUSDT',
      'src:market:mkt:bybit:perpetual:WIFUSDT',
    ]),
  });
  assert.equal(built.closedTradeCount, 1);
  assert.equal(built.programId, 'src:program:r31-regime-sizing-shadow-ab');
  for (const [source] of built.orderedBatches) {
    assert.ok(validSources.has(source), `Source ${source} missing from MondayV3 operations.json`);
  }
  const bySource = Object.fromEntries(built.orderedBatches);
  assert.equal(bySource.PlaybookProgramSource.length, 1);
  for (const reg of bySource.PlaybookProgramSource[0].properties.applicableRegimes) {
    assert.ok(allowedRegimes.has(reg), `Invalid applicableRegime enum value: ${reg}`);
  }
  // 6 active books + 1 explicit retirement update for superseded legacy P1 (preserving historical Balance & ExecutionTelemetry)
  assert.equal(bySource.PortfolioSource.length, 7);
  assert.equal(bySource.MarginAccountSource.length, 7);
  assert.equal(bySource.BalanceSource.length, 6);
  assert.equal(bySource.TradingMandateSource.length, 7);
  assert.equal(bySource.ExecutionTelemetrySource.length, 6);

  const mandateByKey = Object.fromEntries(bySource.TradingMandateSource.map((m) => [m.key, m.properties]));
  assert.equal(mandateByKey['src:mandate:r31-shadow:book4-r31-comb-p2'].desiredState, 'active');
  assert.equal(mandateByKey['src:mandate:r31-shadow:book5-r31-comb-p6'].desiredState, 'active');
  assert.equal(mandateByKey['src:mandate:r31-shadow:book5-r31-comb-p6'].syncDriftStatus, 'in_sync');
  assert.equal(
    mandateByKey['src:mandate:r31-shadow:book5-r31-comb-p6'].observedDigest,
    mandateByKey['src:mandate:r31-shadow:book5-r31-comb-p6'].configDigest,
  );
  assert.deepEqual(mandateByKey['src:mandate:r31-shadow:book5-r31-comb-p6'].targetMarketRefs, [
    'src:market:mkt:bybit:perp:BTCUSDT',
    'src:market:mkt:bybit:perpetual:WIFUSDT',
  ]);
  assert.equal(built.receiptId, 'src:receipt:r31-shadow:2026-12-17T09');
  assert.equal(
    mandateByKey['src:mandate:r31-shadow:book5-r31-comb-p6'].lastTelemetryRef,
    'src:telemetry:r31-shadow:book5-r31-comb-p6:2026-12-17T09',
  );
  assert.deepEqual(mandateByKey['src:mandate:r31-shadow:book5-r31-comb-p6'].netBpsSeriesRef, {
    sync: 'mandate-net-bps',
    seriesId: 'src:mandate:r31-shadow:book5-r31-comb-p6',
    valueKind: 'numeric',
    unit: 'bps',
  });
  const p6Portfolio = bySource.PortfolioSource.find((p) => p.key === 'src:portfolio:r31-regime-shadow:book5-r31-comb-p6');
  assert.deepEqual(p6Portfolio.properties.equitySeriesRef, {
    sync: 'portfolio-equity-usd',
    seriesId: 'src:portfolio:r31-regime-shadow:book5-r31-comb-p6',
    valueKind: 'numeric',
    unit: 'base_asset',
  });
  assert.equal(built.timeSeriesPoints.length, 12);
  // Bounded UTC hourly-bucket IDs stay stable across different statusSha256 digests within the same hour
  const sameHourBuilt = buildR31ShadowV3Batches(makeRemote({ r31Shadow: { statusSha256: 'c'.repeat(64) } }), nowMs + 60_000);
  assert.equal(sameHourBuilt.receiptId, built.receiptId);
  assert.equal(
    Object.fromEntries(sameHourBuilt.orderedBatches).ExecutionTelemetrySource[0].key,
    bySource.ExecutionTelemetrySource[0].key,
  );
  const retiredMandate = mandateByKey['src:mandate:r31-shadow:book4-r31-120bp-p1'];
  assert.equal(retiredMandate.state, 'Retired');
  assert.equal(retiredMandate.desiredState, 'retired');
  assert.equal(retiredMandate.observedState, 'retired');
  assert.equal(retiredMandate.syncDriftStatus, 'in_sync');
  assert.equal(retiredMandate.allocatedCapital.amount, '0');
  const retiredPortfolio = bySource.PortfolioSource.find((p) => p.key === 'src:portfolio:r31-regime-shadow:book4-r31-120bp-p1');
  assert.equal(retiredPortfolio.properties.status, 'closed');
  const retiredAccount = bySource.MarginAccountSource.find((a) => a.key === 'src:account:bybit:r31-regime-shadow:book4-r31-120bp-p1');
  assert.equal(retiredAccount.properties.status, 'closed');

  // Per-book telemetry windowFrom honors each book's inception timestamp rather than daemon's legacy start
  const telByMandate = Object.fromEntries(bySource.ExecutionTelemetrySource.map((t) => [t.properties.mandateRef, t.properties]));
  assert.equal(telByMandate['src:mandate:r31-shadow:book0-ctrl-sb-200bp-1x'].windowFrom, '2026-12-17T09:30:00.000Z');
  assert.equal(telByMandate['src:mandate:r31-shadow:book4-r31-comb-p2'].windowFrom, '2026-12-17T09:45:00.000Z');
  assert.equal(telByMandate['src:mandate:r31-shadow:book5-r31-comb-p6'].windowFrom, '2026-12-17T09:45:00.000Z');
  assert.equal(telByMandate['src:mandate:r31-shadow:book4-r31-120bp-p1'], undefined);
  // Selectivity monotonicity holds even after restart when in-memory quote counters reset to 0
  const b0Tel = bySource.ExecutionTelemetrySource[0].properties.selectivity;
  assert.ok(b0Tel.evaluatedArmedSignals >= b0Tel.submittedOrders && b0Tel.submittedOrders >= b0Tel.filledOrders);
  assert.equal(b0Tel.filledOrders, 3);

  // Halted book must project as suspended mandate while healthy sibling books stay active
  const haltedRemote = makeRemote();
  haltedRemote.r31Shadow.status.books.book0_ctrl_sb_200bp_1x.halted_reason = 'DAILY_KILL_-5.20pct';
  const haltedBuilt = buildR31ShadowV3Batches(haltedRemote, nowMs);
  const haltedMandates = Object.fromEntries(haltedBuilt.orderedBatches).TradingMandateSource;
  assert.equal(haltedMandates.find((m) => m.key.includes('book0-ctrl')).properties.observedState, 'suspended');
  assert.equal(haltedMandates.find((m) => m.key.includes('book3-r31')).properties.observedState, 'active');

  // Fail-closed rejections
  assert.throws(() => buildR31ShadowV3Batches(makeRemote({ status: { mode: 'LIVE_SMALL' } }), nowMs), /Refusing non-shadow/);
  assert.throws(() => buildR31ShadowV3Batches(makeRemote({ status: { model_sha256: '0'.repeat(64) } }), nowMs), /Unexpected Strategy B v2 model digest/);
  assert.throws(() => buildR31ShadowV3Batches(makeRemote({ r31Shadow: { modelSha256: '0'.repeat(64) } }), nowMs), /Live model digest drift/);
  assert.throws(() => buildR31ShadowV3Batches(makeRemote({ status: { updated_at: '2026-12-17T08:00:00Z' } }), nowMs), /heartbeat stale/);
  assert.throws(() => buildR31ShadowV3Batches(makeRemote({ top: { host: 'other-host' } }), nowMs), /Unexpected remote host/);

  // Local GCP isolated-host reader preserves exact SHA-256 & fail-closed checks
  const tmpDir = mkdtempSync(join(tmpdir(), 'r31-local-test-'));
  try {
    const modelBytes = Buffer.from('{"frozen":"strategy_b_v2_test","symbols":["BTCUSDT","STRKUSDT"]}');
    const modelSha = createHash('sha256').update(modelBytes).digest('hex');
    const runnerPath = join(tmpDir, 'r31_regime_sizing_shadow_runner.py');
    const modelPath = join(tmpDir, 'strategy_b_gbdt_v2.json');
    writeFileSync(runnerPath, '# shadow runner\n');
    writeFileSync(modelPath, modelBytes);
    const localRemote = makeRemote({
      top: { host: 'monday-control-plane-gcp' },
      status: { model_sha256: modelSha },
    });
    writeFileSync(join(tmpDir, 'status.json'), JSON.stringify(localRemote.r31Shadow.status));
    writeFileSync(
      join(tmpDir, 'trades.jsonl'),
      `${JSON.stringify({ event: 'close', sym: 'STRKUSDT', book: 'book5_r31_comb_p6_depth_route' })}\n{"event":"open","truncated":\n`,
    );
    const pulled = pullLocalR31Shadow({
      stateDir: tmpDir,
      runnerPath,
      modelPath,
      host: 'monday-control-plane-gcp',
    });
    assert.equal(pulled.host, 'monday-control-plane-gcp');
    assert.equal(pulled.r31Shadow.modelSha256, modelSha);
    assert.deepEqual(pulled.r31Shadow.symbols, ['BTCUSDT', 'STRKUSDT']);
    assert.equal(pulled.r31Shadow.trades.length, 1);
    assert.equal(pulled.r31Shadow.malformedTradeLines, 1);
    const builtLocal = buildR31ShadowV3Batches(pulled, nowMs, { expectedModelSha256: modelSha });
    assert.equal(builtLocal.programId, 'src:program:r31-regime-sizing-shadow-ab');
    assert.equal(builtLocal.closedTradeCount, 1);
    const localBySource = Object.fromEntries(builtLocal.orderedBatches);
    assert.equal(localBySource.TradingMandateSource.length, 7);
    assert.equal(localBySource.ExecutionReceiptSource[0].properties.providerRef, 'gcp-tyo-control-plane');
    assert.equal(localBySource.ExecutionReceiptSource[0].properties.computeEndpointResourceId, 'gcp-tyo-control-plane');
    assert.equal(localBySource.ExecutionReceiptSource[0].properties.verifiedSource, 'gcp-tokyo:monday-r31-regime-shadow');
    assert.equal(localBySource.ExecutionReceiptSource[0].properties.externalId, 'monday-r31-regime-shadow.service');
    assert.equal(localBySource.MarginAccountSource[0].properties.nativeSource, 'gcp-tokyo:monday-r31-regime-shadow');
    assert.equal(localBySource.BalanceSource[0].properties.nativeSource, 'gcp-tokyo:monday-r31-regime-shadow');
    assert.equal(localBySource.TradingMandateSource[0].properties.computeEndpointResourceId, 'gcp-tyo-control-plane');
    assert.equal(localBySource.ExecutionTelemetrySource[0].properties.sourceSystem, 'gcp-tokyo:monday-r31-regime-shadow');
  } finally {
    rmSync(tmpDir, { recursive: true, force: true });
  }
});
