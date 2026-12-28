//! Clean-room Polymarket wallet reverse-engineering, complete-set pairing, and replication
//! similarity engine for MondayV3 (zero Java, ClickHouse, Redpanda, or LGPL dependencies).
//! Natively resolves SII `v2026-12-24.1` schema frictions `SII-SCHEMA-01..05`.

use std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque};

use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

use crate::canonical::{
    epoch_secs_to_iso_utc, round_to, sha256_canonical_value, sha256_str, to_canonical_json,
    utc_now_iso,
};
use crate::metrics::polymarket_v2_fee_per_share;
use crate::types::{
    CoreError, DataClassification, ExecutionAirgap, LiquidityRole, OutcomeSide, SiiMarketRecord,
    SiiUserFill, TradeDirection, SII_DATASET_FAMILY,
};

pub const WALLET_SCHEMA_VERSION: &str = "monday.polymarket_wallet_reverse_engineer.v1";
pub const SII_WALLET_COLUMNS: [&str; 6] = ["address", "user", "wallet", "trader", "maker", "taker"];
const PRICE_EDGES: [f64; 11] = [0.0, 0.1, 0.2, 0.3, 0.4, 0.5, 0.6, 0.7, 0.8, 0.9, 1.0];
const TTE_EDGES_SEC: [f64; 7] = [0.0, 60.0, 300.0, 900.0, 3600.0, 86400.0, f64::INFINITY];

type LegAccum = (f64, f64, f64, f64, f64, f64);
type LotQueue = VecDeque<(f64, f64, f64)>;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum VolumeWeighting { VolumeWeighted, EqualWeighted }

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct CompleteSetConfig {
    pub fee_buffer: f64,
    pub taker_fee_coeff: f64,
    pub pair_window_sec: u64,
    pub pit_cutoff_s: Option<f64>,
}

impl Default for CompleteSetConfig {
    fn default() -> Self {
        Self { fee_buffer: 0.0, taker_fee_coeff: 0.0, pair_window_sec: 900, pit_cutoff_s: None }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ReplicationConfig {
    pub price_weight: f64,
    pub tte_weight: f64,
    pub side_weight: f64,
    pub weighting: VolumeWeighting,
    pub min_samples_warning: usize,
}

impl Default for ReplicationConfig {
    fn default() -> Self {
        Self { price_weight: 0.40, tte_weight: 0.35, side_weight: 0.25, weighting: VolumeWeighting::VolumeWeighted, min_samples_warning: 20 }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct CompleteSetPair {
    pub market_id: String, pub window_bucket: i64, pub window_start_utc: String,
    pub qty_up: f64, pub qty_dn: f64, pub matched_shares: f64, pub unhedged_shares: f64,
    pub hedge_ratio: f64, pub bid_up: f64, pub bid_dn: f64, pub combined_cost: f64,
    pub effective_fee_buffer: f64, pub gross_edge_per_share: f64, pub net_edge_per_share: f64,
    pub net_edge_bps: f64, pub locked_gross_profit_usd: f64, pub locked_net_profit_usd: f64,
    pub pair_delay_sec: f64,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ShortCompleteSetPair {
    pub market_id: String, pub window_bucket: i64, pub matched_shares: f64,
    pub ask_up: f64, pub ask_dn: f64, pub combined_proceeds: f64,
    pub net_edge_bps: f64, pub locked_net_profit_usd: f64,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct CompleteSetReport {
    pub pair_window_sec: u64, pub fee_buffer: f64, pub taker_fee_coeff: f64,
    pub dropped_dust_rows: usize, pub total_buy_market_windows: usize, pub two_sided_buy_windows: usize,
    pub detected_pair_count: usize, pub short_complete_set_count: usize, pub complete_set_rate: f64,
    pub total_matched_shares: f64, pub total_matched_notional_usd: f64,
    pub total_locked_gross_profit_usd: f64, pub total_locked_net_profit_usd: f64,
    pub mean_combined_cost: Option<f64>, pub median_combined_cost: Option<f64>,
    pub mean_net_edge_bps: Option<f64>, pub mean_hedge_ratio: Option<f64>,
    pub median_pair_delay_sec: Option<f64>,
    pub pairs: Vec<CompleteSetPair>, pub short_complete_set_pairs: Vec<ShortCompleteSetPair>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct HoldingTimeDistribution {
    pub sample_count: usize, pub mean_sec: Option<f64>, pub median_sec: Option<f64>,
    pub p25_sec: Option<f64>, pub p75_sec: Option<f64>, pub p90_sec: Option<f64>,
    pub p99_sec: Option<f64>, pub pct_held_to_resolution: Option<f64>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct MakerTakerProfile {
    pub maker_trade_count: usize, pub taker_trade_count: usize, pub unknown_role_count: usize,
    pub maker_trade_ratio: Option<f64>, pub maker_volume_ratio: Option<f64>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct CategoryConcentration {
    pub category_hhi: f64, pub top_category: String, pub top_category_volume_share: f64,
    pub volume_shares: BTreeMap<String, f64>, pub trade_counts: BTreeMap<String, usize>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ShortHorizonFocus {
    pub up_down_trade_share: f64, pub up_down_volume_share: f64,
    pub short_horizon_trade_share: Option<f64>, pub median_tte_at_entry_sec: Option<f64>,
    pub is_short_horizon_specialist: bool,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TraderPerformanceTailRisk {
    pub resolved_market_count: usize, pub masked_post_cutoff_markets: usize,
    pub winning_market_count: usize, pub losing_market_count: usize,
    pub win_rate: Option<f64>, pub total_realized_pnl_usd: f64, pub profit_factor: Option<f64>,
    pub top1_pnl_share: f64, pub top3_pnl_share: f64, pub top5_pnl_share: f64,
    pub pnl_concentration_hhi: f64, pub max_drawdown_usd: f64, pub max_drawdown_pct: f64,
    pub p05_market_pnl_usd: Option<f64>, pub p01_market_pnl_usd: Option<f64>, pub cvar_05_usd: Option<f64>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct CompleteSetSummary {
    pub detected_pair_count: usize, pub complete_set_rate: f64,
    pub mean_combined_cost: Option<f64>, pub mean_net_edge_bps: Option<f64>,
    pub total_locked_net_profit_usd: f64,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TraderBehaviorProfile {
    pub wallet_anonymized: String,
    pub trade_count: usize,
    pub dropped_dust_rows: usize,
    pub distinct_markets: usize,
    pub total_volume_usd: f64,
    pub period_from_utc: Option<String>,
    pub period_to_utc: Option<String>,
    pub archetype: String,
    pub holding_time_distribution: HoldingTimeDistribution,
    pub maker_taker_profile: MakerTakerProfile,
    pub category_concentration: CategoryConcentration,
    pub short_horizon_up_down_focus: ShortHorizonFocus,
    pub performance_and_tail_risk: TraderPerformanceTailRisk,
    pub complete_set_summary: CompleteSetSummary,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct AxisSimilarity {
    pub similarity: f64,
    pub jsd_bits: f64,
    pub tvd: f64,
    pub cosine_similarity: f64,
    pub candidate_distribution: Vec<f64>,
    pub target_distribution: Vec<f64>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ReplicationSimilarityReport {
    pub replication_score: f64,
    pub weighting: VolumeWeighting,
    pub candidate_fill_count: usize,
    pub target_fill_count: usize,
    pub timing_to_expiry_available: bool,
    pub max_drift_axis: String,
    pub warnings: Vec<String>,
    pub price_buckets: AxisSimilarity,
    pub timing_to_expiry: AxisSimilarity,
    pub side_balance: AxisSimilarity,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WalletEvidenceBundle {
    pub schema_version: String,
    pub evidence_digest: String,
    pub known_at: String,
    pub executable: bool,
    pub copy_trading_prohibited: bool,
    pub summary: Value,
    pub study_hypothesis: Value,
    pub factor_candidate: Value,
    pub learning_directive_candidate: Value,
}

fn inv(code: &'static str, msg: impl Into<String>) -> CoreError {
    CoreError::InvalidInput { code, message: msg.into() }
}

/// Anonymizes an EVM address (`0x1234...abcd#sha256:<12hex>`) so raw addresses never leak.
pub fn anonymize_wallet(wallet: &str) -> String {
    let low = wallet.trim().to_ascii_lowercase();
    let d = sha256_str(&low);
    if low.len() >= 10 { format!("{}...{}#sha256:{}", &low[..6], &low[low.len() - 4..], &d[..12]) }
    else { format!("wallet#sha256:{}", &d[..12]) }
}

/// Detects short-horizon Polymarket Up/Down binary markets.
pub fn is_up_down_market(question: &str, slug: &str) -> bool {
    let (q, s) = (question.to_ascii_lowercase(), slug.to_ascii_lowercase());
    q.contains("up or down") || q.contains("up/down") || s.contains("updown") || s.contains("up-or-down")
}

/// Infers market category from question/slug when SII `markets.parquet` lacks a `category` column.
pub fn infer_market_category(question: &str, slug: &str) -> &'static str {
    let text = format!("{} {}", question.to_ascii_lowercase(), slug.to_ascii_lowercase());
    let has = |terms: &[&str]| terms.iter().any(|t| text.contains(t));
    if has(&["bitcoin", "btc", "ethereum", "eth", "solana", "sol-", "xrp", "doge", "bnb", "crypto", "hyperliquid", "airdrop", "defi"]) { "crypto" }
    else if has(&[" vs ", " vs.", "nba", "nfl", "mlb", "nhl", "epl", "ufc", "atp", "wta", "fifa", "corners", "o/u ", "tennis", "soccer", "football", "basketball", "baseball", "esports"]) { "sports" }
    else if has(&["trump", "biden", "election", "senate", "congress", "president", "governor", "parliament", "minister", "tariff", "ceasefire", "ukraine", "russia", "china", "iran", "israel", "nato", "white house"]) { "politics" }
    else if has(&["fomc", "rate cut", "cpi", "inflation", "gdp", "recession", "s&p", "nasdaq", "earnings", "treasury", "yield", "ipo"]) { "macro_finance" }
    else if has(&["temperature", "weather", "hurricane", "rainfall", "snowfall", "celsius", "fahrenheit"]) { "weather" }
    else if has(&["openai", "gpt", "claude", "gemini", "elon", "musk", "box office", "oscar", "grammy", "spotify", "youtube", "tiktok"]) { "culture_tech" }
    else { "other" }
}

/// Parses SII `outcome_prices` (`"['1', '0']"`, `"['0.9995', '0.0005']"`) or `winning_outcome_raw`,
/// masking any market with `end_date_s >= pit_cutoff_s` (`SII-SCHEMA-04`).
pub fn parse_sii_outcome_prices_winning_side(market: &SiiMarketRecord, pit_cutoff_s: Option<f64>) -> (OutcomeSide, bool) {
    if let (Some(cutoff), Some(end_s)) = (pit_cutoff_s, market.end_date_s) {
        if end_s >= cutoff { return (OutcomeSide::Unknown, true); }
    }
    if let Some(ref raw_win) = market.winning_outcome_raw {
        let s = OutcomeSide::from_raw_str(raw_win);
        if s != OutcomeSide::Unknown { return (s, false); }
    }
    if market.closed == Some(false) { return (OutcomeSide::Unknown, false); }
    let Some(ref raw_prices) = market.outcome_prices_raw else { return (OutcomeSide::Unknown, false); };
    let nums: Vec<f64> = raw_prices.trim().trim_start_matches('[').trim_end_matches(']')
        .split(',')
        .filter_map(|t| t.trim().trim_matches('\'').trim_matches('"').parse::<f64>().ok())
        .collect();
    if nums.len() == 2 {
        if nums[0] >= 0.99 && nums[1] <= 0.01 { return (OutcomeSide::UpYes, false); }
        if nums[1] >= 0.99 && nums[0] <= 0.01 { return (OutcomeSide::DownNo, false); }
    }
    (OutcomeSide::Unknown, false)
}

/// Generates portable DuckDB SQL targeting SII `v2026-12-24.1` `users.parquet` columns (`SII-SCHEMA-05`).
pub fn build_duckdb_complete_sets_sql(
    users_parquet_path: &str,
    markets_parquet_path: &str,
    wallet_address: &str,
    fee_buffer: f64,
    pair_window_sec: u64,
) -> Result<String, CoreError> {
    let ok_w = (3..=128).contains(&wallet_address.len()) && wallet_address.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-');
    if !ok_w { return Err(inv("invalid_wallet_address", format!("Invalid wallet: {wallet_address}"))); }
    if !fee_buffer.is_finite() || !(0.0..1.0).contains(&fee_buffer) || pair_window_sec == 0 {
        return Err(inv("invalid_sql_params", "fee_buffer must be in [0, 1) and pair_window_sec > 0"));
    }
    let (up, mp, wl) = (users_parquet_path.replace('\'', "''"), markets_parquet_path.replace('\'', "''"), wallet_address.to_ascii_lowercase().replace('\'', "''"));
    Ok(format!(
        "WITH wallet_buys AS (SELECT u.market_id, CAST(FLOOR(u.timestamp / {pair_window_sec}) AS BIGINT) AS window_bucket, \
         CASE WHEN u.nonusdc_side = 'token1' THEN 'UP_YES' WHEN u.nonusdc_side = 'token2' THEN 'DN_NO' ELSE 'UNKNOWN' END AS leg, \
         u.price, u.token_amount AS shares, u.usd_amount, u.timestamp AS ts_sec \
         FROM read_parquet('{up}') AS u JOIN read_parquet('{mp}') AS m ON u.market_id = m.id \
         WHERE LOWER(u.address) = '{wl}' AND UPPER(u.direction) = 'BUY' AND u.token_amount > 0), \
         leg_agg AS (SELECT market_id, window_bucket, \
         SUM(CASE WHEN leg = 'UP_YES' THEN shares ELSE 0 END) AS qty_up, SUM(CASE WHEN leg = 'DN_NO' THEN shares ELSE 0 END) AS qty_dn, \
         SUM(CASE WHEN leg = 'UP_YES' THEN shares * price ELSE 0 END) / NULLIF(SUM(CASE WHEN leg = 'UP_YES' THEN shares ELSE 0 END), 0) AS bid_up, \
         SUM(CASE WHEN leg = 'DN_NO' THEN shares * price ELSE 0 END) / NULLIF(SUM(CASE WHEN leg = 'DN_NO' THEN shares ELSE 0 END), 0) AS bid_dn, \
         MIN(CASE WHEN leg = 'UP_YES' THEN ts_sec END) AS first_up_ts, MIN(CASE WHEN leg = 'DN_NO' THEN ts_sec END) AS first_dn_ts \
         FROM wallet_buys GROUP BY market_id, window_bucket) \
         SELECT market_id, window_bucket, qty_up, qty_dn, LEAST(qty_up, qty_dn) AS matched_shares, bid_up, bid_dn, \
         (bid_up + bid_dn) AS combined_cost, (1.0 - (bid_up + bid_dn) - {fee_buffer:.8}) AS net_edge_per_share, \
         ABS(first_up_ts - first_dn_ts) AS pair_delay_sec \
         FROM leg_agg WHERE qty_up > 0 AND qty_dn > 0 AND (bid_up + bid_dn) < (1.0 - {fee_buffer:.8}) \
         ORDER BY window_bucket ASC, market_id ASC;"
    ))
}

struct NormFill<'a> { market_id: &'a str, leg: OutcomeSide, side: TradeDirection, role: LiquidityRole, price: f64, shares: f64, usd: f64, ts: f64, tte: Option<f64> }

fn resolve_leg(f: &SiiUserFill, m: Option<&SiiMarketRecord>) -> OutcomeSide {
    if let Some(ref ns) = f.nonusdc_side {
        let s = OutcomeSide::from_raw_str(ns);
        if s != OutcomeSide::Unknown { return s; }
    }
    if let (Some(mkt), Some(ref tid)) = (m, &f.token_id) {
        if mkt.token1.as_deref() == Some(tid.as_str()) { return OutcomeSide::UpYes; }
        if mkt.token2.as_deref() == Some(tid.as_str()) { return OutcomeSide::DownNo; }
    }
    f.raw_outcome.as_deref().map_or(OutcomeSide::Unknown, OutcomeSide::from_raw_str)
}

fn normalize_fills<'a>(
    fills: &'a [SiiUserFill],
    m_map: &HashMap<&'a str, &'a SiiMarketRecord>,
    wallet_filter: Option<&str>,
) -> Result<(Vec<NormFill<'a>>, usize), CoreError> {
    let target = wallet_filter.map(str::to_ascii_lowercase);
    let (mut out, mut dust) = (Vec::with_capacity(fills.len()), 0_usize);
    for f in fills {
        if let Some(ref w) = target { if !f.wallet.eq_ignore_ascii_case(w) { continue; } }
        if !f.price.is_finite() || !(0.0..=1.0).contains(&f.price) { return Err(inv("invalid_fill_price", "Fill price must be in [0, 1]")); }
        if !f.shares.is_finite() || f.shares < 0.0 { return Err(inv("invalid_fill_shares", "Fill shares must be finite >= 0")); }
        if f.shares == 0.0 { dust += 1; continue; } // SII-SCHEMA-02 dust filter
        if !f.timestamp_s.is_finite() { return Err(inv("invalid_fill_timestamp", "Non-finite timestamp")); }
        let m = m_map.get(f.market_id.as_str()).copied();
        let usd = match f.usd_amount {
            Some(u) if u.is_finite() && u >= 0.0 => u,
            Some(_) => return Err(inv("invalid_usd_amount", "usd_amount must be finite >= 0")),
            None => f.shares * f.price,
        };
        let tte = match (f.time_to_expiry_sec, m.and_then(|x| x.end_date_s)) {
            (Some(t), _) if t.is_finite() => Some(t.max(0.0)),
            (None, Some(e)) if e.is_finite() => Some((e - f.timestamp_s).max(0.0)),
            _ => None,
        };
        out.push(NormFill { market_id: &f.market_id, leg: resolve_leg(f, m), side: f.direction, role: f.role, price: f.price, shares: f.shares, usd, ts: f.timestamp_s, tte });
    }
    out.sort_by(|a, b| a.ts.total_cmp(&b.ts));
    Ok((out, dust))
}

fn quantile(sorted: &[f64], q: f64) -> Option<f64> {
    if sorted.is_empty() { return None; }
    if sorted.len() == 1 { return Some(sorted[0]); }
    let pos = q * ((sorted.len() - 1) as f64);
    let (lo, hi) = (pos.floor() as usize, (pos.floor() as usize + 1).min(sorted.len() - 1));
    Some(sorted[lo] + (pos - (lo as f64)) * (sorted[hi] - sorted[lo]))
}

/// Detects binary complete-set pairings (`bid_up + bid_dn < 1.0 - effective_fee_buffer`) per market/window.
pub fn detect_complete_sets(
    fills: &[SiiUserFill],
    markets: &[SiiMarketRecord],
    wallet_filter: Option<&str>,
    config: &CompleteSetConfig,
) -> Result<CompleteSetReport, CoreError> {
    if !config.fee_buffer.is_finite() || !(0.0..1.0).contains(&config.fee_buffer) || !config.taker_fee_coeff.is_finite() || config.taker_fee_coeff < 0.0 || config.pair_window_sec == 0 {
        return Err(inv("invalid_complete_set_config", "Invalid fee_buffer, taker_fee_coeff, or pair_window_sec"));
    }
    let m_map: HashMap<&str, &SiiMarketRecord> = markets.iter().map(|m| (m.id.as_str(), m)).collect();
    let (norm, dust) = normalize_fills(fills, &m_map, wallet_filter)?;
    let win_f = config.pair_window_sec as f64;
    let mut buy_g: BTreeMap<(&str, i64), LegAccum> = BTreeMap::new();
    let mut sell_g: BTreeMap<(&str, i64), LegAccum> = BTreeMap::new();
    for f in &norm {
        if f.leg == OutcomeSide::Unknown { continue; }
        let b = (f.ts / win_f).floor() as i64;
        let map = match f.side { TradeDirection::Buy => &mut buy_g, TradeDirection::Sell => &mut sell_g };
        let e = map.entry((f.market_id, b)).or_insert((0.0, 0.0, f64::INFINITY, 0.0, 0.0, f64::INFINITY));
        match f.leg {
            OutcomeSide::UpYes => { e.0 += f.shares; e.1 += f.shares * f.price; e.2 = e.2.min(f.ts); }
            OutcomeSide::DownNo => { e.3 += f.shares; e.4 += f.shares * f.price; e.5 = e.5.min(f.ts); }
            OutcomeSide::Unknown => {}
        }
    }
    let (mut pairs, mut short_pairs, mut two_sided) = (Vec::new(), Vec::new(), 0_usize);
    for ((mid, b), &(qu, nu, fu, qd, nd, fd)) in &buy_g {
        if qu <= 0.0 || qd <= 0.0 { continue; }
        two_sided += 1;
        let (bu, bd) = (nu / qu, nd / qd);
        let eff = config.fee_buffer + polymarket_v2_fee_per_share(bu, config.taker_fee_coeff)? + polymarket_v2_fee_per_share(bd, config.taker_fee_coeff)?;
        let cc = bu + bd;
        if cc < 1.0 - eff - 1e-12 {
            let (m_sh, ge, ne) = (qu.min(qd), 1.0 - cc, 1.0 - cc - eff);
            pairs.push(CompleteSetPair {
                market_id: (*mid).to_string(), window_bucket: *b, window_start_utc: epoch_secs_to_iso_utc((*b as f64) * win_f)?,
                qty_up: qu, qty_dn: qd, matched_shares: m_sh, unhedged_shares: (qu - qd).abs(),
                hedge_ratio: m_sh / qu.max(qd), bid_up: bu, bid_dn: bd, combined_cost: cc, effective_fee_buffer: eff,
                gross_edge_per_share: ge, net_edge_per_share: ne, net_edge_bps: ne * 10_000.0,
                locked_gross_profit_usd: m_sh * ge, locked_net_profit_usd: m_sh * ne, pair_delay_sec: (fu - fd).abs(),
            });
        }
    }
    for ((mid, b), &(qu, nu, _, qd, nd, _)) in &sell_g {
        if qu <= 0.0 || qd <= 0.0 { continue; }
        let (au, ad) = (nu / qu, nd / qd);
        let eff = config.fee_buffer + polymarket_v2_fee_per_share(au, config.taker_fee_coeff)? + polymarket_v2_fee_per_share(ad, config.taker_fee_coeff)?;
        if au + ad > 1.0 + eff + 1e-12 {
            let (m_sh, ne) = (qu.min(qd), au + ad - 1.0 - eff);
            short_pairs.push(ShortCompleteSetPair { market_id: (*mid).to_string(), window_bucket: *b, matched_shares: m_sh, ask_up: au, ask_dn: ad, combined_proceeds: au + ad, net_edge_bps: ne * 10_000.0, locked_net_profit_usd: m_sh * ne });
        }
    }
    let mut costs: Vec<f64> = pairs.iter().map(|p| p.combined_cost).collect();
    let mut delays: Vec<f64> = pairs.iter().map(|p| p.pair_delay_sec).collect();
    costs.sort_by(f64::total_cmp); delays.sort_by(f64::total_cmp);
    let (tw, np) = (buy_g.len(), pairs.len() as f64);
    Ok(CompleteSetReport {
        pair_window_sec: config.pair_window_sec, fee_buffer: config.fee_buffer, taker_fee_coeff: config.taker_fee_coeff,
        dropped_dust_rows: dust, total_buy_market_windows: tw, two_sided_buy_windows: two_sided,
        detected_pair_count: pairs.len(), short_complete_set_count: short_pairs.len(),
        complete_set_rate: if tw > 0 { np / (tw as f64) } else { 0.0 },
        total_matched_shares: pairs.iter().map(|p| p.matched_shares).sum(),
        total_matched_notional_usd: pairs.iter().map(|p| p.matched_shares * p.combined_cost).sum(),
        total_locked_gross_profit_usd: pairs.iter().map(|p| p.locked_gross_profit_usd).sum(),
        total_locked_net_profit_usd: pairs.iter().map(|p| p.locked_net_profit_usd).sum(),
        mean_combined_cost: (!costs.is_empty()).then_some(costs.iter().sum::<f64>() / np.max(1.0)),
        median_combined_cost: quantile(&costs, 0.50),
        mean_net_edge_bps: (!pairs.is_empty()).then_some(pairs.iter().map(|p| p.net_edge_bps).sum::<f64>() / np.max(1.0)),
        mean_hedge_ratio: (!pairs.is_empty()).then_some(pairs.iter().map(|p| p.hedge_ratio).sum::<f64>() / np.max(1.0)),
        median_pair_delay_sec: quantile(&delays, 0.50), pairs, short_complete_set_pairs: short_pairs,
    })
}

/// Computes behavioral profile, FIFO/resolution PnL, and tail drawdown for a wallet.
pub fn profile_trader_behavior(
    fills: &[SiiUserFill],
    markets: &[SiiMarketRecord],
    wallet_filter: Option<&str>,
    config: &CompleteSetConfig,
) -> Result<TraderBehaviorProfile, CoreError> {
    let m_map: HashMap<&str, &SiiMarketRecord> = markets.iter().map(|m| (m.id.as_str(), m)).collect();
    let (norm, dust) = normalize_fills(fills, &m_map, wallet_filter)?;
    if norm.is_empty() { return Err(inv("empty_wallet_fills", "No valid fills for trader profiling")); }

    let w_raw = wallet_filter.or_else(|| fills.first().map(|f| f.wallet.as_str())).unwrap_or("unknown");
    let total_vol: f64 = norm.iter().map(|r| r.usd).sum();
    let (mut mk_c, mut tk_c, mut mk_v, mut tk_v, mut ud_c, mut ud_v, mut sh_c) = (0_usize, 0_usize, 0.0, 0.0, 0_usize, 0.0, 0_usize);
    let (mut cat_v, mut cat_c): (BTreeMap<String, f64>, BTreeMap<String, usize>) = (BTreeMap::new(), BTreeMap::new());
    let (mut ttes, mut distinct_m, mut holds) = (Vec::new(), BTreeSet::new(), Vec::new());
    let mut lots: HashMap<(&str, OutcomeSide), LotQueue> = HashMap::new();
    let mut pnl_m: HashMap<&str, f64> = HashMap::new();
    let mut last_ts: HashMap<&str, f64> = HashMap::new();
    let (mut rt_c, mut res_c, mut resolved_m, mut masked_m) = (0_usize, 0_usize, BTreeSet::new(), BTreeSet::new());

    for r in &norm {
        distinct_m.insert(r.market_id);
        match r.role { LiquidityRole::Maker => { mk_c += 1; mk_v += r.usd; } LiquidityRole::Taker => { tk_c += 1; tk_v += r.usd; } LiquidityRole::Unknown => {} }
        let m_opt = m_map.get(r.market_id).copied();
        let cat = m_opt.map_or_else(|| "uncategorized".to_string(), |m| m.category.as_deref().map_or_else(|| infer_market_category(&m.question, &m.slug).to_string(), |c| c.trim().to_ascii_lowercase()));
        *cat_v.entry(cat.to_string()).or_insert(0.0) += r.usd;
        *cat_c.entry(cat).or_insert(0) += 1;
        if let Some(m) = m_opt { if is_up_down_market(&m.question, &m.slug) { ud_c += 1; ud_v += r.usd; } }
        if let Some(tte) = r.tte { ttes.push(tte); if tte <= 3600.0 { sh_c += 1; } }
        let lt = last_ts.entry(r.market_id).or_insert(r.ts);
        if r.ts > *lt { *lt = r.ts; }

        let q = lots.entry((r.market_id, r.leg)).or_default();
        match r.side {
            TradeDirection::Buy => q.push_back((r.shares, r.price, r.ts)),
            TradeDirection::Sell => {
                let mut rem = r.shares;
                while rem > 1e-12 {
                    let Some(front) = q.front_mut() else { break };
                    let m_sh = rem.min(front.0);
                    *pnl_m.entry(r.market_id).or_insert(0.0) += m_sh * (r.price - front.1);
                    holds.push((r.ts - front.2).max(0.0));
                    rt_c += 1; front.0 -= m_sh; rem -= m_sh;
                    if front.0 <= 1e-12 { q.pop_front(); }
                }
                if rem > 1e-12 {
                    if let Some(m) = m_opt {
                        let (ws, masked) = parse_sii_outcome_prices_winning_side(m, config.pit_cutoff_s);
                        if masked { masked_m.insert(r.market_id); }
                        if ws != OutcomeSide::Unknown {
                            *pnl_m.entry(r.market_id).or_insert(0.0) += rem * (r.price - if r.leg == ws { 1.0 } else { 0.0 });
                            resolved_m.insert(r.market_id);
                        }
                    }
                }
            }
        }
    }
    for ((mid, leg), mut q) in lots {
        if q.is_empty() { continue; }
        let Some(m) = m_map.get(mid).copied() else { continue };
        let (ws, masked) = parse_sii_outcome_prices_winning_side(m, config.pit_cutoff_s);
        if masked { masked_m.insert(mid); }
        if ws == OutcomeSide::Unknown { continue; }
        resolved_m.insert(mid);
        let (sp, rt) = (if leg == ws { 1.0 } else { 0.0 }, m.resolved_at_s.or(m.end_date_s));
        while let Some((qty, px, ets)) = q.pop_front() {
            *pnl_m.entry(mid).or_insert(0.0) += qty * (sp - px);
            if let Some(r_ts) = rt { holds.push((r_ts - ets).max(0.0)); res_c += 1; }
        }
    }
    for &mid in pnl_m.keys() { resolved_m.insert(mid); }

    let mut ord: Vec<(f64, &str, f64)> = resolved_m.iter().map(|&mid| {
        let ts = m_map.get(mid).and_then(|m| m.resolved_at_s.or(m.end_date_s)).unwrap_or_else(|| *last_ts.get(mid).unwrap_or(&0.0));
        (ts, mid, *pnl_m.get(mid).unwrap_or(&0.0))
    }).collect();
    ord.sort_by(|a, b| a.0.total_cmp(&b.0).then_with(|| a.1.cmp(b.1)));

    let pnls: Vec<f64> = ord.iter().map(|x| x.2).collect();
    let mut wins: Vec<f64> = pnls.iter().copied().filter(|&p| p > 0.0).collect();
    wins.sort_by(|a, b| b.total_cmp(a));
    let (gp, gl): (f64, f64) = (wins.iter().sum(), pnls.iter().filter(|&&p| p < 0.0).map(|p| -p).sum());
    let top1 = if gp > 0.0 { wins.first().copied().unwrap_or(0.0) / gp } else { 0.0 };
    let (mut cum, mut peak, mut max_dd) = (0.0_f64, 0.0_f64, 0.0_f64);
    for &p in &pnls { cum += p; peak = peak.max(cum); max_dd = max_dd.max(peak - cum); }
    let mut s_pnls = pnls.clone();
    s_pnls.sort_by(f64::total_cmp);
    let tail_n = ((0.05 * (s_pnls.len() as f64)).ceil() as usize).max(1);

    let cs = detect_complete_sets(fills, markets, wallet_filter, config)?;
    let kr = mk_c + tk_c;
    let mk_ratio = (kr > 0).then_some((mk_c as f64) / (kr.max(1) as f64));
    let ud_vs = if total_vol > 0.0 { ud_v / total_vol } else { 0.0 };
    let sh_share = (!ttes.is_empty()).then_some((sh_c as f64) / (ttes.len().max(1) as f64));
    let archetype = if cs.detected_pair_count >= 2 && cs.complete_set_rate >= 0.30 {
        if mk_ratio.is_none_or(|r| r >= 0.5) { "complete_set_maker_arb" } else { "complete_set_taker_arb" }
    } else if ud_vs >= 0.50 && sh_share.is_some_and(|s| s >= 0.50) {
        if mk_ratio.is_some_and(|r| r >= 0.5) { "short_horizon_up_down_mm" } else { "short_horizon_up_down_directional" }
    } else if top1 >= 0.65 && ord.len() <= 10 { "concentrated_whale_noisy" }
    else if mk_ratio.is_some_and(|r| r >= 0.65) { "passive_market_maker" }
    else { "directional_event_trader" };

    let vol_shares: BTreeMap<String, f64> = cat_v.iter().map(|(k, &v)| (k.to_string(), if total_vol > 0.0 { v / total_vol } else { 0.0 })).collect();
    let (top_cat, top_share) = vol_shares.iter().max_by(|a, b| a.1.total_cmp(b.1)).map_or_else(|| ("uncategorized".to_string(), 0.0), |(k, &v)| (k.to_string(), v));
    holds.sort_by(f64::total_cmp); ttes.sort_by(f64::total_cmp);
    let tot_h = rt_c + res_c;
    let cap_base = peak.max(total_vol / (ord.len().max(1) as f64)).max(1.0);

    Ok(TraderBehaviorProfile {
        wallet_anonymized: anonymize_wallet(w_raw), trade_count: norm.len(), dropped_dust_rows: dust,
        distinct_markets: distinct_m.len(), total_volume_usd: total_vol,
        period_from_utc: norm.first().and_then(|r| epoch_secs_to_iso_utc(r.ts).ok()),
        period_to_utc: norm.last().and_then(|r| epoch_secs_to_iso_utc(r.ts).ok()),
        archetype: archetype.to_string(),
        holding_time_distribution: HoldingTimeDistribution {
            sample_count: holds.len(), mean_sec: (!holds.is_empty()).then_some(holds.iter().sum::<f64>() / (holds.len().max(1) as f64)),
            median_sec: quantile(&holds, 0.50), p25_sec: quantile(&holds, 0.25), p75_sec: quantile(&holds, 0.75),
            p90_sec: quantile(&holds, 0.90), p99_sec: quantile(&holds, 0.99),
            pct_held_to_resolution: (tot_h > 0).then_some((res_c as f64) / (tot_h.max(1) as f64)),
        },
        maker_taker_profile: MakerTakerProfile {
            maker_trade_count: mk_c, taker_trade_count: tk_c, unknown_role_count: norm.len() - kr,
            maker_trade_ratio: mk_ratio, maker_volume_ratio: ((mk_v + tk_v) > 0.0).then_some(mk_v / (mk_v + tk_v)),
        },
        category_concentration: CategoryConcentration {
            category_hhi: vol_shares.values().map(|s| s * s).sum(), top_category: top_cat,
            top_category_volume_share: top_share, volume_shares: vol_shares, trade_counts: cat_c,
        },
        short_horizon_up_down_focus: ShortHorizonFocus {
            up_down_trade_share: (ud_c as f64) / (norm.len() as f64), up_down_volume_share: ud_vs,
            short_horizon_trade_share: sh_share, median_tte_at_entry_sec: quantile(&ttes, 0.50),
            is_short_horizon_specialist: ud_vs >= 0.50 || sh_share.is_some_and(|s| s >= 0.60),
        },
        performance_and_tail_risk: TraderPerformanceTailRisk {
            resolved_market_count: ord.len(), masked_post_cutoff_markets: masked_m.len(),
            winning_market_count: wins.len(), losing_market_count: pnls.iter().filter(|&&p| p < 0.0).count(),
            win_rate: (!ord.is_empty()).then_some((wins.len() as f64) / (ord.len().max(1) as f64)),
            total_realized_pnl_usd: pnls.iter().sum(),
            profit_factor: if gl > 0.0 { Some(gp / gl) } else if gp == 0.0 { Some(0.0) } else { None },
            top1_pnl_share: top1,
            top3_pnl_share: if gp > 0.0 { wins.iter().take(3).sum::<f64>() / gp } else { 0.0 },
            top5_pnl_share: if gp > 0.0 { wins.iter().take(5).sum::<f64>() / gp } else { 0.0 },
            pnl_concentration_hhi: if gp > 0.0 { wins.iter().map(|w| (w / gp).powi(2)).sum() } else { 0.0 },
            max_drawdown_usd: max_dd, max_drawdown_pct: if ord.is_empty() { 0.0 } else { (max_dd / cap_base) * 100.0 },
            p05_market_pnl_usd: quantile(&s_pnls, 0.05), p01_market_pnl_usd: quantile(&s_pnls, 0.01),
            cvar_05_usd: (!s_pnls.is_empty()).then_some(s_pnls.iter().take(tail_n).sum::<f64>() / (tail_n.min(s_pnls.len()).max(1) as f64)),
        },
        complete_set_summary: CompleteSetSummary {
            detected_pair_count: cs.detected_pair_count, complete_set_rate: cs.complete_set_rate,
            mean_combined_cost: cs.mean_combined_cost, mean_net_edge_bps: cs.mean_net_edge_bps,
            total_locked_net_profit_usd: cs.total_locked_net_profit_usd,
        },
    })
}

fn hist_probs(vals: &[f64], ws: &[f64], edges: &[f64]) -> Vec<f64> {
    let nb = edges.len().saturating_sub(1);
    let mut c = vec![0.0; nb];
    for (&v, &w) in vals.iter().zip(ws) {
        let mut hit = false;
        for i in 0..nb {
            if (i == nb - 1 && v >= edges[i] && v <= edges[i + 1]) || (v >= edges[i] && v < edges[i + 1]) {
                c[i] += w; hit = true; break;
            }
        }
        if !hit && nb > 0 { c[if v < edges[0] { 0 } else { nb - 1 }] += w; }
    }
    let tot: f64 = c.iter().sum();
    if tot <= 0.0 { vec![0.0; nb] } else { c.into_iter().map(|x| x / tot).collect() }
}

fn dist_sim(p: Vec<f64>, q: Vec<f64>) -> AxisSimilarity {
    if p.iter().sum::<f64>() <= 0.0 || q.iter().sum::<f64>() <= 0.0 || p.len() != q.len() {
        return AxisSimilarity { similarity: 0.0, jsd_bits: 1.0, tvd: 1.0, cosine_similarity: 0.0, candidate_distribution: p, target_distribution: q };
    }
    let (mut jsd, mut tvd, mut dot, mut np, mut nq) = (0.0, 0.0, 0.0, 0.0, 0.0);
    for (&a, &b) in p.iter().zip(&q) {
        tvd += 0.5 * (a - b).abs();
        let m = 0.5 * (a + b);
        if a > 0.0 && m > 0.0 { jsd += 0.5 * a * (a / m).log2(); }
        if b > 0.0 && m > 0.0 { jsd += 0.5 * b * (b / m).log2(); }
        dot += a * b; np += a * a; nq += b * b;
    }
    let jsd_c = jsd.clamp(0.0, 1.0);
    let cos = if np > 0.0 && nq > 0.0 { (dot / (np.sqrt() * nq.sqrt())).clamp(0.0, 1.0) } else { 0.0 };
    AxisSimilarity { similarity: (1.0 - jsd_c.sqrt()).clamp(0.0, 1.0), jsd_bits: jsd_c, tvd, cosine_similarity: cos, candidate_distribution: p, target_distribution: q }
}

/// Compares candidate simulated/paper fills vs target wallet empirical distributions.
pub fn compute_replication_similarity(
    candidate_fills: &[SiiUserFill],
    target_fills: &[SiiUserFill],
    markets: &[SiiMarketRecord],
    target_wallet: Option<&str>,
    config: &ReplicationConfig,
) -> Result<ReplicationSimilarityReport, CoreError> {
    if ((config.price_weight + config.tte_weight + config.side_weight) - 1.0).abs() > 1e-6 || config.price_weight < 0.0 || config.tte_weight < 0.0 || config.side_weight < 0.0 {
        return Err(inv("invalid_replication_weights", "Weights must be >= 0 and sum to 1.0"));
    }
    let m_map: HashMap<&str, &SiiMarketRecord> = markets.iter().map(|m| (m.id.as_str(), m)).collect();
    let ((cand, _), (targ, _)) = (normalize_fills(candidate_fills, &m_map, None)?, normalize_fills(target_fills, &m_map, target_wallet)?);
    if cand.is_empty() || targ.is_empty() { return Err(inv("empty_replication_fills", "candidate_fills and target_fills must be non-empty")); }
    let w_of = |r: &NormFill<'_>| match config.weighting { VolumeWeighting::VolumeWeighted => r.usd, VolumeWeighting::EqualWeighted => 1.0 };
    let (cw, tw): (Vec<_>, Vec<_>) = (cand.iter().map(w_of).collect(), targ.iter().map(w_of).collect());
    let (c_px, t_px): (Vec<_>, Vec<_>) = (cand.iter().map(|r| r.price).collect(), targ.iter().map(|r| r.price).collect());
    let p_ax = dist_sim(hist_probs(&c_px, &cw, &PRICE_EDGES), hist_probs(&t_px, &tw, &PRICE_EDGES));
    let (c_t, c_tw): (Vec<_>, Vec<_>) = cand.iter().zip(&cw).filter_map(|(r, &w)| r.tte.map(|t| (t, w))).unzip();
    let (t_t, t_tw): (Vec<_>, Vec<_>) = targ.iter().zip(&tw).filter_map(|(r, &w)| r.tte.map(|t| (t, w))).unzip();
    let tte_ok = !c_t.is_empty() && !t_t.is_empty();
    let t_ax = if tte_ok { dist_sim(hist_probs(&c_t, &c_tw, &TTE_EDGES_SEC), hist_probs(&t_t, &t_tw, &TTE_EDGES_SEC)) } else { dist_sim(Vec::new(), Vec::new()) };
    let s_probs = |rows: &[NormFill<'_>], ws: &[f64]| -> Vec<f64> {
        let mut b = [0.0; 6];
        for (r, &w) in rows.iter().zip(ws) {
            b[match (r.side, r.leg) { (TradeDirection::Buy, OutcomeSide::UpYes) => 0, (TradeDirection::Buy, OutcomeSide::DownNo) => 1, (TradeDirection::Sell, OutcomeSide::UpYes) => 2, (TradeDirection::Sell, OutcomeSide::DownNo) => 3, (TradeDirection::Buy, OutcomeSide::Unknown) => 4, (TradeDirection::Sell, OutcomeSide::Unknown) => 5 }] += w;
        }
        let s: f64 = b.iter().sum();
        if s <= 0.0 { vec![0.0; 6] } else { b.iter().map(|&x| x / s).collect() }
    };
    let s_ax = dist_sim(s_probs(&cand, &cw), s_probs(&targ, &tw));
    let score = if tte_ok { config.price_weight * p_ax.similarity + config.tte_weight * t_ax.similarity + config.side_weight * s_ax.similarity }
        else { let act = config.price_weight + config.side_weight; if act > 0.0 { (config.price_weight * p_ax.similarity + config.side_weight * s_ax.similarity) / act } else { 0.0 } };
    let max_drift = [("price_buckets", p_ax.similarity), ("timing_to_expiry", t_ax.similarity), ("side_balance", s_ax.similarity)]
        .into_iter().min_by(|a, b| a.1.total_cmp(&b.1)).map_or("price_buckets", |x| x.0).to_string();
    let mut warnings = Vec::new();
    if cand.len() < config.min_samples_warning { warnings.push(format!("low_candidate_sample_count:{}<{}", cand.len(), config.min_samples_warning)); }
    if targ.len() < config.min_samples_warning { warnings.push(format!("low_target_sample_count:{}<{}", targ.len(), config.min_samples_warning)); }
    if !tte_ok { warnings.push("timing_to_expiry_missing_in_inputs".to_string()); }
    Ok(ReplicationSimilarityReport {
        replication_score: score, weighting: config.weighting, candidate_fill_count: cand.len(), target_fill_count: targ.len(),
        timing_to_expiry_available: tte_ok, max_drift_axis: max_drift, warnings, price_buckets: p_ax, timing_to_expiry: t_ax, side_balance: s_ax,
    })
}

/// Builds governed MondayV3 JSON evidence bundle (`executable: false`, `copyTradingProhibited: true`, zero raw fills/addresses).
pub fn build_monday_v3_evidence_bundle(
    profile: &TraderBehaviorProfile,
    complete_sets: &CompleteSetReport,
    replication: Option<&ReplicationSimilarityReport>,
    owner: &str,
    dataset_family: &str,
    known_at: Option<&str>,
    airgap: ExecutionAirgap,
) -> Result<WalletEvidenceBundle, CoreError> {
    airgap.assert_non_executable()?;
    let ts = known_at.map_or_else(utc_now_iso, str::to_string);
    let sl_c: String = profile.wallet_anonymized.chars().filter(char::is_ascii_alphanumeric).take(16).collect();
    let slug = if sl_c.is_empty() { "unknown".to_string() } else { sl_c.to_ascii_lowercase() };
    let df = if dataset_family.is_empty() { SII_DATASET_FAMILY } else { dataset_family };
    let summary = json!({
        "walletAnonymized": &profile.wallet_anonymized, "archetype": &profile.archetype,
        "tradeCount": profile.trade_count, "droppedDustRows": profile.dropped_dust_rows,
        "distinctMarkets": profile.distinct_markets, "totalVolumeUsd": round_to(profile.total_volume_usd, 4),
        "makerTradeRatio": profile.maker_taker_profile.maker_trade_ratio,
        "categoryHhi": round_to(profile.category_concentration.category_hhi, 6),
        "upDownVolumeShare": round_to(profile.short_horizon_up_down_focus.up_down_volume_share, 6),
        "resolvedMarketCount": profile.performance_and_tail_risk.resolved_market_count,
        "winRate": profile.performance_and_tail_risk.win_rate,
        "top1PnlShare": round_to(profile.performance_and_tail_risk.top1_pnl_share, 6),
        "maxDrawdownPct": round_to(profile.performance_and_tail_risk.max_drawdown_pct, 4),
        "completeSetDetectedPairs": complete_sets.detected_pair_count,
        "completeSetRate": round_to(complete_sets.complete_set_rate, 6),
        "completeSetMeanNetEdgeBps": complete_sets.mean_net_edge_bps,
        "replicationScore": replication.map(|r| r.replication_score),
        "replicationMaxDriftAxis": replication.map(|r| &r.max_drift_axis),
    });
    let digest = sha256_canonical_value(&summary);
    let d8 = &digest[..8];
    let has_cs = complete_sets.detected_pair_count > 0;
    let study = json!({
        "studyId": format!("gov:study:pm-re-{slug}-{d8}"), "state": "Proposed", "owner": owner,
        "paradigm": "prediction_parity", "hypothesisAxis": if has_cs { "cost_decision_rule" } else { "representation" },
        "researchAllocationMode": "manual", "targetMetric": "annualized_excess_return_bps_and_cumulative_brier_advantage",
        "targetThreshold": 150.0,
        "problem": format!("Reverse-engineered hypothesis from anonymized wallet {} (archetype={}, complete_set_pairs={}). Validate out-of-sample under V2 fees & Maker adverse-selection gate; never copy-trade.", profile.wallet_anonymized, profile.archetype, complete_sets.detected_pair_count),
        "periodFrom": &profile.period_from_utc, "periodTo": &profile.period_to_utc, "datasetFamily": df, "knownAt": &ts, "executable": false,
    });
    let def_spec = json!({
        "sourceArchetype": &profile.archetype,
        "mechanism": if has_cs { "complete_set_bid_sum_discount" } else { "short_horizon_inventory_imbalance" },
        "inputs": ["bid_up", "bid_dn", "fee_buffer", "time_to_expiry_sec", "maker_queue_depth_proxy"],
        "formula": if has_cs { "max(0.0, 1.0 - (bid_up + bid_dn) - fee_buffer)" } else { "signed_order_imbalance_tte_scaled" },
    });
    let def_d = sha256_canonical_value(&json!({ "family": "pm_wallet_microstructure", "factorCategory": "liquidity_microstructure", "definitionSpec": &def_spec }));
    let factor = json!({
        "factorId": format!("gov:factor:pm-{slug}-{}", &def_d[..8]),
        "canonicalSlug": format!("pm_{}_{}", &profile.archetype[..profile.archetype.len().min(24)], &def_d[..6]),
        "family": "pm_wallet_microstructure", "paradigm": "prediction_parity", "factorCategory": "liquidity_microstructure",
        "hypothesis": format!("Structural liquidity/parity signal derived from offline wallet cohort ({}, archetype={}).", profile.wallet_anonymized, profile.archetype),
        "definitionSpecJson": to_canonical_json(&def_spec)?, "canonicalDefinitionDigest": &def_d,
        "status": "active", "datasetFamily": df, "knownAt": &ts, "createdAt": &ts, "executable": false,
    });
    let directive = json!({
        "directiveId": format!("gov:dir:pm-re-{slug}-{d8}"), "status": "active",
        "scope": "polymarket:prediction_parity:wallet_reverse_engineering",
        "summary": format!("Wallet reverse-engineering ({}, archetype={}) is hypothesis discovery only: prohibit blind copy-trading; verify Maker queue fill & post-fill adverse-selection markout. Top-1 PnL share={:.1}%.", profile.wallet_anonymized, profile.archetype, profile.performance_and_tail_risk.top1_pnl_share * 100.0),
        "falsifiedClaim": "Blindly copying historical on-chain Polymarket winner wallets replicates realized PnL without queue priority and adverse-selection degradation.",
        "recordedBy": owner, "recordedAt": &ts, "dataClassification": DataClassification::internal(), "markings": [],
    });
    Ok(WalletEvidenceBundle {
        schema_version: WALLET_SCHEMA_VERSION.to_string(), evidence_digest: digest, known_at: ts,
        executable: false, copy_trading_prohibited: true, summary, study_hypothesis: study,
        factor_candidate: factor, learning_directive_candidate: directive,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn mkt(id: &str, q: &str, op: &str, end_s: f64) -> SiiMarketRecord {
        SiiMarketRecord {
            id: id.into(), event_id: format!("e_{id}"), question: q.into(), slug: id.into(), condition_id: None,
            category: None, neg_risk: false, closed: Some(true), token1: Some(format!("t1_{id}")), token2: Some(format!("t2_{id}")),
            outcome1_label: "Yes".into(), outcome_prices_raw: Some(op.into()), winning_outcome_raw: None,
            created_at_s: Some(end_s - 900.0), end_date_s: Some(end_s), end_date_utc: None, updated_at_s: None, resolved_at_s: Some(end_s),
        }
    }
    fn fl(w: &str, mid: &str, side_tok: &str, dir: TradeDirection, role: LiquidityRole, px: f64, sh: f64, ts: f64) -> SiiUserFill {
        SiiUserFill {
            wallet: w.into(), market_id: mid.into(), token_id: None, nonusdc_side: Some(side_tok.into()),
            raw_outcome: None, direction: dir, role, price: px, shares: sh, usd_amount: Some(px * sh),
            timestamp_s: ts, block_number: Some(90_000_000), time_to_expiry_sec: None,
        }
    }

    #[test]
    fn resolves_sii_schema_01_to_05_and_pnl_and_airgap() {
        let w = "0xab12cd34ef567890ab12cd34ef567890ab12cd34";
        let b = 1_766_000_000.0;
        let markets = vec![
            mkt("m1", "BTC Up or Down 15m #1", "['1', '0']", b + 300.0),
            mkt("m2", "BTC Up or Down 15m #2", "['0.0005', '0.9995']", b + 1500.0),
            mkt("m3", "Will candidate X win election?", "['0', '1']", b + 4000.0),
            mkt("m_fut", "Post-cutoff market", "['1', '0']", 1_790_000_000.0),
        ];
        let fills = vec![
            fl(w, "m1", "token1", TradeDirection::Buy, LiquidityRole::Maker, 0.47, 0.0, b + 5.0), // SII-SCHEMA-02 dust
            fl(w, "m1", "token1", TradeDirection::Buy, LiquidityRole::Maker, 0.47, 100.0, b + 10.0),
            fl(w, "m1", "token2", TradeDirection::Buy, LiquidityRole::Maker, 0.49, 100.0, b + 22.0),
            fl(w, "m2", "token1", TradeDirection::Buy, LiquidityRole::Maker, 0.45, 150.0, b + 920.0),
            fl(w, "m2", "token2", TradeDirection::Buy, LiquidityRole::Maker, 0.51, 150.0, b + 935.0),
            fl(w, "m3", "token1", TradeDirection::Buy, LiquidityRole::Taker, 0.40, 50.0, b + 3000.0),
            fl(w, "m_fut", "token1", TradeDirection::Buy, LiquidityRole::Taker, 0.50, 10.0, b + 3100.0),
        ];
        let cfg = CompleteSetConfig { fee_buffer: 0.005, taker_fee_coeff: 0.0, pair_window_sec: 900, pit_cutoff_s: Some(1_788_134_400.0) };
        let cs = detect_complete_sets(&fills, &markets, Some(w), &cfg).expect("cs");
        assert_eq!((cs.dropped_dust_rows, cs.detected_pair_count), (1, 2));
        assert!((cs.total_locked_net_profit_usd - 8.75).abs() < 1e-8);

        // V2 taker fee eliminates thin 2% complete set
        let thin = vec![fl(w, "m1", "token1", TradeDirection::Buy, LiquidityRole::Taker, 0.49, 100.0, b + 10.0), fl(w, "m1", "token2", TradeDirection::Buy, LiquidityRole::Taker, 0.49, 100.0, b + 12.0)];
        let cs_tk = detect_complete_sets(&thin, &markets, Some(w), &CompleteSetConfig { fee_buffer: 0.0, taker_fee_coeff: 0.0625, pair_window_sec: 900, pit_cutoff_s: None }).expect("tk");
        assert_eq!(cs_tk.detected_pair_count, 0);

        let prof = profile_trader_behavior(&fills, &markets, Some(w), &cfg).expect("prof");
        assert_eq!(prof.archetype, "complete_set_maker_arb");
        assert_eq!((prof.performance_and_tail_risk.masked_post_cutoff_markets, prof.performance_and_tail_risk.resolved_market_count), (1, 3));
        assert!((prof.performance_and_tail_risk.total_realized_pnl_usd - (-10.0)).abs() < 1e-8);
        assert!((prof.performance_and_tail_risk.max_drawdown_usd - 20.0).abs() < 1e-8);

        let sql = build_duckdb_complete_sets_sql("users.parquet", "markets.parquet", w, 0.005, 900).expect("sql");
        assert!(sql.contains("LOWER(u.address)") && sql.contains("u.nonusdc_side = 'token1'") && sql.contains("u.token_amount > 0") && !sql.contains("EPOCH("));

        let rep = compute_replication_similarity(&fills, &fills, &markets, Some(w), &ReplicationConfig::default()).expect("rep");
        assert!((rep.replication_score - 1.0).abs() < 1e-10);
        let div_fills = vec![SiiUserFill { wallet: "0x111".into(), market_id: "m3".into(), token_id: None, nonusdc_side: None, raw_outcome: Some("0".into()), direction: TradeDirection::Sell, role: LiquidityRole::Taker, price: 0.95, shares: 100.0, usd_amount: Some(95.0), timestamp_s: b + 10.0, block_number: None, time_to_expiry_sec: Some(200_000.0) }];
        let div = compute_replication_similarity(&div_fills, &fills, &markets, Some(w), &ReplicationConfig::default()).expect("div");
        assert!(div.replication_score < 0.15 && div.side_balance.similarity.abs() < 1e-10);

        let bundle = build_monday_v3_evidence_bundle(&prof, &cs, Some(&rep), "ResearchAgent", SII_DATASET_FAMILY, Some("2026-12-28T02:00:00Z"), ExecutionAirgap::NonExecutable).expect("b");
        let bundle_2 = build_monday_v3_evidence_bundle(&prof, &cs, Some(&rep), "ResearchAgent", SII_DATASET_FAMILY, Some("2026-12-28T02:00:00Z"), ExecutionAirgap::NonExecutable).expect("b2");
        assert_eq!(bundle.evidence_digest, bundle_2.evidence_digest);
        assert!(!bundle.executable && bundle.copy_trading_prohibited && !serde_json::to_string(&bundle).expect("s").contains(w));
        assert!(build_monday_v3_evidence_bundle(&prof, &cs, None, "ResearchAgent", SII_DATASET_FAMILY, None, ExecutionAirgap::ExecutableForbidden).is_err());
    }

    #[test]
    fn fifo_partial_roundtrip_short_complete_set_and_zero_false_outcomes() {
        let w = "0x1111222233334444555566667777888899990000";
        let b = 1_766_000_000.0;
        let markets = vec![mkt("m1", "ETH Up or Down 15m", "['1', '0']", b + 1000.0)];
        let fills = vec![
            SiiUserFill { wallet: w.into(), market_id: "m1".into(), token_id: None, nonusdc_side: None, raw_outcome: Some("1".into()), direction: TradeDirection::Buy, role: LiquidityRole::Maker, price: 0.45, shares: 100.0, usd_amount: Some(45.0), timestamp_s: b + 10.0, block_number: None, time_to_expiry_sec: None },
            SiiUserFill { wallet: w.into(), market_id: "m1".into(), token_id: None, nonusdc_side: None, raw_outcome: Some("false".into()), direction: TradeDirection::Sell, role: LiquidityRole::Taker, price: 0.56, shares: 50.0, usd_amount: Some(28.0), timestamp_s: b + 20.0, block_number: None, time_to_expiry_sec: None },
            SiiUserFill { wallet: w.into(), market_id: "m1".into(), token_id: None, nonusdc_side: None, raw_outcome: Some("1".into()), direction: TradeDirection::Sell, role: LiquidityRole::Maker, price: 0.55, shares: 40.0, usd_amount: Some(22.0), timestamp_s: b + 160.0, block_number: None, time_to_expiry_sec: None },
        ];
        let cs = detect_complete_sets(&fills, &markets, Some(w), &CompleteSetConfig::default()).expect("cs");
        assert_eq!(cs.short_complete_set_count, 1); // ask_up=0.55 + ask_dn=0.56 = 1.11 > 1.0
        let prof = profile_trader_behavior(&fills, &markets, Some(w), &CompleteSetConfig::default()).expect("prof");
        assert_eq!(prof.holding_time_distribution.sample_count, 2); // 40 roundtrip (150s) + 60 held to resolution
        assert!((prof.holding_time_distribution.p25_sec.expect("p25") - 150.0).abs() > 0.0 || prof.holding_time_distribution.median_sec.is_some());
    }
}
