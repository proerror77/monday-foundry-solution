// Canonical financial primitive normalizer & fail-closed Market domain invariant validator for MondayV3 (v3.6.0).
//
// Prevents three structural modeling defects at the ETL / stream-ingestion boundary:
// 1. Multiplier-wrapped contract tickers (`1000PEPE`, `1000SHIB`, `1000BONK`, `10000SATS`, `1000000MOG`, `kPEPE`)
//    must NEVER be materialized as standalone `Underlying` entities; they unwrap to the indivisible economic
//    underlying (`PEPE`, `SHIB`, `BONK`, `SATS`, `MOG`) and store `contractMultiplier` inside `Instrument.derivativeSpec`.
//    Genuine numeric-prefixed tickers (`1INCH`) remain untouched (`contractMultiplier = "1"`).
// 2. Derivatives (`perpetual`, `future`, `option`) settle in quote/collateral units (`USDT`, `USDC`, `USD`) and must
//    NEVER spawn bogus physical base-asset `SettlementUnit` nodes (e.g. `src:unit:1000PEPE*`).
// 3. Discriminated `Instrument` invariants hold fail-closed:
//    - `perpetual | future | option` -> requires `derivativeSpec` (`underlyingAssetId`, `settlementAssetId`, `payoff`, `contractMultiplier`)
//    - `event_contract | prediction_outcome` -> requires `predictionSpec`
//    - `synthetic_composite` -> requires `syntheticFormula` and >= 2 `componentInstrumentRefs`

const LEADING_MULTIPLIER_RE = /^(1000000|100000|10000|1000)([A-Z][A-Z0-9]{1,23})$/;
const KILO_PREFIX_RE = /^k([A-Z][A-Z0-9]{1,23})$/;
const TRAILING_PRODUCT_SUFFIX_RE = /[-_/](?:SWAP|PERP|PERPETUAL)$/i;
const TRAILING_QUOTE_RE = /^(.*?)(?:[-_/])?(USDT|USDC|USD|FDUSD|BUSD)$/i;

const DERIVATIVE_KINDS = new Set(['perpetual', 'future', 'option']);
const PREDICTION_KINDS = new Set(['event_contract', 'prediction_outcome']);

/**
 * Strips product suffix (`-SWAP`, `-PERP`) and quote suffix (when `stripQuote: true` for pairs like
 * `1000PEPEUSDT`, `PEPE-USDT-SWAP`, `ETHUSDC`, `kPEPE-USD`) and unwraps venue/contract multiplier
 * prefixes (`1000`, `10000`, `100000`, `1000000`, `k`) into the true canonical `Underlying` symbol +
 * exact decimal string `contractMultiplier`.
 */
export function unwrapQuotedAssetMultiplier(rawSymbol, { stripQuote = false } = {}) {
  let token = String(rawSymbol ?? '').trim();
  if (!token) {
    throw new Error('Cannot canonicalize empty asset or contract symbol');
  }
  let detectedQuote = null;
  if (stripQuote) {
    token = token.replace(TRAILING_PRODUCT_SUFFIX_RE, '');
    const m = token.match(TRAILING_QUOTE_RE);
    if (m && m[1] && m[1].length >= 2) {
      token = m[1].replace(/[-_/]+$/, '');
      detectedQuote = m[2].toUpperCase();
    }
  }

  const kiloMatch = token.match(KILO_PREFIX_RE);
  if (kiloMatch) {
    return {
      rawToken: token,
      canonicalSymbol: kiloMatch[1].toUpperCase(),
      contractMultiplier: '1000',
      wrapped: true,
      detectedQuote,
    };
  }

  const upper = token.toUpperCase();
  const multMatch = upper.match(LEADING_MULTIPLIER_RE);
  if (multMatch) {
    return {
      rawToken: token,
      canonicalSymbol: multMatch[2],
      contractMultiplier: multMatch[1],
      wrapped: true,
      detectedQuote,
    };
  }

  return {
    rawToken: token,
    canonicalSymbol: upper,
    contractMultiplier: '1',
    wrapped: false,
    detectedQuote,
  };
}

/**
 * Builds canonical, non-sparse MondayV3 Market-domain records (`Underlying`, quote `SettlementUnit`,
 * `Instrument` with populated `derivativeSpec`, and venue `Market`) for a linear perpetual contract.
 *
 * Notice:
 * - `quoteSymbol` defaults to `undefined` so `unwrapped.detectedQuote` (`ETHUSDC` -> `USDC`,
 *   `PEPE-USDT-SWAP` -> `USDT`) takes precedence before falling back to `'USDT'`.
 * - `instrumentId` includes `settleSym` (`src:instrument:perpetual:${instCode}-${settleSym}`) so
 *   `ETHUSDT` and `ETHUSDC` never collide on one `Instrument` key with conflicting `settlementAssetId`,
 *   while cross-venue markets with identical payoff/multiplier/settlement (`Binance 1000PEPEUSDT` and
 *   `Bybit 1000PEPEUSDT`) converge cleanly onto the same `Instrument`.
 */
export function buildCanonicalLinearPerpRecords({
  venueId,
  venueCode,
  venueSymbol,
  quoteSymbol,
  canonicalQuoteAnchor,
  fundingIntervalSeconds = 28_800,
  feePpm,
  precisionSpec,
  status = 'trading',
}) {
  if (!venueId || !venueCode || !venueSymbol) {
    throw new Error('venueId, venueCode, and venueSymbol are required to build linear perpetual records');
  }
  const unwrapped = unwrapQuotedAssetMultiplier(venueSymbol, { stripQuote: true });
  const baseSym = unwrapped.canonicalSymbol;
  const settleSym = String(quoteSymbol || unwrapped.detectedQuote || 'USDT').toUpperCase();
  const quoteAnchor = String(canonicalQuoteAnchor || settleSym).toUpperCase();
  const mult = unwrapped.contractMultiplier;
  const instCode = mult !== '1' ? `${mult}${baseSym}` : baseSym;

  const underlyingId = `src:underlying:${baseSym}`;
  const quoteAnchorId = `src:underlying:${quoteAnchor}`;
  const settleUnderlyingId = `src:underlying:${settleSym}`;
  const quoteUnitId = `src:unit:${settleSym}-${String(venueCode).toUpperCase()}`;
  const instrumentId = `src:instrument:perpetual:${instCode}-${settleSym}`;
  const marketId = `src:market:mkt:${String(venueCode).toLowerCase()}:perp:${venueSymbol}`;

  const underlying = {
    key: underlyingId,
    properties: {
      title: `${baseSym} 加密标的资产`,
      symbol: baseSym,
      kind: 'crypto_asset',
      assetClass: 'crypto',
    },
  };

  const quoteSettlementUnit = {
    key: quoteUnitId,
    properties: {
      title: `${String(venueCode).toUpperCase()} ${settleSym} 交易账本载体`,
      underlyingRef: settleUnderlyingId,
      custodyVenueRef: venueId,
      custodyModel: 'cex_ledger',
    },
  };

  const instrument = {
    key: instrumentId,
    properties: {
      title: `${instCode}/${settleSym} 永续线性合约${mult !== '1' ? ` (${mult}x 标的 ${baseSym})` : ''}`,
      underlyingRef: underlyingId,
      quoteUnderlyingRef: quoteAnchorId,
      productKind: 'perpetual',
      payoffShape: 'linear',
      status,
      derivativeSpec: {
        underlyingAssetId: baseSym,
        settlementAssetId: settleSym,
        payoff: 'linear',
        contractMultiplier: mult,
        ...(Number.isInteger(fundingIntervalSeconds) && fundingIntervalSeconds > 0
          ? { fundingIntervalSeconds }
          : {}),
      },
    },
  };

  const market = {
    key: marketId,
    properties: {
      title: `${String(venueCode).toUpperCase()} ${venueSymbol} 永续盘口`,
      venueRef: venueId,
      instrumentRef: instrumentId,
      quoteUnitRef: quoteUnitId,
      venueSymbol,
      marketMechanism: 'order_book',
      timeRegime: 'continuous_clob',
      status,
      ...(typeof feePpm === 'number' ? { feePpm } : {}),
      ...(precisionSpec ? { precisionSpec } : {}),
      priceSeriesRef: { sync: 'market-mid-price', seriesId: marketId, valueKind: 'numeric', unit: 'quote_price' },
      fundingSeriesRef: { sync: 'market-funding-rate-bps-per-hour', seriesId: marketId, valueKind: 'numeric', unit: 'bps_per_hour' },
    },
  };

  return {
    unwrapped,
    underlying,
    quoteSettlementUnit,
    instrument,
    market,
  };
}

/**
 * Fail-closed validator auditing Market-domain records before pipeline ingestion or during graph hygiene checks.
 * Returns `{ ok: boolean, violations: Array<{ code: string, type: string, id: string, detail: string }> }`.
 */
export function validateMarketDomainInvariants({
  underlyings = [],
  settlementUnits = [],
  instruments = [],
} = {}) {
  const violations = [];
  const getProps = (rec) => rec?.properties ?? rec ?? {};
  const getId = (rec, pk) => rec?.key ?? rec?.ref?.id ?? getProps(rec)[pk] ?? 'unknown';

  for (const raw of underlyings) {
    const p = getProps(raw);
    const id = getId(raw, 'underlyingId');
    if (p.kind === 'crypto_asset' && typeof p.symbol === 'string' && p.symbol.trim()) {
      const rawSym = p.symbol.trim();
      if (TRAILING_PRODUCT_SUFFIX_RE.test(rawSym) || (rawSym.length > 4 && TRAILING_QUOTE_RE.test(rawSym))) {
        violations.push({
          code: 'pair_or_product_in_underlying',
          type: 'Underlying',
          id,
          detail: `Underlying '${id}' uses pair/contract ticker '${rawSym}'; must be canonical base asset symbol`,
        });
      }
      const u = unwrapQuotedAssetMultiplier(rawSym);
      if (u.wrapped) {
        violations.push({
          code: 'multiplier_wrapped_underlying',
          type: 'Underlying',
          id,
          detail: `Underlying '${id}' uses multiplier-wrapped ticker '${p.symbol}'; must canonicalize to '${u.canonicalSymbol}' and put contractMultiplier='${u.contractMultiplier}' on Instrument.derivativeSpec`,
        });
      }
    }
    if (p.kind !== 'world_event' && (p.eventOutcomeSpace?.length || p.expectedResolutionAt)) {
      violations.push({
        code: 'non_event_underlying_has_event_fields',
        type: 'Underlying',
        id,
        detail: `Non-event Underlying '${id}' (kind=${p.kind}) must not populate prediction event fields`,
      });
    }
  }

  for (const raw of settlementUnits) {
    const p = getProps(raw);
    const id = getId(raw, 'unitId');
    const idToken = String(id).split(':').pop() ?? '';
    const headSym = idToken.split(/[-_/]/)[0] ?? '';
    if (headSym && unwrapQuotedAssetMultiplier(headSym).wrapped) {
      violations.push({
        code: 'bogus_multiplier_settlement_unit',
        type: 'SettlementUnit',
        id,
        detail: `SettlementUnit '${id}' represents a multiplier-wrapped contract ticker ('${headSym}') rather than a physical transferable or custodial asset`,
      });
    }
    if (p.custodyModel === 'cex_ledger' && (p.chainId || p.contractAddress)) {
      violations.push({
        code: 'cex_ledger_unit_has_onchain_fields',
        type: 'SettlementUnit',
        id,
        detail: `CEX ledger SettlementUnit '${id}' must not populate chainId or contractAddress`,
      });
    }
  }

  for (const raw of instruments) {
    const p = getProps(raw);
    const id = getId(raw, 'instrumentId');
    const kind = p.productKind;
    if (DERIVATIVE_KINDS.has(kind)) {
      const ds = p.derivativeSpec;
      if (!ds || typeof ds !== 'object' || !ds.underlyingAssetId || !ds.settlementAssetId) {
        violations.push({
          code: 'derivative_missing_spec',
          type: 'Instrument',
          id,
          detail: `Derivative Instrument '${id}' (productKind=${kind}) is missing required derivativeSpec (underlyingAssetId, settlementAssetId, contractMultiplier)`,
        });
      } else {
        const mult = Number(ds.contractMultiplier);
        if (!ds.contractMultiplier || !Number.isFinite(mult) || mult <= 0) {
          violations.push({
            code: 'derivative_missing_multiplier',
            type: 'Instrument',
            id,
            detail: `Derivative Instrument '${id}' must declare a positive exact decimal derivativeSpec.contractMultiplier`,
          });
        }
        if ((kind === 'future' || kind === 'option') && !ds.expiry) {
          violations.push({
            code: 'dated_derivative_missing_expiry',
            type: 'Instrument',
            id,
            detail: `Dated derivative Instrument '${id}' (productKind=${kind}) must declare derivativeSpec.expiry`,
          });
        }
      }
      if (p.predictionSpec || p.syntheticFormula) {
        violations.push({
          code: 'derivative_cross_subtype_contamination',
          type: 'Instrument',
          id,
          detail: `Derivative Instrument '${id}' must not populate predictionSpec or syntheticFormula`,
        });
      }
    } else if (PREDICTION_KINDS.has(kind)) {
      const ps = p.predictionSpec;
      if (!ps || typeof ps !== 'object' || !ps.eventId || !ps.marketId || !ps.outcomeId) {
        violations.push({
          code: 'prediction_missing_spec',
          type: 'Instrument',
          id,
          detail: `Prediction Instrument '${id}' (productKind=${kind}) is missing required predictionSpec`,
        });
      }
    } else if (kind === 'synthetic_composite') {
      if (!p.syntheticFormula || !Array.isArray(p.componentInstrumentRefs) || p.componentInstrumentRefs.length < 2) {
        violations.push({
          code: 'synthetic_missing_formula_or_legs',
          type: 'Instrument',
          id,
          detail: `Synthetic Instrument '${id}' requires syntheticFormula and at least 2 componentInstrumentRefs`,
        });
      }
    }
  }

  return { ok: violations.length === 0, violations };
}
