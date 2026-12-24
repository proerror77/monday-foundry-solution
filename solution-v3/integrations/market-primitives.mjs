// Canonical financial primitive normalizer & fail-closed Market domain invariant validator for MondayV3 (v3.10.0).
//
// Prevents five structural modeling defects at the ETL / stream-ingestion boundary:
// 1. Multiplier-wrapped contract tickers (`1000PEPE`, `1000SHIB`, `1000BONK`, `10000SATS`, `1000000MOG`, `kPEPE`)
//    must NEVER be materialized as standalone `Underlying` entities; they unwrap to the indivisible economic
//    underlying (`PEPE`, `SHIB`, `BONK`, `SATS`, `MOG`) and store `contractMultiplier` inside `Market.contractSpec`
//    (and `Instrument.derivativeSpec` when per-contract). Genuine numeric-prefixed tickers (`1INCH`) keep `"1"`.
// 2. Derivatives (`perpetual`, `future`, `option`) settle in quote/collateral units (`USDT`, `USDC`, `USD`) and must
//    NEVER spawn bogus physical base-asset `SettlementUnit` nodes (e.g. `src:unit:1000PEPE*`).
// 3. Perpetual `Market` keys standardize strictly on `src:market:mkt:<venue>:perp:<venueSymbol>` (never `:perpetual:`
//    duplicate shadow pairs), and carry explicit `Market.contractSpec` (`contractMultiplier`, `settlementAssetId`,
//    `quoteCurrency`, `marginMode`, `fundingIntervalSeconds`) so cross-venue markets (`Binance 1000PEPEUSDT`,
//    `Bitget PEPEUSDT`, `Hyperliquid kPEPE`) converge cleanly under `Instrument(PEPE-USD)`.
// 4. Prediction `event_contract` ingestion rejects unmapped opaque >24-digit ERC-1155 numeric token IDs, populates
//    `predictionSpec`, and transitions expired dated Kalshi/Polymarket contracts to `status: 'settled'` (`Market`: `'delisted'`).
// 5. Discriminated `Instrument` invariants hold fail-closed:
//    - `perpetual | future | option` -> requires `derivativeSpec` (`underlyingAssetId`, `settlementAssetId`, `payoff`, `contractMultiplier`)
//    - `event_contract | prediction_outcome` -> requires `predictionSpec`
//    - `synthetic_composite` -> requires `syntheticFormula` and >= 2 `componentInstrumentRefs`

const LEADING_MULTIPLIER_RE = /^(1000000|100000|10000|1000)([A-Z][A-Z0-9]{1,23})$/;
const TRAILING_MULTIPLIER_RE = /^([A-Z][A-Z0-9]{1,23}?)(1000000|100000|10000|1000)$/;
const KILO_PREFIX_RE = /^k([A-Z][A-Z0-9]{1,23})$/;
const TRAILING_PRODUCT_SUFFIX_RE = /[-_/](?:SWAP|PERP|PERPETUAL)$/i;
const TRAILING_QUOTE_RE = /^(.*?)(?:[-_/])?(USDT|USDC|USD|FDUSD|BUSD)$/i;
const OPAQUE_DECIMAL_TOKEN_RE = /^[0-9]{24,}$/;
const OPAQUE_HEX_TOKEN_RE = /^0x[0-9a-fA-F]{40,}$/;
const KALSHI_DATED_TICKER_RE = /(?:^|[-_])(\d{2})(JAN|FEB|MAR|APR|MAY|JUN|JUL|AUG|SEP|OCT|NOV|DEC)(\d{2})(\d{4})?(?=$|[-_:]|[A-Z])/i;
const LEGACY_PERPETUAL_MARKET_KEY_RE = /^src:market:mkt:([^:]+):perpetual:(.+)$/;

const MONTH_INDEX = Object.freeze({
  JAN: 0, FEB: 1, MAR: 2, APR: 3, MAY: 4, JUN: 5,
  JUL: 6, AUG: 7, SEP: 8, OCT: 9, NOV: 10, DEC: 11,
});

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

  const trailMatch = upper.match(TRAILING_MULTIPLIER_RE);
  if (trailMatch) {
    return {
      rawToken: token,
      canonicalSymbol: trailMatch[1],
      contractMultiplier: trailMatch[2],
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

export function canonicalPerpMarketId(venueCode, venueSymbol) {
  if (!venueCode || !venueSymbol) {
    throw new Error('venueCode and venueSymbol are required to build canonical perpetual Market key');
  }
  return `src:market:mkt:${String(venueCode).trim().toLowerCase()}:perp:${String(venueSymbol).trim()}`;
}

export function normalizePerpMarketKey(marketKey) {
  const raw = String(marketKey ?? '').trim();
  const m = raw.match(LEGACY_PERPETUAL_MARKET_KEY_RE);
  if (!m) return raw;
  return canonicalPerpMarketId(m[1], m[2]);
}

function slugSeriesToken(raw) {
  return String(raw ?? '')
    .trim()
    .replace(/[^A-Za-z0-9._-]+/g, '-')
    .replace(/^-+|-+$/g, '')
    .toLowerCase();
}

export function canonicalVenueSettlementUnitId(venueCode, assetSymbol) {
  const v = String(venueCode ?? '').trim().toUpperCase().replace(/[^A-Z0-9]+/g, '-').replace(/^-+|-+$/g, '');
  const a = String(assetSymbol ?? '').trim().toUpperCase();
  if (!v || !a) {
    throw new Error('venueCode and assetSymbol are required to build canonical venue SettlementUnit key');
  }
  return `src:unit:${a}-${v}`;
}

export function canonicalPerpPriceSeriesId(venueCode, venueSymbol) {
  const v = slugSeriesToken(venueCode);
  const s = slugSeriesToken(venueSymbol);
  if (!v || !s) throw new Error('venueCode and venueSymbol are required for canonicalPerpPriceSeriesId');
  return `${v}-perp-${s}-mid`;
}

export function canonicalPerpFundingSeriesId(venueCode, venueSymbol) {
  const v = slugSeriesToken(venueCode);
  const s = slugSeriesToken(venueSymbol);
  if (!v || !s) throw new Error('venueCode and venueSymbol are required for canonicalPerpFundingSeriesId');
  return `${v}-perp-${s}-funding-bps-h`;
}

/**
 * Normalizes explicit exchange precision filters or derives conservative positive tick/lot/minNotional
 * bounds from an observed reference mid-price so perpetual `Market.precisionSpec` is never left null.
 */
export function derivePerpPrecisionSpec({ midPrice, explicitPrecision } = {}) {
  const fmtDec = (val) => {
    if (typeof val === 'string') {
      const trimmed = val.trim();
      if (/^(?:0|[1-9][0-9]*)(?:\.[0-9]+)?$/.test(trimmed) && Number(trimmed) > 0) {
        return trimmed;
      }
    }
    const n = Number(val);
    if (!Number.isFinite(n) || n <= 0) return null;
    const rawStr = String(n);
    let formatted;
    if (/e/i.test(rawStr)) {
      const [mantissa, expRaw] = rawStr.toLowerCase().split('e');
      const exp = Number(expRaw);
      const [intPart, fracPart = ''] = mantissa.split('.');
      const digits = `${intPart}${fracPart}`;
      if (exp < 0) {
        const zeros = -exp - intPart.length;
        formatted = zeros >= 0
          ? `0.${'0'.repeat(zeros)}${digits}`.replace(/\.?0+$/, '')
          : `${digits.slice(0, intPart.length + exp)}.${digits.slice(intPart.length + exp)}`.replace(/\.?0+$/, '');
      } else {
        const pad = exp - fracPart.length;
        formatted = pad >= 0
          ? `${digits}${'0'.repeat(pad)}`
          : `${digits.slice(0, intPart.length + exp)}.${digits.slice(intPart.length + exp)}`.replace(/\.?0+$/, '');
      }
    } else {
      formatted = n.toFixed(18).replace(/\.?0+$/, '');
    }
    return /^(?:0|[1-9][0-9]*)(?:\.[0-9]+)?$/.test(formatted) && Number(formatted) > 0 ? formatted : null;
  };
  if (explicitPrecision && typeof explicitPrecision === 'object') {
    const tick = fmtDec(explicitPrecision.tickSize ?? explicitPrecision.priceTick);
    const lot = fmtDec(explicitPrecision.lotSize ?? explicitPrecision.qtyStep ?? explicitPrecision.stepSize);
    const minQty = fmtDec(explicitPrecision.minOrderQty ?? lot);
    const minNotional = fmtDec(explicitPrecision.minNotional ?? explicitPrecision.minNotionalUsd ?? '5');
    if (tick && lot) {
      return {
        tickSize: tick,
        lotSize: lot,
        ...(minQty ? { minOrderQty: minQty } : {}),
        ...(minNotional ? { minNotional } : {}),
      };
    }
  }
  const px = Number(midPrice);
  if (!Number.isFinite(px) || px <= 0) {
    return {
      tickSize: '0.0001',
      lotSize: '0.001',
      minOrderQty: '0.001',
      minNotional: '5',
    };
  }
  let tickSize = '0.000001';
  let lotSize = '1';
  if (px >= 10_000) {
    tickSize = '0.1';
    lotSize = '0.001';
  } else if (px >= 100) {
    tickSize = '0.01';
    lotSize = '0.01';
  } else if (px >= 1) {
    tickSize = '0.0001';
    lotSize = '0.1';
  } else if (px >= 0.01) {
    tickSize = '0.00001';
    lotSize = '1';
  } else {
    tickSize = '0.0000001';
    lotSize = '100';
  }
  return {
    tickSize,
    lotSize,
    minOrderQty: lotSize,
    minNotional: '5',
  };
}

/**
 * Automatically wires bidirectional `parityPeerRefs` (`InstrumentParity`) between `spot` and `perpetual`
 * `Instrument` records sharing the same canonical `underlyingRef`.
 */
export function wireSpotPerpInstrumentParity(instruments = []) {
  const byUnderlying = new Map();
  for (const inst of instruments) {
    const p = inst?.properties ?? inst;
    const id = inst?.key ?? inst?.ref?.id ?? p?.instrumentId;
    if (!id || !p?.underlyingRef) continue;
    if (p.productKind !== 'spot' && p.productKind !== 'perpetual') continue;
    let bucket = byUnderlying.get(p.underlyingRef);
    if (!bucket) {
      bucket = { spot: [], perp: [] };
      byUnderlying.set(p.underlyingRef, bucket);
    }
    if (p.productKind === 'spot') bucket.spot.push({ id, props: p });
    else bucket.perp.push({ id, props: p });
  }
  let wiredEdges = 0;
  for (const { spot, perp } of byUnderlying.values()) {
    if (!spot.length || !perp.length) continue;
    for (const s of spot) {
      const peers = new Set(Array.isArray(s.props.parityPeerRefs) ? s.props.parityPeerRefs : []);
      for (const p of perp) {
        if (p.id !== s.id && !peers.has(p.id)) {
          peers.add(p.id);
          wiredEdges += 1;
        }
      }
      s.props.parityPeerRefs = [...peers].sort();
    }
    for (const p of perp) {
      const peers = new Set(Array.isArray(p.props.parityPeerRefs) ? p.props.parityPeerRefs : []);
      for (const s of spot) {
        if (s.id !== p.id && !peers.has(s.id)) {
          peers.add(s.id);
          wiredEdges += 1;
        }
      }
      p.props.parityPeerRefs = [...peers].sort();
    }
  }
  return wiredEdges;
}

function slugifyEventQuestion(question, fallbackSeed) {
  const ascii = String(question ?? '')
    .toLowerCase()
    .replace(/[^a-z0-9]+/g, '-')
    .replace(/^-+|-+$/g, '')
    .slice(0, 48);
  let h = 2166136261 >>> 0;
  const seed = String(fallbackSeed || question || 'event');
  for (let i = 0; i < seed.length; i += 1) {
    h ^= seed.charCodeAt(i);
    h = Math.imul(h, 16777619) >>> 0;
  }
  return `${ascii || 'mapped-event'}-${h.toString(16).padStart(8, '0')}`;
}

function inferMarketProductBucket(id, instrumentRef) {
  if (instrumentRef) return String(instrumentRef);
  const m = String(id ?? '').match(/^src:market:mkt:[^:]+:([^:]+):/);
  if (!m) return 'unknown';
  const seg = m[1].toLowerCase();
  return seg === 'perpetual' ? 'perp' : seg;
}

export function isOpaquePredictionTokenId(raw) {
  const token = String(raw ?? '').trim();
  if (!token) return false;
  const tail = token.includes(':') ? token.split(':').pop() ?? token : token;
  return OPAQUE_DECIMAL_TOKEN_RE.test(tail) || OPAQUE_HEX_TOKEN_RE.test(tail);
}

/**
 * Parses conservative UTC expiry timestamp from dated Kalshi contract tickers
 * (e.g. `KXBTC15M-26DEC161715-15` -> `2026-12-16T22:15:00.000Z` using conservative US Eastern UTC-5 offset,
 * or `KXHIGHNY-26DEC17-T45` -> `2026-12-18T04:59:59.000Z` end-of-day US Eastern).
 */
export function parseKalshiTickerExpiryIso(ticker) {
  const raw = String(ticker ?? '').trim();
  const m = raw.match(KALSHI_DATED_TICKER_RE);
  if (!m) return null;
  const year = 2000 + Number(m[1]);
  const month = MONTH_INDEX[m[2].toUpperCase()];
  const day = Number(m[3]);
  if (!Number.isInteger(month) || day < 1 || day > 31) return null;
  let hourEt = 23;
  let minuteEt = 59;
  let secondEt = 59;
  if (m[4]) {
    hourEt = Number(m[4].slice(0, 2));
    minuteEt = Number(m[4].slice(2, 4));
    secondEt = 0;
    if (hourEt > 23 || minuteEt > 59) return null;
  }
  // Conservative UTC-5 (EST) conversion ensures a contract is never marked settled prematurely during EDT.
  const utcMs = Date.UTC(year, month, day, hourEt + 5, minuteEt, secondEt);
  return Number.isFinite(utcMs) ? new Date(utcMs).toISOString() : null;
}

/**
 * Canonicalizes a prediction-market `event_contract` record, rejecting unmapped opaque ERC-1155 token IDs,
 * populating `predictionSpec`, and transitioning past-expiry contracts to `settled` / `delisted`.
 */
export function buildCanonicalPredictionEventContract({
  venueId,
  venueCode,
  rawSymbol,
  question,
  eventId,
  conditionId,
  tokenId,
  outcomeId,
  closesAt,
  resolutionOracle,
  resolutionSource,
  quoteSymbol = 'USD',
  nowMs = Date.now(),
}) {
  const sym = String(rawSymbol ?? '').trim();
  if (!venueId || !venueCode || !sym) {
    throw new Error('venueId, venueCode, and rawSymbol are required for prediction event contracts');
  }
  const cleanQuestion = typeof question === 'string' && question.trim() && !isOpaquePredictionTokenId(question)
    ? question.trim()
    : null;
  if (!cleanQuestion && isOpaquePredictionTokenId(sym)) {
    return {
      rejected: true,
      reason: 'opaque_unmapped_token_id',
      rawSymbol: sym,
    };
  }
  const outcomeMatch = sym.match(/:(yes|no)$/i);
  const resolvedOutcome = String(outcomeId || (outcomeMatch ? outcomeMatch[1].toUpperCase() : 'YES')).toUpperCase();
  const outcomeLower = resolvedOutcome.toLowerCase();
  const baseTicker = outcomeMatch ? sym.slice(0, -outcomeMatch[0].length) : sym;
  const baseIsOpaque = isOpaquePredictionTokenId(baseTicker);
  const vLower = String(venueCode).trim().toLowerCase();
  const effectiveClosesAt = closesAt || (vLower === 'kalshi' ? parseKalshiTickerExpiryIso(baseTicker) : null);
  const closesMs = effectiveClosesAt ? Date.parse(effectiveClosesAt) : Number.NaN;
  const isExpired = Number.isFinite(closesMs) && closesMs <= nowMs;
  const displayLabel = cleanQuestion || sym;
  const slugKey = eventId && !isOpaquePredictionTokenId(eventId)
    ? String(eventId)
    : baseIsOpaque
      ? slugifyEventQuestion(cleanQuestion, baseTicker)
      : String(baseTicker);
  const contractKey = `${slugKey}:${outcomeLower}`;
  const effectiveTokenId = tokenId ? String(tokenId) : (baseIsOpaque ? baseTicker : null);
  const effectiveVenueSymbol = outcomeMatch ? sym : `${sym}:${resolvedOutcome}`;
  const underlyingId = `src:underlying:event:${slugKey}`;
  const instrumentId = `src:instrument:event:${contractKey}`;
  const marketId = `src:market:mkt:${vLower}:event:${contractKey}`;
  const quoteAnchor = String(quoteSymbol || 'USD').toUpperCase();
  const oracle = resolutionOracle || (
    vLower === 'polymarket'
      ? 'UMA Optimistic Oracle'
      : vLower === 'kalshi'
        ? 'Kalshi CFTC Designated Contract Market'
        : `${String(venueCode).toUpperCase()} Official Resolution`
  );

  return {
    rejected: false,
    isExpired,
    closesAt: effectiveClosesAt,
    underlying: {
      key: underlyingId,
      properties: {
        title: `${displayLabel} 预测事件命题`,
        symbol: slugKey.slice(0, 119),
        kind: 'world_event',
        assetClass: 'prediction_market',
        eventOutcomeSpace: ['YES', 'NO'],
        ...(effectiveClosesAt ? { expectedResolutionAt: effectiveClosesAt } : {}),
      },
    },
    instrument: {
      key: instrumentId,
      properties: {
        title: `${displayLabel} (${resolvedOutcome}) 事件二元合约`,
        underlyingRef: underlyingId,
        quoteUnderlyingRef: `src:underlying:${quoteAnchor}`,
        productKind: 'event_contract',
        payoffShape: 'binary_event',
        status: isExpired ? 'settled' : 'trading',
        predictionSpec: {
          eventId: slugKey.slice(0, 400),
          marketId: baseTicker.slice(0, 400),
          outcomeId: resolvedOutcome.slice(0, 400),
          ...(conditionId ? { conditionId: String(conditionId).slice(0, 200) } : {}),
          ...(effectiveTokenId ? { tokenId: effectiveTokenId.slice(0, 200) } : {}),
          resolutionOracle: oracle,
          ...(resolutionSource ? { resolutionSource: String(resolutionSource).slice(0, 400) } : {}),
          ruleBasisRiskLevel: 'medium',
          ...(effectiveClosesAt ? { closesAt: effectiveClosesAt } : {}),
          resolutionState: isExpired ? 'settled' : 'open',
        },
      },
    },
    market: {
      key: marketId,
      properties: {
        title: `${String(venueCode).toUpperCase()} ${displayLabel} (${resolvedOutcome}) 事件盘口`,
        venueRef: venueId,
        instrumentRef: instrumentId,
        venueSymbol: effectiveVenueSymbol,
        marketMechanism: vLower === 'polymarket' ? 'ctf_clob' : 'order_book',
        timeRegime: 'continuous_clob',
        status: isExpired ? 'delisted' : 'trading',
        contractSpec: {
          contractMultiplier: '1',
          settlementAssetId: vLower === 'polymarket' ? 'USDC' : quoteAnchor,
          quoteCurrency: vLower === 'polymarket' ? 'USDC' : quoteAnchor,
          marginMode: 'event_binary',
        },
      },
    },
  };
}

/**
 * Builds canonical, non-sparse MondayV3 Market-domain records (`Underlying`, quote `SettlementUnit`,
 * `Instrument` with populated `derivativeSpec`, and venue `Market` with populated `contractSpec`) for
 * a linear perpetual contract.
 *
 * Notice:
 * - When `unifyInstrument: true` is set, cross-venue contracts with differing multipliers, quote stablecoins,
 *   or funding cadences (`Binance 1000PEPEUSDT`, `Bitget PEPEUSDT`, `Hyperliquid kPEPE`) converge cleanly onto
 *   one venue-agnostic benchmark `Instrument` (`src:instrument:perpetual:${baseSym}-${quoteAnchor}` with 1x benchmark
 *   `derivativeSpec`), while each venue `Market` records its exact `contractMultiplier`, `settlementAssetId`, and
 *   `fundingIntervalSeconds` inside `Market.contractSpec`.
 * - When `unifyInstrument: false` (default), `instrumentId` disambiguates `instCode` and `settleSym`.
 */
export function buildCanonicalLinearPerpRecords({
  venueId,
  venueCode,
  venueSymbol,
  quoteSymbol,
  canonicalQuoteAnchor,
  unifyInstrument = false,
  fundingIntervalSeconds = 28_800,
  feePpm,
  precisionSpec,
  midPrice,
  priceSeriesId,
  fundingSeriesId,
  status = 'trading',
}) {
  if (!venueId || !venueCode || !venueSymbol) {
    throw new Error('venueId, venueCode, and venueSymbol are required to build linear perpetual records');
  }
  const unwrapped = unwrapQuotedAssetMultiplier(venueSymbol, { stripQuote: true });
  const baseSym = unwrapped.canonicalSymbol;
  const settleSym = String(quoteSymbol || unwrapped.detectedQuote || 'USDT').toUpperCase();
  const quoteAnchor = String(canonicalQuoteAnchor || (unifyInstrument ? 'USD' : settleSym)).toUpperCase();
  const mult = unwrapped.contractMultiplier;
  const instCode = unifyInstrument ? baseSym : (mult !== '1' ? `${mult}${baseSym}` : baseSym);
  const instSettle = unifyInstrument ? quoteAnchor : settleSym;
  const instMult = unifyInstrument ? '1' : mult;

  const underlyingId = `src:underlying:${baseSym}`;
  const quoteAnchorId = `src:underlying:${quoteAnchor}`;
  const settleUnderlyingId = `src:underlying:${settleSym}`;
  const quoteUnitId = canonicalVenueSettlementUnitId(venueCode, settleSym);
  const instrumentId = `src:instrument:perpetual:${instCode}-${instSettle}`;
  const marketId = canonicalPerpMarketId(venueCode, venueSymbol);
  const resolvedPrecision = precisionSpec
    ? derivePerpPrecisionSpec({ midPrice, explicitPrecision: precisionSpec })
    : (midPrice !== undefined ? derivePerpPrecisionSpec({ midPrice }) : null);
  const resolvedPriceSeriesId = priceSeriesId || canonicalPerpPriceSeriesId(venueCode, venueSymbol);
  const resolvedFundingSeriesId = fundingSeriesId || canonicalPerpFundingSeriesId(venueCode, venueSymbol);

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
      title: unifyInstrument
        ? `${baseSym}/${quoteAnchor} 永续线性标准合约`
        : `${instCode}/${settleSym} 永续线性合约${mult !== '1' ? ` (${mult}x 标的 ${baseSym})` : ''}`,
      underlyingRef: underlyingId,
      quoteUnderlyingRef: quoteAnchorId,
      productKind: 'perpetual',
      payoffShape: 'linear',
      status,
      derivativeSpec: {
        underlyingAssetId: baseSym,
        settlementAssetId: instSettle,
        payoff: 'linear',
        contractMultiplier: instMult,
        ...(!unifyInstrument && Number.isInteger(fundingIntervalSeconds) && fundingIntervalSeconds > 0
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
      contractSpec: {
        contractMultiplier: mult,
        settlementAssetId: settleSym,
        quoteCurrency: settleSym,
        marginMode: 'linear',
        ...(Number.isInteger(fundingIntervalSeconds) && fundingIntervalSeconds > 0
          ? { fundingIntervalSeconds }
          : {}),
      },
      ...(typeof feePpm === 'number' ? { feePpm } : {}),
      ...(resolvedPrecision ? { precisionSpec: resolvedPrecision } : {}),
      priceSeriesRef: { sync: 'market-mid-price', seriesId: resolvedPriceSeriesId, valueKind: 'numeric', unit: 'quote_price' },
      fundingSeriesRef: { sync: 'market-funding-rate-bps-per-hour', seriesId: resolvedFundingSeriesId, valueKind: 'numeric', unit: 'bps_per_hour' },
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
  markets = [],
  nowMs = Date.now(),
} = {}) {
  const violations = [];
  const getProps = (rec) => rec?.properties ?? rec ?? {};
  const getId = (rec, pk) => rec?.key ?? rec?.ref?.id ?? getProps(rec)[pk] ?? 'unknown';

  for (const raw of underlyings) {
    const p = getProps(raw);
    const id = getId(raw, 'underlyingId');
    if (isOpaquePredictionTokenId(id) || isOpaquePredictionTokenId(p.symbol)) {
      violations.push({
        code: 'opaque_prediction_token_underlying',
        type: 'Underlying',
        id,
        detail: `Underlying '${id}' uses an unmapped opaque numeric/hex token ID instead of a canonical asset or event proposition`,
      });
    }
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

  const unitsById = new Map();
  for (const raw of settlementUnits) {
    const p = getProps(raw);
    const id = getId(raw, 'unitId');
    unitsById.set(id, p);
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
    if (p.custodyModel === 'cex_ledger' && !p.custodyVenueRef) {
      violations.push({
        code: 'unscoped_cex_ledger_settlement_unit',
        type: 'SettlementUnit',
        id,
        detail: `CEX ledger SettlementUnit '${id}' must declare custodyVenueRef to enforce per-exchange ledger isolation`,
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
      if (isOpaquePredictionTokenId(id) && (!p.title || isOpaquePredictionTokenId(String(p.title).split(/\s+/)[0]))) {
        violations.push({
          code: 'opaque_prediction_token_instrument',
          type: 'Instrument',
          id,
          detail: `Prediction Instrument '${id}' uses a bare unmapped ERC-1155 token ID without human-readable event metadata`,
        });
      }
      const ps = p.predictionSpec;
      if (!ps || typeof ps !== 'object' || !ps.eventId || !ps.marketId || !ps.outcomeId) {
        violations.push({
          code: 'prediction_missing_spec',
          type: 'Instrument',
          id,
          detail: `Prediction Instrument '${id}' (productKind=${kind}) is missing required predictionSpec`,
        });
      } else if (p.status === 'trading' && ps.closesAt && Date.parse(ps.closesAt) <= nowMs) {
        violations.push({
          code: 'expired_prediction_still_trading',
          type: 'Instrument',
          id,
          detail: `Prediction Instrument '${id}' closed at '${ps.closesAt}' and must not remain status='trading'`,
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

  const seenVenueSymbols = new Map();
  for (const raw of markets) {
    const p = getProps(raw);
    const id = getId(raw, 'marketId');
    if (LEGACY_PERPETUAL_MARKET_KEY_RE.test(String(id))) {
      violations.push({
        code: 'non_canonical_perpetual_market_key',
        type: 'Market',
        id,
        detail: `Market '${id}' uses legacy ':perpetual:' key segment; standardize on '${normalizePerpMarketKey(id)}'`,
      });
    }
    if (p.venueRef && p.venueSymbol) {
      const productBucket = inferMarketProductBucket(id, p.instrumentRef);
      const pairKey = `${p.venueRef}::${productBucket}::${p.venueSymbol}`;
      const prior = seenVenueSymbols.get(pairKey);
      if (prior && prior !== id) {
        violations.push({
          code: 'duplicate_venue_symbol_market',
          type: 'Market',
          id,
          detail: `Duplicate Market '${id}' collides with '${prior}' on (${p.venueRef}, ${p.venueSymbol})`,
        });
      } else {
        seenVenueSymbols.set(pairKey, id);
      }
    }
    if (p.venueRef && p.quoteUnitRef && unitsById.has(p.quoteUnitRef)) {
      const qu = unitsById.get(p.quoteUnitRef);
      if (qu?.custodyModel === 'cex_ledger' && qu.custodyVenueRef && qu.custodyVenueRef !== p.venueRef) {
        violations.push({
          code: 'cross_venue_custody_unit_leak',
          type: 'Market',
          id,
          detail: `Market '${id}' on venue '${p.venueRef}' references CEX SettlementUnit '${p.quoteUnitRef}' custodied by different venue '${qu.custodyVenueRef}'`,
        });
      }
    }
  }

  return { ok: violations.length === 0, violations };
}
