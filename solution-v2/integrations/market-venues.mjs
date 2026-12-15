// Public order-book prints. Do not retain wallets, account IDs or user-provided profile fields.
import { isDeepStrictEqual } from 'node:util';
import { sha256Text } from './domain-collectors.mjs';

const providers = {
  binance: ['Binance', 'https://fapi.binance.com/fapi/v1', 'cex', 'ETHUSDT'],
  bybit: ['Bybit', 'https://api.bybit.com/v5/market', 'cex', 'ETHUSDT'],
  bitget: ['Bitget', 'https://api.bitget.com/api/v2/mix/market', 'cex', 'ETHUSDT'],
  okx: ['OKX', 'https://www.okx.com/api/v5', 'cex', 'ETH-USDT-SWAP'],
  aster: ['Aster', 'https://fapi.asterdex.com/fapi/v1', 'dex', 'ETHUSDT'],
  hyperliquid: ['Hyperliquid', 'https://api.hyperliquid.xyz/info', 'dex', 'ETH'],
  lighter: ['Lighter', 'https://mainnet.zklighter.elliot.ai/api/v1', 'dex', 'ETH'],
  polymarket: ['Polymarket', 'https://data-api.polymarket.com/v2', 'dex'],
  kalshi: ['Kalshi', 'https://external-api.kalshi.com/trade-api/v2', 'cex'],
};
const check = (ok, field) => { if (!ok) throw new Error('Invalid public market ' + field); };
const probability = s => typeof s === 'string' && /^(?:0(?:\.\d+)?|1(?:\.0+)?)$/.test(s);
const decimal = s => typeof s === 'string' && /^\d+(\.\d+)?$/.test(s) && /[1-9]/.test(s);
const id = s => typeof s === 'string' && /^[a-zA-Z0-9_-]{1,120}$/.test(s);
const hash = s => typeof s === 'string' && /^0x[0-9a-f]{64}$/.test(s);
const iso = s => typeof s === 'string' && /^\d{4}-\d\d-\d\dT.+(?:Z|[+-]\d\d:\d\d)$/.test(s) && Number.isFinite(Date.parse(s));

function print(tradeId, time, price, size, side, unit = 'ETH') {
  check(id(tradeId) || (Number.isSafeInteger(tradeId) && tradeId > 0), 'trade ID');
  check(typeof time === 'number' ? Number.isSafeInteger(time) : /^\d{13}$/.test(time), 'timestamp');
  check(Number(time) >= 1e12 && Number(time) < 1e13, 'timestamp units');
  check(decimal(price) && decimal(size) && ['buy', 'sell'].includes(side), 'price, size or side');
  return { tradeId: String(tradeId), executedAt: new Date(Number(time)).toISOString(), price, size, sizeUnit: unit, takerSide: side };
}

async function perpetual(slug, read, url) {
  if (slug === 'binance' || slug === 'aster') {
    const info = await read(url + '/exchangeInfo');
    const p = info.symbols.find(x => x.symbol === 'ETHUSDT');
    check(p?.contractType === 'PERPETUAL' && p.baseAsset === 'ETH' && p.quoteAsset === 'USDT' && p.marginAsset === 'USDT', 'perpetual');
    const [t] = await read(url + '/trades?symbol=ETHUSDT&limit=1');
    check(typeof t?.isBuyerMaker === 'boolean', 'buyer maker');
    return print(t.id, t.time, t.price, t.qty, t.isBuyerMaker ? 'sell' : 'buy');
  }
  if (slug === 'bybit') {
    const r = await read(url + '/recent-trade?category=linear&symbol=ETHUSDT&limit=1');
    const t = r.result?.list?.[0];
    check(r.retCode === 0 && r.result?.category === 'linear' && t?.symbol === 'ETHUSDT', 'Bybit product');
    return print(t.execId, t.time, t.price, t.size, t.side.toLowerCase());
  }
  if (slug === 'bitget') {
    const r = await read(url + '/fills?symbol=ETHUSDT&productType=USDT-FUTURES&limit=1');
    const t = r.data?.[0];
    check(r.code === '00000' && t?.symbol === 'ETHUSDT', 'Bitget product');
    return print(t.tradeId, t.ts, t.price, t.size, t.side);
  }
  if (slug === 'okx') {
    const info = await read(url + '/public/instruments?instType=SWAP&instId=ETH-USDT-SWAP');
    const p = info.data?.[0];
    check(info.code === '0' && p?.instId === 'ETH-USDT-SWAP' && p.instType === 'SWAP' && p.ctType === 'linear'
      && p.ctValCcy === 'ETH' && p.settleCcy === 'USDT' && p.ctMult === '1' && decimal(p.ctVal), 'OKX multiplier');
    const r = await read(url + '/market/trades?instId=ETH-USDT-SWAP&limit=1');
    const t = r.data?.[0];
    check(r.code === '0' && t?.instId === p.instId, 'OKX product');
    return { ...print(t.tradeId, t.ts, t.px, t.sz, t.side, 'contracts'), contractMultiplier: p.ctVal };
  }
  if (slug === 'hyperliquid') {
    const [t] = await read(url, { type: 'recentTrades', coin: 'ETH' });
    check(t?.coin === 'ETH' && ['A', 'B'].includes(t.side), 'Hyperliquid product');
    return print(t.tid, t.time, t.px, t.sz, t.side === 'A' ? 'sell' : 'buy');
  }
  check(slug === 'lighter', 'venue');
  const r = await read(url + '/recentTrades?market_id=0&limit=1');
  const t = r.trades?.[0];
  check(r.code === 200 && t?.market_id === 0 && t.market_symbol === 'ETH' && t.market_kind === 'perps'
    && typeof t.is_maker_ask === 'boolean', 'Lighter product');
  return { ...print(t.trade_id_str, t.timestamp, t.price, t.size, t.is_maker_ask ? 'buy' : 'sell'), marketId: 0 };
}

async function polymarket(read, url) {
  const t = (await read(url + '/trades?limit=1')).data?.[0];
  check(hash(t?.transaction_hash) && hash(t.condition_id) && /^\d{1,78}$/.test(t.token_id)
    && Number.isSafeInteger(t.timestamp) && Number.isInteger(t.outcome_index), 'Polymarket transaction');
  const markets = await read('https://gamma-api.polymarket.com/markets?condition_ids=' + t.condition_id);
  const m = markets.find(x => x.conditionId === t.condition_id);
  const event = t.event_slug ? m?.events?.find(e => e.slug === t.event_slug) : m?.events?.length === 1 && m.events[0];
  check(event && id(event.id) && id(m.id) && m.slug === t.slug && m.description?.trim(), 'Polymarket event');
  const outcomes = JSON.parse(m.outcomes), tokens = JSON.parse(m.clobTokenIds);
  // Some v2 prints report 999 instead of an outcome index. Bind by unique token and exact Gamma outcome.
  check(Array.isArray(outcomes) && Array.isArray(tokens) && outcomes.length === tokens.length
    && new Set(tokens).size === tokens.length, 'Polymarket tokens');
  const index = tokens.indexOf(t.token_id);
  check(index >= 0 && (t.outcome_index === 999 || t.outcome_index === index)
    && outcomes[index] === t.outcome && t.outcome?.trim(), 'Polymarket outcome');
  const predictionSpec = {
    eventId: event.id, marketId: m.id, conditionId: t.condition_id, tokenId: t.token_id, outcomeId: t.outcome,
    rulesDigest: sha256Text(m.description), ...(m.resolutionSource?.trim() && { resolutionSource: m.resolutionSource }),
  };
  // Data API v2 supplies no fill ID. This locates an observed transaction/token, not a unique fill.
  check(['BUY', 'SELL'].includes(t.side) && t.timestamp >= 1e9 && t.timestamp < 1e10
    && typeof t.price === 'number' && typeof t.size === 'number', 'Polymarket print');
  const trade = { price: String(t.price), size: String(t.size), sizeUnit: 'shares', reportedSide: t.side, reportedOutcomeIndex: t.outcome_index,
    // Gamma endDate can precede trades while the market still accepts orders.
    ...(iso(m.endDate) && { gammaEndDate: m.endDate }), executedAt: new Date(t.timestamp * 1000).toISOString() };
  return { ...trade, tradeId: t.transaction_hash + ':' + t.token_id, transactionHash: t.transaction_hash, predictionSpec };
}

async function kalshi(read, url) {
  // Exclude multivariate bundles. Their component rules cannot be inferred from a binary quote.
  const t = (await read(url + '/markets/trades?limit=30')).trades?.find(x => id(x.ticker) && !x.ticker.startsWith('KXMVE'));
  const outcome = t?.taker_outcome_side;
  check(id(t?.ticker) && id(t.trade_id) && ['yes', 'no'].includes(outcome) && iso(t.created_time), 'Kalshi trade');
  const { market: m } = await read(url + '/markets/' + t.ticker);
  check(m?.ticker === t.ticker && m.market_type === 'binary' && !m.mve_collection_ticker && !m.mve_selected_legs?.length && id(m.event_ticker)
    && m.rules_primary?.trim() && iso(m.close_time), 'Kalshi event');
  const predictionSpec = {
    marketId: t.ticker, eventId: m.event_ticker, outcomeId: outcome, closesAt: m.close_time,
    rulesDigest: sha256Text([m.rules_primary, m.rules_secondary ?? '']),
  };
  return {
    tradeId: t.trade_id, executedAt: t.created_time, price: t[outcome + '_price_dollars'],
    size: t.count_fp, sizeUnit: 'contracts', predictionSpec,
  };
}

function project(slug, sample) {
  const [vendor, source, exchangeModel, symbol] = providers[slug];
  const venueId = 'src:market:' + slug;
  const venue = { venueId, title: vendor, kind: 'exchange', exchangeModel,
    ...(exchangeModel === 'cex' && { settlementModel: slug === 'kalshi' ? 'clearing' : 'internal_ledger' }) };
  const common = { venueRef: venueId, marketMechanism: 'order_book', pricingModel: 'order_book' };
  check((symbol ? decimal(sample.price) : probability(sample.price)) && decimal(sample.size) && iso(sample.executedAt), 'observation');
  let instrument;
  if (symbol) {
    const byContract = slug === 'okx';
    check(id(sample.tradeId) && ['buy', 'sell'].includes(sample.takerSide)
      && sample.sizeUnit === (byContract ? 'contracts' : 'ETH') && (!byContract || decimal(sample.contractMultiplier))
      && (slug !== 'lighter' || sample.marketId === 0), 'perpetual observation');
    const baseAssetId = slug + ':ETH';
    const quoteAssetId = slug + (slug === 'lighter' ? ':USD' : ':USDT');
    const settlementAssetId = ['lighter', 'hyperliquid'].includes(slug) ? slug + ':USDC' : quoteAssetId;
    instrument = {
      ...common, instrumentId: venueId + ':perpetual:' + symbol, symbol, title: vendor + ' ETH perpetual',
      productKind: 'perpetual', baseAssetId, quoteAssetId,
      derivativeSpec: { underlyingAssetId: baseAssetId, settlementAssetId,
        // Hyperliquid pays USDT-denominated ETH PnL in USDC without an FX conversion.
        payoff: slug === 'hyperliquid' ? 'quanto' : 'linear',
        ...(byContract && { contractMultiplier: sample.contractMultiplier }) },
    };
  } else {
    const p = sample.predictionSpec;
    check(id(p?.marketId) && id(p.eventId) && p.outcomeId?.trim() && hash('0x' + p.rulesDigest), 'event contract');
    const poly = slug === 'polymarket';
    if (poly) {
      check(!Object.hasOwn(p, 'closesAt') && hash(p.conditionId) && /^\d{1,78}$/.test(p.tokenId) && hash(sample.transactionHash)
        && sample.tradeId === sample.transactionHash + ':' + p.tokenId && sample.sizeUnit === 'shares'
        && ['BUY', 'SELL'].includes(sample.reportedSide), 'outcome token');
    } else check(id(sample.tradeId) && ['yes', 'no'].includes(p.outcomeId) && sample.sizeUnit === 'contracts', 'binary contract');
    const contract = poly ? p.tokenId : p.marketId + ':' + p.outcomeId;
    instrument = {
      ...common, instrumentId: venueId + ':' + contract, symbol: contract, title: vendor + ' ' + p.marketId + ' ' + p.outcomeId,
      productKind: 'event_contract', predictionSpec: p, quoteAssetId: slug + ':USD',
    };
  }
  return { venue, instrument, observation: { ...sample, instrumentId: instrument.instrumentId }, source, vendor };
}

export const venueReaders = Object.freeze(Object.fromEntries(Object.keys(providers).map(slug => [slug, async read => {
  const url = providers[slug][1];
  const sample = slug === 'polymarket' ? await polymarket(read, url)
    : slug === 'kalshi' ? await kalshi(read, url) : await perpetual(slug, read, url);
  return project(slug, sample);
}])));

export function verifyVenueIdentity(venue, instrument, observation) {
  const slug = venue.venueId?.split(':')[2];
  check(Object.hasOwn(venueReaders, slug), 'venue identity');
  const expected = project(slug, observation);
  check(isDeepStrictEqual(venue, expected.venue) && isDeepStrictEqual(instrument, expected.instrument)
    && observation.instrumentId === instrument.instrumentId, 'instrument identity');
  return slug;
}
