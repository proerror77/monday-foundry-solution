import assert from 'node:assert/strict';
import { test } from 'node:test';
import { Ontology } from '@mdn-foundry/engine/packages/ontology/model.js';
import { document } from '../ontology/index.mjs';
import { venueReaders, verifyVenueIdentity } from '../integrations/market-venues.mjs';

const model = new Ontology(document);
const time = 1781000100000;
const stamp = new Date(time).toISOString();
const product = { symbol: 'ETHUSDT', baseAsset: 'ETH', quoteAsset: 'USDT', marginAsset: 'USDT', contractType: 'PERPETUAL' };
const spot = { id: 232, time, price: '1200.23', qty: '2.0', isBuyerMaker: true };
const instId = 'ETH-USDT-SWAP';
const okx = { instId, instType: 'SWAP', ctType: 'linear', ctValCcy: 'ETH', settleCcy: 'USDT', ctMult: '1', ctVal: '0.1' };
const perpetuals = {
  binance: [{ symbols: [product] }, [spot]],
  aster: [{ symbols: [product] }, [spot]],
  bybit: [{ retCode: 0, result: { category: 'linear', list: [{ symbol: 'ETHUSDT', price: '123', size: '1', side: 'Buy', execId: 'p1', time: String(time) }] } }],
  bitget: [{ code: '00000', data: [{ symbol: 'ETHUSDT', tradeId: '987654321012345678', ts: String(time), price: '1', size: '1', side: 'sell' }] }],
  okx: [{ code: '0', data: [okx] }, { code: '0', data: [{ instId, tradeId: '55', px: '1.2', sz: '2', ts: String(time), side: 'buy' }] }],
  hyperliquid: [[{ coin: 'ETH', side: 'B', tid: 987, px: '1000', sz: '0.12345', time, users: ['private'] }]],
  lighter: [{ code: 200, trades: [{ market_id: 0, market_symbol: 'ETH', market_kind: 'perps', is_maker_ask: true,
    price: '1234', size: '1', timestamp: time, trade_id_str: '32', ask_account_id: 'private' }] }],
};

async function sample(slug, inputs) {
  let index = 0;
  const row = await venueReaders[slug](async () => inputs[index++]);
  assert.equal(index, inputs.length);
  const { venue, instrument, observation } = row;
  model.parseObject({ type: 'ExecutionVenue', id: venue.venueId }, venue);
  model.parseObject({ type: 'Instrument', id: instrument.instrumentId }, instrument);
  assert.equal(verifyVenueIdentity(venue, instrument, observation), slug);
  assert.ok(!JSON.stringify(row).includes('private'));
  return row;
}

test('all seven ETH perpetuals retain native units, quote asset and settlement terms', async () => {
  for (const [slug, inputs] of Object.entries(perpetuals)) {
    const { venue, instrument, observation } = await sample(slug, inputs);
    assert.equal(instrument.productKind, 'perpetual');
    assert.equal(instrument.marketMechanism, 'order_book');
    assert.equal(observation.executedAt, stamp);
    assert.equal(observation.sizeUnit, slug === 'okx' ? 'contracts' : 'ETH');
    if (slug === 'okx') assert.equal(instrument.derivativeSpec.contractMultiplier, '0.1');
    if (slug === 'hyperliquid') {
      assert.equal(instrument.quoteAssetId, 'hyperliquid:USDT');
      assert.equal(instrument.derivativeSpec.settlementAssetId, 'hyperliquid:USDC');
      assert.equal(instrument.derivativeSpec.payoff, 'quanto');
    }
    if (slug === 'bitget') assert.equal(observation.tradeId, '987654321012345678');
    for (const change of [{ productKind: 'spot' }, { quoteAssetId: 'other' }, { poolId: 'pool' }]) {
      assert.throws(() => verifyVenueIdentity(venue, { ...instrument, ...change }, observation), /identity/);
    }
  }
});

test('reject spot trades, other instruments, malformed amounts and timestamp units', async () => {
  await assert.rejects(sample('binance', [{ symbols: [{ ...product, contractType: 'SPOT' }] }]), /perpetual/);
  await assert.rejects(sample('okx', [{ code: '0', data: [{ ...okx, ctValCcy: 'BTC' }] }]), /multiplier/);
  for (const patch of [{ qty: '0' }, { time: time / 1000 }, { price: '1e6' }, { id: 2 ** 53 }]) {
    await assert.rejects(sample('aster', [{ symbols: [product] }, [{ ...spot, ...patch }]]), /Invalid/);
  }
  await assert.rejects(sample('hyperliquid', [[{ ...perpetuals.hyperliquid[0][0], coin: 'BTC' }]]), /Hyperliquid/);
  await assert.rejects(sample('lighter', [{ code: 200, trades: [{ ...perpetuals.lighter[0].trades[0], market_id: 1 }] }]), /Lighter/);
  await assert.rejects(sample('bitget', [{ code: 'error' }]), /Bitget/);
  await assert.rejects(sample('bybit', [{ retCode: 0, result: { category: 'spot' } }]), /Bybit/);
});

const condition = '0x' + '1'.repeat(64);
const trade = { transaction_hash: '0x' + '2'.repeat(64), condition_id: condition, token_id: '98', timestamp: time / 1000,
  size: 20, price: 0.21, side: 'BUY', slug: 'rain', event_slug: '', outcome: 'Down', outcome_index: 999, proxy_wallet: 'private' };
const market = { conditionId: condition, id: '42', slug: 'rain', events: [{ id: '40', slug: 'weather' }],
  description: 'Rainfall under a threshold', outcomes: '["Up","Down"]', clobTokenIds: '["97","98"]' };

test('Polymarket verifies token and outcome against Gamma even for index 999', async () => {
  const { instrument, observation } = await sample('polymarket', [{ data: [trade] }, [market]]);
  assert.equal(instrument.predictionSpec.eventId, '40');
  assert.equal(instrument.predictionSpec.tokenId, '98');
  assert.equal(observation.reportedSide, 'BUY');
  assert.equal(observation.takerSide, undefined);
  for (const patch of [{ outcome: 'Up' }, { outcome_index: 0 }, { event_slug: 'wind' }, { price: 1.01 }]) {
    await assert.rejects(sample('polymarket', [{ data: [{ ...trade, ...patch }] }, [market]]), /Invalid/);
  }
  await assert.rejects(sample('polymarket', [{ data: [trade] }, [{ ...market, clobTokenIds: '["98","98"]' }]]), /tokens/);
});

test('Polymarket Gamma endDate can pass while the market still accepts orders', async () => {
  const gamma = { ...market, id: '668328', endDate: '2025-11-24T04:59:00Z', acceptingOrders: true, closed: false };
  const { venue, instrument, observation } = await sample('polymarket', [{ data: [trade] }, [gamma]]);
  assert.ok(Date.parse(gamma.endDate) < Date.parse(observation.executedAt));
  assert.equal(observation.gammaEndDate, gamma.endDate);
  assert.ok(!Object.hasOwn(instrument.predictionSpec, 'closesAt'));
  const predictionSpec = { ...instrument.predictionSpec, closesAt: gamma.endDate };
  assert.throws(() => verifyVenueIdentity(venue, { ...instrument, predictionSpec }, { ...observation, predictionSpec }), /outcome token/);
});

test('Kalshi selects a simple binary trade, binds the taker outcome and checks endpoint prices', async () => {
  const t = { ticker: 'PROBE-A', taker_outcome_side: 'no', trade_id: '123', created_time: stamp, yes_price_dollars: '0.8000',
    no_price_dollars: '0.2000', count_fp: '10.00' };
  const k = { ticker: t.ticker, market_type: 'binary', event_ticker: 'PROBE', rules_primary: 'rain', close_time: stamp };
  for (const price of ['0.0000', '0.2000', '1.0000']) {
    const { instrument, observation } = await sample('kalshi', [{ trades: [{ ticker: 'KXMVECROSSCATEGORY-X' }, { ...t, no_price_dollars: price }] }, { market: k }]);
    assert.equal(instrument.predictionSpec.outcomeId, 'no');
    assert.equal(instrument.predictionSpec.closesAt, k.close_time);
    assert.equal(observation.price, price);
  }
  for (const patch of [{ ticker: 'X' }, { mve_collection_ticker: 'combo' }, { rules_primary: '' }]) {
    await assert.rejects(sample('kalshi', [{ trades: [t] }, { market: { ...k, ...patch } }]), /event/);
  }
  await assert.rejects(sample('kalshi', [{ trades: [{ ...t, no_price_dollars: '1.0001' }] }, { market: k }]), /observation/);
});
