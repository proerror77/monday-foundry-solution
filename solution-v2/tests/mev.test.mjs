import assert from 'node:assert/strict';
import { test } from 'node:test';
import { Ontology } from '@mdn-foundry/engine/packages/ontology/model.js';
import { document } from '../ontology/index.mjs';

const model = new Ontology(document);
const parse = (type, values) => model.parseObject({ type, id: 'id' }, {
  [model.object(type).primaryKey]: 'id', title: type, ...values,
});
const order = values => parse('Order', { externalOrderId: 'external', ledgerRef: 'ledger', ...values });
const fill = values => parse('Fill', { externalFillId: 'external', ledgerRef: 'ledger', ...values });
const evidence = { source: 'ledger:entry', knownAt: '2026-01-01T00:01:00Z' };
const amount = { assetId: 'chain:token', atoms: '900719925474099312345', decimals: 18 };

test('venue, mechanism and instrument are independent; existing ledger summaries still parse', () => {
  order({});
  fill({});
  parse('ExecutionVenue', { kind: 'exchange', exchangeModel: 'cex' });
  parse('ExecutionVenue', { kind: 'exchange', exchangeModel: 'dex', chainId: 'chain:1', protocolId: 'protocol' });
  for (const marketMechanism of ['order_book', 'amm']) {
    parse('Instrument', { symbol: 'pair', marketMechanism, productKind: 'spot', baseAssetId: 'chain:a', quoteAssetId: 'chain:b', poolId: 'pool' });
  }
  assert.throws(() => parse('Instrument', { symbol: 'pair', marketMechanism: 'dex' }));
  order({ side: 'sell', orderStatus: 'partially_filled', requestedAmount: amount, knownAt: evidence.knownAt });
  order({ side: 'sell', orderStatus: 'cancelled' });
  fill({ liquidityRole: 'maker' });
  assert.throws(() => fill({ liquidityRole: 'amm' }));
});

test('a derivative fill records contract quantity and quote price without claiming spot settlement', () => {
  const quantity = { assetId: 'venue:contract', atoms: '2', decimals: 0 };
  const price = { assetId: 'venue:quote', atoms: '300025', decimals: 2 };
  parse('Instrument', { symbol: 'contract', productKind: 'perpetual', marketMechanism: 'order_book' });
  order({ orderType: 'limit', side: 'buy', limitPrice: price, requestedAmount: quantity });
  const execution = { ...evidence, quantity, price, executedAt: '2026-01-01T00:00:00Z' };
  const result = fill({ execution, liquidityRole: 'taker' });
  assert.deepEqual(result.execution, execution);
  assert.equal(result.settlement, undefined);
  assert.throws(() => fill({ execution: { ...execution, price: 3000.25 } }));
});

test('a declared method, inferred grouping and observed searcher have separate evidence', () => {
  parse('Strategy', { owner: 'owner', mevFamily: 'cex_dex' });
  assert.throws(() => parse('Strategy', { owner: 'owner', mevFamily: 'swap' }));
  const leg = { ...evidence, groupId: 'group', legIndex: 0, role: 'swap', basis: 'inferred', bundleId: 'bundle', triggerTransactionId: 'trigger' };
  const searcher = { ...evidence, searcherId: 'searcher', basis: 'observed' };
  order({ mevLeg: leg, searcherAttribution: searcher });
  order({ mevLeg: { ...evidence, groupId: 'group', legIndex: 1, role: 'cex_hedge', basis: 'observed' } });
  assert.throws(() => order({ mevLeg: { ...leg, knownAt: undefined } }));
  assert.throws(() => order({ searcherAttribution: { ...searcher, basis: undefined } }));
  assert.throws(() => order({ searcherAttribution: { ...searcher, source: undefined } }));
});

test('inclusion carries its block position even after reorg; pending cannot claim a receipt', () => {
  const pending = { ...evidence, chainId: 'chain:1', transactionId: 'tx', inclusion: 'pending' };
  const receipt = { ...pending, inclusion: 'included', blockHash: 'hash', blockNumber: 100, transactionIndex: 1, outcome: 'reverted' };
  order({ chainTransaction: pending });
  order({ chainTransaction: receipt });
  order({ chainTransaction: { ...receipt, inclusion: 'reorged', outcome: 'success' } });
  assert.throws(() => order({ chainTransaction: { ...pending, outcome: 'success' } }));
  assert.throws(() => order({ chainTransaction: { ...receipt, transactionIndex: -1 } }));
  assert.throws(() => order({ chainTransaction: { ...receipt, blockHash: undefined } }));
});

test('settlement and debits preserve integer units and the time the source reported them', () => {
  const settlement = { ...evidence, paid: amount, received: { assetId: 'chain:quote', atoms: '100', decimals: 6 },
    executedAt: '2026-01-01T00:00:00Z', poolId: 'pool', logIndex: 4 };
  assert.deepEqual(fill({ settlement }).settlement, settlement);
  const fee = { ...evidence, kind: 'network_fee', amount };
  assert.deepEqual(order({ executionCosts: [fee] }).executionCosts, [fee]);
  for (const atoms of [1.5, 123, '-1', '1e18', '3.14']) {
    assert.throws(() => fill({ settlement: { ...settlement, paid: { ...amount, atoms } } }));
  }
  assert.throws(() => order({ executionCosts: [{ ...fee, amount: { atoms: '123' } }] }));
  assert.throws(() => order({ executionCosts: [{ ...fee, kind: 'estimated_profit' }] }));
  assert.throws(() => fill({ settlement: { ...settlement, knownAt: 'yesterday' } }));
});
