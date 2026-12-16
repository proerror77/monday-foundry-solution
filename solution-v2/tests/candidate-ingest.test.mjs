import assert from 'node:assert/strict';
import { test } from 'node:test';
import { Ontology } from '@mdn-foundry/engine/packages/ontology/model.js';
import { document, KEYS, REFERENCES } from '../ontology/index.mjs';
import { collectTradingDomain, sha256Text } from '../integrations/domain-collectors.mjs';
import { buildWriteDomainRunSql, reconcileDomainSyncRun, validateDomainRows } from '../integrations/domain-store.mjs';
import { syntheticMarketFacts } from './fixtures/market-facts.mjs';

const at = '2026-01-02T00:00:00.000Z';
const model = new Ontology(document);
const sample = () => collectTradingDomain({ records: syntheticMarketFacts(at), complete: false }, { at });

test('observations carry independent clocks and history keys, and do not require a search or paper session', () => {
  for (const type of ['MarketObservation', 'MarketState']) {
    assert.equal(model.object(type).interfaces.Observable.properties.eventAt, 'eventAt');
  }
  const { rows } = sample();
  const market = rows.find(item => item.kind === 'Market');
  const row = rows.find(item => item.kind === 'MarketObservation');
  const { evidenceDigest, eventAt, knownAt } = row.properties;
  row.key = 'src:fact:observation:' + sha256Text([market.key, evidenceDigest]);
  row.properties = { marketObservationId: row.key, marketRef: market.key, title: 'Trade', eventAt, knownAt,
    evidenceDigest, observationKind: 'trade', eventId: '123', price: '1', size: '2', sizeUnit: 'ETH', side: 'buy' };
  validateDomainRows([market, row], 'Trading');
  for (const patch of [
    { eventAt: '2026-01-02T00:00:01.000Z' }, { knownAt: '2999-01-01T00:00:00Z' },
    { size: '0.00' }, { price: '0' }, { sizeUnit: '  ' }, { eventId: ' ' }, { inputAtoms: '1' },
  ]) {
    const invalid = { ...row, properties: { ...row.properties, ...patch } };
    assert.throws(() => validateDomainRows([market, invalid], 'Trading'), /event|trade/);
  }
  for (const field of ['price', 'size', 'eventId', 'sizeUnit', 'side']) {
    const invalid = structuredClone(row);
    delete invalid.properties[field];
    assert.throws(() => validateDomainRows([market, invalid], 'Trading'), /event|trade/);
  }
  assert.ok(!KEYS.some(k => k.type === row.kind));
  assert.ok(REFERENCES.some(k => k.type === row.kind && k.history && k.to === 'Market'));
  assert.ok(KEYS.some(k => k.link === 'OperationalReviewCandidate'));
  assert.ok(KEYS.some(k => k.link === 'OperationalReviewPaperSession'));
});

test('generic Trading ingestion requires consistent quotes, assets and complete cost caveats before SQL', () => {
  const run = sample();
  assert.ok(run.inputs.every(section => section.status === 'ok'));
  assert.ok(buildWriteDomainRunSql(run));
  for (const [kind, patch] of [
    ['SearchRun', { strategyId: 'unrelated' }],
    ['OpportunityCandidate', { executable: true }],
    ['OpportunityCandidate', { costCoverage: 'complete' }],
    ['OpportunityCandidate', { unverifiedCosts: ['inclusion_bid'] }],
    ['OpportunityCandidate', { principalWethWei: '9007199254740993' }],
    ['OpportunityCandidate', { returnWethWei: '100100000000000001' }],
    ['OpportunityCandidate', { gasUnitsEstimate: '100001' }],
    ['OpportunityCandidate', { gasPriceWei: '100000001' }],
    ['OpportunityCandidate', { afterEstimatedGasWei: '90000000000001' }],
    ['OpportunityCandidate', { firstObservationRef: 'missing' }],
    ['MarketObservation', { outputAtoms: '1' }],
    ['MarketObservation', { knownAt: '2026-01-02T00:00:01.000Z' }],
    ['MarketObservation', { evidenceDigest: 'f'.repeat(64) }],
    ['MarketObservation', { blockHash: '0x' + 'c'.repeat(64) }],
    ['MarketObservation', { observationKind: 'trade' }],
    ['Market', { poolId: 'wrong' }],
    ['AssetRepresentation', { nativeId: 'unrelated' }],
    ['Instrument', { venueRef: 'wrong' }],
    ['ProtocolDeployment', { factory: 'wrong' }],
  ]) {
    const invalid = structuredClone(run);
    Object.assign(invalid.rows.find(row => row.kind === kind).properties, patch);
    assert.throws(() => buildWriteDomainRunSql(invalid), kind + '.' + Object.keys(patch)[0]);
  }
  const candidate = run.rows.find(row => row.kind === 'OpportunityCandidate');
  assert.throws(() => validateDomainRows([candidate], 'Trading'), /missing SearchRun/);
});

test('partial imports cannot misattribute quotes or invent paper gains', () => {
  const { rows } = sample();
  for (const kind of ['SearchRun', 'MarketObservation', 'StrategyRunMetrics']) {
    const row = rows.find(item => item.kind === kind);
    assert.throws(() => validateDomainRows([row], 'Trading'), /missing|orphan/);
  }
  const metrics = rows.find(item => item.kind === 'StrategyRunMetrics');
  Object.assign(metrics.properties, { signals: 0, roundTrips: 1000, netUsdt: 5000 });
  assert.throws(() => validateDomainRows(rows, 'Trading'), /paper metrics/);
});

test('reconciliation preserves the first immutable projection and rejects conflicting same-key updates', () => {
  const run = sample();
  const original = reconcileDomainSyncRun([], run).upserts;
  const immutable = ['MarketObservation', 'SearchRun', 'OpportunityCandidate', 'StrategyRunMetrics'];
  const replay = reconcileDomainSyncRun(original, run);
  assert.deepEqual(replay.unchanged, original.filter(row => immutable.includes(row.kind)));
  for (const kind of immutable) {
    const modified = structuredClone(run);
    modified.rows.find(r => r.kind === kind).properties.title = 'Changed fact';
    assert.throws(() => reconcileDomainSyncRun(original, modified), /Immutable market fact conflict/);
  }
});

test('partial public swap batches resolve both units and enforce positive amounts, direction and clocks', () => {
  const rows = sample().rows.filter(r => ['Market', 'AssetRepresentation', 'ProtocolDeployment', 'BlockchainNetwork', 'Instrument'].includes(r.kind));
  const market = rows.find(item => item.kind === 'Market');
  const evidenceDigest = 'e'.repeat(64);
  const key = 'src:fact:observation:' + sha256Text([market.key, evidenceDigest]);
  const properties = {
    marketObservationId: key, title: 'Swap', marketRef: market.key, eventAt: at, knownAt: at, evidenceDigest,
    eventId: 'swap-1', observationKind: 'swap', side: 'buy', blockHash: '0x' + 'a'.repeat(64), blockNumber: '101',
    inputRef: market.properties.quoteRef, outputRef: market.properties.baseRef, inputAtoms: '100', outputAtoms: '50',
  };
  const validate = patch => validateDomainRows([...rows, { kind: 'MarketObservation', key, properties: { ...properties, ...patch } }], 'Trading');
  validate({});
  for (const patch of [
    { outputAtoms: '0' }, { inputRef: 'missing' }, { outputRef: properties.inputRef }, { side: 'sell' },
    { eventAt: '2026-01-02T00:00:01Z' }, { knownAt: '2999-01-01T00:00:00Z' }, { eventId: ' ' },
  ]) assert.throws(() => validate(patch), /event|swap/);
  for (const field of ['inputAtoms', 'outputAtoms', 'inputRef', 'outputRef', 'blockHash', 'blockNumber']) {
    const partial = { ...properties };
    delete partial[field];
    assert.throws(() => validateDomainRows([...rows, { kind: 'MarketObservation', key, properties: partial }], 'Trading'), /swap/);
  }
  rows.find(r => r.kind === 'AssetRepresentation').properties.nativeId = 'wrong';
  assert.throws(() => validate({}), /swap units/);
});

test('generic rejected routes require both ordered quotes and correct gas arithmetic before SQL', () => {
  const run = sample();
  const [candidate] = run.rows.filter(r => r.kind === 'OpportunityCandidate');
  const { detectedAt, gasUnitsEstimate, gasPriceWei } = candidate.properties;
  run.rows = run.rows.filter(r => r !== candidate);
  const search = run.rows.find(r => r.kind === 'SearchRun' && r.properties.strategyId === 'dex_dex');
  const output = run.rows.find(r => r.key === candidate.properties.secondObservationRef);
  output.properties.outputAtoms = String(BigInt(candidate.properties.principalWethWei) + BigInt(gasUnitsEstimate) * BigInt(gasPriceWei));
  Object.assign(search.properties, {
    detectedAt, gasUnitsEstimate, gasPriceWei, afterEstimatedGasWei: '0', rejectionReason: 'gas_exceeds_edge',
  });
  assert.ok(buildWriteDomainRunSql(run));
  assert.throws(() => validateDomainRows([...run.rows, candidate], 'Trading'), /rejected run/);
  for (const key of [search.key, output.key, candidate.properties.firstObservationRef]) {
    assert.throws(() => validateDomainRows(run.rows.filter(r => r.key !== key), 'Trading'), /missing|orphan/);
  }
  for (const field of ['rejectionReason', 'gasPriceWei', 'gasUnitsEstimate', 'afterEstimatedGasWei', 'detectedAt']) {
    const partial = structuredClone(run);
    delete partial.rows.find(r => r.key === search.key).properties[field];
    assert.throws(() => buildWriteDomainRunSql(partial), /incomplete rejection/);
  }
  for (const [kind, patch] of [
    ['SearchRun', { strategyId: 'cross-perp' }],
    ['SearchRun', { policyDigest: 'a'.repeat(64) }],
    ['SearchRun', { rejectionReason: 'no_pool_edge' }],
    ['SearchRun', { afterEstimatedGasWei: '-1' }],
    ['SearchRun', { afterEstimatedGasWei: '1' }],
    ['SearchRun', { afterEstimatedGasWei: '-0' }],
    ['SearchRun', { gasPriceWei: '1' }],
    ['SearchRun', { detectedAt: '2026-01-01T23:59:59Z' }],
    ['SearchRun', { detectedAt: '2026-01-02T00:00:13Z' }],
    ['MarketObservation', { blockHash: '0x' + 'e'.repeat(64) }],
    ['MarketObservation', { outputAtoms: '1' }],
    ['MarketObservation', { evidenceDigest: 'd'.repeat(64) }],
    ['BlockchainNetwork', { chainId: 'eip155:10' }],
    ['Instrument', { venueRef: 'unrelated' }],
  ]) {
    const invalid = structuredClone(run);
    Object.assign(invalid.rows.find(r => r.kind === kind && (kind !== 'SearchRun' || r.key === search.key)).properties, patch);
    assert.throws(() => buildWriteDomainRunSql(invalid), kind + '.' + Object.keys(patch)[0]);
  }
});

test('an orphan cannot reuse the key of a referenced fact of another type', () => {
  const { rows } = sample();
  const run = rows.find(r => r.kind === 'SearchRun');
  const quote = rows.find(r => r.kind === 'MarketObservation');
  for (const [row, key, primaryKey] of [[run, quote.key, 'searchRunId'], [quote, run.key, 'marketObservationId']]) {
    const orphan = { ...row, key, properties: { ...row.properties, [primaryKey]: key } };
    assert.throws(() => validateDomainRows([...rows, orphan], 'Trading'), /orphan/);
  }
});
