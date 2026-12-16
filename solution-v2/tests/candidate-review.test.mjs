import assert from 'node:assert/strict';
import { test } from 'node:test';
import { Ontology, validator } from '@mdn-foundry/engine/packages/ontology/model.js';
import { AUTOMATE_RULES } from '../automate/rules.mjs';
import { register } from '../implementation.mjs';
import { syntheticMarketFacts } from './fixtures/market-facts.mjs';
import { poolRoundtripSource } from '../integrations/market-opportunities.mjs';
import { document } from '../ontology/index.mjs';

const model = new Ontology(document);
const { handlers } = register();
const detectedAt = '2026-01-03T00:00:00.000Z';
const sample = syntheticMarketFacts(detectedAt);
const baseline = sample.OpportunityCandidate[0];
const digest = baseline.evidenceDigest;
const candidate = { type: 'OpportunityCandidate', id: baseline.opportunityCandidateId };
const [first, second] = [baseline.firstObservationRef, baseline.secondObservationRef];
const unverifiedCosts = baseline.unverifiedCosts;

function fixture(network = 'ethereum') {
  const rows = structuredClone(sample);
  const source = poolRoundtripSource(network);
  if (network !== 'ethereum') {
    const { chainId, factory, weth, usdc, pools } = source;
    rows.BlockchainNetwork[0].chainId = chainId;
    Object.assign(rows.ExecutionVenue[0], { chainId, protocolId: factory });
    Object.assign(rows.ProtocolDeployment[0], { factory, protocolId: factory });
    rows.OpportunityCandidate[0].unverifiedCosts = source.unverifiedCosts;
    const [baseAssetId, quoteAssetId] = [weth, usdc].map(a => chainId + '/erc20:' + a);
    rows.AssetRepresentation[0].nativeId = baseAssetId;
    rows.AssetRepresentation[1].nativeId = quoteAssetId;
    for (const [i, market] of rows.Market.entries()) {
      market.poolId = pools[market.feePpm];
      Object.assign(rows.Instrument[i], { poolId: market.poolId, baseAssetId, quoteAssetId });
    }
  }
  // Use an odd wei beyond floating-point precision for the accounting check.
  const returnWethWei = '100000000000500001';
  rows.MarketObservation[1].outputAtoms = returnWethWei;
  Object.assign(rows.OpportunityCandidate[0], { gasPriceWei: '3', afterEstimatedGasWei: '200001', returnWethWei });
  const records = new Map();
  const links = [];
  const add = (ref, properties) => {
    assert.ok(!records.has(ref.id), 'no duplicate creates');
    records.set(ref.id, { ref, properties: model.parseObject(ref, properties) });
  };
  for (const [type, entries] of Object.entries(rows)) {
    for (const entry of entries) add({ type, id: entry[model.object(type).primaryKey] }, entry);
  }
  const graph = {
    async read(ref) {
      const record = records.get(ref.id);
      if (!record) throw Object.assign(new Error('Not found'), { name: 'NotFound' });
      assert.deepEqual(record.ref, ref);
      return record;
    },
    async create(ref, properties) {
      assert.equal(ref.type, 'OperationalReview');
      add(ref, properties);
    },
    async link(edge) { links.push(edge); },
  };
  const context = { objects: graph, edit: (ref, callback) => callback(graph) };
  return {
    records, links, context,
    guard: () => handlers.get('CandidateEvidenceIsConsistent')({ candidate }, context),
    compare: assumedGasPriceWei => handlers.get('CompareCandidateGas')({ candidate, assumedGasPriceWei }, context),
    review: () => handlers.get('ReviewOpportunityCandidate')({ candidate }, context),
  };
}

test('compare a hypothetical price in integer wei without changing the quote or claiming verified profit', async () => {
  const { compare, guard, records } = fixture();
  const before = structuredClone(records);
  assert.equal(await guard(), true);
  const result = await compare('6');
  const fn = model.functions.get('CompareCandidateGas');
  assert.deepEqual(validator(fn.returns).parse(result), {
    evidenceDigest: digest, baselineGasPriceWei: '3', assumedGasPriceWei: '6', baselineResidualWei: '200001',
    hypotheticalResidualWei: '-99999', costCoverage: 'partial', unverifiedCosts, executable: false,
  });
  assert.equal((await compare('1')).hypotheticalResidualWei, '400001');
  for (const x of [undefined, '0', '-1', 3, '03', '3.5', '1e3', '9'.repeat(79)]) await assert.rejects(compare(x));
  assert.deepEqual(records, before);
});

test('Automate binds only the candidate. The review is linked, pending and idempotent', async () => {
  const spec = AUTOMATE_RULES.find(rule => rule.name === 'ReviewPartialCandidateCosts');
  assert.equal(spec.rule.enabled, true);
  assert.deepEqual(spec.rule.query, { type: candidate.type, where: { costCoverage: 'partial', executable: false } });
  assert.deepEqual(spec.workflow.steps, [
    { name: 'ReviewCosts', action: 'ReviewOpportunityCandidate', input: { candidate: { object: true } } },
  ]);
  const action = model.actions.get('ReviewOpportunityCandidate');
  assert.equal(action.submissionCriteria[0].function, 'CandidateEvidenceIsConsistent');
  assert.equal(action.effects, undefined);
  assert.throws(() => validator(action.parameters).parse({ candidate, executable: true }));
  const { review, records, links } = fixture();
  const size = records.size;
  await review();
  await review();
  const ref = { type: 'OperationalReview', id: 'candidate-review:' + digest };
  assert.deepEqual(links, [{ type: 'OperationalReviewCandidate', from: ref, to: candidate }]);
  const r = records.get(ref.id).properties;
  assert.equal(r.candidateRef, candidate.id);
  assert.equal(r.outcome, 'pending_review');
  assert.equal(r.deploymentRef, undefined);
  assert.match(r.assessment, /Hypothetical at 6 wei: -99999/);
  assert.equal(records.size, size + 1);
  r.assessment = 'changed';
  await assert.rejects(review(), /Conflicting/);
});

async function rejectInAllPaths(scenario, id, patch) {
  const { records, guard, compare, review, links } = scenario;
  Object.assign(records.get(id).properties, patch);
  const before = structuredClone(records);
  assert.equal(await guard(), false);
  await assert.rejects(compare('6'), /Inconsistent/);
  await assert.rejects(review(), /Inconsistent/);
  assert.deepEqual(records, before);
  assert.deepEqual(links, []);
}

test('submission, comparison and edits reject contradictions and future information', async () => {
  const [a, b] = sample.Market;
  for (const [id, patch] of [
    [candidate.id, { evidenceDigest: 'b'.repeat(64) }], [candidate.id, { executable: true }],
    [candidate.id, { costCoverage: 'complete' }], [candidate.id, { unverifiedCosts: [] }],
    [candidate.id, { afterEstimatedGasWei: '22' }], [candidate.id, { returnWethWei: '100000000000000052' }],
    [baseline.runRef, { strategyId: 'benchmark' }], [baseline.runRef, { startedAt: '2026-01-03T00:00:01.000Z' }],
    [first, { observationKind: 'trade' }], [second, { blockNumber: '6' }],
    [first, { marketRef: 'missing' }], [first, { eventAt: '2099-01-01T00:00:00.000Z' }],
    [first, { eventAt: '2026-01-02T23:59:59.000Z' }], [second, { knownAt: '2026-01-02T23:59:59.000Z' }],
    [second, { marketRef: a.marketId }], [second, { inputAtoms: '201' }],
    [second, { knownAt: '2026-01-03T00:00:01.000Z' }], [second, { outputRef: 'other' }],
    [a.marketId, { poolId: 'other' }], [b.marketId, { feePpm: a.feePpm }],
    [a.marketId, { deploymentRef: 'missing' }], [b.marketId, { quoteRef: a.baseRef }],
    [a.instrumentRef, { poolId: b.poolId }], [a.instrumentRef, { baseAssetId: 'wrong-token' }],
    [a.venueRef, { chainId: 'eip155:10' }], [a.deploymentRef, { factory: 'wrong' }],
    [sample.BlockchainNetwork[0].blockchainNetworkId, { networkFamily: 'other' }],
    [a.baseRef, { nativeId: 'wrong' }], [a.quoteRef, { networkRef: 'missing' }],
    [sample.Asset[0].assetId, { symbol: 'USDC' }], [sample.Asset[1].assetId, { symbol: 'WETH' }],
  ]) await rejectInAllPaths(fixture(), id, patch);
  const future = fixture();
  const timestamp = { eventAt: '2099-01-01T00:00:00.000Z' };
  Object.assign(future.records.get(first).properties, timestamp);
  await rejectInAllPaths(future, second, timestamp);
  const reversed = fixture();
  reversed.records.get(candidate.id).properties.detectedAt = '2026-01-03T00:00:02.000Z';
  await rejectInAllPaths(reversed, first, { knownAt: '2026-01-03T00:00:01.000Z' });
});

test('L2 quotes require the chain-specific pools and the L1 data fee caveat', async () => {
  for (const network of ['base', 'arbitrum', 'optimism']) {
    const s = fixture(network);
    assert.equal(await s.guard(), true);
    assert.ok((await s.compare('6')).unverifiedCosts.includes('l1_data_fee'));
    await rejectInAllPaths(s, candidate.id, { unverifiedCosts });
    await rejectInAllPaths(fixture(network), sample.Market[0].marketId, { poolId: sample.Market[0].poolId });
  }
});
