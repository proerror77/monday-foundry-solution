import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import { mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { DatabaseSync } from 'node:sqlite';
import { test } from 'node:test';
import { fileURLToPath } from 'node:url';
import { marketFacts } from '../integrations/market-facts.mjs';
import { poolRoundtripSource } from '../integrations/market-opportunities.mjs';
import { receiveMarket, writeMarketSnapshot } from '../integrations/market-reception.mjs';
import { digest, interval, policyDigest } from '../integrations/paper-model.mjs';

function directory(t) {
  const dir = mkdtempSync(join(tmpdir(), 'market-facts-'));
  t.after(() => rmSync(dir, { recursive: true, force: true }));
  return dir;
}

const now = Date.parse('2024-02-03T09:21:00.000Z');
function sample(market = 'ethereum') {
  const scan = {
    schema: 'monday.public_pool_roundtrip.v1', strategy: 'dex_dex', researchOnly: true, costCoverage: 'partial',
    finality: 'latest', observedAt: new Date(now).toISOString(), elapsedMs: 500,
  };
  const network = {
    ...poolRoundtripSource(market), status: 'observed', suggestedGasPriceWei: '2',
    block: { number: '0x123', hash: '0x' + 'a'.repeat(64), timestampMs: now - 2000, baseFeeWei: '3' },
    receipts: [1, 2, 3, 4].map(i => ({
      knownAt: new Date(now - 500 + i * 100).toISOString(),
      requestSha256: digest(['request', i]), responseSha256: digest(['response', i]),
    })),
  };
  const route = {
    feesPpm: [3000, 500], principalWethWei: '100000000000000000', intermediateUsdcMicros: '202000000',
    returnWethWei: '100000000000300001', afterPoolFeesWei: '300001', gasUnitsEstimate: '100000', gasPriceWei: '3',
    estimatedGasWei: '300000', afterEstimatedGasWei: '1', status: 'candidate', reason: 'requires_cost_validation',
    verifiedNetProfitWei: null, executable: false,
  };
  return [42, scan, network, route];
}
const put = (path, ...rows) => writeFileSync(path, rows.map(r => JSON.stringify(r)).join('\n') + '\n');

test('two quotes share a block, conserve asset units and leave the positive residual unverified', t => {
  const candidates = join(directory(t), 'rows.jsonl');
  const row = sample();
  put(candidates, row);
  const result = marketFacts({ candidates });
  assert.equal(result.complete, false);
  const { MarketObservation, Market, OpportunityCandidate: [c], SearchRun: [run] } = result.records;
  assert.equal(c.executable, false);
  assert.equal(c.costCoverage, 'partial');
  assert.equal(c.afterEstimatedGasWei, '1');
  assert.equal(c.runRef, run.searchRunId);
  assert.equal(c.evidenceDigest, run.evidenceDigest);
  assert.equal(MarketObservation.length, 2);
  const [a, b] = [c.firstObservationRef, c.secondObservationRef].map(key =>
    MarketObservation.find(x => x.marketObservationId === key));
  assert.equal(a.outputRef, b.inputRef);
  assert.equal(a.outputAtoms, b.inputAtoms);
  assert.equal(a.inputRef, b.outputRef);
  assert.equal(a.blockHash, b.blockHash);
  assert.equal(a.blockNumber, '291');
  assert.deepEqual([a, b].map(x => Market.find(m => m.marketId === x.marketRef).feePpm), [3000, 500]);
  const reordered = structuredClone(row);
  reordered[1] = Object.fromEntries(Object.entries(row[1]).reverse());
  put(candidates, row, reordered);
  assert.deepEqual(marketFacts({ candidates }), result);
  const conflicting = structuredClone(row);
  conflicting[3].intermediateUsdcMicros = '1234';
  put(candidates, row, conflicting);
  assert.throws(() => marketFacts({ candidates }), /conflicting route/);
  put(candidates, ...['ethereum', 'arbitrum', 'base', 'optimism'].map(sample));
  const all = marketFacts({ candidates }).records;
  assert.equal(all.BlockchainNetwork.length, 4);
  assert.equal(all.OpportunityCandidate.filter(x => x.unverifiedCosts.includes('l1_data_fee')).length, 3);
  assert.equal(all.AssetRepresentation.length, 8);
});

test('wrong source, altered amounts, dropped costs and simulated controls cannot become candidates', t => {
  const candidates = join(directory(t), 'rows.jsonl');
  for (const mutate of [
    (s, n) => { n.pools[3000] = n.pools[500]; },
    (s, n) => { n.weth = n.usdc; },
    (s, n) => { n.chainId = 'eip155:10'; },
    (s, n) => { n.block.timestampMs -= 60000; },
    (s, n) => { n.receipts.reverse(); },
    (s, n) => { n.unverifiedCosts.pop(); },
    (s, n) => { n.receipts[2].responseSha256 = ''; },
    (s, n, r) => { r.executable = true; },
    (s, n, r) => { r.benchmark = true; },
    (s, n, r) => { r.gasPriceWei = '2'; },
    (s, n, r) => { r.intermediateUsdcMicros = '0'; },
    (s, n, r) => { r.feesPpm = [500, 500]; },
    (s, n, r) => { r.returnWethWei = '100000000000300000'; },
    (s, n, r) => { r.afterEstimatedGasWei = '2'; },
    s => { s.strategy = 'cross-perp'; },
  ]) {
    const row = sample();
    mutate(...row.slice(1));
    put(candidates, sample(), row);
    assert.throws(() => marketFacts({ candidates }), /Invalid market facts/);
  }
});

test('a verified public trade exists without a search, including the native event identity', async t => {
  const snapshot = join(directory(t), 'batch');
  const result = await receiveMarket({ markets: ['coinbase'], fetchImpl: async url => Response.json(url.endsWith('/trades?limit=1')
    ? [{ trade_id: 12, time: '2024-01-01T00:00:00Z', side: 'sell', price: '2000', size: '1.2' }]
    : { id: 'ETH-USD', base_currency: 'ETH', quote_currency: 'USD', status: 'online',
      quote_increment: '0.01', base_increment: '0.00000001', trading_disabled: false, cancel_only: false }) });
  writeMarketSnapshot(snapshot, result);
  const r = marketFacts({ snapshot }).records;
  assert.equal(r.MarketObservation[0].eventId, '12');
  assert.equal(r.MarketObservation[0].side, 'buy');
  assert.equal(r.MarketObservation[0].marketRef, r.Market[0].marketId);
  assert.equal(r.Market[0].instrumentRef, 'src:market:coinbase-exchange:ETH-USD');
  assert.equal(r.SearchRun, undefined);
  assert.equal(r.OpportunityCandidate, undefined);
  writeFileSync(join(snapshot, result.evidence[0].file), '{}');
  assert.throws(() => marketFacts({ snapshot }), /digest/);
});

test('the CLI replays the journal, isolates controls and rejects apply', t => {
  const paper = directory(t);
  const db = new DatabaseSync(join(paper, 'paper.sqlite'));
  db.exec('CREATE TABLE run (id, policy); CREATE TABLE samples(sequence, payload, hash)');
  db.prepare('INSERT INTO run VALUES (?,?)').run('test', policyDigest);
  let hash = digest(['test', policyDigest]);
  for (let sequence = 1; sequence <= 3; sequence++) {
    const at = now + sequence * interval;
    const bids = [['1900', '1']], asks = [['1901', '1']];
    const replies = [0, 1, 2].map(i => ({ received: at, body: JSON.stringify(i
      ? { retCode: 0, result: { cts: at, s: 'ETHUSDT', a: asks, b: bids } } : { T: at, bids, asks }) }));
    const scan = { started: at - 10, at, replies };
    hash = digest([hash, sequence, scan]);
    db.prepare('INSERT INTO samples VALUES (?,?,?)').run(sequence, JSON.stringify(scan), hash);
  }
  db.close();
  const script = fileURLToPath(new URL('../../scripts/market-facts.mjs', import.meta.url));
  const cli = mode => spawnSync(process.execPath, [script, mode, '--paper', paper], { encoding: 'utf8' });
  const result = cli('--dry-run');
  assert.equal(result.status, 0, result.stderr);
  const { manifest: { records } } = JSON.parse(result.stdout);
  assert.equal(records.StrategyRunMetrics.length, 2);
  assert.ok(records.StrategyRunMetrics.every(x => x.benchmarkRoundTrips === 1 && !x.signals && !x.roundTrips));
  assert.equal(records.OpportunityCandidate, undefined);
  assert.equal(cli('--apply').status, 1);
});

function rejected(spread) {
  const row = sample();
  const route = row[3];
  Object.assign(route, {
    returnWethWei: String(BigInt(route.principalWethWei) + spread),
    afterPoolFeesWei: String(spread), afterEstimatedGasWei: String(spread - BigInt(route.estimatedGasWei)),
    status: 'rejected', reason: spread <= 0n ? 'no_pool_edge' : 'gas_exceeds_edge',
  });
  return row;
}

test('a rejected route preserves both quotes and the signed residual, including exact gas break-even', t => {
  const routes = join(directory(t), 'routes.jsonl');
  for (const spread of [-1n, 0n, 1n, 300000n]) {
    const row = rejected(spread);
    put(routes, row, row);
    const result = marketFacts({ routes });
    assert.deepEqual(marketFacts({ routeTuples: [row] }), result);
    const { SearchRun: runs, MarketObservation: quotes, OpportunityCandidate } = result.records;
    assert.equal(OpportunityCandidate, undefined);
    assert.equal(runs.length, 1);
    const [run] = runs;
    assert.equal(run.rejectionReason, row[3].reason);
    assert.equal(run.detectedAt, row[1].observedAt);
    assert.equal(run.gasPriceWei, '3');
    assert.equal(run.gasUnitsEstimate, '100000');
    assert.equal(run.afterEstimatedGasWei, String(spread - 300000n));
    assert.equal(quotes.length, 2);
    assert.ok(quotes.every(q => q.evidenceDigest === run.evidenceDigest));
    assert.throws(() => marketFacts({ candidates: routes }), /unverified route/);
  }
});

test('mixed imports retain legacy candidates, deduplicate across input types and fail on conflict', t => {
  const dir = directory(t), candidates = join(dir, 'positive.jsonl'), routes = join(dir, 'mixed.jsonl');
  const positive = sample('base'), negative = rejected(0n);
  put(candidates, positive);
  const legacy = marketFacts({ candidates });
  assert.deepEqual(marketFacts({ routeTuples: [positive] }), legacy);
  put(routes, positive, negative);
  const mixed = marketFacts({ candidates, routes, routeTuples: [positive, negative] });
  assert.deepEqual(mixed, marketFacts({ routes }));
  assert.deepEqual(mixed.records.OpportunityCandidate, legacy.records.OpportunityCandidate);
  assert.equal(mixed.records.MarketObservation.length, 4);
  assert.equal(mixed.records.SearchRun.length, 2);
  assert.deepEqual(mixed.records.SearchRun.filter(r => !r.rejectionReason), legacy.records.SearchRun);
  assert.throws(() => marketFacts({ routes, routeTuples: [sample()] }), /conflicting route/);
});

test('the route adapter verifies negative arithmetic and the source decision independently', () => {
  for (const patch of [
    { reason: 'no_pool_edge' }, { status: 'candidate' }, { afterEstimatedGasWei: '-0' },
    { afterPoolFeesWei: '0' }, { estimatedGasWei: '299999' }, { executable: true }, { verifiedNetProfitWei: '0' },
  ]) {
    const row = rejected(300000n);
    Object.assign(row[3], patch);
    assert.throws(() => marketFacts({ routeTuples: [row] }), /unverified route/);
  }
  assert.throws(() => marketFacts({ routeTuples: [rejected(300001n)] }), /unverified route/);
});
