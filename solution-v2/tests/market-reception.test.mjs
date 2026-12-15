import assert from 'node:assert/strict';
import { mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { collectTradingDomain, sha256Text } from '../integrations/domain-collectors.mjs';
import { reconcileDomainSyncRun } from '../integrations/domain-store.mjs';
import { collectAndSyncDomains } from '../integrations/domain-sync.mjs';
import { receiveMarket, verifyMarketSnapshot, writeMarketSnapshot } from '../integrations/market-reception.mjs';

const word = value => BigInt.asUintN(256, value).toString(16).padStart(64, '0');
const pool = '0x88e6a0c2ddd26feeb64f039a2c41296fcb3f5640';
const blockHash = '0x' + word(11n);
const transactionHash = '0x' + word(12n);
const product = {
  id: 'ETH-USD', base_currency: 'ETH', quote_currency: 'USD', status: 'online',
  quote_increment: '0.01', base_increment: '0.00000001', trading_disabled: false, cancel_only: false,
};
const print = { trade_id: 47, time: '2026-01-01T12:00:00Z', side: 'sell', price: '800.31', size: '0.20' };
const log = {
  address: pool, removed: false, blockNumber: '0x40', blockHash, transactionHash, transactionIndex: '0x0', logIndex: '0x5',
  topics: ['0xc42079f94a6350d7e6235f29174924f928cc2ac818eb64fed8004e115fbcca67', blockHash, blockHash],
  data: '0x' + [100000n, -999999999999999999n, 7n, 4n, 3n].map(word).join(''),
};

const bscPool = '0x16b9a82891338f9ba80e2d6970fdda79d1eb0dae';
const bscLog = {
  ...log, address: bscPool,
  topics: ['0xd78ad95fa46c994b6551d0da85fc275fe613ce37657fb8d5e3d130840159d822', blockHash, blockHash],
  data: '0x' + [0n, 123456789123456789n, 345678901234567890n, 0n].map(word).join(''),
};

function sample(overrides = {}, markets) {
  return receiveMarket({ markets, fetchImpl: async (url, { body, redirect }) => {
    assert.equal(redirect, 'error');
    if (!body) return Response.json(url.includes('/trades') ? [overrides.print ?? print] : overrides.product ?? product);
    const { method, params } = JSON.parse(body);
    const bsc = url === 'https://bsc-rpc.publicnode.com';
    const event = bsc ? bscLog : log;
    const results = {
      eth_chainId: bsc ? '0x38' : '0x1',
      eth_getBlockByNumber: params[0] === 'finalized'
        ? { number: '0x41', hash: '0x' + word(42n) }
        : { number: '0x40', hash: blockHash, timestamp: '0x69566100', transactions: [transactionHash] },
      eth_call: '0x' + word(BigInt(event.address)),
      eth_getLogs: [event],
    };
    if (method === 'eth_call') {
      if (bsc) {
        assert.equal(params[0].to, '0xca143ce32fe78f1f7019d7d551a6402fc5350c73');
        assert.equal(params[0].data, '0xe6a43905' + word(0x55d398326f99059ff775485246999027b3197955n)
          + word(0xbb4cdb9cbd36b01bd1cbaebf2de08d9173bc095cn));
      }
      assert.equal(params[1].requireCanonical, true);
      assert.equal(params[1].blockHash, '0x' + word(42n));
    }
    if (method === 'eth_getLogs') {
      assert.deepEqual(params, [{ address: event.address, fromBlock: '0x22', toBlock: '0x41', topics: [event.topics[0]] }]);
    }
    return Response.json({ jsonrpc: '2.0', id: 1, result: overrides[method] ?? results[method] });
  } });
}

test('indexed partial Trading and Data runs link signed public deltas to source metadata only', async t => {
  const base = mkdtempSync(join(tmpdir(), 'market-test-'));
  t.after(() => rmSync(base, { recursive: true, force: true }));
  const dir = join(base, 'snapshot');
  const manifest = await sample();
  const index = writeMarketSnapshot(dir, manifest);
  assert.equal(index.Trading.recordCount, 4);
  assert.equal(index.Data.recordCount, 6);
  assert.throws(() => writeMarketSnapshot(dir, manifest), /EEXIST/);
  const options = { domains: ['Trading', 'Data'], manifestDir: dir, requireIndex: true, dryRun: true };
  const result = await collectAndSyncDomains(options);
  assert.ok(result.manifestIndex.verified);
  assert.deepEqual(result.runs.map(run => run.kinds), [
    { ExecutionVenue: 2, Instrument: 2 }, { DataSource: 2, Dataset: 2, DatasetVersion: 2 },
  ]);
  assert.ok(result.runs.every(run => run.complete === false));
  const other = { domain: 'Trading', kind: 'Instrument', key: 'src:other', properties: { status: 'trading' } };
  assert.deepEqual(reconcileDomainSyncRun([other], collectTradingDomain(manifest.trading)).unchanged, [other]);
  const { DatasetVersion, Dataset, DataSource } = manifest.data.records;
  const observations = DatasetVersion.map((version, i) => {
    assert.equal(version.datasetRef, Dataset[i].datasetId);
    assert.equal(Dataset[i].dataSourceRef, DataSource[i].dataSourceId);
    const lineage = JSON.parse(version.lineage);
    const bytes = readFileSync(join(dir, lineage.file));
    assert.equal(sha256Text(bytes), version.hash);
    const { observation, receipts } = JSON.parse(bytes);
    assert.equal(version.asOf, receipts.at(-1).knownAt);
    assert.equal(observation.instrumentId, manifest.trading.records.Instrument[i].instrumentId);
    assert.equal(lineage.instrumentId, observation.instrumentId);
    return observation;
  });
  assert.equal(observations[0].tradeId, '47');
  assert.equal(observations[1].latestSwap.wethDeltaAtoms, '-999999999999999999');
  writeFileSync(join(dir, JSON.parse(DatasetVersion[0].lineage).file), '{}');
  assert.throws(() => verifyMarketSnapshot(dir), /Evidence digest mismatch/);
  writeFileSync(join(dir, 'data.json'), '{}');
  await assert.rejects(collectAndSyncDomains(options), /SHA-256 digest mismatch/);
});

test('a quiet pool produces a bounded empty observation without a swap or event coverage', async () => {
  const manifest = await sample({ eth_getLogs: [] });
  assert.equal(JSON.parse(manifest.evidence[1].bytes).observation.latestSwap, null);
  assert.equal(manifest.data.records.DatasetVersion[1].coverageFrom, undefined);
});

test('a rebuilt index cannot hide a changed event ID or coverage boundary', async t => {
  const base = mkdtempSync(join(tmpdir(), 'market-event-'));
  t.after(() => rmSync(base, { recursive: true, force: true }));
  const trades = await sample();
  const quiet = await sample({ eth_getLogs: [] });
  writeMarketSnapshot(join(base, 'quiet'), quiet);
  for (const [name, manifest, index] of [['trade', trades, 0], ['swap', trades, 1], ['empty', quiet, 1]]) {
    for (const field of ['eventId', 'coverageFrom', 'coverageTo']) {
      const changed = structuredClone(manifest);
      const version = changed.data.records.DatasetVersion[index];
      if (field === 'eventId') version.lineage = JSON.stringify({ ...JSON.parse(version.lineage), eventId: 'unrelated' });
      else version[field] = '2025-01-01T00:00:00Z';
      // Writing rebuilds the index from the altered metadata before verification.
      assert.throws(() => writeMarketSnapshot(join(base, name + field), changed), /Evidence event mismatch/);
    }
  }
});

test('fail closed on product, print, chain, factory, log identity and canonical block mismatches', async () => {
  await assert.rejects(sample({ product: { ...product, id: 'ETH-EUR' } }), /product/);
  await assert.rejects(sample({ print: { ...print, price: -1 } }), /trade/);
  await assert.rejects(sample({ eth_chainId: '0x89' }), /mainnet/);
  await assert.rejects(sample({ eth_call: blockHash }), /unexpected pool/);
  for (const patch of [{ removed: true }, { address: 'other' }, { blockNumber: '0x42' }, { data: '0x' }]) {
    await assert.rejects(sample({ eth_getLogs: [{ ...log, ...patch }] }), /Swap log/);
  }
  await assert.rejects(sample({ eth_getLogs: [{ ...log, transactionIndex: '0x1' }] }), /canonical block/);
  await assert.rejects(receiveMarket({ fetchImpl: async () => new Response('', { status: 429 }) }), /HTTP 429/);
});

test('BSC selection binds the V2 factory and decodes four exact unsigned amounts as pool deltas', async t => {
  const dir = mkdtempSync(join(tmpdir(), 'market-bsc-'));
  t.after(() => rmSync(dir, { recursive: true, force: true }));
  const manifest = await sample({}, ['bsc']);
  const index = writeMarketSnapshot(join(dir, 'bsc'), manifest);
  assert.equal(index.Trading.recordCount, 2);
  assert.equal(index.Data.recordCount, 3);
  assert.equal(manifest.trading.records.ExecutionVenue[0].chainId, 'eip155:56');
  assert.equal(manifest.trading.records.Instrument[0].poolId, bscPool);
  const { observation, receipts } = JSON.parse(manifest.evidence[0].bytes);
  assert.ok(receipts.every(r => r.url === 'https://bsc-rpc.publicnode.com'));
  assert.equal(observation.latestSwap.wbnbDeltaAtoms, '123456789123456789');
  assert.equal(observation.latestSwap.usdtDeltaAtoms, '-345678901234567890');
  const multi = await sample({}, ['ethereum', 'bsc', 'coinbase']);
  assert.equal(writeMarketSnapshot(join(dir, 'multi'), multi).Data.recordCount, 9);
  assert.deepEqual(multi.evidence.map(e => JSON.parse(e.bytes).receipts.length), [5, 5, 2]);
  await assert.rejects(sample({ eth_chainId: '0x1' }, ['bsc']), /BNB Smart Chain mainnet/);
  await assert.rejects(sample({ eth_call: '0x' + word(BigInt(pool)) }, ['bsc']), /unexpected pool/);
  await assert.rejects(sample({ eth_getLogs: [{ ...bscLog, data: log.data }] }, ['bsc']), /Swap log/);
  await assert.rejects(sample({ eth_getLogs: [{ ...bscLog, data: '0x' + word(0n).repeat(4) }] }, ['bsc']), /swap amounts/);
});

test('reject unknown, empty and repeated markets before any requests', async () => {
  for (const markets of [[], [''], ['bsc', 'bsc'], ['toString'], ['ethereum', 'other']]) {
    await assert.rejects(receiveMarket({ markets, fetchImpl: () => assert.fail('Unexpected call') }), /distinct markets/);
  }
});

test('a rebuilt index cannot reassign observed swaps to a different chain, protocol, pool or asset', async t => {
  const dir = mkdtempSync(join(tmpdir(), 'market-mismatch-'));
  t.after(() => rmSync(dir, { recursive: true, force: true }));
  const original = await sample({}, ['ethereum', 'bsc']);
  for (const [kind, fields] of [['ExecutionVenue', ['chainId', 'protocolId', 'venueId']], ['Instrument', ['poolId', 'baseAssetId', 'quoteAssetId']]]) {
    for (const field of fields) {
      const manifest = structuredClone(original);
      const [eth, bnb] = manifest.trading.records[kind];
      bnb[field] = eth[field];
      assert.throws(() => writeMarketSnapshot(join(dir, field), manifest), /identity mismatch|partial market manifests/);
    }
  }
});

test('each network binds its own pool at a finalized block and orders V3 deltas by token address', async t => {
  const dir = mkdtempSync(join(tmpdir(), 'market-networks-'));
  t.after(() => rmSync(dir, { recursive: true, force: true }));
  for (const [name, chain, address, wethFirst] of [
    ['base', 8453, '0xd0b53d9277642d899df5c87a3966a349a798f224', true],
    ['arbitrum', 42161, '0xc6962004f452be9203591991d15f6b388e09e8d0', true],
    ['optimism', 10, '0x1fb3cf6e48f1e7b10213e7b6d87d4c073c7fdb7b', false],
    ['polygon', 137, '0xa4d8c89f0c20efbe54cba9e7e7a7e509056228d9', false],
  ]) {
    const manifest = await receiveMarket({ markets: [name], fetchImpl: async (_, { body }) => {
      const { method, params } = JSON.parse(body);
      if (method === 'eth_getLogs') {
        assert.deepEqual(params[0], { address, fromBlock: '0x42', toBlock: '0x141', topics: [log.topics[0]] });
      }
      if (method === 'eth_call') {
        assert.deepEqual(params[1], { blockHash, requireCanonical: true });
        assert.equal(params[0].to, name === 'base' ? '0x33128a8fc17869897dce68ed026d694621f6fdfd' : '0x1f98431c8ad98523631ae4a59f267346ea31f984');
      }
      const result = {
        eth_chainId: '0x' + chain.toString(16),
        eth_getBlockByNumber: params[0] === 'finalized' ? { number: '0x141', hash: blockHash }
          : { number: '0x140', hash: blockHash, transactions: [transactionHash], timestamp: '0x69566100' },
        eth_call: '0x' + word(BigInt(address)),
        eth_getLogs: [{ ...log, address, blockNumber: '0x140' }],
      }[method];
      return Response.json({ jsonrpc: '2.0', id: 1, result });
    } });
    const venue = manifest.trading.records.ExecutionVenue[0];
    assert.equal(venue.chainId, 'eip155:' + chain);
    assert.equal(venue.networkFamily, 'evm');
    assert.equal(venue.settlementModel, 'on_chain');
    assert.equal(manifest.trading.records.Instrument[0].pricingModel, 'amm_curve');
    const { latestSwap } = JSON.parse(manifest.evidence[0].bytes).observation;
    assert.equal(latestSwap.wethDeltaAtoms, wethFirst ? '100000' : '-999999999999999999');
    assert.equal(latestSwap.usdcDeltaAtoms, wethFirst ? '-999999999999999999' : '100000');
    assert.equal(writeMarketSnapshot(join(dir, name), manifest).Data.recordCount, 3);
  }
});
