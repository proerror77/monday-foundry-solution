import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import { mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { fileURLToPath } from 'node:url';
import { observeOpportunities, poolRoundtripSource } from '../integrations/market-opportunities.mjs';
import { scanFacts } from '../integrations/scan-coverage.mjs';

const script = fileURLToPath(new URL('../../scripts/market-facts.mjs', import.meta.url));
const cli = (...args) => spawnSync(process.execPath, [script, '--dry-run', ...args], { encoding: 'utf8' });
function journal(t) {
  const dir = mkdtempSync(join(tmpdir(), 'scan-coverage-'));
  t.after(() => rmSync(dir, { recursive: true, force: true }));
  return (...rows) => {
    const path = join(dir, 'scans.jsonl');
    writeFileSync(path, rows.map(row => JSON.stringify(row)).join('\n'));
    return path;
  };
}

// One provider returns a candidate, a gas tie and two non-positive spreads.
async function sample(delay = 0) {
  let now = 1_700_000_000_000;
  const source = poolRoundtripSource('ethereum');
  const word = n => BigInt(n).toString(16).padStart(64, '0');
  const quote = n => '0x' + [n, 2n ** 96n, 1, 40000].map(word).join('');
  const block = { number: '0x123', timestamp: '0x' + (now / 1000).toString(16), hash: '0x' + 'a'.repeat(64), baseFeePerGas: '0x2' };
  const results = ['0x1', block, '0x1', ...[source.factory, ...Object.values(source.pools)].map(n => '0x' + word(n)),
    ...[1, 2, 3, 4].map(quote), ...[10n ** 16n + 202001n, 10n ** 16n + 202000n, 10n ** 17n, 10n ** 17n - 1n].map(quote), block];
  return observeOpportunities({ now: () => now, fetchImpl: async (url, { body }) => {
    if (url !== source.rpcUrl) throw new Error('unavailable');
    const requests = JSON.parse(body);
    if (requests[0].id === 15) now += delay;
    return Response.json(requests.map(({ id }) => ({ id, jsonrpc: '2.0', result: results[id - 1] })));
  } });
}

test('coverage counts separate network reads, observed paths and candidate evidence', async t => {
  const put = journal(t);
  const first = await sample();
  const second = await sample(12001);
  const result = cli('--scans', put([42, first], [43, second]));
  assert.equal(result.status, 0, result.stderr);
  const { coverage, counts } = JSON.parse(result.stdout);
  assert.deepEqual(coverage, { firstSequence: 42, lastSequence: 43, scans: 2, observedNetworks: 1, unknownNetworks: 7,
    routes: 4, reasons: { requires_cost_validation: 1, no_pool_edge: 2, gas_exceeds_edge: 1 } });
  assert.deepEqual([counts.SearchRun, counts.MarketObservation, counts.OpportunityCandidate], [4, 8, 1]);
  const { networks, ...scan } = first;
  const { routes, ...network } = networks[0];
  const file = put(...routes.map(r => [42, scan, network, r]));
  const mixed = cli('--routes', file);
  assert.equal(mixed.status, 0, mixed.stderr);
  assert.deepEqual(JSON.parse(mixed.stdout).manifest, JSON.parse(result.stdout).manifest);
  assert.equal(cli('--candidates', file).status, 1);
});

test('timeouts without observed networks preserve coverage without any fabricated records', async t => {
  const put = journal(t);
  const all = await sample(12001);
  const result = cli('--scans', put([1, all]));
  assert.equal(result.status, 0, result.stderr);
  const output = JSON.parse(result.stdout);
  assert.deepEqual([output.coverage.unknownNetworks, output.coverage.routes, output.records], [4, 0, 0]);
  assert.ok(!('manifest' in output));
  for (const mutate of [
    s => { s.researchOnly = false; }, s => { s.schema = 'unknown'; }, s => { s.elapsedMs = -1; },
    s => { s.observedAt = '2099-01-01T00:00:00.000Z'; }, s => { s.networks[0].chainId = 'eip155:99'; },
    s => { s.networks[0].receipts[0].knownAt = '2099-01-01T00:00:00.000Z'; },
    s => { s.networks[0].routes.push({}); },
  ]) {
    const scan = structuredClone(all);
    mutate(scan);
    assert.throws(() => scanFacts({ scans: put([1, scan]) }));
  }
});

test('no coverage for gaps, repeated rows, missing paths, conflicting outcomes or mixed files', async t => {
  const put = journal(t);
  const first = await sample();
  const later = await sample(1);
  for (const n of [4, 6]) assert.throws(() => scanFacts({ scans: put([4, first], [n, later]) }));
  for (const mutate of [
    s => s.networks.pop(), s => { s.networks[1] = s.networks[2]; },
    s => { s.elapsedMs = 12001; }, s => s.networks[0].routes.pop(),
    s => { s.networks[0].routes[0] = s.networks[0].routes[1]; },
    s => { s.networks[0].routes[1].reason = 'no_pool_edge'; },
  ]) {
    const scan = structuredClone(first);
    mutate(scan);
    assert.throws(() => scanFacts({ scans: put([4, scan]) }), /Invalid market facts/);
  }
  const file = put([4, first]);
  for (const flag of ['--routes', '--candidates', '--scans']) assert.equal(cli('--scans', file, flag, file).status, 1);
  assert.equal(cli('--scans', file, '--apply').status, 1);
});

test('a complete fresh quote cannot be dropped as an expired scan or an earlier RPC failure', async t => {
  const put = journal(t);
  const scan = await sample(1000);
  const network = scan.networks[0];
  Object.assign(network, { status: 'unknown', routes: [] });
  for (const reason of ['no_pool_edge', 'invented_failure', 'wrong_chain', 'deployment_mismatch', 'rpc_http_503', 'stale_scan']) {
    network.reason = reason;
    assert.throws(() => scanFacts({ scans: put([1, scan]) }), /unknown failure/, reason);
  }
  // The block was still valid at the first read, then aged out before publication.
  network.block.timestampMs -= network.maximumBlockAgeMs;
  assert.equal(scanFacts({ scans: put([1, scan]) }).coverage.unknownNetworks, 4);
  network.receipts.pop();
  assert.throws(() => scanFacts({ scans: put([1, scan]) }), /unknown failure/);
});

test('unknown reads retain HTTP and partial RPC failures at the actual receipt stage', async t => {
  const put = journal(t);
  const scan = await sample();
  const network = scan.networks[0];
  Object.assign(network, { status: 'unknown', routes: [], reason: 'rpc_result_missing' });
  network.receipts.length = 2;
  for (const reason of ['rpc_result_missing', 'rpc_unavailable', 'rpc_http_429', 'invalid_batch', 'deployment_mismatch']) {
    network.reason = reason;
    assert.equal(scanFacts({ scans: put([1, scan]) }).coverage.routes, 0);
  }
  delete network.block;
  delete network.suggestedGasPriceWei;
  assert.throws(() => scanFacts({ scans: put([1, scan]) }), /unknown failure/);
  network.receipts.length = 0;
  network.reason = 'rpc_http_503';
  assert.equal(scanFacts({ scans: put([1, scan]) }).coverage.routes, 0);
  for (const reason of ['rpc_http_200', 'rpc_result_missing', 'invalid_batch', 'wrong_chain', 'block_changed']) {
    network.reason = reason;
    assert.throws(() => scanFacts({ scans: put([1, scan]) }), /unknown failure/, reason);
  }
});
