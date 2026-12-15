import assert from 'node:assert/strict';
import { test } from 'node:test';
import { observeOpportunities } from '../integrations/market-opportunities.mjs';
import { uniswapMarket } from '../integrations/market-reception.mjs';

const eth = uniswapMarket('ethereum');
const secondPool = '0x8ad599c3a0ff1de082011efddc58f1908eb6e6d8';
const quoter = '0x61ffe014ba17989e743c5f6cb21bf9697530b21e';
const block = { number: '0x123', timestamp: '0x100', hash: '0x' + 'a'.repeat(64), baseFeePerGas: '0x2' };
const word = n => BigInt(n).toString(16).padStart(64, '0');
const quote = (amount, sqrt = 2n ** 96n) => '0x' + [amount, sqrt, 1, 40_000].map(word).join('');
const principal = 10n ** 16n;

// Only Ethereum responds. The other providers exercise failure isolation in every scan.
async function scan(mutate = () => {}, endDelay = 0) {
  let now = 257_000;
  const calls = [];
  const fetchImpl = async (url, options) => {
    if (url !== eth.rpcUrl) throw new Error('provider secret');
    const requests = JSON.parse(options.body);
    calls.push(...requests);
    const results = [
      '0x1', block, '0x1', '0x' + word(eth.factory), '0x' + word(eth.pool), '0x' + word(secondPool),
      ...[200, 201, 202, 203].map(amount => quote(amount)),
      quote(principal + 202001n), quote(principal + 202000n),
      quote(10n * principal - 1n), quote(10n * principal), block,
    ];
    const response = requests.map(({ id }) => ({ id, jsonrpc: '2.0', result: results[id - 1] }));
    mutate(response);
    if (requests[0].id === 15) now += endDelay;
    return Response.json(response.reverse());
  };
  const result = await observeOpportunities({ fetchImpl, now: () => now });
  assert.ok(result.networks.slice(1).every(n => n.status === 'unknown' && !n.routes.length));
  assert.ok(!JSON.stringify(result).includes('provider secret'));
  return { network: result.networks[0], calls };
}

test('pins both independent pools and links the return input to the first actual quote in both directions', async () => {
  const { calls, network } = await scan();
  assert.equal(network.status, 'observed');
  assert.equal(network.receipts.length, 4);
  assert.equal(calls.length, 15);
  assert.deepEqual(calls.slice(0, 3).map(c => c.method), ['eth_chainId', 'eth_getBlockByNumber', 'eth_gasPrice']);
  assert.equal(calls[14].method, 'eth_getBlockByNumber');
  assert.deepEqual(calls[14].params, [block.number, false]);
  for (const request of calls.slice(3, 14)) {
    assert.equal(request.method, 'eth_call');
    assert.deepEqual(request.params[1], { blockHash: block.hash, requireCanonical: true });
  }
  for (const [index, amount] of [principal, principal, 10n * principal, 10n * principal].entries()) {
    const fees = index % 2 ? [3000, 500] : [500, 3000];
    const data = (tokenIn, tokenOut, amountIn, fee) => '0xc6a5026a' + [tokenIn, tokenOut, amountIn, fee, 0].map(word).join('');
    assert.deepEqual(calls[6 + index].params[0], { to: quoter, data: data(eth.base, eth.quote, amount, fees[0]) });
    assert.deepEqual(calls[10 + index].params[0], { to: quoter, data: data(eth.quote, eth.base, 200 + index, fees[1]) });
    assert.deepEqual(network.routes[index].feesPpm, fees);
  }
});

test('deducts both gas estimates and the intrinsic fee in wei, and leaves missing execution costs unknown', async () => {
  const { network } = await scan();
  const [edge, tie, loss, flat] = network.routes;
  assert.equal(edge.estimatedGasWei, '202000');
  assert.equal(edge.afterEstimatedGasWei, '1');
  assert.equal(edge.status, 'candidate');
  assert.ok(network.unverifiedCosts.includes('inclusion_bid'));
  assert.ok(network.routes.every(r => r.verifiedNetProfitWei === null && r.executable === false));
  assert.deepEqual([tie.status, tie.afterEstimatedGasWei, tie.reason], ['rejected', '0', 'gas_exceeds_edge']);
  assert.equal(loss.afterPoolFeesWei, '-1');
  assert.equal(flat.reason, 'no_pool_edge');
  const higher = await scan(rows => { if (rows[0].id === 1) rows[2].result = '0x3'; });
  assert.equal(higher.network.routes[0].status, 'rejected');
});

test('fails closed on invalid deployment, chain, block, price, RPC correlation or quote', async () => {
  for (const [id, result, reason] of [
    [1, '0xa', 'wrong_chain'], [2, { ...block, hash: '0x01' }, 'invalid_block'],
    [2, { ...block, timestamp: '0x1' }, 'stale_block'], [2, { ...block, timestamp: '0x102' }, 'stale_block'],
    [3, '0x0', 'invalid_gas_price'], [4, '0x' + word(1), 'deployment_mismatch'],
    [5, '0x' + word(2), 'deployment_mismatch'], [6, '0x' + word(eth.pool), 'deployment_mismatch'],
    [7, '0x01', 'invalid_quote'], [8, quote(1, 4295128740n), 'invalid_or_partial_quote'],
    [12, quote(0), 'invalid_or_partial_quote'], [15, { ...block, hash: '0x' + 'b'.repeat(64) }, 'block_changed'],
    [10, undefined, 'rpc_result_missing'],
  ]) {
    const { network } = await scan(rows => {
      const target = rows.find(r => r.id === id);
      if (target) {
        if (result === undefined) target.id = id - 1;
        else target.result = result;
      }
    });
    assert.equal(network.status, 'unknown');
    assert.equal(network.reason, reason);
    assert.deepEqual(network.routes, []);
  }
  const stale = await scan(undefined, 12_001);
  assert.equal(stale.network.reason, 'stale_scan');
  assert.deepEqual(stale.network.routes, []);
  assert.throws(() => uniswapMarket('bsc'), /Unknown Uniswap/);
});
