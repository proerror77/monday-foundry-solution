// Public, read-only research. Two different pools let us quote the second leg against the same block.
import { createHash } from 'node:crypto';
import { uniswapMarket } from './market-reception.mjs';

// Uniswap V3 deployment registry and getPool(WETH, USDC, 3000) on each canonical factory.
// https://developers.uniswap.org/docs/protocols/v3/deployments
const secondPools = {
  ethereum: '0x8ad599c3a0ff1de082011efddc58f1908eb6e6d8',
  base: '0x6c561b446416e1a00e8e93e221854d6ea4171372',
  arbitrum: '0xc473e2aee3441bf9240be85eb122abb059a3b57c',
  optimism: '0xc1738d90e2e26c35784a0d3e3d8a9f795074bca4',
};
const principals = [10n ** 16n, 10n ** 17n]; // 0.01 and 0.1 WETH
export const poolRoundtripMarkets = Object.freeze(Object.keys(secondPools));
export function poolRoundtripPlan() {
  return principals.flatMap(principal => [[500, 3000], [3000, 500]].map(fees => ({ principal, fees })));
}
const deadlineMs = 12_000;
const word = n => BigInt(n).toString(16).padStart(64, '0');
const digest = bytes => createHash('sha256').update(bytes).digest('hex');
const hex = s => typeof s === 'string' && /^0x(?:0|[1-9a-f][0-9a-f]{0,63})$/.test(s);
class InvalidObservation extends Error {}
function check(valid, reason) {
  if (!valid) throw new InvalidObservation(reason);
}

function batchReader(url, fetchImpl, signal, receipts, now) {
  let next = 0;
  return async calls => {
    const requests = calls.map(([method, params]) => ({ jsonrpc: '2.0', method, params, id: ++next }));
    const body = JSON.stringify(requests);
    const response = await fetchImpl(url, {
      method: 'POST', signal, redirect: 'error', headers: { 'content-type': 'application/json' }, body,
    });
    check(response.ok, 'rpc_http_' + response.status);
    const bytes = await response.text();
    receipts.push({ requestSha256: digest(body), responseSha256: digest(bytes), knownAt: new Date(now()).toISOString() });
    const results = JSON.parse(bytes);
    check(Array.isArray(results) && results.length === requests.length, 'invalid_batch');
    const ordered = new Map(results.map(r => [r.id, r]));
    return requests.map(({ id }) => {
      const r = ordered.get(id);
      check(r?.jsonrpc === '2.0' && !r.error && r.result != null, 'rpc_result_missing');
      return r.result;
    });
  };
}

// QuoterV2.quoteExactInputSingle((tokenIn,tokenOut,amountIn,fee,sqrtPriceLimitX96)).
function quote(input, output, amount, fee) {
  return '0xc6a5026a' + [input, output, amount, fee, 0].map(word).join('');
}
function decodeQuote(raw) {
  check(typeof raw === 'string' && /^0x[a-f0-9]{256}$/.test(raw), 'invalid_quote');
  const [amount, sqrtAfter, crossed, gas] = raw.slice(2).match(/.{64}/g).map(s => BigInt('0x' + s));
  // Reaching either default price limit may imply a partial fill.
  check(amount > 0n && amount < (1n << 255n) && crossed < (1n << 32n) && gas > 0n && gas < (1n << 64n)
    && sqrtAfter > 4295128740n && sqrtAfter < 1461446703485210103287273052203988822378723970341n, 'invalid_or_partial_quote');
  return { amount, gas };
}

function classify({ principal, first, second, fees }, gasPrice) {
  // Both pool fees and price impact are already in the quoted outputs. Use ETH gas against WETH at par.
  const spread = second.amount - principal;
  const gasUnits = 21_000n + first.gas + second.gas;
  const gas = gasUnits * gasPrice;
  const residual = spread - gas;
  return {
    feesPpm: fees, principalWethWei: String(principal), intermediateUsdcMicros: String(first.amount),
    returnWethWei: String(second.amount), afterPoolFeesWei: String(spread),
    gasUnitsEstimate: String(gasUnits), gasPriceWei: String(gasPrice), estimatedGasWei: String(gas),
    afterEstimatedGasWei: String(residual),
    status: residual > 0n ? 'candidate' : 'rejected',
    reason: spread <= 0n ? 'no_pool_edge' : residual <= 0n ? 'gas_exceeds_edge' : 'requires_cost_validation',
    verifiedNetProfitWei: null, executable: false,
  };
}

// The offline projection and the live reader use the same deployment and cost boundaries.
export function poolRoundtripSource(market) {
  check(Object.hasOwn(secondPools, market), 'unsupported_market');
  const { chain, rpcUrl, factory, base, quote: usdc, pool } = uniswapMarket(market);
  const quoter = market === 'base' ? '0x3d4e44eb1374240ce5f1b871ab261cd16335b76a' : '0x61ffe014ba17989e743c5f6cb21bf9697530b21e';
  const pools = { 500: pool, 3000: secondPools[market] };
  return {
    market, chainId: 'eip155:' + chain, rpcUrl, factory, quoter, pools, weth: base, usdc, receipts: [],
    gasAsset: 'ETH', maximumBlockAgeMs: chain === 1 ? 45_000 : 15_000,
    unverifiedCosts: ['router_overhead', 'inclusion_bid', 'funding', 'state_drift', ...(chain === 1 ? [] : ['l1_data_fee'])],
  };
}

async function observeNetwork(market, fetchImpl, now, signal) {
  const record = poolRoundtripSource(market);
  const { rpcUrl, factory, quoter, pools, weth: base, usdc } = record;
  const { chain, pool } = uniswapMarket(market);
  try {
    const read = batchReader(rpcUrl, fetchImpl, signal, record.receipts, now);
    const [id, block, price] = await read([['eth_chainId', []], ['eth_getBlockByNumber', ['latest', false]], ['eth_gasPrice', []]]);
    check(id === '0x' + chain.toString(16), 'wrong_chain');
    check(hex(block.number) && hex(block.timestamp) && typeof block.hash === 'string'
      && /^0x[a-f0-9]{64}$/.test(block.hash) && BigInt(block.hash) > 0n, 'invalid_block');
    const blockTime = Number(block.timestamp) * 1000;
    check(Number.isSafeInteger(blockTime) && blockTime <= now() && now() - blockTime <= record.maximumBlockAgeMs, 'stale_block');
    check(hex(price) && BigInt(price) > 0n && hex(block.baseFeePerGas), 'invalid_gas_price');
    // The provider's current estimate can be below this block's base fee. Never discount the base fee.
    record.suggestedGasPriceWei = String(BigInt(price));
    const gasPrice = BigInt(price) > BigInt(block.baseFeePerGas) ? BigInt(price) : BigInt(block.baseFeePerGas);
    record.block = { number: block.number, hash: block.hash, timestampMs: blockTime, baseFeeWei: String(BigInt(block.baseFeePerGas)) };
    const ref = { blockHash: block.hash, requireCanonical: true };
    const call = (to, data) => ['eth_call', [{ to, data }, ref]];
    const routes = poolRoundtripPlan();
    const [reportedFactory, primary, secondary, ...outbound] = await read([
      call(quoter, '0xc45a0155'), // factory()
      ...[500, 3000].map(f => call(factory, '0x1698ee82' + word(base) + word(usdc) + word(f))),
      ...routes.map(r => call(quoter, quote(base, usdc, r.principal, r.fees[0]))),
    ]);
    check(reportedFactory === '0x' + word(factory) && primary === '0x' + word(pool)
      && secondary === '0x' + word(pools[3000]) && primary !== secondary, 'deployment_mismatch');
    routes.forEach((r, i) => { r.first = decodeQuote(outbound[i]); });
    const inbound = await read(routes.map(r => call(quoter, quote(usdc, base, r.first.amount, r.fees[1]))));
    const [canonical] = await read([['eth_getBlockByNumber', [block.number, false]]]);
    check(canonical.number === block.number && canonical.hash === block.hash && canonical.timestamp === block.timestamp, 'block_changed');
    const results = routes.map((r, i) => classify({ ...r, second: decodeQuote(inbound[i]) }, gasPrice));
    return { ...record, status: 'observed', routes: results };
  } catch (error) {
    const reason = error instanceof InvalidObservation ? error.message : signal.aborted ? 'deadline' : 'rpc_unavailable';
    return { ...record, status: 'unknown', reason, routes: [] };
  }
}

export async function observeOpportunities({ fetchImpl = fetch, now = Date.now } = {}) {
  const start = now();
  const signal = AbortSignal.timeout(deadlineMs);
  const networks = await Promise.all(poolRoundtripMarkets.map(market => observeNetwork(market, fetchImpl, now, signal)));
  const end = now();
  // A slow peer can make the first network's quote stale by the time we publish this scan.
  for (const n of networks) {
    if (n.status !== 'observed') continue;
    if (end < start || end - start > deadlineMs || end - n.block.timestampMs > n.maximumBlockAgeMs) {
      Object.assign(n, { status: 'unknown', reason: 'stale_scan', routes: [] });
    }
  }
  return {
    schema: 'monday.public_pool_roundtrip.v1', observedAt: new Date(end).toISOString(), elapsedMs: end - start,
    strategy: 'dex_dex', finality: 'latest', costCoverage: 'partial', researchOnly: true, networks,
  };
}
