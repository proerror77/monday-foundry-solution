// Read-only evidence adapters. A route export binds a quoted path to a particular
// scan. It cannot prove RPC authenticity, finality, execution or net profit.
import { lstatSync, readFileSync } from 'node:fs';
import { join } from 'node:path';
import { isDeepStrictEqual as equal } from 'node:util';
import { collectDomain, sha256Text } from './domain-collectors.mjs';
import { validateDomainRows } from './domain-store.mjs';
import { marketChains, verifyMarketSnapshot } from './market-reception.mjs';
import { poolRoundtripPlan, poolRoundtripSource } from './market-opportunities.mjs';
import { verifyPaperMarket } from './paper-market.mjs';

function check(ok, label) {
  if (!ok) throw new Error('Invalid market facts: ' + label);
}
const id = (kind, identity) => 'src:fact:' + kind + ':' + sha256Text(identity);
const iso = ms => new Date(ms).toISOString();
const hash = value => typeof value === 'string' && /^[a-f0-9]{64}$/.test(value);
const natural = n => Number.isSafeInteger(n) && n >= 0;
const uint = value => typeof value === 'string' && /^(0|[1-9][0-9]{0,77})$/.test(value) && BigInt(value) < 2n ** 256n;

function addMarket(records, venue, instrument, feePpm) {
  const { chainId, protocolId, venueId: venueRef } = venue;
  const { instrumentId: instrumentRef, poolId, title } = instrument;
  const market = { marketId: id('market', instrumentRef), title, venueRef, instrumentRef };
  let networkRef;
  if (chainId) {
    const chain = marketChains.get(chainId);
    check(chain && protocolId && poolId, 'chain identity');
    networkRef = id('network', chainId);
    records.BlockchainNetwork.push({ blockchainNetworkId: networkRef, title: chain.title, chainId, networkFamily: chain.family });
    const deploymentRef = id('deployment', [chainId, protocolId]);
    records.ProtocolDeployment.push({ protocolDeploymentId: deploymentRef, title: venue.title,
      networkRef, protocolId, ...(chain.family === 'evm' && { factory: protocolId }) });
    Object.assign(market, { deploymentRef, poolId });
    if (feePpm !== undefined) market.feePpm = feePpm;
  }
  // Separate venue claims, native contracts and mints even if their display symbols match.
  // A prediction outcome is identified by its instrument and resolution terms.
  const symbols = chainId ? instrument.symbol.split('/') : [];
  for (const [index, nativeId] of [instrument.baseAssetId, instrument.quoteAssetId].entries()) {
    if (!nativeId) continue;
    const symbol = symbols[index] ?? nativeId.split(':').at(-1);
    const assetRef = id('asset', nativeId);
    const assetRepresentationId = id('representation', nativeId);
    const kind = networkRef ? 'token' : venue.exchangeModel === 'cex' ? 'custodial' : 'other';
    records.Asset.push({ assetId: assetRef, title: nativeId, symbol });
    records.AssetRepresentation.push({ assetRepresentationId, title: nativeId, nativeId, assetRef, kind,
      ...(networkRef && { networkRef }) });
    market[index ? 'quoteRef' : 'baseRef'] = assetRepresentationId;
  }
  records.ExecutionVenue.push(venue);
  records.Instrument.push(instrument);
  records.Market.push(market);
  return market;
}

function swapFields(swap, market, chainId) {
  const [base, quote] = chainId.startsWith('solana:') ? [swap.wsolDeltaAtoms, swap.usdcDeltaAtoms]
    : chainId === 'eip155:56' ? [swap.wbnbDeltaAtoms, swap.usdtDeltaAtoms] : [swap.wethDeltaAtoms, swap.usdcDeltaAtoms];
  check([base, quote].every(x => typeof x === 'string' && /^-?[1-9][0-9]{0,77}$/.test(x))
    && (BigInt(base) > 0n) !== (BigInt(quote) > 0n), 'swap deltas');
  const sellsBase = BigInt(base) > 0n;
  return {
    observationKind: 'swap', side: sellsBase ? 'sell' : 'buy',
    inputRef: sellsBase ? market.baseRef : market.quoteRef, outputRef: sellsBase ? market.quoteRef : market.baseRef,
    inputAtoms: sellsBase ? base : quote, outputAtoms: (sellsBase ? quote : base).slice(1),
    ...(chainId.startsWith('eip155:') && { blockHash: swap.blockHash, blockNumber: String(swap.blockNumber) }),
  };
}

function addSnapshot(records, dir) {
  const { Trading, Data } = verifyMarketSnapshot(dir);
  const { ExecutionVenue, Instrument } = JSON.parse(readFileSync(Trading.path)).records;
  const { DatasetVersion } = JSON.parse(readFileSync(Data.path)).records;
  for (const [i, version] of DatasetVersion.entries()) {
    const { hash: evidenceDigest, asOf: knownAt, coverageFrom: eventAt } = version;
    const { file, eventId } = JSON.parse(version.lineage);
    const bytes = readFileSync(join(dir, file));
    check(sha256Text(bytes) === evidenceDigest, 'market evidence changed');
    const { observation: o } = JSON.parse(bytes);
    const venue = ExecutionVenue[i], instrument = Instrument[i];
    const market = addMarket(records, venue, instrument, instrument.rulesVersion === 'uniswap-v3:fee:500' ? 500 : undefined);
    if (!eventAt) continue; // No reported event for this market window.
    check(Date.parse(eventAt) <= Date.parse(knownAt) && Date.parse(knownAt) <= Date.now(), 'market clocks');
    const fields = o.latestSwap ? swapFields(o.latestSwap, market, venue.chainId) : {
      observationKind: 'trade', price: o.price, size: o.size, sizeUnit: o.sizeUnit ?? 'ETH',
      side: o.takerSide ?? (o.makerSide === 'buy' ? 'sell' : o.makerSide === 'sell' ? 'buy' : 'unknown'),
    };
    records.MarketObservation.push({
      marketObservationId: id('observation', [market.marketId, evidenceDigest]), title: instrument.title,
      marketRef: market.marketId, eventAt, knownAt, evidenceDigest, eventId, ...fields,
    });
  }
}

export function validateScan(sequence, scan, { unavailable = false } = {}) {
  const { observedAt, elapsedMs } = scan;
  const end = Date.parse(observedAt);
  check(natural(sequence) && sequence > 0 && natural(elapsedMs) && elapsedMs <= end
    && (elapsedMs <= 12000 || unavailable === true)
    && Number.isFinite(end) && iso(end) === observedAt && end <= Date.now()
    && equal(scan, { schema: 'monday.public_pool_roundtrip.v1', observedAt, elapsedMs, strategy: 'dex_dex',
      finality: 'latest', costCoverage: 'partial', researchOnly: true }), 'research scan');
  return end;
}

function validateRoute(tuple, candidatesOnly) {
  check(Array.isArray(tuple) && tuple.length === 4, 'route tuple');
  const [sequence, scan, network, route] = tuple;
  const end = validateScan(sequence, scan);
  const { elapsedMs } = scan;
  const { block, receipts, suggestedGasPriceWei } = network;
  const expected = poolRoundtripSource(network.market);
  check(equal(network, { ...expected, status: 'observed', block, receipts, suggestedGasPriceWei })
    && uint(suggestedGasPriceWei) && BigInt(suggestedGasPriceWei) > 0n, 'deployment or cost coverage');
  check(typeof block.hash === 'string' && /^0x[a-f0-9]{64}$/.test(block.hash) && BigInt(block.hash) > 0n
    && typeof block.number === 'string' && /^0x(0|[1-9a-f][0-9a-f]{0,63})$/.test(block.number)
    && equal(block, { hash: block.hash, number: block.number, baseFeeWei: block.baseFeeWei, timestampMs: block.timestampMs })
    && uint(block.baseFeeWei) && natural(block.timestampMs) && block.timestampMs % 1000 === 0
    && end - block.timestampMs <= expected.maximumBlockAgeMs, 'quoted block');
  let previous = Math.max(end - elapsedMs, block.timestampMs);
  check(Array.isArray(receipts) && receipts.length === 4, 'receipt count');
  for (const receipt of receipts) {
    const { knownAt, requestSha256, responseSha256 } = receipt;
    check(equal(receipt, { knownAt, requestSha256, responseSha256 }), 'receipt shape');
    const time = Date.parse(knownAt);
    check(time >= previous && time <= end && iso(time) === receipt.knownAt
      && hash(receipt.requestSha256) && hash(receipt.responseSha256), 'receipt identity or time');
    previous = time;
  }
  const { feesPpm, principalWethWei, intermediateUsdcMicros, returnWethWei, gasUnitsEstimate, gasPriceWei } = route;
  check(poolRoundtripPlan().some(({ principal, fees }) => String(principal) === principalWethWei && equal(fees, feesPpm))
    && [intermediateUsdcMicros, returnWethWei].every(x => uint(x) && BigInt(x) > 0n && BigInt(x) < 2n ** 255n)
    && uint(gasUnitsEstimate) && BigInt(gasUnitsEstimate) >= 21002n && BigInt(gasUnitsEstimate) <= 21000n + 2n * (2n ** 64n - 1n)
    && gasPriceWei === (BigInt(suggestedGasPriceWei) > BigInt(block.baseFeeWei) ? suggestedGasPriceWei : block.baseFeeWei),
  'route amounts');
  const spread = BigInt(returnWethWei) - BigInt(principalWethWei);
  const gas = BigInt(gasPriceWei) * BigInt(gasUnitsEstimate);
  const status = spread > gas ? 'candidate' : 'rejected';
  const reason = spread <= 0n ? 'no_pool_edge' : spread <= gas ? 'gas_exceeds_edge' : 'requires_cost_validation';
  check((!candidatesOnly || status === 'candidate') && equal(route, { feesPpm, principalWethWei, intermediateUsdcMicros, returnWethWei,
    gasUnitsEstimate, gasPriceWei, afterPoolFeesWei: String(spread), estimatedGasWei: String(gas),
    afterEstimatedGasWei: String(spread - gas), status, reason,
    verifiedNetProfitWei: null, executable: false }), 'unverified route');
}

// Canonicalize field order so equivalent JSON encodings identify a single research claim.
function ordered(value) {
  if (Array.isArray(value)) return value.map(ordered);
  if (value && typeof value === 'object') {
    return Object.fromEntries(Object.keys(value).sort().map(k => [k, ordered(value[k])]));
  }
  return value;
}

function addRoute(records, tuple, seen, candidatesOnly) {
  validateRoute(tuple, candidatesOnly);
  const [, scan, network, route] = tuple;
  const { chainId, block, weth, usdc, receipts, pools, factory, unverifiedCosts } = network;
  const { principalWethWei, intermediateUsdcMicros, returnWethWei, gasUnitsEstimate, gasPriceWei, afterEstimatedGasWei } = route;
  const evidenceDigest = sha256Text(ordered(tuple));
  const identity = sha256Text([tuple[0], scan.observedAt, chainId, route.feesPpm, principalWethWei]);
  if (seen.has(identity)) {
    check(seen.get(identity) === evidenceDigest, 'conflicting route export');
    return;
  }
  seen.set(identity, evidenceDigest);
  const runRef = 'src:fact:run:' + evidenceDigest;
  const venueId = 'src:market:' + chainId + ':uniswap-v3';
  const title = 'Uniswap V3 ' + marketChains.get(chainId).title.replace(/ mainnet$/, '');
  const venue = { venueId, title, kind: 'exchange', exchangeModel: 'dex', networkFamily: 'evm',
    settlementModel: 'on_chain', chainId, protocolId: factory };
  records.SearchRun.push({ searchRunId: runRef, title, strategyId: scan.strategy,
    startedAt: iso(Date.parse(scan.observedAt) - scan.elapsedMs), evidenceDigest,
    ...(route.status === 'rejected' && { rejectionReason: route.reason, detectedAt: scan.observedAt,
      gasUnitsEstimate, gasPriceWei, afterEstimatedGasWei }) });
  const observations = route.feesPpm.map((feePpm, i) => {
    const poolId = pools[feePpm];
    const instrument = { instrumentId: venueId + ':' + poolId, poolId, venueRef: venueId,
      title: 'Uniswap V3 WETH/USDC ' + (feePpm === 500 ? '0.05%' : '0.30%'), symbol: 'WETH/USDC',
      pricingModel: 'amm_curve', productKind: 'spot', marketMechanism: 'amm',
      baseAssetId: chainId + '/erc20:' + weth, quoteAssetId: chainId + '/erc20:' + usdc,
      rulesVersion: 'uniswap-v3:fee:' + feePpm };
    const market = addMarket(records, venue, instrument, feePpm);
    const marketObservationId = id('quote', [evidenceDigest, i]);
    records.MarketObservation.push({
      marketObservationId, title: instrument.title, marketRef: market.marketId, observationKind: 'quote',
      eventAt: iso(block.timestampMs), knownAt: receipts[i + 1].knownAt, evidenceDigest,
      blockHash: block.hash, blockNumber: String(BigInt(block.number)),
      inputRef: i ? market.quoteRef : market.baseRef, outputRef: i ? market.baseRef : market.quoteRef,
      inputAtoms: i ? intermediateUsdcMicros : principalWethWei, outputAtoms: i ? returnWethWei : intermediateUsdcMicros,
    });
    return marketObservationId;
  });
  if (route.status === 'rejected') return;
  records.OpportunityCandidate.push({
    opportunityCandidateId: 'src:fact:candidate:' + evidenceDigest, title, evidenceDigest, runRef,
    firstObservationRef: observations[0], secondObservationRef: observations[1], detectedAt: scan.observedAt,
    principalWethWei, returnWethWei, gasUnitsEstimate, gasPriceWei, afterEstimatedGasWei,
    costCoverage: scan.costCoverage, unverifiedCosts, executable: false,
  });
}

function addPaper(records, dir) {
  check(lstatSync(join(dir, 'paper.sqlite')).isFile(), 'paper journal');
  const { evidenceDigest, policyDigest, strategies, startedAt } = verifyPaperMarket(dir);
  check(startedAt, 'paper start');
  for (const strategy of strategies) {
    const { strategyId, signals, roundTrips, netUsdt, benchmarkRoundTrips, benchmarkNetUsdt,
      unresolved, benchmarkUnresolved, unfilled, open } = strategy;
    const runRef = id('paper', [evidenceDigest, strategyId]);
    records.SearchRun.push({ searchRunId: runRef, title: strategyId, strategyId, startedAt, evidenceDigest, policyDigest });
    records.StrategyRunMetrics.push({ strategyRunMetricsId: id('metrics', runRef), title: strategyId, runRef,
      signals, roundTrips, netUsdt, benchmarkRoundTrips, benchmarkNetUsdt, unresolved, benchmarkUnresolved, unfilled, open });
  }
}

// A partial manifest never reconciles unrelated records or marks a whole market complete.
export function marketFacts({ candidates, routes, routeTuples = [], snapshot, paper }) {
  const records = { Asset: [], BlockchainNetwork: [], AssetRepresentation: [], ProtocolDeployment: [],
    ExecutionVenue: [], Instrument: [], Market: [], MarketObservation: [], SearchRun: [], OpportunityCandidate: [], StrategyRunMetrics: [] };
  if (snapshot) addSnapshot(records, snapshot);
  if (paper) addPaper(records, paper);
  const seen = new Map();
  for (const [path, candidatesOnly] of [[candidates, true], [routes, false]]) {
    if (!path) continue;
    const stat = lstatSync(path);
    check(stat.isFile() && stat.size <= 16 * 1024 * 1024, 'route export');
    for (const line of readFileSync(path, 'utf8').trim().split(/\r?\n/)) {
      addRoute(records, JSON.parse(line), seen, candidatesOnly);
    }
  }
  for (const tuple of routeTuples) addRoute(records, tuple, seen, false);
  for (const kind of Object.keys(records)) if (!records[kind].length) delete records[kind];
  const run = collectDomain('Trading', { records, complete: false });
  check(run.rows.length && run.inputs.every(x => x.status === 'ok'), 'Trading source schema');
  validateDomainRows(run.rows, 'Trading');
  const normalized = {};
  for (const { kind, properties } of run.rows) (normalized[kind] ??= []).push(properties);
  return { scope: 'market-facts:' + sha256Text(normalized), complete: false, records: normalized };
}
