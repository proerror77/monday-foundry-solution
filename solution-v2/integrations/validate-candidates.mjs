// Guard the general Trading ingest as well as the evidence adapter. References in
// a candidate must resolve in the same batch, independently of any prior graph.
import { createHash } from 'node:crypto';
import { poolRoundtripSource } from './market-opportunities.mjs';
import { marketChains } from './market-reception.mjs';

function requireFact(valid, reason) {
  if (!valid) throw new Error('Inconsistent research candidate: ' + reason);
}

// The Ontology constrains decimal syntax. Check positivity without rounding
// very small trade quantities to the venue's display precision.
function validateEvent(event, market, lookup) {
  requireFact(event.eventId?.trim() && event.side, 'event identity');
  if (event.observationKind === 'trade') {
    requireFact(event.sizeUnit?.trim() && /[1-9]/.test(event.price ?? '') && /[1-9]/.test(event.size ?? '')
      && !event.inputRef && !event.outputRef && !event.inputAtoms && !event.outputAtoms, 'trade units');
    return;
  }
  const { baseRef, quoteRef } = market;
  requireFact(baseRef && quoteRef && baseRef !== quoteRef && ['buy', 'sell'].includes(event.side)
    && event.inputAtoms && event.outputAtoms && BigInt(event.inputAtoms) > 0n && BigInt(event.outputAtoms) > 0n
    && !event.price && !event.size && !event.sizeUnit, 'swap amounts');
  const sellBase = event.side === 'sell';
  requireFact(event.inputRef === (sellBase ? baseRef : quoteRef)
    && event.outputRef === (sellBase ? quoteRef : baseRef), 'swap direction');
  const deployment = lookup('ProtocolDeployment', market.deploymentRef);
  const network = lookup('BlockchainNetwork', deployment.networkRef);
  const instrument = lookup('Instrument', market.instrumentRef);
  const base = lookup('AssetRepresentation', baseRef), quote = lookup('AssetRepresentation', quoteRef);
  requireFact(base.networkRef === deployment.networkRef && quote.networkRef === deployment.networkRef
    && base.nativeId !== quote.nativeId && base.nativeId === instrument.baseAssetId && quote.nativeId === instrument.quoteAssetId
    && instrument.venueRef === market.venueRef && market.poolId && market.poolId === instrument.poolId, 'swap units');
  if (network.networkFamily === 'evm') requireFact(event.blockHash && event.blockNumber, 'swap block');
}

export function validateCandidates(rows) {
  const now = Date.now();
  const id = (kind, identity) => 'src:fact:' + kind + ':' + createHash('sha256')
    .update(typeof identity === 'string' ? identity : JSON.stringify(identity)).digest('hex');
  const referenced = new Set();
  const byKey = new Map(rows.map(({ kind, key, properties }) => [kind + ':' + key, properties]));
  function lookup(kind, key) {
    const value = byKey.get(kind + ':' + key);
    requireFact(value, 'missing ' + kind);
    return value;
  }
  for (const { kind, properties: c } of rows) {
    if (kind === 'StrategyRunMetrics') {
      const run = lookup('SearchRun', c.runRef);
      requireFact(run.policyDigest && ['cash-and-carry', 'cross-perp'].includes(run.strategyId)
        && c.runRef === id('paper', [run.evidenceDigest, run.strategyId])
        && c.strategyRunMetricsId === id('metrics', c.runRef), 'paper identity');
      requireFact(c.roundTrips + c.unresolved <= c.signals && (c.roundTrips || c.netUsdt === 0)
        && (c.benchmarkRoundTrips || c.benchmarkNetUsdt === 0), 'paper metrics');
      referenced.add(c.runRef);
    }
    if (kind === 'MarketObservation') {
      const market = lookup('Market', c.marketRef);
      requireFact(Date.parse(c.eventAt) <= Date.parse(c.knownAt) && Date.parse(c.knownAt) <= now, 'event clocks');
      if (c.observationKind !== 'quote') {
        requireFact(['trade', 'swap'].includes(c.observationKind)
          && c.marketObservationId === id('observation', [c.marketRef, c.evidenceDigest]), 'event identity');
        validateEvent(c, market, lookup);
      }
    }
    if (kind !== 'OpportunityCandidate') continue;
    requireFact(c.firstObservationRef === id('quote', [c.evidenceDigest, 0])
      && c.secondObservationRef === id('quote', [c.evidenceDigest, 1]), 'quote identity');
    for (const ref of [c.runRef, c.firstObservationRef, c.secondObservationRef]) referenced.add(ref);
    const run = lookup('SearchRun', c.runRef);
    const a = lookup('MarketObservation', c.firstObservationRef);
    const b = lookup('MarketObservation', c.secondObservationRef);
    requireFact(c.opportunityCandidateId === 'src:fact:candidate:' + c.evidenceDigest
      && c.runRef === 'src:fact:run:' + c.evidenceDigest && run.strategyId === 'dex_dex'
      && [run, a, b].every(x => x.evidenceDigest === c.evidenceDigest), 'evidence');
    requireFact(a.observationKind === 'quote' && b.observationKind === 'quote' && a.blockHash && a.blockNumber
      && a.blockHash === b.blockHash && a.blockNumber === b.blockNumber && a.eventAt === b.eventAt, 'quoted block');
    const buy = lookup('Market', a.marketRef), sell = lookup('Market', b.marketRef);
    const deployment = lookup('ProtocolDeployment', buy.deploymentRef);
    const network = lookup('BlockchainNetwork', deployment.networkRef);
    const source = poolRoundtripSource(marketChains.get(network.chainId)?.market);
    const first = Date.parse(a.knownAt), second = Date.parse(b.knownAt), detected = Date.parse(c.detectedAt);
    requireFact(Date.parse(run.startedAt) <= first && Date.parse(a.eventAt) <= first && first <= second
      && second <= detected && detected - Date.parse(a.eventAt) <= source.maximumBlockAgeMs
      && detected - Date.parse(run.startedAt) <= 12000, 'sequence');
    const venue = lookup('ExecutionVenue', buy.venueRef);
    requireFact(buy.deploymentRef === sell.deploymentRef && buy.venueRef === sell.venueRef
      && network.networkFamily === 'evm' && venue.chainId === network.chainId && venue.protocolId === deployment.protocolId
      && deployment.protocolId === source.factory && deployment.factory === source.factory
      && buy.poolId && sell.poolId && buy.poolId !== sell.poolId, 'pools');
    for (const market of [buy, sell]) {
      const instrument = lookup('Instrument', market.instrumentRef);
      requireFact(market.poolId === source.pools[market.feePpm]
        && instrument.venueRef === venue.venueId && instrument.poolId === market.poolId
        && instrument.baseAssetId === lookup('AssetRepresentation', market.baseRef).nativeId
        && instrument.quoteAssetId === lookup('AssetRepresentation', market.quoteRef).nativeId, 'instrument');
    }
    for (const [unit, symbol] of [[buy.baseRef, 'WETH'], [buy.quoteRef, 'USDC']]) {
      const representation = lookup('AssetRepresentation', unit);
      requireFact(representation.networkRef === deployment.networkRef
        && representation.nativeId === network.chainId + '/erc20:' + source[symbol.toLowerCase()]
        && lookup('Asset', representation.assetRef).symbol === symbol, 'asset');
    }
    requireFact(buy.baseRef === sell.baseRef && buy.quoteRef === sell.quoteRef
      && a.inputRef === buy.baseRef && a.outputRef === buy.quoteRef && b.inputRef === a.outputRef && b.outputRef === a.inputRef
      && a.inputAtoms === c.principalWethWei && a.outputAtoms === b.inputAtoms && b.inputAtoms
      && b.outputAtoms === c.returnWethWei, 'route');
    const expected = BigInt(c.returnWethWei) - BigInt(c.principalWethWei) - BigInt(c.gasUnitsEstimate) * BigInt(c.gasPriceWei);
    requireFact(['10000000000000000', '100000000000000000'].includes(c.principalWethWei)
      && BigInt(c.gasUnitsEstimate) >= 21002n && BigInt(c.gasUnitsEstimate) < 21000n + 2n ** 65n
      && BigInt(c.gasPriceWei) > 0n && BigInt(c.gasPriceWei) < 2n ** 256n
      && BigInt(c.returnWethWei) < 2n ** 255n && BigInt(a.outputAtoms) < 2n ** 255n
      && expected > 0n && expected.toString() === c.afterEstimatedGasWei, 'amounts');
    requireFact(c.costCoverage === 'partial' && c.executable === false
      && source.unverifiedCosts.every(item => c.unverifiedCosts.includes(item)), 'costs');
  }
  for (const row of rows) {
    if (row.kind === 'SearchRun' || (row.kind === 'MarketObservation' && row.properties.observationKind === 'quote')) {
      requireFact(referenced.has(row.key), 'orphan ' + row.kind);
    }
  }
}
