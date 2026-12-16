// Guard the general Trading ingest as well as the evidence adapter. References in
// a quoted route must resolve in the same batch, independently of any prior graph.
import { createHash } from 'node:crypto';
import { poolRoundtripPlan, poolRoundtripSource } from './market-opportunities.mjs';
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

const rejectionFields = ['rejectionReason', 'detectedAt', 'gasUnitsEstimate', 'gasPriceWei', 'afterEstimatedGasWei'];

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
      referenced.add('SearchRun:' + c.runRef);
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
    const candidate = kind === 'OpportunityCandidate';
    if (!candidate) {
      if (kind !== 'SearchRun' || !rejectionFields.some(k => Object.hasOwn(c, k))) continue;
      requireFact(rejectionFields.every(k => Object.hasOwn(c, k)), 'incomplete rejection');
    }
    // Rejected routes have no candidate or Link. Both outcomes share the
    // same ordered quote identities and evidence requirements.
    const run = candidate ? lookup('SearchRun', c.runRef) : c;
    const firstId = id('quote', [c.evidenceDigest, 0]), secondId = id('quote', [c.evidenceDigest, 1]);
    if (candidate) {
      requireFact(c.opportunityCandidateId === 'src:fact:candidate:' + c.evidenceDigest
        && !rejectionFields.some(k => Object.hasOwn(run, k)), 'candidate identity or rejected run');
      requireFact(c.firstObservationRef === firstId && c.secondObservationRef === secondId, 'quote identity');
    }
    referenced.add('SearchRun:' + run.searchRunId);
    referenced.add('MarketObservation:' + firstId);
    referenced.add('MarketObservation:' + secondId);
    const a = lookup('MarketObservation', firstId);
    const b = lookup('MarketObservation', secondId);
    requireFact(run.searchRunId === 'src:fact:run:' + c.evidenceDigest && run.strategyId === 'dex_dex'
      && !run.policyDigest && [run, a, b].every(x => x.evidenceDigest === c.evidenceDigest), 'evidence');
    requireFact(a.observationKind === 'quote' && b.observationKind === 'quote' && a.blockHash && BigInt(a.blockHash) > 0n
      && a.blockNumber && BigInt(a.blockNumber) < 2n ** 256n
      && a.blockHash === b.blockHash && a.blockNumber === b.blockNumber && a.eventAt === b.eventAt, 'quoted block');
    const buy = lookup('Market', a.marketRef), sell = lookup('Market', b.marketRef);
    const deployment = lookup('ProtocolDeployment', buy.deploymentRef);
    const network = lookup('BlockchainNetwork', deployment.networkRef);
    const source = poolRoundtripSource(marketChains.get(network.chainId)?.market);
    const first = Date.parse(a.knownAt), second = Date.parse(b.knownAt), detected = Date.parse(c.detectedAt);
    requireFact(Date.parse(run.startedAt) <= first && Date.parse(a.eventAt) <= first && first <= second
      && second <= detected && detected <= now && detected - Date.parse(a.eventAt) <= source.maximumBlockAgeMs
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
      && a.outputAtoms === b.inputAtoms && b.inputAtoms && b.outputAtoms, 'route');
    const spread = BigInt(b.outputAtoms) - BigInt(a.inputAtoms);
    const expected = spread - BigInt(c.gasUnitsEstimate) * BigInt(c.gasPriceWei);
    requireFact(poolRoundtripPlan().some(({ principal, fees }) => String(principal) === a.inputAtoms
      && buy.feePpm === fees[0] && sell.feePpm === fees[1]), 'route plan');
    requireFact(BigInt(c.gasUnitsEstimate) >= 21002n && BigInt(c.gasUnitsEstimate) <= 21000n + 2n * (2n ** 64n - 1n)
      && BigInt(c.gasPriceWei) > 0n && BigInt(c.gasPriceWei) < 2n ** 256n
      && BigInt(b.outputAtoms) > 0n && BigInt(b.outputAtoms) < 2n ** 255n && BigInt(a.outputAtoms) < 2n ** 255n
      && expected.toString() === c.afterEstimatedGasWei, 'amounts');
    if (candidate) {
      requireFact(expected > 0n && a.inputAtoms === c.principalWethWei && b.outputAtoms === c.returnWethWei, 'candidate amounts');
      requireFact(c.costCoverage === 'partial' && c.executable === false
        && source.unverifiedCosts.every(item => c.unverifiedCosts.includes(item)), 'costs');
    } else {
      requireFact(expected <= 0n && c.rejectionReason === (spread <= 0n ? 'no_pool_edge' : 'gas_exceeds_edge'), 'rejection');
    }
  }
  for (const row of rows) {
    if (row.kind === 'SearchRun' || (row.kind === 'MarketObservation' && row.properties.observationKind === 'quote')) {
      requireFact(referenced.has(row.kind + ':' + row.key), 'orphan ' + row.kind);
    }
  }
}
