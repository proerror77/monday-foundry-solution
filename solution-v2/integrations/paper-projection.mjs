// Accept the output of verifyPaperMarket only. Raw envelopes and per-scan rows stay in the journal.
import { paperTypes } from '../ontology/trading/paper.mjs';

export const PAPER_TYPES = Object.freeze(paperTypes.map(t => t.apiName));
const digest = /^[a-f0-9]{64}$/;
const pick = (row, names) => Object.fromEntries(names.map(name => [name, row[name]]));

export function paperManifest(summary) {
  const { evidenceDigest, policyDigest, startedAt, through, terminal, accepted, strategies } = summary;
  const duration = Date.parse(through) - Date.parse(startedAt);
  if (!digest.test(evidenceDigest) || !digest.test(policyDigest) || !(duration >= 0) || !summary.validScans
      || summary.validScans > summary.scans || terminal !== (duration >= 86400000)
      || typeof accepted !== 'boolean' || (accepted && !terminal)
      || strategies.length !== 2 || new Set(strategies.map(s => s.strategyId)).size !== 2) {
    throw new Error('Invalid or unstarted paper session');
  }
  const records = Object.fromEntries(PAPER_TYPES.map(type => [type, []]));
  const id = (kind, suffix = '') => 'src:paper:' + kind + ':' + evidenceDigest + suffix;
  const sessionRef = id('session');
  records.PaperSession.push({
    paperSessionId: sessionRef, title: 'Paper observation window', phase: terminal ? 'terminal' : 'observing',
    evidenceDigest, policyDigest, startedAt, through, accepted,
    ...pick(summary, ['runId', 'scans', 'validScans', 'gaps', 'maxGapMs', 'coverage']),
  });
  for (const strategy of strategies) {
    const { latest, strategyId } = strategy;
    const suffix = ':' + strategyId;
    const searcherRef = id('searcher', suffix);
    records.SearcherStrategy.push({
      searcherStrategyId: searcherRef, sessionRef, title: strategyId, strategyId,
      ...pick(strategy, ['signals', 'roundTrips', 'netUsdt', 'benchmarkRoundTrips', 'benchmarkNetUsdt',
        'unresolved', 'benchmarkUnresolved', 'open']),
    });
    if (!latest) {
      if (strategy.roundTrips || strategy.benchmarkRoundTrips) throw new Error('Missing completed simulation');
      continue;
    }
    const { benchmark, detectedAt, openedAt, closedAt, quantityEth, estimatedEdgeBps, legs } = latest;
    if (strategyId !== latest.strategyId || legs.length !== 2 || legs[0].side !== 'buy' || legs[1].side !== 'sell'
        || !(benchmark ? strategy.benchmarkRoundTrips : strategy.roundTrips)
        || !(Date.parse(startedAt) <= Date.parse(detectedAt) && Date.parse(detectedAt) < Date.parse(openedAt)
          && Date.parse(openedAt) < Date.parse(closedAt) && Date.parse(closedAt) <= Date.parse(through))) {
      throw new Error('Inconsistent paper opportunity');
    }
    const title = strategyId + (benchmark ? ' control' : ' signal');
    const opportunityRef = id('opportunity', suffix), routeRef = id('route', suffix), simulationRef = id('simulation', suffix);
    records.TradingOpportunity.push({
      tradingOpportunityId: opportunityRef, title, searcherRef, sampleId: latest.id, benchmark, detectedAt, estimatedEdgeBps,
    });
    records.TradingRoute.push({ tradingRouteId: routeRef, title, opportunityRef, quantityEth });
    records.ExecutionCostEstimate.push({
      executionCostEstimateId: id('cost', suffix), title, opportunityRef,
      ...pick(latest, ['estimatedFeesBps', 'estimatedSlippageBps']),
    });
    records.OpportunitySimulation.push({ opportunitySimulationId: simulationRef, title, routeRef, openedAt, closedAt });
    records.OpportunityOutcome.push({
      opportunityOutcomeId: id('outcome', suffix), title, simulationRef,
      ...pick(latest, ['grossUsdt', 'feesUsdt', 'slippageUsdt', 'netUsdt']),
    });
    for (const [legIndex, leg] of legs.entries()) {
      const part = suffix + ':' + legIndex;
      const legRef = id('leg', part), marketStateRef = id('state', part);
      const label = title + ' ' + leg.venue + ' ' + leg.product;
      records.OpportunityLeg.push({
        opportunityLegId: legRef, title: label, routeRef, legIndex,
        ...pick(leg, ['side', 'entryPrice', 'exitPrice', 'entrySizeEth', 'exitSizeEth', 'entryAt', 'exitAt']),
      });
      records.MarketState.push({
        marketStateId: marketStateRef, title: label, legRef, eventAt: leg.entryEventAt,
        ...pick(leg, ['venue', 'symbol', 'product']),
      });
      records.OrderBookSnapshot.push({
        orderBookSnapshotId: id('book', part), title: label, marketStateRef, bid: leg.entryBid, ask: leg.entryAsk,
        bidSizeEth: leg.entryBidSizeEth, askSizeEth: leg.entryAskSizeEth,
      });
    }
  }
  return { scope: 'paper:' + evidenceDigest, complete: false, records };
}
