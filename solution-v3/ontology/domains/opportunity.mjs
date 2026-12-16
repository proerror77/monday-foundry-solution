// Unified Opportunity & Simulation Domain.
// Replaces BOTH V2's 10 hardcoded ETH/USDT paper.mjs objects AND V2's hardcoded WETH/Wei facts.mjs candidate objects
// with one clean, asset-agnostic, venue-agnostic multi-leg opportunity model.
import {
  count, derivedField, domain, entity, field, number, oneOf, ref, reqRef,
  sharedField, structField, text, valueField,
} from '../define.mjs';
import { reviewableImpl } from '../interfaces.mjs';

export const opportunityDomain = domain(
  'Opportunity',
  '机会与推演',
  'Asset-agnostic multi-venue search sessions, non-executable opportunities, route legs, and counterfactual simulations',
  [
    entity('SearchSession', 'Search Session', 'Bounded multi-venue scan window or forward paper/shadow session with verified coverage and aggregate metrics', {
      id: 'sessionId',
      strategyId: valueField('Search or monitor policy identifier', 'EntityKey', true),
      policyDigest: valueField('Frozen search/simulation policy SHA-256 digest', 'Sha256Digest', true),
      evidenceDigest: sharedField('evidenceDigest', true),
      sourceSystem: sharedField('sourceSystem', true),
      windowFrom: sharedField('windowFrom', true),
      windowTo: sharedField('windowTo', true),
      knownAt: sharedField('knownAt', true),
      phase: field('Session lifecycle phase', oneOf('observing', 'terminal'), true),
      coverageRatio: valueField('Fraction of expected slots with valid quotes [0..1]', 'Percentage', true),
      acceptedWindow: field('Verifier accepted coverage window (never a trading approval)', { type: 'boolean' }, true),
      signalMetrics: structField('Aggregate simulated metrics for threshold-triggered signals', 'PerformanceMetrics'),
      benchmarkMetrics: structField('Separate control/benchmark metrics', 'PerformanceMetrics'),
      opportunityCount: derivedField(
        'Total opportunities recorded in this search session',
        count,
        { op: 'linked', path: [{ link: 'opportunities' }], aggregate: 'count' },
      ),
      interfaces: {
        EvidenceBacked: {
          properties: {
            evidenceDigest: 'evidenceDigest',
            sourceSystem: 'sourceSystem',
            knownAt: 'knownAt',
          },
          links: {},
          actions: {},
        },
        Reviewable: reviewableImpl('reviews'),
      },
    }),

    entity('Opportunity', 'Opportunity', 'Asset- and venue-agnostic multi-leg opportunity candidate (CEX arb, CEX-DEX, DEX-DEX, MEV, or Prediction); structurally non-executable', {
      id: 'opportunityId',
      sessionRef: reqRef('SearchSession', 'opportunities', 'Discovering search session'),
      opportunityFamily: field('Opportunity family across venues', oneOf(
        'cex_cex', 'cex_dex', 'dex_dex', 'cash_and_carry', 'funding_arb', 'prediction_arb', 'liquidation', 'backrun', 'other',
      ), true),
      isBenchmark: field('Control/benchmark sample rather than threshold signal', { type: 'boolean' }, true),
      detectedAt: sharedField('eventAt', true),
      knownAt: sharedField('knownAt', true),
      evidenceDigest: sharedField('evidenceDigest', true),
      sourceSystem: sharedField('sourceSystem', false),
      principal: structField('Reference principal size with explicit asset unit', 'MoneyAmount', true),
      estimatedEdgeBps: valueField('Gross estimated edge in basis points before costs', 'BasisPoints', true),
      estimatedCostBps: valueField('Estimated total execution cost in basis points', 'BasisPoints', true),
      costCoverage: field('Completeness of execution cost assumptions', oneOf('complete', 'partial', 'unknown'), true),
      costBreakdown: structField('Decomposed fees, gas, slippage, and financing assumptions', 'ExecutionCostBreakdown', true),
      rejectionReason: field('Why a scanned route did not qualify when rejected', oneOf('none', 'no_gross_edge', 'cost_exceeds_edge', 'thin_liquidity', 'stale_quote')),
      executable: sharedField('executable', true),
      netEdgeBps: derivedField(
        'Derived estimated net edge in basis points (estimatedEdgeBps - estimatedCostBps)',
        number,
        {
          op: 'subtract',
          left: { op: 'property', property: 'estimatedEdgeBps' },
          right: { op: 'property', property: 'estimatedCostBps' },
        },
      ),
      legCount: derivedField(
        'Number of execution legs comprising this opportunity route',
        count,
        { op: 'linked', path: [{ link: 'legs' }], aggregate: 'count' },
      ),
      simulationCount: derivedField(
        'Number of forward or counterfactual simulations run on this opportunity',
        count,
        { op: 'linked', path: [{ link: 'simulations' }], aggregate: 'count' },
      ),
      interfaces: {
        EvidenceBacked: {
          properties: {
            evidenceDigest: 'evidenceDigest',
            sourceSystem: 'sourceSystem',
            knownAt: 'knownAt',
          },
          links: {},
          actions: {},
        },
        Reviewable: reviewableImpl('reviews'),
      },
    }),

    entity('OpportunityLeg', 'Opportunity Leg', 'One asset-agnostic leg of an Opportunity anchored to a canonical Market and optional MarketObservation', {
      id: 'legId',
      opportunityRef: reqRef('Opportunity', 'legs', 'Parent opportunity'),
      marketRef: reqRef('Market', 'opportunityLegs', 'Canonical market observed for this leg'),
      observationRef: ref('MarketObservation', 'opportunityLegs', 'Supporting PIT market observation when captured'),
      legIndex: field('Zero-based sequence index within the route', count, true),
      side: field('Leg trade direction', oneOf('buy', 'sell', 'swap'), true),
      entryPrice: valueField('Observed entry quote/price', 'DecimalString', true),
      exitPrice: valueField('Observed closing quote/price when round-trip simulated', 'DecimalString'),
      size: structField('Simulated leg size with explicit asset unit', 'MoneyAmount', true),
      entryAt: sharedField('eventAt', true),
      exitAt: valueField('Exit observation timestamp when closed', 'UtcTimestamp'),
    }),

    entity('OpportunitySimulation', 'Opportunity Simulation', 'Forward or counterfactual cost/fill simulation for an Opportunity, strictly isolated from AccountLedger', {
      id: 'simulationId',
      opportunityRef: reqRef('Opportunity', 'simulations', 'Simulated opportunity'),
      openedAt: sharedField('windowFrom', true),
      closedAt: sharedField('windowTo', false),
      outcomeStatus: field('Simulation completion state', oneOf('settled', 'unfilled', 'unresolved', 'invalidated'), true),
      assumedCosts: structField('Cost assumptions applied during this simulation', 'ExecutionCostBreakdown', true),
      metrics: structField('Simulated net/gross return and PnL metrics', 'PerformanceMetrics', true),
      notes: field('Model assumptions excluded from simulation (e.g. queue priority, inclusion risk)', text),
    }),
  ],
);
