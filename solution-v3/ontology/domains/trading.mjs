// Trading & Account Core Domain: 1:1 cold semantic projection of rust_hft AccountLedger,
// ExecutionClient, Sentinel, FeedValidityGate, and Contract 4 (ExecutionQualityRollup + AccountLedgerProjection).
// §7.3 invariant: all execution/ledger records are strictly read-only projections; Foundry never writes live orders.
import { timeSeriesJsonSchema } from '@mdn-foundry/engine/packages/ontology/time-series.js';
import {
  count, derivedField, domain, entity, field, history, inlineTimeSeries, lifecycle,
  number, oneOf, ref, reqRef, sharedField, structField, text, timeSeriesRef, valueField,
} from '../define.mjs';
import { reviewableImpl } from '../interfaces.mjs';

export const tradingDomain = domain(
  'Trading',
  '交易与账本',
  'Read-only execution runtimes, portfolios, accounts, reconciled positions/balances, orders, fills, and Contract 4 execution quality rollups',
  [
    entity('TradingRuntime', 'Trading Runtime', 'Pure Rust hft-live runtime process with native latency and reject-rate time series', {
      id: 'runtimeId',
      engineVersion: field('Compiled Rust engine version or git SHA', text, true),
      environment: field('Deployment environment', oneOf('replay', 'paper', 'shadow', 'live_small', 'live'), true),
      health: field('Latest reported runtime health', oneOf('healthy', 'degraded', 'unhealthy', 'unknown'), true),
      tradingMode: field('Latest observed Sentinel TradingMode', oneOf('normal', 'degraded', 'paused', 'emergency', 'unknown')),
      latencyMsSeriesRef: timeSeriesRef('External p50/p99 hot-path latency series'),
      rejectRateSeries: inlineTimeSeries('Recent sampled OMS submission reject-rate series'),
      rejectRateMax5: derivedField(
        '5-sample rolling maximum reject rate',
        timeSeriesJsonSchema,
        { op: 'timeseries', property: 'rejectRateSeries', aggregate: 'max', window: { size: 5, step: 1 } },
      ),
    }),

    entity('Portfolio', 'Portfolio', 'Governed live or simulated trading portfolio with native equity/drawdown time series and derived rollups', {
      id: 'portfolioId',
      kind: field('Portfolio execution class', oneOf('live', 'simulated', 'shadow'), true),
      baseAsset: valueField('Accounting base currency/asset code', 'AssetCode', true),
      benchmark: field('Performance benchmark description', text),
      status: field('Portfolio status', oneOf('active', 'frozen', 'closed'), true),
      equitySeriesRef: timeSeriesRef('External portfolio equity curve series'),
      drawdownPctSeries: inlineTimeSeries('Recent sampled portfolio drawdown percentage series'),
      drawdownMax5: derivedField(
        '5-sample rolling maximum drawdown percentage',
        timeSeriesJsonSchema,
        { op: 'timeseries', property: 'drawdownPctSeries', aggregate: 'max', window: { size: 5, step: 1 } },
      ),
      positionCount: derivedField(
        'Active position count across linked accounts',
        count,
        { op: 'linked', path: [{ link: 'accounts' }, { link: 'positions' }], aggregate: 'count' },
      ),
      openProposalCount: derivedField(
        'Allocation proposals targeting this portfolio',
        count,
        { op: 'linked', path: [{ link: 'allocationProposals' }], aggregate: 'count' },
      ),
      interfaces: {
        RiskBearing: { properties: { riskState: 'status' }, links: {}, actions: {} },
      },
    }),

    entity('TradingAccount', 'Trading Account', 'Venue-scoped trading account aligned with rust_hft AccountModeV1; zero secrets stored', {
      id: 'accountId',
      portfolioRef: reqRef('Portfolio', 'accounts', 'Owning portfolio'),
      venueRef: reqRef('ExecutionVenue', 'accounts', 'Target execution venue'),
      accountMode: field('Operating mode aligned with AccountModeV1', oneOf(
        'PAPER_ONLY_ZERO_REAL_MONEY', 'SHADOW', 'LIVE_SMALL', 'LIVE',
      ), true),
      status: field('Account operational status', oneOf('active', 'restricted', 'closed', 'unknown'), true),
    }),

    entity('Position', 'Position', 'Reconciled exact-decimal position projected from rust_hft AccountLedgerProjectionV1', {
      id: 'positionId',
      accountRef: reqRef('TradingAccount', 'positions', 'Holding account'),
      instrumentRef: reqRef('Instrument', 'positions', 'Held instrument'),
      quantity: valueField('Exact signed decimal quantity', 'SignedDecimalString', true),
      vwapPrice: valueField('Exact non-negative VWAP entry price', 'DecimalString', true),
      realizedPnl: structField('Realized PnL with explicit quote asset', 'MoneyAmount'),
      unrealizedPnl: structField('Unrealized PnL with explicit quote asset', 'MoneyAmount'),
      asOf: sharedField('eventAt', true),
      nativeSource: sharedField('sourceSystem', true),
      reconciliationStatus: sharedField('reconciliationStatus', true),
      interfaces: {
        Reconcilable: {
          properties: {
            reconciliationStatus: 'reconciliationStatus',
            asOf: 'asOf',
            nativeSource: 'nativeSource',
          },
          links: {},
          actions: {},
        },
        Reviewable: reviewableImpl('reviews'),
      },
    }),

    entity('Balance', 'Balance', 'Reconciled exact-decimal asset balance projected from rust_hft AccountLedger', {
      id: 'balanceId',
      accountRef: reqRef('TradingAccount', 'balances', 'Holding account'),
      amount: structField('Exact total asset balance', 'MoneyAmount', true),
      available: structField('Exact unreserved available balance', 'MoneyAmount'),
      asOf: sharedField('eventAt', true),
      nativeSource: sharedField('sourceSystem', true),
      reconciliationStatus: sharedField('reconciliationStatus', true),
      interfaces: {
        Reconcilable: {
          properties: {
            reconciliationStatus: 'reconciliationStatus',
            asOf: 'asOf',
            nativeSource: 'nativeSource',
          },
          links: {},
          actions: {},
        },
        Reviewable: reviewableImpl('reviews'),
      },
    }),

    entity('PortfolioSnapshot', 'Portfolio Snapshot', 'Immutable, bitemporal, reconciled snapshot of portfolio state bound to SHA-256 payload digest', {
      id: 'snapshotId',
      bitemporal: true,
      portfolioRef: { ...history('Portfolio', 'Snapshotted portfolio (high-cardinality history key)'), required: true },
      revision: field('Monotonic ledger sequence or snapshot revision', text, true),
      takenAt: sharedField('eventAt', true),
      knownAt: sharedField('knownAt', true),
      evidenceDigest: sharedField('evidenceDigest', true),
      nativeSource: sharedField('sourceSystem', true),
      reconciliationStatus: sharedField('reconciliationStatus', true),
      mismatchCount: field('Exchange reconciliation mismatch count', count),
      interfaces: {
        PointInTimeObservation: {
          properties: {
            eventAt: 'takenAt',
            knownAt: 'knownAt',
            evidenceDigest: 'evidenceDigest',
            sourceSystem: 'nativeSource',
          },
          links: {},
          actions: {},
        },
        Reconcilable: {
          properties: {
            reconciliationStatus: 'reconciliationStatus',
            asOf: 'takenAt',
            nativeSource: 'nativeSource',
          },
          links: {},
          actions: {},
        },
        Reviewable: reviewableImpl('reviews'),
      },
    }),

    entity('Order', 'Order', 'Read-only aggregated order projection aligned with rust_hft LedgerOrder (no multi-fill PK collisions)', {
      id: 'orderId',
      accountRef: history('TradingAccount', 'Submitting account'),
      instrumentRef: history('Instrument', 'Traded instrument'),
      externalOrderId: field('Venue or client order identifier', text, true),
      clientOrderId: field('Deterministic strategy client_order_id', text),
      side: field('Order side', oneOf('buy', 'sell'), true),
      orderType: field('Order instruction type', oneOf('market', 'limit', 'stop', 'stop_limit', 'other'), true),
      tif: field('Time in force', oneOf('GTC', 'IOC', 'FOK', 'PostOnly')),
      reduceOnly: field('Whether the order is reduce-only', { type: 'boolean' }),
      orderStatus: field('Latest venue/ledger state', oneOf('pending', 'open', 'partially_filled', 'filled', 'cancelled', 'rejected', 'expired', 'unknown'), true),
      requestedQty: structField('Requested order quantity', 'MoneyAmount'),
      filledQty: structField('Cumulative filled quantity', 'MoneyAmount'),
      limitPrice: valueField('Limit price in quote units', 'DecimalString'),
      fillCount: field('Count of fills aggregated into this order', count),
      knownAt: sharedField('knownAt', true),
      ledgerRef: field('Authoritative native ledger or signed feedback log reference', text, true),
    }),

    entity('Fill', 'Fill', 'Read-only fill execution and settlement record referencing its parent Order', {
      id: 'fillId',
      orderRef: reqRef('Order', 'fills', 'Parent order'),
      externalFillId: field('Native fill or transaction log identifier', text, true),
      liquidityRole: field('Maker or taker role', oneOf('maker', 'taker', 'unknown')),
      executedQty: structField('Executed base/contract quantity', 'MoneyAmount', true),
      executionPrice: valueField('Exact-decimal execution price', 'DecimalString', true),
      feePaid: structField('Explicit fee paid on this fill', 'MoneyAmount'),
      executedAt: sharedField('eventAt', true),
      knownAt: sharedField('knownAt', true),
      ledgerRef: field('Authoritative native ledger reference', text, true),
    }),

    entity('ExecutionQualityRollup', 'Execution Quality Rollup', 'Contract 4 (monday.execution_quality_rollup.v1) structured rollup linking QuestDB microsecond telemetry to MondayV3', {
      id: 'rollupId',
      deploymentRef: history('StrategyDeployment', 'Target strategy deployment'),
      portfolioRef: history('Portfolio', 'Target portfolio'),
      strategyVersionRef: history('StrategyVersion', 'Evaluated strategy version'),
      environment: field('Execution environment', oneOf('paper', 'shadow', 'live_small', 'live'), true),
      windowFrom: sharedField('windowFrom', true),
      windowTo: sharedField('windowTo', true),
      knownAt: sharedField('knownAt', true),
      evidenceDigest: sharedField('evidenceDigest', true),
      sourceSystem: sharedField('sourceSystem', true),
      questdbTableRef: field('Off-box QuestDB table/window reference for microsecond ASOF drilldown', text),
      performance: structField('Structured window return, drawdown, and realized spread metrics', 'PerformanceMetrics', true),
      markouts: structField('Exact-decimal [0,1,2,4,8,16]s fill markout profile', 'MarkoutProfile'),
      selectivity: structField('Signal selectivity & fill gap counters', 'SelectivityStats'),
      feedHealth: structField('FeedValidityGate, OMS reject escalation, and on-chain reorg summary', 'FeedHealthSummary'),
      interfaces: {
        PointInTimeObservation: {
          properties: {
            eventAt: 'windowTo',
            knownAt: 'knownAt',
            evidenceDigest: 'evidenceDigest',
            sourceSystem: 'sourceSystem',
          },
          links: {},
          actions: {},
        },
      },
    }),

    entity('ExecutionHealthObservation', 'Execution Health Observation', 'Runtime connectivity, latency, feed validity, and OMS reject snapshot', {
      id: 'observationId',
      runtimeRef: history('TradingRuntime', 'Observed runtime'),
      eventAt: sharedField('eventAt', true),
      knownAt: sharedField('knownAt', false),
      sourceSystem: sharedField('sourceSystem', true),
      latencyP99Ms: field('Observed p99 decision-to-submit latency in ms', number),
      rejectionRate: field('Observed OMS rejection ratio [0..1]', number),
      connectionState: field('Venue connection state', oneOf('connected', 'degraded', 'disconnected', 'reconnecting', 'unknown'), true),
      marketDataState: field('FeedValidityGate state', oneOf('valid', 'stale', 'crossed', 'gap', 'unknown'), true),
      feedHealth: structField('Detailed FeedValidityGate and OMS escalation counters', 'FeedHealthSummary'),
      interfaces: {
        Observable: {
          properties: {
            eventAt: 'eventAt',
            knownAt: 'knownAt',
            sourceSystem: 'sourceSystem',
          },
          links: {},
          actions: {},
        },
      },
    }),

    entity('ReconciliationCase', 'Reconciliation Case', 'Governed exception tracking ledger vs venue discrepancies to confirmed resolution', {
      id: 'caseId',
      objectScope: null,
      accountRef: reqRef('TradingAccount', 'reconciliationCases', 'Affected trading account'),
      runtimeRef: ref('TradingRuntime', 'reconciliationCases', 'Reporting runtime'),
      evidenceDigest: sharedField('evidenceDigest', true),
      mismatchSummary: field('Structured description of discrepancy', text, true),
      state: lifecycle('Reconciliation case lifecycle state', ['Opened', 'Investigating', 'Resolved', 'Confirmed']),
      interfaces: {
        EvidenceBacked: { properties: { evidenceDigest: 'evidenceDigest' }, links: {}, actions: {} },
        Reviewable: reviewableImpl('reviews'),
      },
    }),
  ],
);
