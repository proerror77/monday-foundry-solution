// Trading: runtimes, venues and instruments, trading results, execution health and reconciliation. Orders are filled by the
// native engine; here they are read-only summaries or references to its ledger.
import { domain, entity, field, history, instant, lifecycle, number, oneOf, ref, refs, text } from '../define.mjs';

export const trading = domain('Trading', '交易', 'Runtimes, trading results, execution health and reconciliation', [
  entity('TradingRuntime', 'Trading Runtime', 'A native engine: its version, where it is deployed, its endpoint, capabilities and health', {
    id: 'runtimeId',
    engineVersion: field('Engine version', text, true), serviceDeploymentRef: ref('ServiceDeployment', 'tradingRuntimes', 'Where it is deployed'),
    endpointRef: ref('ServiceEndpoint', 'tradingRuntimes', 'Endpoint'), capabilityRefs: refs('ResourceCapability', 'tradingRuntimes', 'Capabilities'),
    health: field('Health', oneOf('healthy', 'degraded', 'unhealthy', 'unknown')),
  }),
  entity('ExecutionVenue', 'Execution Venue', 'An exchange, a broker or a chain: a stable identity, the version of its rules, its status', {
    id: 'venueId',
    kind: field('Kind', oneOf('exchange', 'broker', 'chain'), true), rulesVersion: field('Version of its rules'), status: field('Status', oneOf('active', 'restricted', 'closed', 'unknown')),
  }),
  entity('Instrument', 'Instrument', 'A thing traded on a venue: a stable identity, the version of its rules, its status', {
    id: 'instrumentId',
    venueRef: ref('ExecutionVenue', 'instruments', 'Venue'), symbol: field('Symbol on the venue', text, true),
    rulesVersion: field('Version of its rules'), status: field('Status', oneOf('trading', 'halted', 'delisted', 'unknown')),
  }),
  entity('Order', 'Order', 'A read-only summary of an order, or a reference to it in the native ledger', {
    id: 'orderId',
    accountRef: history('TradingAccount', 'Account'), instrumentRef: history('Instrument', 'Instrument'),
    externalOrderId: field('What the venue calls it', text, true), ledgerRef: field('Native ledger', text, true), summary: field('Summary'),
  }),
  entity('Fill', 'Fill', 'A read-only summary of a fill, or a reference to it in the native ledger', {
    id: 'fillId',
    orderRef: ref('Order', 'fills', 'Order'), externalFillId: field('What the venue calls it', text, true), ledgerRef: field('Native ledger', text, true), summary: field('Summary'),
  }),
  entity('TradingPerformanceSnapshot', 'Trading Performance Snapshot', 'Actual return, cost, volume and slippage of a strategy or portfolio over a window, with its data time and source', {
    id: 'snapshotId',
    deploymentRef: history('StrategyDeployment', 'Deployment it is about'), portfolioRef: history('Portfolio', 'Portfolio it is about'),
    windowFrom: field('From', instant, true), windowTo: field('Until', instant, true), return: field('Return', number), costs: field('Costs', number),
    volume: field('Volume', number), slippage: field('Slippage', number), dataTime: field('Data time', instant, true), source: field('Source', text, true),
  }),
  entity('ExecutionHealthObservation', 'Execution Health Observation', 'Rejections, latency, market data and connection state, heartbeat and order anomalies of a runtime, and their source', {
    id: 'observationId',
    runtimeRef: history('TradingRuntime', 'Runtime it is about'), rejectionRate: field('Rejection rate', number), latencyMs: field('Latency in ms', number),
    marketDataState: field('Market data'), connectionState: field('Connection'), heartbeatAt: field('Heartbeat at', instant), orderAnomalies: field('Order anomalies'),
    observedAt: field('Observed at', instant, true), source: field('Source', text, true),
  }),
  entity('ReconciliationCase', 'Reconciliation Case', 'A reconciliation exception: account, runtime, evidence and how it is handled', {
    id: 'caseId', objectScope: null,
    accountRef: ref('TradingAccount', 'reconciliationCases', 'Account'), runtimeRef: ref('TradingRuntime', 'reconciliationCases', 'Runtime'),
    evidence: field('Evidence', text, true),
    state: lifecycle('Where the case stands', ['Opened', 'Investigating', 'Resolved', 'Confirmed']),
  }),
  entity('OperationalReview', 'Operational Review', 'An operations review of a strategy\'s performance and execution exceptions: assessment, recommendations, outcome', {
    id: 'reviewId', objectScope: null,
    deploymentRef: ref('StrategyDeployment', 'reviews', 'Deployment'), observationRefs: refs('PerformanceObservation', 'reviews', 'Observations it reviews'),
    assessment: field('Assessment', text, true), recommendations: field('Recommendations'), outcome: field('Outcome'),
  }),
]);
