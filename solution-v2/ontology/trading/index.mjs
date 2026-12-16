// Trading: runtimes, venues and instruments, trading results, execution health and reconciliation. Orders are filled by the
// native engine; here they are read-only summaries or references to its ledger.
import { factTypes } from './facts.mjs';
import { paperTypes } from './paper.mjs';
import { count, domain, entity, field, history, instant, key, lifecycle, list, number, oneOf, ref, refs, sha256, text } from '../define.mjs';

// Keep related parts of each observation together. An absent observation makes no claim.
const record = (required, optional = {}) => ({
  type: 'object', additionalProperties: false, required: Object.keys(required), properties: { ...required, ...optional },
});
const provenance = { source: text, knownAt: instant };
const attribution = { ...provenance, basis: oneOf('observed', 'inferred') };
// Asset-scoped integer strings preserve native units beyond JavaScript's safe integer range.
const amount = record({
  assetId: key, atoms: { type: 'string', pattern: '^(0|[1-9][0-9]*)$', maxLength: 100 },
  decimals: { type: 'integer', minimum: 0, maximum: 255 },
});
const transaction = { ...provenance, chainId: key, transactionId: key };
const chainTransaction = {
  oneOf: [
    record({ ...transaction, inclusion: oneOf('pending', 'not_included', 'unknown') }),
    record({
      ...transaction, inclusion: oneOf('included', 'finalized', 'reorged'),
      blockHash: key, blockNumber: count, transactionIndex: count, outcome: oneOf('success', 'reverted', 'failed', 'unknown'),
    }),
  ],
};
const executionCost = record({
  ...provenance, kind: oneOf('network_fee', 'builder_payment', 'venue_fee', 'financing', 'other'), amount,
});

// Scope each deployment and asset independently. No common symbol implies fungibility.
export const venueMetadata = {
  exchangeModel: field('Who operates the exchange, independent of matching mechanism', oneOf('cex', 'dex')),
  chainId: field('Network identifier including its namespace', key),
  networkFamily: field('Network interface family', oneOf('evm', 'solana', 'move', 'other')),
  protocolId: field('Protocol deployment on this network', key),
  deploymentVersion: field('Version of this protocol deployment'),
  settlementChainId: field('Settlement network, which may differ from the execution network', key),
  settlementModel: field('How trades settle', oneOf('internal_ledger', 'on_chain', 'clearing', 'hybrid')),
  custodyModel: field('Who controls the assets', oneOf('custodial', 'self_custody', 'smart_contract', 'hybrid')),
};
const representation = record({
  assetId: key, representationId: key, kind: oneOf('custodial', 'native', 'wrapped', 'bridged', 'token', 'other'),
}, { chainId: key, decimals: { type: 'integer', minimum: 0, maximum: 255 }, issuer: text });
const derivative = record({ underlyingAssetId: key, settlementAssetId: key }, {
  payoff: oneOf('linear', 'inverse', 'quanto'),
  contractMultiplier: { type: 'string', pattern: '^(?:[1-9][0-9]*(?:[.][0-9]+)?|0[.][0-9]*[1-9][0-9]*)$', maxLength: 100 },
  fundingIntervalSeconds: { type: 'integer', minimum: 1 }, expiry: instant,
});
const prediction = record({ eventId: text, marketId: text, outcomeId: text }, {
  seriesId: text, conditionId: text, tokenId: text, resolutionSource: text, rulesDigest: sha256, closesAt: instant,
  resolutionState: oneOf('open', 'closed', 'proposed', 'disputed', 'resolved', 'settled', 'void', 'unknown'),
});

export const trading = domain('Trading', '交易', 'Runtimes, trading results, execution health and reconciliation', [
  entity('TradingRuntime', 'Trading Runtime', 'A native engine: its version, where it is deployed, its endpoint, capabilities and health', {
    id: 'runtimeId',
    engineVersion: field('Engine version', text, true), serviceDeploymentRef: ref('ServiceDeployment', 'tradingRuntimes', 'Where it is deployed'),
    endpointRef: ref('ServiceEndpoint', 'tradingRuntimes', 'Endpoint'), capabilityRefs: refs('ResourceCapability', 'tradingRuntimes', 'Capabilities'),
    health: field('Health', oneOf('healthy', 'degraded', 'unhealthy', 'unknown')),
  }),
  entity('ExecutionVenue', 'Execution Venue', 'An exchange, a broker or a chain: a stable identity, the version of its rules, its status', {
    id: 'venueId',
    ...venueMetadata,
    capabilityRefs: refs('ResourceCapability', 'executionVenues', 'Bound operations. Availability and authorization are separate checks'),
    kind: field('Kind', oneOf('exchange', 'broker', 'chain'), true), rulesVersion: field('Version of its rules'), status: field('Status', oneOf('active', 'restricted', 'closed', 'unknown')),
  }),
  entity('Instrument', 'Instrument', 'A thing traded on a venue: a stable identity, the version of its rules, its status', {
    id: 'instrumentId',
    marketMechanism: field('How orders match or swaps are priced', oneOf('order_book', 'amm', 'hybrid', 'rfq', 'auction', 'other')),
    productKind: field('Contract or spot market', oneOf('spot', 'perpetual', 'future', 'option', 'event_contract', 'other')),
    pricingModel: field('Price formation independent of custody', oneOf('order_book', 'amm_curve', 'oracle', 'index', 'hybrid')),
    assetRepresentations: field('Venue-specific units and networks. Conversion requires separate evidence', list(representation)),
    derivativeSpec: field('Terms reported by the derivatives venue', derivative),
    predictionSpec: field('Venue-scoped outcome and adjudication terms. A title alone never proves equivalence', prediction),
    baseAssetId: field('Venue or chain scoped base asset', key), quoteAssetId: field('Venue or chain scoped quote asset', key),
    poolId: field('Pool identity within its network and protocol, for a pool-specific instrument', key),
    venueRef: ref('ExecutionVenue', 'instruments', 'Venue'), symbol: field('Symbol on the venue', text, true),
    rulesVersion: field('Version of its rules'), status: field('Status', oneOf('trading', 'halted', 'delisted', 'unknown')),
  }),
  entity('Order', 'Order', 'A read-only summary of an order, or a reference to it in the native ledger', {
    id: 'orderId',
    side: field('Direction in the base asset', oneOf('buy', 'sell')), requestedAmount: field('Requested quantity with its unit', amount),
    orderType: field('Order instruction reported by the venue', oneOf('market', 'limit', 'stop', 'stop_limit', 'other')),
    limitPrice: field('Limit in quote asset per quoted unit of the instrument', amount),
    orderStatus: field('Last reported venue state, independent of any chain receipt', oneOf('pending', 'open', 'partially_filled', 'filled', 'cancelled', 'rejected', 'expired')),
    knownAt: field('When this order summary became available from the ledger', instant),
    mevLeg: field('Order grouping and proposed role. Leg index does not imply block ordering', record({
      ...attribution, groupId: key, legIndex: count, role: oneOf('swap', 'cex_hedge', 'dex_hedge', 'liquidation', 'liquidity', 'other'),
    }, { bundleId: key, triggerTransactionId: key })),
    searcherAttribution: field('Evidence for the searcher identity, distinct from the sender address', record({ ...attribution, searcherId: key })),
    chainTransaction: field('Transaction observation with block position and outcome only for a witnessed inclusion', chainTransaction),
    executionCosts: field('Actual separate debits, recorded once per transaction or venue order. Exclude costs already in fill amounts',
      { type: 'array', items: executionCost }),
    accountRef: history('TradingAccount', 'Account'), instrumentRef: history('Instrument', 'Instrument'),
    externalOrderId: field('What the venue calls it', text, true), ledgerRef: field('Native ledger', text, true), summary: field('Summary'),
  }),
  entity('Fill', 'Fill', 'A read-only summary of a fill, or a reference to it in the native ledger', {
    id: 'fillId',
    liquidityRole: field('Role reported by the venue for this fill', oneOf('maker', 'taker')),
    execution: field('Filled quantity in contracts or base units and quote price per quoted unit, independent of asset settlement', record({
      ...provenance, quantity: amount, price: amount, executedAt: instant,
    })),
    settlement: field('Executed asset flows on this fill or swap hop, from the trader perspective', record({
      ...provenance, paid: amount, received: amount, executedAt: instant,
    }, { poolId: key, logIndex: count })),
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
    paperSessionRef: ref('PaperSession', 'reviews', 'Terminal paper checkpoint'),
    candidateRef: ref('OpportunityCandidate', 'reviews', 'Candidate requiring evidence review'),
    deploymentRef: ref('StrategyDeployment', 'reviews', 'Deployment'), observationRefs: refs('PerformanceObservation', 'reviews', 'Observations it reviews'),
    assessment: field('Assessment', text, true), recommendations: field('Recommendations'), outcome: field('Outcome'),
  }),
  ...paperTypes,
  ...factTypes,
]);
