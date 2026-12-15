// Immutable journal checkpoints. All relations stay inside a bounded checkpoint.
// Existing pool-specific Instruments already identify LiquidityPools by venue and poolId.
import { count, entity, field, flag, instant, key, number, oneOf, ref, sha256 } from '../define.mjs';

const fact = (description, schema) => field(description, schema, true);
const parent = (type, back, description) => ({ ...ref(type, back, description), required: true });
const positive = { type: 'number', exclusiveMinimum: 0 };
const nonnegative = { type: 'number', minimum: 0 };

export const paperTypes = [
  entity('PaperSession', 'Paper Session', 'Verified checkpoint of a forward simulation on public market data', {
    runId: fact('Stable run identity across checkpoints', key),
    policyDigest: fact('SHA-256 of the frozen simulation policy', sha256),
    evidenceDigest: fact('SHA-256 identifying this journal checkpoint', sha256),
    startedAt: fact('First usable public quotes', instant), through: fact('Last verified scan', instant),
    scans: fact('All scans', count), validScans: fact('Scans with usable quotes', count), gaps: fact('Detected gaps', count),
    coverage: fact('Fraction of expected time slots with valid quotes', { type: 'number', minimum: 0, maximum: 1 }),
    maxGapMs: fact('Maximum observation gap in milliseconds', count),
    phase: fact('Has the forward window ended', oneOf('observing', 'terminal')),
    accepted: fact('Verifier accepted the observation window. Never a trading approval', flag),
  }),
  entity('SearcherStrategy', 'Searcher Strategy', 'Checkpoint statistics for a search policy, separate from a deployed Strategy', {
    sessionRef: parent('PaperSession', 'searchers', 'Verified checkpoint'),
    strategyId: fact('Strategy name within the frozen policy', key),
    signals: fact('Qualifying signals', count), roundTrips: fact('Completed signal round trips', count),
    netUsdt: fact('Simulated signal result in USDT', number),
    unresolved: fact('Unresolved signal simulations', count),
    benchmarkUnresolved: fact('Unresolved control simulations', count),
    open: fact('Pending simulation at this checkpoint', flag),
    benchmarkRoundTrips: fact('Completed control round trips', count),
    benchmarkNetUsdt: fact('Simulated control result in USDT', number),
  }),
  entity('TradingOpportunity', 'Trading Opportunity', 'Representative evaluated opportunity or labelled benchmark', {
    searcherRef: parent('SearcherStrategy', 'opportunities', 'Search results for this checkpoint'),
    sampleId: fact('Journal record identity', key), benchmark: fact('Control observation independent of the signal threshold', flag),
    detectedAt: fact('When the opportunity was evaluated', instant),
    estimatedEdgeBps: fact('Estimated edge in basis points', number),
  }),
  entity('TradingRoute', 'Trading Route', 'Path evaluated for a representative observation', {
    opportunityRef: parent('TradingOpportunity', 'routes', 'Evaluated opportunity'),
    quantityEth: fact('Simulated ETH per leg', positive),
  }),
  entity('OpportunityLeg', 'Opportunity Leg', 'One simulated side of a route with a later closing quote', {
    routeRef: parent('TradingRoute', 'legs', 'Evaluated path'),
    legIndex: fact('Index in the route', count), side: fact('Entry side', oneOf('buy', 'sell')),
    entryPrice: fact('Simulated opening price in USDT per ETH', positive),
    exitPrice: fact('Simulated closing price in USDT per ETH', positive),
    entrySizeEth: fact('Available ETH at entry', positive), exitSizeEth: fact('Available ETH at exit', positive),
    entryAt: fact('Entry observation time', instant), exitAt: fact('Exit observation time', instant),
  }),
  entity('MarketState', 'Market State', 'Venue and product observed for a specific simulated entry', {
    legRef: parent('OpportunityLeg', 'marketStates', 'Observed leg'),
    venue: fact('Public venue code', key), symbol: fact('Native symbol', key),
    product: fact('Product class', oneOf('spot', 'perpetual')),
    eventAt: fact('Exchange event time', instant),
  }),
  entity('OrderBookSnapshot', 'Order Book Snapshot', 'Best bid and ask only, with displayed capacity', {
    marketStateRef: parent('MarketState', 'books', 'Market observation'),
    bid: fact('Best bid in USDT per ETH', positive), ask: fact('Best ask in USDT per ETH', positive),
    bidSizeEth: fact('ETH at the bid', positive), askSizeEth: fact('ETH at the ask', positive),
  }),
  entity('ExecutionCostEstimate', 'Execution Cost Estimate', 'Costs assumed by the paper strategy at detection', {
    opportunityRef: parent('TradingOpportunity', 'costEstimates', 'Evaluated opportunity'),
    estimatedFeesBps: fact('Fee assumption in basis points', nonnegative),
    estimatedSlippageBps: fact('Slippage assumption in basis points', nonnegative),
  }),
  entity('OpportunitySimulation', 'Opportunity Simulation', 'Paper round trip using subsequent public quotes only', {
    routeRef: parent('TradingRoute', 'simulations', 'Simulated path'),
    openedAt: fact('Opening observation time', instant), closedAt: fact('Closing observation time', instant),
  }),
  entity('OpportunityOutcome', 'Opportunity Outcome', 'Simulated result only, separate from the account ledger', {
    simulationRef: parent('OpportunitySimulation', 'outcomes', 'Forward simulation'),
    grossUsdt: fact('Gross simulated result in USDT', number), feesUsdt: fact('Modelled fees in USDT', nonnegative),
    slippageUsdt: fact('Modelled slippage in USDT', nonnegative), netUsdt: fact('Net simulated result in USDT', number),
  }),
];
