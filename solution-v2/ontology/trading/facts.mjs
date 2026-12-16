// The Trading collector projects public market evidence and verified paper journals.
// Observations stand independently of searches. A positive quote is never an execution.
import { count, entity, field, history, instant, key, list, number, oneOf, ref, sha256, text } from '../define.mjs';

const required = (description, schema = key) => field(description, schema, true);
const parent = (...args) => ({ ...ref(...args), required: true });
const unsigned = { type: 'string', pattern: '^(0|[1-9][0-9]*)$', maxLength: 100 };
const positive = { type: 'string', pattern: '^[1-9][0-9]*$', maxLength: 100 };
const decimal = { type: 'string', pattern: '^(0|[1-9][0-9]*)([.][0-9]+)?$', maxLength: 100 };
const idSchema = { type: 'string', pattern: '^src:fact:[A-Za-z0-9_-]{1,80}:[0-9a-f]{64}$' };
const evidence = required('SHA-256 of the source evidence', sha256);
const eventAt = required('Time of the observed market event', instant);

export const observable = {
  apiName: 'Observable', description: 'Market evidence with a source event time',
  properties: { eventAt }, optionalProperties: [], links: {}, actions: {},
};

export const factTypes = [
  entity('Asset', 'Asset', 'An asset identified by source identity. A common symbol never establishes equivalence', {
    idSchema, symbol: required('Display symbol', text),
  }),
  entity('BlockchainNetwork', 'Blockchain Network', 'A distinct ledger and execution environment', {
    idSchema, chainId: required('Network identifier including its namespace'),
    networkFamily: required('Ledger interface', oneOf('evm', 'solana', 'other')),
  }),
  entity('AssetRepresentation', 'Asset Representation', 'A venue or network unit with independent transfer and redemption terms', {
    idSchema, assetRef: parent('Asset', 'representations', 'Represented asset'),
    networkRef: ref('BlockchainNetwork', 'representations', 'Issuing network, when known'),
    nativeId: required('Source identifier on this network or venue'),
    kind: required('Form of the asset', oneOf('custodial', 'native', 'wrapped', 'bridged', 'token', 'other')),
    decimals: field('Decimal places in an atomic unit', { ...count, maximum: 255 }),
  }),
  entity('ProtocolDeployment', 'Protocol Deployment', 'One protocol deployment on one network', {
    idSchema, networkRef: parent('BlockchainNetwork', 'deployments', 'Execution network'),
    protocolId: required('Source protocol identifier'), factory: field('Factory address', key),
  }),
  entity('Market', 'Market', 'One instrument on its venue with any independently identified deployment and pool', {
    idSchema, venueRef: parent('ExecutionVenue', 'markets', 'Execution venue'),
    instrumentRef: parent('Instrument', 'markets', 'Specific instrument'),
    deploymentRef: ref('ProtocolDeployment', 'markets', 'Protocol deployment'),
    baseRef: ref('AssetRepresentation', 'baseMarkets', 'Base units'),
    quoteRef: ref('AssetRepresentation', 'quoteMarkets', 'Quote units'),
    poolId: field('Pool identifier within the deployment', key),
    feePpm: field('Pool fee in parts per million', { ...count, maximum: 1000000 }),
  }),
  entity('MarketObservation', 'Market Observation', 'A public event or quote, independently of any strategy decision', {
    idSchema, marketRef: { ...history('Market', 'Market observed'), required: true },
    eventAt, knownAt: required('When this information became available', instant), evidenceDigest: evidence,
    eventId: field('Native event or trade identity', text), price: field('Source price', decimal),
    size: field('Source quantity', decimal), sizeUnit: field('Unit of the source quantity', text),
    observationKind: field('Origin of the observation', oneOf('trade', 'swap', 'quote')),
    side: field('Taker side', oneOf('buy', 'sell', 'unknown')),
    blockHash: field('Hash of the quoted EVM block', { type: 'string', pattern: '^0x[0-9a-fA-F]{64}$' }),
    blockNumber: field('Height of the quoted block', unsigned),
    inputRef: history('AssetRepresentation', 'Input unit'), outputRef: history('AssetRepresentation', 'Output unit'),
    inputAtoms: field('Quoted input in native atomic units', positive), outputAtoms: field('Quoted output in native atomic units', unsigned),
  }),
  entity('SearchRun', 'Search Run', 'One bounded search or verified paper checkpoint with its source evidence', {
    idSchema, strategyId: required('Source strategy identifier'), startedAt: required('Observation start', instant),
    evidenceDigest: evidence, policyDigest: field('Frozen research policy digest', sha256),
    rejectionReason: field('Why a quoted route produced no candidate', oneOf('no_pool_edge', 'gas_exceeds_edge')),
    detectedAt: field('When the route was rejected', instant),
    gasUnitsEstimate: field('Estimated gas units for the rejected route', positive),
    gasPriceWei: field('Estimated gas price in wei for the rejected route', positive),
    afterEstimatedGasWei: field('Nonpositive quoted residual in wei, before unverified costs',
      { type: 'string', pattern: '^(0|-[1-9][0-9]*)$', maxLength: 100 }),
  }),
  entity('OpportunityCandidate', 'Opportunity Candidate', 'Positive WETH route estimate with incomplete cost coverage. Research only', {
    idSchema, runRef: parent('SearchRun', 'candidates', 'Search that discovered the candidate'),
    firstObservationRef: parent('MarketObservation', 'firstLegCandidates', 'First pool quote'),
    secondObservationRef: parent('MarketObservation', 'secondLegCandidates', 'Second pool quote'),
    detectedAt: required('When the search identified a positive estimate', instant), evidenceDigest: evidence,
    principalWethWei: required('Input WETH in wei', positive), returnWethWei: required('Quoted return WETH in wei', positive),
    gasUnitsEstimate: required('Estimated gas units', positive), gasPriceWei: required('Estimated unit cost in wei', unsigned),
    afterEstimatedGasWei: required('Quoted excess after estimated gas, before missing costs', positive),
    costCoverage: required('Completeness of cost inputs', oneOf('partial')),
    unverifiedCosts: required('Missing cost or execution assumptions', { ...list(key), minItems: 1 }),
    executable: required('Candidates grant no execution authority', { type: 'boolean', enum: [false] }),
  }),
  entity('StrategyRunMetrics', 'Strategy Run Metrics', 'Separate verified paper signal and benchmark aggregates', {
    idSchema, runRef: parent('SearchRun', 'metrics', 'Paper search checkpoint'),
    signals: required('Threshold signals', count), roundTrips: required('Settled signal round trips', count),
    netUsdt: required('Simulated signal result in USDT', number),
    unresolved: required('Unsettled signal simulations', count),
    benchmarkUnresolved: required('Unsettled control simulations', count),
    unfilled: required('Unfilled paper entries, including controls', count),
    open: required('Whether a simulation is pending', { type: 'boolean' }),
    benchmarkRoundTrips: required('Settled control round trips', count),
    benchmarkNetUsdt: required('Simulated control result in USDT', number),
  }),
];
