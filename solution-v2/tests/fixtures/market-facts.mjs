// Synthetic, confined to the isolated source and graph tests.
import { sha256Text } from '../../integrations/domain-collectors.mjs';
import { poolRoundtripSource } from '../../integrations/market-opportunities.mjs';

export function syntheticMarketFacts(at) {
  const id = (kind, n = 1) => 'src:fact:' + kind + ':' + String(n).repeat(64);
  const { pools, factory, weth, usdc } = poolRoundtripSource('ethereum');
  const nativeIds = [weth, usdc].map(address => 'eip155:1/erc20:' + address);
  const quoteId = i => 'src:fact:quote:' + sha256Text([evidenceDigest, i]);
  const symbols = ['WETH', 'USDC'];
  const fees = [500, 3000];
  const evidenceDigest = '1'.repeat(64), networkRef = id('network'), deploymentRef = id('deployment');
  const paperRun = 'src:fact:paper:' + sha256Text([evidenceDigest, 'cross-perp']);
  const venueRef = 'src:market:test-venue';
  const blockHash = '0x' + 'a'.repeat(64);
  const units = ['100000000000000000', '200000000', '100100000000000000'];
  return {
    ExecutionVenue: [{ venueId: venueRef, title: 'Test DEX', kind: 'exchange', exchangeModel: 'dex', protocolId: factory, chainId: 'eip155:1' }],
    Instrument: fees.map(fee => ({ instrumentId: 'src:market:test-' + fee, title: 'Test pool ' + fee,
      symbol: 'WETH/USDC', baseAssetId: nativeIds[0], quoteAssetId: nativeIds[1], venueRef, poolId: pools[fee], marketMechanism: 'amm' })),
    Asset: symbols.map((symbol, i) => ({ assetId: id('asset', i + 1), title: symbol, symbol })),
    BlockchainNetwork: [{ blockchainNetworkId: networkRef, title: 'Test network', chainId: 'eip155:1', networkFamily: 'evm' }],
    AssetRepresentation: symbols.map((symbol, i) => ({
      assetRepresentationId: id('unit', i + 1), title: symbol, assetRef: id('asset', i + 1), networkRef,
      nativeId: nativeIds[i], kind: i ? 'token' : 'wrapped', decimals: i ? 6 : 18,
    })),
    ProtocolDeployment: [{ protocolDeploymentId: deploymentRef, title: 'Test DEX', networkRef, protocolId: factory, factory }],
    Market: fees.map((feePpm, i) => ({
      marketId: id('market', i + 1), title: 'Test pool ' + feePpm, venueRef, instrumentRef: 'src:market:test-' + feePpm,
      deploymentRef, baseRef: id('unit', 1), quoteRef: id('unit', 2), poolId: pools[feePpm], feePpm,
    })),
    MarketObservation: fees.map((_, i) => ({
      marketObservationId: quoteId(i), title: 'Test quote ' + i, marketRef: id('market', i + 1),
      observationKind: 'quote', eventAt: at, knownAt: at, blockHash, blockNumber: '123', evidenceDigest,
      inputRef: id('unit', i + 1), outputRef: id('unit', 2 - i), inputAtoms: units[i], outputAtoms: units[i + 1],
    })),
    SearchRun: ['dex_dex', 'cross-perp'].map((strategyId, i) => ({
      searchRunId: i ? paperRun : id('run'), ...(i && { policyDigest: 'a'.repeat(64) }), title: strategyId, strategyId, startedAt: at, evidenceDigest,
    })),
    OpportunityCandidate: [{
      opportunityCandidateId: id('candidate'), title: 'Test DEX candidate', runRef: id('run'),
      firstObservationRef: quoteId(0), secondObservationRef: quoteId(1), detectedAt: at, evidenceDigest,
      principalWethWei: units[0], returnWethWei: units[2], gasUnitsEstimate: '100000', gasPriceWei: '100000000',
      afterEstimatedGasWei: '90000000000000', costCoverage: 'partial', executable: false,
      unverifiedCosts: ['router_overhead', 'inclusion_bid', 'funding', 'state_drift'],
    }],
    StrategyRunMetrics: [{
      strategyRunMetricsId: 'src:fact:metrics:' + sha256Text(paperRun), title: 'Test benchmark', runRef: paperRun,
      signals: 0, roundTrips: 0, benchmarkRoundTrips: 1, netUsdt: 0, benchmarkNetUsdt: -0.08,
      unresolved: 0, benchmarkUnresolved: 0, unfilled: 0, open: false,
    }],
  };
}
