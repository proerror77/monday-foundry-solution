// Shared deterministic fixture covering all 6 remaining Business Domains (Research, Data, Strategy, Portfolio, Risk, Trading)
// and paper journal checkpoints for P4 unit and isolated e2e tests.
import { syntheticMarketFacts } from './market-facts.mjs';
import { paperManifest } from '../../integrations/paper-projection.mjs';
import { paperCheckpoint } from './paper-checkpoint.mjs';

export const DEFAULT_AT = '2026-12-07T02:00:00.000Z';
export const SHA_1 = '1'.repeat(64);
export const SHA_2 = '2'.repeat(64);
export const SHA_3 = '3'.repeat(64);
export const SHA_4 = '4'.repeat(64);
export const SHA_5 = '5'.repeat(64);

export function makeCompleteDomainsFixture(at = DEFAULT_AT) {
  const facts = syntheticMarketFacts(DEFAULT_AT);
  return {
    at,
    domains: {
      Data: {
        scope: 'duckdb-parquet:prod-ro',
        records: {
          DataSource: [{
            dataSourceId: 'ds:binance-vision', title: 'Binance Vision Archive', vendor: 'Binance',
            dataOwner: 'data-team', license: 'public-market-data',
            connectionRid: 'duckdb://readonly/binance_vision', accessScope: 'research-readonly', updateFrequency: 'daily',
          }],
          Dataset: [{
            datasetId: 'dataset:binance-usdm-5m', title: 'Binance USD-M 5m OI & Bars',
            dataSourceRef: 'ds:binance-vision', assetClass: 'crypto-perpetual', venue: 'binance',
            granularity: '5m', schemaRef: 'schema:usdm-5m:v2', maintainer: 'data-agent',
          }],
          DatasetVersion: [{
            snapshotId: SHA_1, title: 'Binance USD-M 5m Snapshot 2026-11',
            datasetRef: 'dataset:binance-usdm-5m', coverageFrom: '2026-10-01T00:00:00.000Z',
            coverageTo: '2026-11-30T23:59:59.999Z', asOf: at, version: '2026.11.r1', hash: SHA_1,
            lineage: 'parquet-manifest:2026-11',
          }],
          DataQualityReport: [{
            reportId: 'dq:usdm-2026-11', title: 'Quality Report 2026-11',
            datasetVersionRef: SHA_1, completeness: '99.98%', duplicates: 0, missing: 2, outOfOrder: 0,
            anomalies: 'none (checked by ops@secret.example)', clockConsistency: 'utc-monotonic', coverage: '40 symbols', result: 'pass',
          }],
          DataUsagePolicy: [{
            policyId: 'dup:usdm-research', title: 'USD-M Research & Paper Usage Policy',
            datasetRefs: ['dataset:binance-usdm-5m'], purposes: ['research', 'backtest'], residency: 'workstation',
            tradingPermitted: true, retention: '365d', researchRestrictions: 'no-holdout-leak',
          }],
          ValidationSplit: [{
            splitId: 'split:usdm-nov-holdout', title: 'November Sealed Holdout Split',
            datasetVersionRef: SHA_1, role: 'holdout', rangeFrom: '2026-11-01T00:00:00.000Z',
            rangeTo: '2026-11-30T23:59:59.999Z', rule: 'calendar-cutoff', frozen: true,
          }],
          DataExposureRecord: [{
            exposureId: 'exp:usdm-oct-dev', title: 'October Development Look',
            principalRef: 'research-agent', datasetVersionRef: SHA_1, splitRef: 'split:usdm-nov-holdout',
            rangeFrom: '2026-10-01T00:00:00.000Z', rangeTo: '2026-10-31T23:59:59.999Z',
            purpose: 'development', exposedAt: at,
          }],
        },
      },
      Research: {
        scope: 'research-artifacts:2026-12',
        records: {
          Experiment: [{
            experimentId: 'exp:oi-breakout-01', title: 'OI Breakout Experiment 01',
            datasetVersionRefs: [SHA_1], codeDigest: SHA_2, configDigest: SHA_3,
            preregisteredMetrics: ['net_bps', 'profit_factor'], externalExperimentId: 'mlflow:exp-01',
          }],
          ExperimentRun: [{
            runId: 'run:oi-breakout-01-a', title: 'OI Breakout Run A',
            experimentRef: 'exp:oi-breakout-01', externalRunId: 'colab:run-01-a',
            inputDigest: SHA_1, status: 'succeeded', seed: '42',
          }],
          ResearchArtifact: [{
            artifactId: 'art:oi-model-v1', title: 'Frozen Model Bundle v1',
            runRef: 'run:oi-breakout-01-a', kind: 'model', digest: SHA_4,
          }],
          BacktestReport: [{
            reportId: 'bt:oi-breakout-nov', title: 'OI Breakout November Backtest',
            artifactRefs: ['art:oi-model-v1'], datasetVersionRef: SHA_1, version: '1.0.0',
            method: 'walk-forward', returnSummary: '+12.3 bps', costSummary: '20 bps taker',
            markings: ['SEALED_HOLDOUT'],
          }],
          Evidence: [{
            evidenceId: SHA_5, title: 'Signed Verification Manifest',
            kind: 'verification', source: 'artifacts/verification_manifest.json', digest: SHA_5,
            reportRef: 'bt:oi-breakout-nov',
          }],
          Finding: [{
            findingId: 'find:oi-breakout-unmarked', title: 'Unmarked Diagnostic Finding',
            verdict: 'supports', statement: 'Diagnostic sanity check passed on development slice.',
            evidenceRefs: [SHA_5], markings: [],
          }, {
            findingId: 'find:oi-breakout-sealed', title: 'Sealed Holdout Finding',
            verdict: 'refutes', statement: 'Sealed holdout net EV was negative after 20 bps.',
            evidenceRefs: [SHA_5], markings: ['SEALED_HOLDOUT'],
          }],
          ResearchEvaluation: [{
            evaluationId: 'eval:oi-breakout-nov', title: 'Independent November Evaluation',
            reportRef: 'bt:oi-breakout-nov', protocolVersion: 'proto-v1',
            conclusion: 'does_not_meet', failureReasons: 'Negative holdout EV',
            evidenceRefs: [SHA_5], evaluatorRole: 'independent-evaluator', markings: ['SEALED_HOLDOUT'],
          }],
        },
      },
      Strategy: {
        scope: 'strategy-registry:prod-ro',
        records: {
          Strategy: [{
            strategyId: 'strat:oi-cascade', title: 'OI Cascade Short',
            objective: 'Capture liquidation cascade momentum', methodCategory: 'rule-based',
            markets: 'binance-usdm', owner: 'strategy-operations-agent',
          }],
          StrategyVersion: [{
            versionId: 'sv:oi-cascade-v1', title: 'OI Cascade v1.0.0',
            strategyRef: 'strat:oi-cascade', codeDigest: SHA_2, modelDigest: SHA_4,
            parameterDigest: SHA_3, scope: 'binance-usdm-top40', evidenceRefs: [SHA_5],
          }],
          TrialDeployment: [{
            trialId: 'trial:oi-cascade-paper-1', title: 'Paper Trial 1',
            versionRef: 'sv:oi-cascade-v1', environment: 'paper',
            windowFrom: '2026-12-01T00:00:00.000Z', windowTo: '2026-12-06T23:59:59.999Z',
          }],
          PerformanceObservation: [{
            observationId: 'perf:oi-cascade-paper-1', title: 'Paper Performance Window 1',
            trialRef: 'trial:oi-cascade-paper-1', windowFrom: '2026-12-01T00:00:00.000Z',
            windowTo: '2026-12-06T23:59:59.999Z', returnSummary: '+4.2 bps', costSummary: '10 bps',
            source: 'paper-telemetry-ro',
          }],
          TrialReport: [{
            trialReportId: 'tr:oi-cascade-paper-1', title: 'Paper Trial Report 1',
            trialRef: 'trial:oi-cascade-paper-1', summary: 'Paper slippage within 2 bps of model',
            evidenceRefs: [SHA_5],
          }],
        },
      },
      Portfolio: {
        scope: 'portfolio-ledger:prod-ro',
        records: {
          Portfolio: [{
            portfolioId: 'pf:monday-sim', title: 'Monday Simulated Portfolio',
            kind: 'simulated', benchmark: 'USDT', objective: 'Sharpe > 2.0', currency: 'USDT', status: 'active',
          }],
          TradingAccount: [{
            accountId: 'acct:binance-sim-1', title: 'Binance Sim Account 1',
            venueRef: 'venue:binance-usdm', accountMode: 'cross-margin', permissionRef: 'iam:ro-account-1',
            // Forbidden fields must be stripped silently during redaction!
            apiKey: 'sk-should-be-stripped-1234567890', apiSecret: 'super-secret-value',
          }],
          Position: [{
            positionId: 'pos:binance-sim-1:BTCUSDT', title: 'BTCUSDT Sim Position',
            accountRef: 'acct:binance-sim-1', instrumentRef: 'inst:binance:BTCUSDT',
            quantity: 0.25, price: 95000, asOf: at, nativeSource: 'duckdb:positions_ro',
            reconciliationStatus: 'reconciled',
          }],
          Balance: [{
            balanceId: 'bal:binance-sim-1:USDT', title: 'USDT Sim Balance',
            accountRef: 'acct:binance-sim-1', currency: 'USDT', equity: 100000, asOf: at,
            nativeSource: 'duckdb:balances_ro', reconciliationStatus: 'reconciled',
          }],
          PortfolioSnapshot: [{
            snapshotId: 'pfsnap:monday-sim:r1', title: 'Portfolio Snapshot r1',
            portfolioRef: 'pf:monday-sim', revision: 'r1', takenAt: at, hash: SHA_3, reconciled: 'yes',
          }],
          CapitalAllocation: [{
            allocationId: 'alloc:monday-sim:oi-cascade', title: 'OI Cascade Allocation',
            portfolioRef: 'pf:monday-sim', kind: 'desired', amount: 15000, currency: 'USDT',
            limits: 'max-gross-20k',
          }],
        },
      },
      Risk: {
        scope: 'risk-engine:prod-ro',
        records: {
          RiskPolicy: [{
            policyId: 'rp:global-v1', title: 'Global Risk Policy v1',
            version: '1.0.0', scope: 'all-portfolios', authority: 'operator',
            validFrom: '2026-01-01T00:00:00.000Z', validUntil: '2027-01-01T00:00:00.000Z',
          }],
          RiskLimit: [{
            limitId: 'rl:max-dd-5pct', title: 'Max Daily Drawdown 5%',
            policyRef: 'rp:global-v1', scope: 'pf:monday-sim', measure: 'daily_drawdown_pct',
            threshold: 5, unit: 'percent',
          }],
          RiskObservation: [{
            observationId: 'robs:pf-sim-1', title: 'Portfolio Sim Risk Snapshot',
            portfolioRef: 'pf:monday-sim', measure: 'daily_drawdown_pct', value: 0.42,
            state: 'within_limit', observedAt: at, source: 'native-risk-engine-ro',
          }],
          StressTestReport: [{
            reportId: 'stress:pf-sim-2026-12', title: 'Liquidity Shock Stress Test',
            assumptions: '3x spread widening, -15% flash crash', scenarios: '2021-05-19 replay',
            results: 'max DD 3.8% (pass)', modelVersion: 'stress-v2', evidenceRefs: [SHA_5],
          }],
        },
      },
      Trading: {
        scope: 'trading-ledger:duckdb-ro',
        records: {
          ...paperManifest(paperCheckpoint()).records,
          ...facts,
          ExecutionVenue: [...facts.ExecutionVenue, {
            venueId: 'venue:binance-usdm', title: 'Binance USD-M Futures',
            kind: 'exchange', rulesVersion: '2026-11', status: 'active',
          }],
          Instrument: [...facts.Instrument, {
            instrumentId: 'inst:binance:BTCUSDT', title: 'BTCUSDT Perpetual',
            venueRef: 'venue:binance-usdm', symbol: 'BTCUSDT', rulesVersion: '2026-11', status: 'trading',
          }],
          TradingRuntime: [{
            runtimeId: 'rt:monday-sim-engine', title: 'Monday Sim Trading Engine',
            engineVersion: 'monday-rt-2.4.0', health: 'healthy',
          }],
          Order: [{
            orderId: 'ord:duckdb:10001', title: 'Order 10001 (read-only summary)',
            accountRef: 'acct:binance-sim-1', instrumentRef: 'inst:binance:BTCUSDT',
            externalOrderId: 'bn-998877', ledgerRef: 'duckdb://monday-ledger/orders/10001',
            summary: 'BUY 0.25 BTCUSDT LIMIT FILLED',
          }],
          Fill: [{
            fillId: 'fill:duckdb:20001', title: 'Fill 20001 (read-only summary)',
            orderRef: 'ord:duckdb:10001', externalFillId: 'bn-fill-5544',
            ledgerRef: 'duckdb://monday-ledger/fills/20001', summary: '0.25 @ 95000.00 fee=2.375 USDT',
          }],
          TradingPerformanceSnapshot: [{
            snapshotId: 'tps:monday-sim:w1', title: 'Trading Perf Window 1',
            portfolioRef: 'pf:monday-sim', windowFrom: '2026-12-01T00:00:00.000Z',
            windowTo: '2026-12-06T23:59:59.999Z', return: 0.0042, costs: 0.001, volume: 23750,
            slippage: 0.0001, dataTime: at, source: 'duckdb:perf_ro',
          }],
          ExecutionHealthObservation: [{
            observationId: 'eh:rt-sim:1', title: 'Runtime Health Sample 1',
            runtimeRef: 'rt:monday-sim-engine', rejectionRate: 0.001, latencyMs: 14.2,
            marketDataState: 'synced', connectionState: 'connected', heartbeatAt: at,
            observedAt: at, source: 'trading-engine-metrics-ro',
          }],
        },
      },
      Infrastructure: {
        scope: 'infrastructure-health:collectors-ro',
        records: {
          ResourceHealthObservation: [{
            observationId: 'rho:collector-host:1', title: 'Market Data Collector SLA Sample 1',
            resourceRef: 'gcp:000000-AAAAAA-111111:example-lab-2026:instances/2222222222222222222',
            status: 'healthy', observedAt: at, source: 'collector-sla-probe-ro', freshnessTTL: 300,
          }],
        },
      },
    },
  };
}
