// Strategy & Deployment Core Domain: Strategy, StrategyVersion, ValidationProtocol,
// StrategyValidation, StrategyDeployment, CapitalAllocation, AllocationProposal, ExecutionReceipt.
// Wire-compatible with proerror77/monday `monday-executor` and `monday.runtime_bundle.v1`.
import { timeSeriesJsonSchema } from '@mdn-foundry/engine/packages/ontology/time-series.js';
import {
  count, derivedField, domain, entity, field, inlineTimeSeries, lifecycle, list, number,
  oneOf, ref, refs, reqRef, sharedField, structField, text, timeSeriesRef, valueField,
} from '../define.mjs';
import { reviewableImpl } from '../interfaces.mjs';

export const strategyDomain = domain(
  'Strategy',
  '策略与部署',
  'Strategy identities, immutable frozen versions, structured validation protocols, capital allocation proposals, governed deployment intent, and verified host receipts',
  [
    entity('Strategy', 'Strategy', 'Canonical strategy family aligned with rust_hft StrategyType', {
      id: 'strategyId',
      strategyFamily: field('Strategy implementation family', oneOf(
        'formula', 'frozen_model', 'gbdt_wick', 'probability_reversal', 'market_making', 'cross_sectional', 'mev', 'other',
      ), true),
      mevFamily: field('Optional MEV classification', oneOf('cex_dex', 'dex_dex', 'backrun', 'liquidation', 'jit_liquidity', 'intent_solver', 'cross_chain')),
      targetVenues: field('Target venue codes', list({ type: 'string', minLength: 1, maxLength: 80 })),
      owner: field('Strategy owner principal', text, true),
      objective: field('Concise economic objective', text, true),
      versionCount: derivedField(
        'Immutable versions registered for this strategy',
        count,
        { op: 'linked', path: [{ link: 'versions' }], aggregate: 'count' },
      ),
    }),

    entity('StrategyVersion', 'Strategy Version', 'Immutable frozen strategy version pinning code, model, parameters, and runtime bundle digest', {
      id: 'versionId',
      bitemporal: true,
      strategyRef: reqRef('Strategy', 'versions', 'Parent strategy'),
      codeDigest: valueField('SHA-256 digest of pinned strategy code', 'Sha256Digest', true),
      modelDigest: valueField('SHA-256 digest of frozen model artifact when applicable', 'Sha256Digest'),
      parameterDigest: valueField('SHA-256 digest of frozen parameter set', 'Sha256Digest'),
      bundleDigest: valueField('SHA-256 digest of sealed monday.runtime_bundle.v1', 'Sha256Digest'),
      featureContract: field('Feature contract version (e.g. monday.strategy_b.features.v1)', text),
      knownAt: sharedField('knownAt', false),
      interfaces: {
        EvidenceBacked: {
          properties: {
            evidenceDigest: 'codeDigest',
            knownAt: 'knownAt',
          },
          links: {},
          actions: {},
        },
      },
    }),

    entity('ValidationProtocol', 'Validation Protocol', 'Frozen quantitative admission thresholds (structured metrics — zero free-text gates)', {
      id: 'protocolId',
      version: field('Protocol semantic version', text, true),
      frozenAt: valueField('Timestamp when thresholds were frozen', 'UtcTimestamp', true),
      minSharpe: field('Minimum required out-of-sample Sharpe ratio', number, true),
      maxDrawdownPct: valueField('Maximum tolerated drawdown percentage', 'Percentage', true),
      minMeanNetBps: valueField('Minimum required mean net return after costs in bps', 'BasisPoints', true),
      minTradeCount: field('Minimum settled trades in Paper/Shadow evaluation', count, true),
      requirePaperSoak: field('Whether Paper soak is mandatory', { type: 'boolean' }, true),
      requireShadowSoak: field('Whether Shadow parity verification is mandatory', { type: 'boolean' }, true),
    }),

    entity('StrategyValidation', 'Strategy Validation', 'Governed Paper/Shadow progression lifecycle for one StrategyVersion under one ValidationProtocol', {
      id: 'validationId',
      versionRef: reqRef('StrategyVersion', 'validations', 'Candidate strategy version'),
      protocolRef: reqRef('ValidationProtocol', 'validations', 'Frozen admission protocol'),
      environment: field('Target admission environment', oneOf('paper', 'shadow', 'live_small', 'live'), true),
      windowFrom: sharedField('windowFrom', false),
      windowTo: sharedField('windowTo', false),
      observedMetrics: structField('Structured observed metrics for this validation', 'PerformanceMetrics'),
      conclusion: field('Independent evaluator conclusion', oneOf('pending', 'eligible', 'needs_evidence', 'rejected'), true),
      state: lifecycle('StrategyValidation Machinery state', [
        'Submitted', 'ReviewingEvidence', 'Validating', 'PaperRequested', 'PaperRunning', 'PaperEvaluated',
        'ShadowRequested', 'ShadowRunning', 'EligibleForPortfolioReview', 'NeedsEvidence', 'Rejected', 'Blocked', 'Canceled',
      ]),
    }),

    entity('CapitalAllocation', 'Capital Allocation', 'Desired or actual capital allocation bound to a Portfolio with explicit asset unit', {
      id: 'allocationId',
      portfolioRef: reqRef('Portfolio', 'allocations', 'Target portfolio'),
      kind: field('Desired or actual allocation', oneOf('actual', 'desired'), true),
      capital: structField('Allocated capital with explicit asset unit', 'MoneyAmount', true),
      maxNotionalLimit: structField('Hard notional cap', 'RiskThresholdSpec'),
    }),

    entity('AllocationProposal', 'Allocation Proposal', 'Governed capital allocation proposal assessed against a reconciled PortfolioSnapshot', {
      id: 'proposalId',
      versionRef: reqRef('StrategyVersion', 'allocationProposals', 'Candidate strategy version'),
      validationRef: reqRef('StrategyValidation', 'allocationProposals', 'Passing strategy validation'),
      portfolioRef: reqRef('Portfolio', 'allocationProposals', 'Target portfolio'),
      portfolioSnapshotRef: reqRef('PortfolioSnapshot', 'allocationProposals', 'Reconciled baseline portfolio snapshot'),
      amount: field('Proposed allocation amount in portfolio base asset (wire-compatible with monday-executor)', number, true),
      currency: valueField('Allocation currency/asset code', 'AssetCode', true),
      proposedLimits: structField('Proposed risk thresholds', 'RiskThresholdSpec', false, { array: true }),
      state: lifecycle('AllocationProposal Machinery state', [
        'Requested', 'SnapshotReady', 'Assessing', 'ReviewRequired', 'Approved', 'Rejected', 'Expired', 'Blocked',
      ]),
      interfaces: {
        RiskBearing: { properties: { riskState: 'state' }, links: {}, actions: {} },
      },
    }),

    entity('ExecutionReceipt', 'Execution Receipt', 'Cryptographically verifiable external receipt returned by pull-only monday-executor or compute adapter', {
      id: 'receiptId',
      operationId: field('Operation identifier (e.g. monday-executor:ActivateStrategy)', text, true),
      externalId: field('External runtime or provider execution identifier', text, true),
      providerRef: field('Executor or provider namespace', text, true),
      status: field('Observed execution status', text, true),
      sequence: field('Monotonic receipt sequence number', count, true),
      observedAt: sharedField('eventAt', true),
      payloadDigest: sharedField('evidenceDigest', true),
      verifiedSource: sharedField('sourceSystem', true),
      interfaces: {
        EvidenceBacked: {
          properties: {
            evidenceDigest: 'payloadDigest',
            sourceSystem: 'verifiedSource',
            knownAt: 'observedAt',
          },
          links: {},
          actions: {},
        },
      },
    }),

    entity('StrategyDeployment', 'Strategy Deployment', 'Desired vs observed deployment intent for a StrategyVersion, wire-compatible with monday-executor and carrying native markout/netBps TimeSeries', {
      id: 'deploymentId',
      bitemporal: true,
      strategyVersionRef: reqRef('StrategyVersion', 'deployments', 'Pinned strategy version'),
      targetPortfolioRef: reqRef('Portfolio', 'deployments', 'Target portfolio'),
      tradingAccountRef: ref('TradingAccount', 'deployments', 'Target venue account'),
      targetRuntimeDeploymentRef: valueField('Target host runtime identifier', 'EntityKey', true),
      environment: field('Target deployment environment', oneOf('paper', 'shadow', 'live_small', 'live'), true),
      allocationRef: ref('CapitalAllocation', 'deployments', 'Assigned capital allocation'),
      allocationProposalRef: ref('AllocationProposal', 'deployments', 'Approved allocation proposal'),
      riskAssessmentRef: ref('RiskAssessment', 'deployments', 'Passing risk assessment'),
      approvalRef: ref('RiskApproval', 'deployments', 'Independent four-eyes risk approval'),
      lastReceiptRef: ref('ExecutionReceipt', 'deployments', 'Latest verified external execution receipt'),
      desiredState: field('Governed desired state', oneOf('active', 'suspended', 'retired'), true),
      observedState: field('Independently read-back observed state', oneOf('active', 'suspended', 'retired', 'unknown'), true),
      externalDeploymentId: field('External host process or deployment identifier', text),
      configDigest: valueField('SHA-256 digest of pinned runtime config', 'Sha256Digest', true),
      requestedBy: field('Authenticated principal who last requested activation or resume', text, true),
      observedAt: sharedField('eventAt', false),
      netBpsSeriesRef: timeSeriesRef('External rolling net-return-bps series from QuestDB/Foundry TimeSeries'),
      markout16sSeries: inlineTimeSeries('Recent sampled 16s post-fill markout series in bps'),
      markout16sAvg5: derivedField(
        '5-window rolling average 16s markout in bps',
        timeSeriesJsonSchema,
        { op: 'timeseries', property: 'markout16sSeries', aggregate: 'avg', window: { size: 5, step: 1 } },
      ),
      reviewCount: derivedField(
        'Total operational reviews attached to this deployment',
        count,
        { op: 'linked', path: [{ link: 'reviews' }], aggregate: 'count' },
      ),
      state: lifecycle('StrategyDeployment Machinery state', [
        'Requested', 'AwaitingPortfolioRisk', 'AwaitingApproval', 'Authorized', 'Activating', 'Active',
        'SuspensionRequested', 'Suspended', 'RetirementRequested', 'Retired', 'Blocked', 'ActivationFailed',
        'Reconciling', 'Unknown', 'CancelRequested',
      ]),
      interfaces: {
        RiskBearing: { properties: { riskState: 'state' }, links: {}, actions: {} },
        Reviewable: reviewableImpl('reviews'),
      },
    }),
  ],
);
