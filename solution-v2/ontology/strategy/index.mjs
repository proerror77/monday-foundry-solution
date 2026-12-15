// Strategy: which version of a strategy passed which validation, and whether it may be promoted, deployed or retired.
import { domain, entity, field, history, instant, lifecycle, oneOf, ref, refs, sha256, text } from '../define.mjs';

export const mevFamily = oneOf('cex_dex', 'dex_dex', 'backrun', 'liquidation', 'jit_liquidity', 'intent_solver', 'cross_chain');

export const strategy = domain('Strategy', '策略', 'Which strategy version passed which validation, and whether it may be promoted, deployed or retired', [
  entity('Strategy', 'Strategy', 'A strategy: its objective, kind of method, markets and owner', {
    id: 'strategyId',
    mevFamily: field('Declared MEV method', mevFamily),
    objective: field('Objective'), methodCategory: field('Kind of method'), markets: field('Markets it applies to'), owner: field('Owner', text, true),
  }),
  entity('StrategyProposal', 'Strategy Proposal', 'A strategy proposed from one or more Studies and Findings, with its objective and evidence', {
    id: 'proposalId',
    studyRefs: refs('Study', 'proposals', 'Studies it comes from'), findingRefs: refs('Finding', 'proposals', 'Findings it rests on'),
    objective: field('Objective'), evidenceRefs: refs('Evidence', 'proposals', 'Evidence'),
    status: field('Status', oneOf('submitted', 'accepted', 'rejected', 'withdrawn'), true),
  }),
  entity('StrategyVersion', 'Strategy Version', 'An immutable version: digests of code, model and parameters, where it applies, and its evidence', {
    id: 'versionId',
    strategyRef: ref('Strategy', 'versions', 'Strategy'), proposalRef: ref('StrategyProposal', 'versions', 'Proposal'),
    codeDigest: field('Digest of its code', sha256, true), modelDigest: field('Digest of its model', sha256), parameterDigest: field('Digest of its parameters', sha256),
    scope: field('Where it applies'), evidenceRefs: refs('Evidence', 'strategyVersions', 'Training and evaluation evidence'),
  }),
  entity('ValidationProtocol', 'Validation Protocol', 'A frozen protocol: out of sample, costs, robustness, Paper and Shadow tests, and thresholds', {
    id: 'protocolId',
    version: field('Version', text, true), outOfSample: field('Out of sample'), costs: field('Costs'), robustness: field('Robustness'),
    paperShadow: field('Paper and Shadow tests'), thresholds: field('Thresholds'), frozenAt: field('Frozen at', instant),
  }),
  entity('StrategyValidation', 'Strategy Validation', 'One version under one protocol, environment and window: whether it may go to the next environment', {
    id: 'validationId',
    versionRef: ref('StrategyVersion', 'validations', 'Version'), proposalRef: ref('StrategyProposal', 'validations', 'Proposal'),
    protocolRef: ref('ValidationProtocol', 'validations', 'Protocol'), environment: field('Environment'),
    windowFrom: field('From', instant), windowTo: field('Until', instant), conclusion: field('Conclusion'),
    state: lifecycle('Where the validation stands', ['Submitted', 'ReviewingEvidence', 'Validating', 'PaperRequested', 'PaperRunning', 'PaperEvaluated',
      'ShadowRequested', 'ShadowRunning', 'EligibleForPortfolioReview', 'NeedsEvidence', 'Rejected', 'Blocked', 'Canceled']),
  }),
  entity('TrialDeployment', 'Trial Deployment', 'A Paper or Shadow test of a version: its window, receipts and version. Never a real order', {
    id: 'trialId',
    versionRef: ref('StrategyVersion', 'trials', 'Version'), validationRef: ref('StrategyValidation', 'trials', 'Validation'),
    environment: field('Environment', oneOf('paper', 'shadow'), true), windowFrom: field('From', instant), windowTo: field('Until', instant),
    receiptRef: ref('ExecutionReceipt', 'trials', 'Receipt'),
  }),
  entity('PerformanceObservation', 'Performance Observation', 'Actual performance, risk, volume, cost and execution quality over a window of a trial or a deployment', {
    id: 'observationId',
    trialRef: history('TrialDeployment', 'Trial it is about'), deploymentRef: history('StrategyDeployment', 'Deployment it is about'),
    windowFrom: field('From', instant, true), windowTo: field('Until', instant, true),
    returnSummary: field('Return'), riskSummary: field('Risk'), volumeSummary: field('Real volume'), costSummary: field('Costs'),
    executionQuality: field('Execution quality'), source: field('Source', text, true),
  }),
  entity('TrialReport', 'Trial Report', 'What a trial showed, and the evidence for it', {
    id: 'trialReportId',
    trialRef: ref('TrialDeployment', 'reports', 'Trial'), summary: field('Summary', text, true), evidenceRefs: refs('Evidence', 'trialReports', 'Evidence'),
  }),
  entity('PromotionDecision', 'Promotion Decision', 'Whether a version may go to an environment: evidence, thresholds, approver, conclusion and how long it holds', {
    id: 'promotionId',
    versionRef: ref('StrategyVersion', 'promotions', 'Version'), validationRef: ref('StrategyValidation', 'promotions', 'Validation'),
    environment: field('Environment', text, true), thresholds: field('Thresholds'), approver: field('Approver', text, true),
    conclusion: field('Conclusion', oneOf('eligible', 'not_eligible'), true), validUntil: field('Valid until', instant),
  }),
  entity('StrategyDeployment', 'Strategy Deployment', 'A version on a target account, portfolio, environment and runtime. Desired and observed state are kept apart', {
    id: 'deploymentId',
    strategyVersionRef: ref('StrategyVersion', 'deployments', 'Version'), targetPortfolioRef: ref('Portfolio', 'deployments', 'Portfolio'),
    tradingAccountRef: ref('TradingAccount', 'deployments', 'Trading account'),
    targetRuntimeDeploymentRef: ref('ServiceDeployment', 'strategyDeployments', 'Runtime deployment'),
    environmentRef: ref('DeploymentEnvironment', 'strategyDeployments', 'Environment'),
    allocationRef: ref('CapitalAllocation', 'deployments', 'Capital allocation'),
    allocationProposalRef: ref('AllocationProposal', 'deployments', 'Allocation proposal it waits for'),
    riskAssessmentRef: ref('RiskAssessment', 'deployments', 'Risk assessment'), approvalRef: ref('RiskApproval', 'deployments', 'Risk approval'),
    desiredState: field('Desired state', oneOf('active', 'suspended', 'retired')), observedState: field('Observed state', oneOf('active', 'suspended', 'retired', 'unknown')),
    externalDeploymentId: field('What the runtime calls it'), configDigest: field('Digest of its configuration', sha256),
    requestedBy: field('Authenticated principal who last requested deployment or resume'),
    observedAt: field('Observed at', instant), lastReceiptRef: ref('ExecutionReceipt', 'strategyDeployments', 'Last receipt'),
    state: lifecycle('Where the deployment stands', ['Requested', 'AwaitingPortfolioRisk', 'AwaitingApproval', 'Authorized', 'Activating', 'Active',
      'SuspensionRequested', 'Suspended', 'RetirementRequested', 'Retired', 'Blocked', 'ActivationFailed', 'Reconciling', 'Unknown', 'CancelRequested']),
  }),
]);
