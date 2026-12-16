// MondayV3 Machinery Process Models.
// Upgrades V2 with native `dwellSeconds` SLA timers, quantitative `metrics`
// (node/edge aggregations + green/amber/red thresholds), `subprocesses`,
// acyclic cross-process `requires` guards, and DecisionLog autoObserve tracking.

const edge = (from, to, action, subject, requires) => [
  from,
  to,
  ...(action ? [{ action, execution: { subject, ...(requires?.length ? { requires } : {}) } }] : []),
];
const same = (pairs, action, subject, requires) => pairs.map(([from, to]) => edge(from, to, action, subject, requires));

const process = (name, type, terminal, transitions, { dwell = {}, subprocesses = [], metrics } = {}) => ({
  name,
  type,
  property: 'state',
  terminal,
  dwell,
  transitions,
  subprocesses,
  ...(metrics ? { metrics } : {}),
});

const ACTIVE_STUDY = [{ process: 'StudyStateLog', link: 'study', states: ['Planning', 'AwaitingPlanApproval', 'Executing', 'AwaitingEvidence'] }];
const ELIGIBLE_VALIDATION = [{ process: 'StrategyValidationStateLog', link: 'validation', states: ['EligibleForPortfolioReview'] }];
const APPROVED_ALLOCATION = [{ process: 'AllocationProposalStateLog', link: 'allocationProposal', states: ['Approved'] }];

export const V3_MACHINERY = [
  process('ResearchLifecycle', 'Study', ['Concluded', 'Stopped'], [
    [null, 'Proposed'],
    ...same([['Proposed', 'Planning'], ['AwaitingPlanApproval', 'Planning'], ['Reviewing', 'Planning'], ['Blocked', 'Planning']], 'AdvanceStudyState', 'study'),
    edge('Planning', 'AwaitingPlanApproval', 'SubmitResearchPlan', 'study'),
    ...same([
      ['AwaitingPlanApproval', 'Executing'],
      ['Executing', 'AwaitingEvidence'], ['AwaitingEvidence', 'Executing'],
      ['Executing', 'Reviewing'], ['AwaitingEvidence', 'Reviewing'],
      ['Executing', 'Blocked'], ['AwaitingEvidence', 'Blocked'],
      ['Reviewing', 'Concluded'],
      ['Proposed', 'Stopped'], ['Planning', 'Stopped'], ['Blocked', 'Stopped'],
    ], 'AdvanceStudyState', 'study'),
    ['Concluded', null],
    ['Stopped', null],
  ], {
    dwell: { AwaitingPlanApproval: 86_400, AwaitingEvidence: 7 * 86_400, Blocked: 3 * 86_400 },
    subprocesses: [{ link: 'computeLeases', process: 'ComputeLeaseStateLog' }],
    metrics: {
      node: { label: 'Studies', aggregation: { op: 'count' } },
      edge: { label: 'Transitions', aggregation: { op: 'count' } },
    },
  }),

  process('ComputeAllocation', 'ComputeLease', ['Reconciled'], [
    [null, 'Requested'],
    edge('Requested', 'Authorized', 'AdvanceComputeLeaseState', 'lease', ACTIVE_STUDY),
    edge('Authorized', 'BudgetReserved', 'HoldComputeBudgetReservation', 'lease'),
    edge('BudgetReserved', 'Allocating', 'AdvanceComputeLeaseState', 'lease'),
    edge('Allocating', 'Allocated', 'CommitComputeBudgetReservation', 'lease'),
    edge('Allocated', 'Releasing', 'AdvanceComputeLeaseState', 'lease'),
    edge('Releasing', 'Released', 'ReleaseComputeBudgetReservation', 'lease'),
    ...same([
      ['Requested', 'Failed'], ['Authorized', 'Failed'], ['BudgetReserved', 'Failed'],
      ['Allocating', 'Failed'], ['Releasing', 'Failed'],
      ['Released', 'Reconciled'], ['Failed', 'Reconciled'],
    ], 'AdvanceComputeLeaseState', 'lease'),
  ], {
    dwell: { BudgetReserved: 3600, Allocating: 1800, Releasing: 1800 },
    metrics: {
      node: {
        label: 'Reserved Compute Spend',
        aggregation: { op: 'sum', property: 'estimatedCost' },
        unit: 'USD',
        decimals: 2,
        colors: [{ min: 0, color: 'green' }, { min: 500, color: 'amber' }, { min: 2000, color: 'red' }],
      },
    },
  }),

  process('StrategyValidation', 'StrategyValidation', ['EligibleForPortfolioReview', 'NeedsEvidence', 'Rejected', 'Canceled'], [
    [null, 'Submitted'],
    ...same([
      ['Submitted', 'ReviewingEvidence'], ['ReviewingEvidence', 'Validating'], ['Validating', 'PaperRequested'],
      ['PaperRequested', 'PaperRunning'], ['PaperRunning', 'PaperEvaluated'],
      ['PaperEvaluated', 'ShadowRequested'], ['ShadowRequested', 'ShadowRunning'],
      ['ShadowRunning', 'EligibleForPortfolioReview'], ['PaperEvaluated', 'EligibleForPortfolioReview'],
      ['ReviewingEvidence', 'NeedsEvidence'], ['Validating', 'Rejected'], ['PaperEvaluated', 'Rejected'], ['ShadowRunning', 'Rejected'],
      ...['Submitted', 'ReviewingEvidence', 'Validating', 'PaperRequested', 'PaperRunning', 'ShadowRequested', 'ShadowRunning']
        .flatMap(from => [[from, 'Blocked'], [from, 'Canceled']]),
      ['Blocked', 'ReviewingEvidence'], ['Blocked', 'Canceled'],
    ], 'AdvanceStrategyValidation', 'validation'),
  ], {
    dwell: { PaperRequested: 86_400, ShadowRequested: 86_400, Blocked: 3 * 86_400 },
    metrics: { node: { label: 'Validations', aggregation: { op: 'count' } } },
  }),

  process('PortfolioAllocation', 'AllocationProposal', ['Rejected', 'Expired'], [
    [null, 'Requested'],
    ...same([
      ['Requested', 'SnapshotReady'], ['SnapshotReady', 'Assessing'], ['Assessing', 'ReviewRequired'],
      ['Requested', 'Blocked'], ['SnapshotReady', 'Blocked'], ['Assessing', 'Blocked'], ['Blocked', 'Requested'],
      ['ReviewRequired', 'Rejected'], ['Approved', 'Expired'], ['ReviewRequired', 'Expired'],
    ], 'AdvanceAllocationProposal', 'proposal'),
    edge('ReviewRequired', 'Approved', 'AdvanceAllocationProposal', 'proposal', ELIGIBLE_VALIDATION),
  ], {
    dwell: { ReviewRequired: 86_400, Blocked: 86_400 },
    metrics: {
      node: {
        label: 'Proposed Capital',
        aggregation: { op: 'sum', property: 'amount' },
        decimals: 0,
        colors: [{ min: 0, color: 'green' }, { min: 50_000, color: 'amber' }, { min: 250_000, color: 'red' }],
      },
    },
  }),

  process('StrategyDeployment', 'StrategyDeployment', ['Retired'], [
    [null, 'Requested'],
    ...same([['Requested', 'AwaitingPortfolioRisk'], ['Blocked', 'AwaitingPortfolioRisk']], 'SubmitDeploymentForRisk', 'deployment'),
    edge('AwaitingPortfolioRisk', 'AwaitingApproval', 'SubmitDeploymentForApproval', 'deployment', APPROVED_ALLOCATION),
    edge('AwaitingApproval', 'Authorized', 'ApproveDeployment', 'deployment', APPROVED_ALLOCATION),
    edge('Authorized', 'Activating', 'ActivateStrategy', 'deployment', APPROVED_ALLOCATION),
    edge('Activating', 'Active', 'RecordDeploymentActivated', 'deployment'),
    edge('Activating', 'ActivationFailed', 'RecordDeploymentActivationFailed', 'deployment'),
    edge('Active', 'SuspensionRequested', 'RequestSuspendDeployment', 'deployment'),
    edge('SuspensionRequested', 'Suspended', 'RecordDeploymentSuspended', 'deployment'),
    edge('Suspended', 'AwaitingPortfolioRisk', 'RequestResume', 'deployment'),
    ...same([['Active', 'RetirementRequested'], ['Suspended', 'RetirementRequested']], 'RequestRetireDeployment', 'deployment'),
    edge('RetirementRequested', 'Retired', 'RecordDeploymentRetired', 'deployment'),
    ...same([
      ['ActivationFailed', 'Reconciling'], ['Activating', 'Reconciling'], ['Active', 'Reconciling'],
      ['SuspensionRequested', 'Reconciling'], ['RetirementRequested', 'Reconciling'], ['Unknown', 'Reconciling'],
    ], 'StartDeploymentReconciliation', 'deployment'),
    ...same([
      ['Reconciling', 'Active'], ['Reconciling', 'Suspended'], ['Reconciling', 'Retired'], ['Reconciling', 'Unknown'],
    ], 'ResolveDeploymentReconciliation', 'deployment'),
    ...same([
      ...['Requested', 'AwaitingPortfolioRisk', 'AwaitingApproval', 'Authorized'].flatMap(from => [[from, 'Blocked'], [from, 'CancelRequested']]),
      ['CancelRequested', 'Retired'],
    ], 'BlockOrCancelDeployment', 'deployment'),
  ], {
    dwell: { Activating: 900, ActivationFailed: 3600, Reconciling: 3600, Unknown: 1800, SuspensionRequested: 900 },
    metrics: { node: { label: 'Deployments', aggregation: { op: 'count' } } },
  }),

  process('RiskIncidentResponse', 'RiskIncident', ['Closed'], [
    [null, 'Detected'],
    ...same([
      ['Detected', 'Contained'], ['Detected', 'Investigating'], ['Contained', 'Investigating'],
      ['Contained', 'MitigationRequested'], ['Investigating', 'MitigationRequested'],
      ['MitigationRequested', 'Mitigated'], ['Mitigated', 'Verified'], ['Verified', 'Closed'],
    ], 'AdvanceRiskIncident', 'incident'),
  ], {
    dwell: { Detected: 900, Investigating: 14_400 },
    metrics: { node: { label: 'Risk Incidents', aggregation: { op: 'count' } } },
  }),

  process('LedgerReconciliation', 'ReconciliationCase', ['Confirmed'], [
    [null, 'Opened'],
    ...same([
      ['Opened', 'Investigating'], ['Investigating', 'Resolved'], ['Resolved', 'Confirmed'], ['Resolved', 'Investigating'],
    ], 'AdvanceReconciliationCase', 'reconciliationCase'),
  ], {
    dwell: { Opened: 1800, Investigating: 14_400 },
    metrics: { node: { label: 'Reconciliation Cases', aggregation: { op: 'count' } } },
  }),

  process('DecisionClosedLoop', 'DecisionLog', ['verified', 'expired'], [
    [null, 'pending_observation'],
    ['pending_observation', 'ready_for_review'],
    edge('pending_observation', 'verified', 'ConfirmTradingDecisionOutcome', 'decision'),
    edge('ready_for_review', 'verified', 'ConfirmTradingDecisionOutcome', 'decision'),
    ['pending_observation', 'expired'],
    ['ready_for_review', 'expired'],
  ], {
    dwell: { ready_for_review: 3 * 86_400 },
    metrics: { node: { label: 'Closed-Loop Decisions', aggregation: { op: 'count' } } },
  }),
];
