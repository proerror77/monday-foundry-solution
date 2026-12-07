// The business processes Machinery follows, and their boundaries. Machinery tracks the state of a business object; it
// does not schedule GPUs, train, backtest or place orders. Where the architecture names conditions instead of states, the
// states follow those conditions in order.
//
// In P3, non-null non-terminal transitions carry executable Action contracts (`action` + `execution`) and acyclic
// cross-process `requires` guards enforced directly by `@mdn-foundry/engine` on every Action submission.

const edge = (from, to, action, subject, requires) => [
  from, to,
  ...(action ? [{ action, execution: { subject, ...(requires?.length ? { requires } : {}) } }] : []),
];
const same = (pairs, action, subject, requires) => pairs.map(([from, to]) => edge(from, to, action, subject, requires));

/** A process over `type.state`: its states, which are terminal, its transitions, and the processes it contains, by relation name. */
const process = (name, type, terminal, transitions, subprocesses = []) => ({ name, type, property: 'state', terminal, transitions, subprocesses });

const ACTIVE_STUDY = [{ process: 'StudyStateLog', link: 'study', states: ['Planning', 'AwaitingPlanApproval', 'Executing', 'AwaitingEvidence'] }];
const ALLOCATED_LEASE = [{ process: 'ComputeLeaseStateLog', link: 'computeLease', states: ['Allocated'] }];
const ELIGIBLE_VALIDATION = [{ process: 'StrategyValidationStateLog', link: 'validation', states: ['EligibleForPortfolioReview'] }];
const APPROVED_ALLOCATION = [{ process: 'AllocationProposalStateLog', link: 'allocationProposal', states: ['Approved'] }];

export const MACHINERY = [
  process('ResearchLifecycle', 'Study', ['Concluded', 'Stopped'], [
    [null, 'Proposed'],
    ...same([['Proposed', 'Planning'], ['AwaitingPlanApproval', 'Planning'], ['Reviewing', 'Planning'], ['Blocked', 'Planning']], 'StartStudyPlanning', 'study'),
    edge('Planning', 'AwaitingPlanApproval', 'SubmitResearchPlan', 'study'),
    edge('AwaitingPlanApproval', 'Executing', 'ApproveResearchPlan', 'study'),
    ...same([
      ['Executing', 'AwaitingEvidence'], ['AwaitingEvidence', 'Executing'],
      ['Executing', 'Reviewing'], ['AwaitingEvidence', 'Reviewing'],
      ['Executing', 'Blocked'], ['AwaitingEvidence', 'Blocked'],
      ['Proposed', 'Stopped'], ['Planning', 'Stopped'], ['Blocked', 'Stopped'],
    ], 'AdvanceStudyLifecycle', 'study'),
    edge('Reviewing', 'Concluded', 'ConcludeStudy', 'study'),
    ['Concluded', null],
    ['Stopped', null],
  ], [{ link: 'computeLeases', process: 'ComputeLeaseStateLog' }, { link: 'dataPreparations', process: 'DataPreparationRequestStateLog' }]),

  process('DataPreparation', 'DataPreparationRequest', ['Accepted', 'Rejected'], [
    [null, 'Requested'],
    edge('Requested', 'AwaitingPermission', 'SubmitDataPreparation', 'request', ACTIVE_STUDY),
    ...same([['AwaitingPermission', 'Preparing'], ['Preparing', 'QualityReview'], ['QualityReview', 'Preparing']], 'AdvanceDataPreparation', 'request'),
    ...same([['QualityReview', 'Accepted'], ['AwaitingPermission', 'Rejected'], ['QualityReview', 'Rejected']], 'ResolveDataPreparation', 'request'),
  ]),

  process('ComputeAllocation', 'ComputeLease', ['Reconciled'], [
    [null, 'Requested'],
    edge('Requested', 'Authorized', 'AuthorizeComputeLease', 'lease', ACTIVE_STUDY),
    edge('Authorized', 'BudgetReserved', 'ReserveComputeBudget', 'lease'),
    edge('BudgetReserved', 'Allocating', 'StartComputeAllocation', 'lease'),
    edge('Allocating', 'Allocated', 'RecordComputeAllocated', 'lease'),
    edge('Allocated', 'Releasing', 'RequestComputeRelease', 'lease'),
    edge('Releasing', 'Released', 'RecordComputeReleased', 'lease'),
    ...same([['Requested', 'Failed'], ['Authorized', 'Failed'], ['BudgetReserved', 'Failed'], ['Allocating', 'Failed'], ['Releasing', 'Failed']], 'FailComputeLease', 'lease'),
    ...same([['Released', 'Reconciled'], ['Failed', 'Reconciled']], 'ReconcileComputeLease', 'lease'),
  ]),

  process('ResearchEnvironmentPreparation', 'ResearchEnvironmentInstance', ['Reclaimed'], [
    [null, 'Preparing'],
    ...same([['Preparing', 'Verifying'], ['Verifying', 'Ready']], 'VerifyResearchEnvironment', 'environment', ALLOCATED_LEASE),
    ...same([['Ready', 'Expired'], ['Expired', 'Reclaimed'], ['Preparing', 'Failed'], ['Verifying', 'Failed'], ['Failed', 'Reclaimed']], 'RetireResearchEnvironment', 'environment'),
  ]),

  process('StrategyValidation', 'StrategyValidation', ['EligibleForPortfolioReview', 'NeedsEvidence', 'Rejected', 'Canceled'], [
    [null, 'Submitted'],
    ...same([
      ['Submitted', 'ReviewingEvidence'], ['ReviewingEvidence', 'Validating'], ['Validating', 'PaperRequested'],
      ['PaperRequested', 'PaperRunning'], ['PaperRunning', 'PaperEvaluated'],
      ['PaperEvaluated', 'ShadowRequested'], ['ShadowRequested', 'ShadowRunning'],
      ['ShadowRunning', 'EligibleForPortfolioReview'], ['PaperEvaluated', 'EligibleForPortfolioReview'],
      ['ReviewingEvidence', 'NeedsEvidence'], ['Validating', 'Rejected'], ['PaperEvaluated', 'Rejected'], ['ShadowRunning', 'Rejected'],
      ...['Submitted', 'ReviewingEvidence', 'Validating', 'PaperRequested', 'PaperRunning', 'ShadowRequested', 'ShadowRunning'].flatMap(from => [[from, 'Blocked'], [from, 'Canceled']]),
      ['Blocked', 'ReviewingEvidence'], ['Blocked', 'Canceled'],
    ], 'AdvanceStrategyValidation', 'validation'),
  ]),

  process('PortfolioAssessment', 'AllocationProposal', ['Rejected', 'Expired'], [
    [null, 'Requested'],
    ...same([
      ['Requested', 'SnapshotReady'], ['SnapshotReady', 'Assessing'], ['Assessing', 'ReviewRequired'],
      ['Requested', 'Blocked'], ['SnapshotReady', 'Blocked'], ['Assessing', 'Blocked'], ['Blocked', 'Requested'],
    ], 'AdvanceAllocationProposal', 'proposal'),
    edge('ReviewRequired', 'Approved', 'ApproveAllocationProposal', 'proposal', ELIGIBLE_VALIDATION),
    ...same([['ReviewRequired', 'Rejected'], ['Approved', 'Expired'], ['ReviewRequired', 'Expired']], 'RejectOrExpireAllocationProposal', 'proposal'),
  ]),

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
  ]),

  ...['RiskIncident', 'SecurityIncident'].map(type => process(`${type}Response`, type, ['Closed'], [
    [null, 'Detected'],
    ...same([
      ['Detected', 'Contained'], ['Detected', 'Investigating'], ['Contained', 'Investigating'],
      ['Contained', 'MitigationRequested'], ['Investigating', 'MitigationRequested'],
      ['MitigationRequested', 'Mitigated'], ['Mitigated', 'Verified'], ['Verified', 'Closed'],
    ], `Advance${type}`, 'incident'),
  ])),

  process('Reconciliation', 'ReconciliationCase', ['Confirmed'], [
    [null, 'Opened'],
    ...same([['Opened', 'Investigating'], ['Investigating', 'Resolved'], ['Resolved', 'Confirmed'], ['Resolved', 'Investigating']], 'AdvanceReconciliationCase', 'reconciliationCase'),
  ]),

  process('InfrastructureIncidentResponse', 'InfrastructureIncident', ['Closed'], [
    [null, 'Detected'],
    ...same([['Detected', 'Assessing'], ['Assessing', 'Repairing'], ['Repairing', 'Verified'], ['Verified', 'Closed'], ['Verified', 'Repairing']], 'AdvanceInfrastructureIncident', 'incident'),
  ]),
];
