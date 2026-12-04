// The business processes Machinery follows, and their boundaries. Machinery tracks the state of a business object; it
// does not schedule GPUs, train, backtest or place orders. Where the architecture names conditions instead of states, the
// states follow those conditions in order.
const linear = names => names.slice(1).map((to, n) => [names[n], to]);
/** A process over `type.state`: its states, which are terminal, its transitions, and the processes it contains, by relation name. */
const process = (name, type, terminal, transitions, subprocesses = []) => ({ name, type, property: 'state', terminal, transitions, subprocesses });

export const MACHINERY = [
  process('ResearchLifecycle', 'Study', ['Concluded', 'Stopped'], [
    [null, 'Proposed'], ['Proposed', 'Planning'], ['Planning', 'AwaitingPlanApproval'], ['AwaitingPlanApproval', 'Planning'],
    ['AwaitingPlanApproval', 'Executing'], ['Executing', 'AwaitingEvidence'], ['AwaitingEvidence', 'Executing'], ['Executing', 'Reviewing'],
    ['AwaitingEvidence', 'Reviewing'], ['Reviewing', 'Planning'], ['Reviewing', 'Concluded'], ['Proposed', 'Stopped'], ['Planning', 'Stopped'],
    ['Executing', 'Blocked'], ['AwaitingEvidence', 'Blocked'], ['Blocked', 'Planning'], ['Blocked', 'Stopped'], ['Concluded', null], ['Stopped', null],
  ], [{ link: 'computeLeases', process: 'ComputeLeaseStateLog' }, { link: 'dataPreparations', process: 'DataPreparationRequestStateLog' }]),
  process('DataPreparation', 'DataPreparationRequest', ['Accepted', 'Rejected'], [
    [null, 'Requested'], ...linear(['Requested', 'AwaitingPermission', 'Preparing', 'QualityReview', 'Accepted']),
    ['QualityReview', 'Preparing'], ['AwaitingPermission', 'Rejected'], ['QualityReview', 'Rejected'],
  ]),
  process('ComputeAllocation', 'ComputeLease', ['Reconciled'], [
    [null, 'Requested'], ...linear(['Requested', 'Authorized', 'BudgetReserved', 'Allocating', 'Allocated', 'Releasing', 'Released', 'Reconciled']),
    ['Requested', 'Failed'], ['Authorized', 'Failed'], ['Allocating', 'Failed'], ['Releasing', 'Failed'], ['Failed', 'Reconciled'],
  ]),
  process('ResearchEnvironmentPreparation', 'ResearchEnvironmentInstance', ['Reclaimed'], [
    [null, 'Preparing'], ...linear(['Preparing', 'Verifying', 'Ready', 'Expired', 'Reclaimed']), ['Preparing', 'Failed'], ['Verifying', 'Failed'], ['Failed', 'Reclaimed'],
  ]),
  process('StrategyValidation', 'StrategyValidation', ['EligibleForPortfolioReview', 'NeedsEvidence', 'Rejected', 'Canceled'], [
    [null, 'Submitted'], ...linear(['Submitted', 'ReviewingEvidence', 'Validating', 'PaperRequested', 'PaperRunning', 'PaperEvaluated']),
    ['PaperEvaluated', 'ShadowRequested'], ['ShadowRequested', 'ShadowRunning'], ['ShadowRunning', 'EligibleForPortfolioReview'], ['PaperEvaluated', 'EligibleForPortfolioReview'],
    ['ReviewingEvidence', 'NeedsEvidence'], ['Validating', 'Rejected'], ['PaperEvaluated', 'Rejected'], ['ShadowRunning', 'Rejected'],
    ...['Submitted', 'ReviewingEvidence', 'Validating', 'PaperRequested', 'PaperRunning', 'ShadowRequested', 'ShadowRunning'].flatMap(from => [[from, 'Blocked'], [from, 'Canceled']]),
    ['Blocked', 'ReviewingEvidence'], ['Blocked', 'Canceled'],
  ]),
  process('PortfolioAssessment', 'AllocationProposal', ['Rejected', 'Expired'], [
    [null, 'Requested'], ...linear(['Requested', 'SnapshotReady', 'Assessing', 'ReviewRequired', 'Approved']),
    ['ReviewRequired', 'Rejected'], ['Approved', 'Expired'], ['ReviewRequired', 'Expired'],
    ['Requested', 'Blocked'], ['SnapshotReady', 'Blocked'], ['Assessing', 'Blocked'], ['Blocked', 'Requested'],
  ]),
  process('StrategyDeployment', 'StrategyDeployment', ['Retired'], [
    [null, 'Requested'], ...linear(['Requested', 'AwaitingPortfolioRisk', 'AwaitingApproval', 'Authorized', 'Activating', 'Active']),
    ['Active', 'SuspensionRequested'], ['SuspensionRequested', 'Suspended'], ['Suspended', 'AwaitingPortfolioRisk'],
    ['Active', 'RetirementRequested'], ['Suspended', 'RetirementRequested'], ['RetirementRequested', 'Retired'],
    ['Activating', 'ActivationFailed'], ['ActivationFailed', 'Reconciling'], ['Activating', 'Reconciling'], ['Active', 'Reconciling'],
    ['SuspensionRequested', 'Reconciling'], ['RetirementRequested', 'Reconciling'], ['Reconciling', 'Active'], ['Reconciling', 'Suspended'],
    ['Reconciling', 'Retired'], ['Reconciling', 'Unknown'], ['Unknown', 'Reconciling'],
    ...['Requested', 'AwaitingPortfolioRisk', 'AwaitingApproval', 'Authorized'].flatMap(from => [[from, 'Blocked'], [from, 'CancelRequested']]),
    ['Blocked', 'AwaitingPortfolioRisk'], ['CancelRequested', 'Retired'],
  ]),
  ...['RiskIncident', 'SecurityIncident'].map(type => process(`${type}Response`, type, ['Closed'], [
    [null, 'Detected'], ['Detected', 'Contained'], ['Detected', 'Investigating'], ['Contained', 'Investigating'], ['Contained', 'MitigationRequested'],
    ['Investigating', 'MitigationRequested'], ['MitigationRequested', 'Mitigated'], ['Mitigated', 'Verified'], ['Verified', 'Closed'],
  ])),
  process('Reconciliation', 'ReconciliationCase', ['Confirmed'], [[null, 'Opened'], ...linear(['Opened', 'Investigating', 'Resolved', 'Confirmed']), ['Resolved', 'Investigating']]),
  process('InfrastructureIncidentResponse', 'InfrastructureIncident', ['Closed'], [[null, 'Detected'], ...linear(['Detected', 'Assessing', 'Repairing', 'Verified', 'Closed']), ['Verified', 'Repairing']]),
];
