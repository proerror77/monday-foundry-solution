// Monday V2 P3 governance contracts: Actions, Functions, and Agent Profiles (§6.5, §7.3, §8.2, §12).
//
// Architectural boundary (non-negotiable):
//   Every Action and Function here records governance intents, approvals, state transitions, and external execution
//   receipts inside Foundry ONLY. Zero Action or Function places orders, mutates live risk limits, deploys live
//   strategy code, signs credentials, reads holdout rows, or directly pauses/resumes live trading.
import { count, externalKey, flag, instant, key, list, number, oneOf, sha256, text } from './define.mjs';

import { venueMetadata } from './trading/index.mjs';
import { mevFamily } from './strategy/index.mjs';

const empty = { type: 'object', additionalProperties: false, properties: {} };
const refSchema = { type: 'object', required: ['type', 'id'], additionalProperties: false, properties: { type: { type: 'string' }, id: { type: 'string', minLength: 1, maxLength: 200 } } };
const obj = (properties, required = []) => ({ type: 'object', additionalProperties: false, properties, ...(required.length ? { required } : {}) });
const p = parameter => ({ parameter });
const lit = literal => ({ literal });
const guard = (apiName, description, properties, required = Object.keys(properties)) => ({
  apiName, description, parameters: obj(properties, required), returns: { type: 'boolean' },
});
const editAction = (apiName, description, { parameters, required = [], objectParameters = {}, criteria = [] }) => ({
  fn: { apiName, description, parameters: obj(parameters, required), returns: refSchema, edits: true },
  action: {
    apiName, description, parameters: obj(parameters, required), objectParameters,
    submissionCriteria: criteria.map(([fn, args, message]) => ({ function: fn, arguments: args, ...(message ? { message } : {}) })),
    function: apiName,
  },
});

// Read-only governance guards (re-run by the engine before submission and under the commit write lock).
export const GUARD_FUNCTIONS = [
  guard('CandidateEvidenceIsConsistent', 'Check the source identity, partial cost coverage and exact quoted balance before review',
    { candidate: refSchema }),
  guard('PlanApproverIsIndependent', 'Four-eyes check: research plan approver must differ from proposer, plan must be proposed, and plan must cover all active unmarked LearningDirectives without reading marked/sealed rows',
    { study: refSchema, plan: refSchema, approver: text }),
  guard('StudyReadyToConclude', 'Study has linked evidence and no active unreleased compute leases',
    { study: refSchema }),
  guard('EvaluationKeepsReportMarkings', 'Evaluation keeps every security marking of its BacktestReport',
    { report: refSchema, markings: list(oneOf('FOLD_VALIDATION', 'SEALED_HOLDOUT')) }),
  guard('DataPrepResolutionIsValid', 'Accepting data preparation requires a passing DataQualityReport',
    { request: refSchema, targetState: oneOf('Accepted', 'Rejected'), qualityReportId: key }, ['request', 'targetState']),
  guard('BudgetCoversComputeLease', 'Linked Budget has sufficient remaining headroom for the reserved amount',
    { lease: refSchema, estimatedAmount: number }),
  guard('ExecutionReceiptIsVerified', 'ExecutionReceipt carries a SHA-256 payload digest, external id, verified source, expected operation and expected status',
    { receipt: refSchema, expectedStatuses: list(text), expectedOperations: list(text), forbiddenPrefixes: list(text) }, ['receipt']),
  guard('ValidationReadyForPortfolio', 'Advancing validation to EligibleForPortfolioReview requires a conclusion and code digest',
    { validation: refSchema, targetState: text, conclusion: text }, ['validation', 'targetState']),
  guard('AllocationSnapshotIsReconciled', 'Moving AllocationProposal to SnapshotReady requires a reconciled PortfolioSnapshot for the same portfolio',
    { proposal: refSchema, targetState: text, portfolioSnapshotId: key }, ['proposal', 'targetState']),
  guard('AllocationApproverIsIndependent', 'Four-eyes check: AllocationProposal approver must differ from its requester',
    { proposal: refSchema }),
  guard('RiskApprovalIsIndependent', 'Four-eyes and freshness check for creating a RiskApproval against a passing RiskAssessment',
    { assessment: refSchema, approver: text, deploymentDigest: sha256, validUntil: instant }),
  guard('DeploymentRequestIsValid', 'Deployment request matches its AllocationProposal version/portfolio and has a StrategyVersion code digest',
    { strategyVersion: refSchema, targetPortfolio: refSchema, allocationProposal: refSchema }),
  guard('DeploymentRiskAssessmentIsValid', 'RiskAssessment passed, is unexpired, and matches the StrategyDeployment version and allocation proposal',
    { deployment: refSchema, riskAssessment: refSchema }),
  guard('DeploymentApproverIsIndependent', 'Four-eyes check: StrategyDeployment approver must differ from requester and carry a matching unexpired RiskApproval',
    { deployment: refSchema, riskApproval: refSchema }),
  guard('DeploymentIsAuthorizedForActivation', 'Governance-only activation intent requires matching unexpired RiskApproval and passing RiskAssessment',
    { deployment: refSchema }),
  guard('DeploymentReconciliationIsValid', 'Resolving deployment reconciliation to Active, Suspended or Retired requires a verified external ExecutionReceipt',
    { deployment: refSchema, targetState: oneOf('Active', 'Suspended', 'Retired', 'Unknown'), receiptId: key }, ['deployment', 'targetState']),
  guard('IncidentCloseHasEvidence', 'Closing a Risk or Security incident requires a verified ExecutionReceipt (and review for RiskIncident)',
    { incident: refSchema, targetState: text, receiptId: key, review: text }, ['incident', 'targetState']),
  guard('HoldoutWindowIsUntouched', 'Claiming a holdout requires real ordered dates with zero overlap against exposed or actively claimed intervals on the same Dataset',
    { study: refSchema, dataset: refSchema, datasetVersionRef: key, rangeFrom: text, rangeTo: text }, ['study', 'dataset', 'rangeFrom', 'rangeTo']),
  guard('HoldoutClaimMayBeWithdrawn', 'Only an active, unexposed holdout ValidationSplit claim can be withdrawn',
    { split: refSchema }),
  guard('ExposureRespectsHoldout', 'Data exposure must not overlap another study\'s active holdout claim or double-look a sealed holdout window',
    { studyRef: key, datasetVersion: refSchema, splitRef: key, rangeFrom: instant, rangeTo: instant, purpose: text },
    ['studyRef', 'datasetVersion', 'rangeFrom', 'rangeTo', 'purpose']),
  guard('PromotionDecisionIsAuthorized', 'Eligible PromotionDecision requires StrategyValidation in EligibleForPortfolioReview, pinned StrategyVersion codeDigest, valid AllocationProposal (if given), and unexpired validUntil',
    { version: refSchema, validation: refSchema, allocationProposalRef: key, conclusion: oneOf('eligible', 'not_eligible'), approver: text, validUntil: instant },
    ['version', 'validation', 'conclusion', 'approver']),
  guard('PlanAddressesActiveDirectives', 'When active unmarked LearningDirectives exist, ResearchPlanVersion must reference every active unmarked directiveId in addressedDirectiveRefs and provide a non-empty compliance rationale',
    { addressedDirectiveRefs: list(key), directiveComplianceRationale: text }, []),
  guard('ZeroFitEvidenceExists', 'Authorizing a ComputeLease requires linked Study zero-fit / pre-compute baseline Evidence with a valid SHA-256 digest',
    { lease: refSchema }),
  guard('LearningDirectiveTransitionIsValid', 'Only an active LearningDirective may be superseded or archived, and supersededByRef must name a different existing LearningDirective',
    { directive: refSchema, status: oneOf('superseded', 'archived'), supersededByRef: key }, ['directive', 'status']),
  guard('LearningDirectiveMarkingsAreValid', 'LearningDirective must resolve every referenced Finding/Evidence and retain all derived security markings without stripping them',
    { findingRefs: list(key), evidenceRefs: list(key), markings: list(oneOf('FOLD_VALIDATION', 'SEALED_HOLDOUT')) }, []),
  guard('DatasetVersionDatasetExists', 'RegisterDatasetVersion requires datasetRef naming an existing Dataset',
    { datasetRef: key }, ['datasetRef']),
];

// Read-only governance inspection Functions callable by Agents and operators.
const gasPriceWei = { type: 'string', pattern: '^[1-9][0-9]{0,77}$' };
const gasComparison = {
  evidenceDigest: sha256, baselineGasPriceWei: gasPriceWei, assumedGasPriceWei: gasPriceWei,
  baselineResidualWei: text, hypotheticalResidualWei: text, costCoverage: oneOf('partial'),
  unverifiedCosts: list(key), executable: { type: 'boolean', enum: [false] },
};
export const QUERY_FUNCTIONS = [
  {
    apiName: 'CompareCandidateGas',
    description: 'Hold pool quotes and gas units fixed. Compare estimated WETH residuals in wei under a hypothetical ETH gas price.',
    parameters: obj({ candidate: refSchema, assumedGasPriceWei: gasPriceWei }, ['candidate', 'assumedGasPriceWei']),
    returns: obj(gasComparison, Object.keys(gasComparison)),
  },
  {
    apiName: 'InspectDeploymentReadiness',
    description: 'Read-only governance summary of a StrategyDeployment: approvals, freshness, and external receipt status',
    parameters: obj({ deployment: refSchema }, ['deployment']),
    returns: obj({
      deploymentId: text, state: text, desiredState: text, observedState: text,
      allocationApproved: flag, riskPassed: flag, approvalValid: flag, hasExternalReceipt: flag, governanceOnly: flag,
    }, ['deploymentId', 'state', 'allocationApproved', 'riskPassed', 'approvalValid', 'hasExternalReceipt', 'governanceOnly']),
  },
  {
    apiName: 'InspectStudyGovernance',
    description: 'Read-only governance summary of a Study: approved plans, evidence count, active compute leases and conclusion readiness',
    parameters: obj({ study: refSchema }, ['study']),
    returns: obj({
      studyId: text, state: text, approvedPlans: count, evidenceCount: count, activeComputeLeases: count, readyToConclude: flag,
    }, ['studyId', 'state', 'approvedPlans', 'evidenceCount', 'activeComputeLeases', 'readyToConclude']),
  },
  {
    apiName: 'InspectDataWindow',
    description: 'Read-only inspection of a Dataset date range: exposed intervals, active holdout claims, overlapping studies/splits, and remaining untouched dates',
    parameters: obj({ dataset: refSchema, rangeFrom: text, rangeTo: text }, ['dataset', 'rangeFrom', 'rangeTo']),
    returns: obj({
      datasetId: text,
      rangeFrom: text,
      rangeTo: text,
      untouched: flag,
      days: obj({ total: count, untouched: count, claimed: count, exposed: count }, ['total', 'untouched', 'claimed', 'exposed']),
      untouchedDates: { type: 'array', items: text },
      untouchedIntervals: { type: 'array', items: obj({ rangeFrom: text, rangeTo: text }, ['rangeFrom', 'rangeTo']) },
      exposedIntervals: {
        type: 'array',
        items: obj({
          exposureId: text, studyRef: text, datasetVersionRef: text, splitRef: text,
          purpose: text, rangeFrom: text, rangeTo: text, exposedAt: text,
        }, ['exposureId', 'rangeFrom', 'rangeTo', 'purpose']),
      },
      claimedIntervals: {
        type: 'array',
        items: obj({
          splitId: text, studyRef: text, datasetVersionRef: text, state: text,
          frozen: flag, rangeFrom: text, rangeTo: text, statement: text,
        }, ['splitId', 'state', 'frozen', 'rangeFrom', 'rangeTo']),
      },
      overlappingStudies: list(text),
      overlappingSplits: list(text),
    }, ['datasetId', 'rangeFrom', 'rangeTo', 'untouched', 'days', 'untouchedDates', 'untouchedIntervals', 'exposedIntervals', 'claimedIntervals', 'overlappingStudies', 'overlappingSplits']),
  },
];

const objectiveSchema = {
  type: 'object', additionalProperties: false, required: ['metric', 'direction', 'basis', 'hard'],
  properties: {
    metric: text, direction: oneOf('maximize', 'minimize', 'at_least', 'at_most'), threshold: number,
    window: text, basis: oneOf('net_of_costs', 'gross'), hard: flag, version: text,
  },
};

const ACTIONS = [
  // --- Receipts & Software Artifacts (Governance Provenance) ---
  editAction('RecordExecutionReceipt', 'Record a verified external execution receipt with SHA-256 payload digest (never executes externally)', {
    parameters: {
      receiptId: key, title: text, operationId: text, externalId: text, providerRef: key, status: text,
      sequence: count, observedAt: instant, payloadDigest: sha256, verifiedSource: text, artifactRefs: list(key),
    },
    required: ['receiptId', 'title', 'operationId', 'externalId', 'status', 'observedAt', 'payloadDigest', 'verifiedSource'],
  }),
  editAction('RegisterSoftwareArtifact', 'Register an immutable SoftwareArtifact digest and provenance record', {
    parameters: {
      artifactRef: key, title: text, artifactKind: oneOf('container', 'code', 'model', 'dependency', 'pipeline'),
      version: text, digest: sha256, storageRef: key, provenance: text,
    },
    required: ['artifactRef', 'title', 'artifactKind', 'version', 'digest'],
  }),

  // --- Standing Governance Reference Registration (no Order/Fill/Position/Balance/RiskLimit mutation) ---
  editAction('RegisterBudget', 'Register a period Budget record for compute and research governance', {
    parameters: {
      budgetId: key, title: text, scope: text, owner: text, currency: text, period: text,
      limit: number, committed: number, spent: number, policyVersion: text,
    },
    required: ['budgetId', 'title', 'scope', 'owner', 'currency', 'period', 'limit'],
  }),
  editAction('RegisterResearchEnvironmentSpec', 'Register an immutable ResearchEnvironmentSpec with pinned digests', {
    parameters: {
      envSpecId: key, title: text, version: text, imageDigest: sha256, commit: text, python: text, rust: text,
      cuda: text, lockfileDigest: sha256, resourceRequirements: text, networkAccessPolicy: text,
    },
    required: ['envSpecId', 'title', 'version'],
  }),
  editAction('RegisterDataset', 'Register a Dataset catalogue entry', {
    parameters: {
      datasetId: key, title: text, assetClass: text, venue: text, granularity: text, schemaRef: text, maintainer: text,
    },
    required: ['datasetId', 'title'],
  }),
  editAction('RegisterDatasetVersion', 'Register an immutable DatasetVersion snapshot reference bound to an existing Dataset', {
    parameters: {
      snapshotId: key, title: text, datasetRef: key, coverageFrom: instant, coverageTo: instant, asOf: instant,
      version: text, hash: sha256, storageRef: key, lineage: text,
    },
    required: ['snapshotId', 'title', 'datasetRef', 'asOf', 'version', 'hash'],
    criteria: [['DatasetVersionDatasetExists', { datasetRef: p('datasetRef') },
      'RegisterDatasetVersion requires a datasetRef naming an existing Dataset']],
  }),
  editAction('RegisterDataQualityReport', 'Register a DataQualityReport for a DatasetVersion snapshot', {
    parameters: {
      reportId: key, title: text, datasetVersion: refSchema, completeness: text, duplicates: count, missing: count,
      outOfOrder: count, anomalies: text, clockConsistency: text, coverage: text, result: oneOf('pass', 'fail'), reportRef: text,
    },
    required: ['reportId', 'title', 'datasetVersion', 'result'],
    objectParameters: { datasetVersion: 'DatasetVersion' },
  }),
  editAction('RegisterStrategy', 'Register a Strategy record in the Strategy Domain', {
    parameters: { strategyId: key, title: text, objective: text, methodCategory: text, markets: text, owner: text, mevFamily },
    required: ['strategyId', 'title', 'owner'],
  }),
  editAction('RegisterStrategyProposal', 'Register a StrategyProposal referencing Studies and Findings', {
    parameters: {
      proposalId: key, title: text, studyRefs: list(key), findingRefs: list(key), evidenceRefs: list(key),
      objective: text, status: oneOf('submitted', 'accepted', 'rejected', 'withdrawn'),
    },
    required: ['proposalId', 'title', 'status'],
  }),
  editAction('RegisterStrategyVersion', 'Register an immutable StrategyVersion with code, model and parameter digests', {
    parameters: {
      versionId: key, title: text, strategy: refSchema, proposalRef: key, codeDigest: sha256,
      modelDigest: sha256, parameterDigest: sha256, scope: text, evidenceRefs: list(key),
    },
    required: ['versionId', 'title', 'strategy', 'codeDigest'],
    objectParameters: { strategy: 'Strategy' },
  }),
  editAction('RegisterValidationProtocol', 'Register a frozen ValidationProtocol version', {
    parameters: {
      protocolId: key, title: text, version: text, outOfSample: text, costs: text, robustness: text,
      paperShadow: text, thresholds: text, frozenAt: instant,
    },
    required: ['protocolId', 'title', 'version'],
  }),
  editAction('RegisterPortfolio', 'Register a Portfolio governance record', {
    parameters: {
      portfolioId: key, title: text, kind: oneOf('live', 'simulated'), benchmark: text, objective: text,
      currency: text, status: oneOf('active', 'frozen', 'closed'),
    },
    required: ['portfolioId', 'title', 'kind', 'currency'],
  }),
  editAction('RegisterExecutionVenue', 'Register an ExecutionVenue governance mirror', {
    parameters: {
      venueId: key, title: text, kind: oneOf('exchange', 'broker', 'chain'), rulesVersion: text,
      ...Object.fromEntries(Object.entries(venueMetadata).map(([name, property]) => [name, property.schema])),
      status: oneOf('active', 'restricted', 'closed', 'unknown'),
    },
    required: ['venueId', 'title', 'kind'],
  }),
  editAction('RegisterTradingAccount', 'Register a TradingAccount reference (never stores credentials or keys)', {
    parameters: {
      accountId: key, title: text, venueRef: key, environmentRef: key, accountMode: text, permissionRef: text,
    },
    required: ['accountId', 'title', 'venueRef', 'environmentRef'],
  }),
  editAction('RegisterPortfolioSnapshot', 'Register an immutable PortfolioSnapshot hash and reconciliation state', {
    parameters: {
      snapshotId: key, title: text, portfolioRef: key, revision: text, takenAt: instant, hash: sha256,
      reconciled: oneOf('yes', 'no', 'unknown'),
    },
    required: ['snapshotId', 'title', 'portfolioRef', 'revision', 'takenAt', 'hash', 'reconciled'],
  }),
  editAction('RegisterRiskPolicy', 'Register a versioned RiskPolicy governance mirror (operator-only; never mutates live risk limits)', {
    parameters: {
      policyId: key, title: text, version: text, scope: text, authority: text, validFrom: instant, validUntil: instant,
    },
    required: ['policyId', 'title', 'version', 'scope', 'authority'],
  }),
  editAction('RegisterDeploymentEnvironment', 'Register a DeploymentEnvironment isolation boundary', {
    parameters: {
      environmentId: key, title: text, kind: oneOf('dev', 'research', 'paper', 'shadow', 'staging', 'live'),
      isolationBoundary: text, allowedResourceScopeRefs: list(key), status: oneOf('active', 'frozen', 'retired', 'unknown'),
    },
    required: ['environmentId', 'title', 'kind'],
  }),
  editAction('RegisterServiceDeployment', 'Register a ServiceDeployment governance mirror', {
    parameters: {
      deploymentId: key, title: text, environment: refSchema, desiredVersion: text, observedVersion: text,
      health: oneOf('healthy', 'degraded', 'unhealthy', 'unknown'),
    },
    required: ['deploymentId', 'title', 'environment'],
    objectParameters: { environment: 'DeploymentEnvironment' },
  }),
  editAction('RegisterTradingRuntime', 'Register a TradingRuntime governance mirror (never executes orders)', {
    parameters: {
      runtimeId: key, title: text, engineVersion: text, serviceDeploymentRef: key,
      health: oneOf('healthy', 'degraded', 'unhealthy', 'unknown'),
    },
    required: ['runtimeId', 'title', 'engineVersion', 'serviceDeploymentRef'],
  }),
  editAction('RegisterBacktestReport', 'Register a BacktestReport with mandatory security markings', {
    parameters: {
      reportId: key, title: text, version: text, datasetVersionRef: key, method: text, returnSummary: text,
      volumeSummary: text, costSummary: text, riskSummary: text, limitations: text,
      markings: list(oneOf('FOLD_VALIDATION', 'SEALED_HOLDOUT')),
    },
    required: ['reportId', 'title', 'version', 'markings'],
  }),

  // --- §6.5 Research & Data Lifecycle Governance ---
  editAction('CreateStudy', 'Create a Study in Proposed state with problem, owner and optional budget/objectives', {
    parameters: {
      studyId: key, title: text, problem: text, owner: text, objectives: { type: 'array', items: objectiveSchema },
      measurement: text, constraints: text, complianceLimits: text, budgetRef: key,
      periodFrom: instant, periodTo: instant, stopCriteria: text, datasetVersionRefs: list(key),
    },
    required: ['studyId', 'title', 'problem', 'owner'],
  }),
  editAction('RegisterHypothesis', 'Register a market Hypothesis linked to a Study', {
    parameters: {
      hypothesisId: key, title: text, study: refSchema, statement: text, conditions: text, method: text, source: text,
    },
    required: ['hypothesisId', 'title', 'study', 'statement'],
    objectParameters: { study: 'Study' },
  }),
  editAction('StartStudyPlanning', 'Transition a Study into Planning state', {
    parameters: { study: refSchema },
    required: ['study'],
    objectParameters: { study: 'Study' },
  }),
  editAction('SubmitResearchPlan', 'Create an immutable ResearchPlanVersion and move Study to AwaitingPlanApproval', {
    parameters: {
      study: refSchema, planVersionId: key, title: text, version: text, proposedBy: text, methods: text,
      dependencies: text, datasetVersionRefs: list(key), environmentSpecRef: key, codeDigest: sha256,
      capabilityRefs: list(key), budgetRef: key, validationProtocol: text,
      addressedDirectiveRefs: list(key), directiveComplianceRationale: text,
    },
    required: ['study', 'planVersionId', 'title', 'version', 'proposedBy'],
    objectParameters: { study: 'Study' },
    criteria: [['PlanAddressesActiveDirectives', {
      addressedDirectiveRefs: p('addressedDirectiveRefs'),
      directiveComplianceRationale: p('directiveComplianceRationale'),
    }, 'ResearchPlanVersion must reference every active unmarked LearningDirective in addressedDirectiveRefs with a non-empty directiveComplianceRationale']],
  }),
  editAction('RecordLearningDirective', 'Record a durable LearningDirective capturing a falsified claim and operational constraint for future research plans, preserving all markings from cited Findings', {
    parameters: {
      directiveId: key, title: text, status: oneOf('active', 'superseded', 'archived'), scope: text,
      summary: text, falsifiedClaim: text, evidenceRefs: list(key), findingRefs: list(key),
      supersededByRef: key, recordedAt: instant, recordedBy: text,
      markings: list(oneOf('FOLD_VALIDATION', 'SEALED_HOLDOUT')),
    },
    required: ['directiveId', 'title', 'scope', 'summary', 'falsifiedClaim'],
    criteria: [['LearningDirectiveMarkingsAreValid', {
      findingRefs: p('findingRefs'), evidenceRefs: p('evidenceRefs'), markings: p('markings'),
    }, 'LearningDirective must resolve every cited Finding and preserve all security markings from referenced Findings and Evidence reports']],
  }),
  editAction('SupersedeLearningDirective', 'Transition an active LearningDirective to superseded or archived (never callable by research-agent)', {
    parameters: {
      directive: refSchema, status: oneOf('superseded', 'archived'), supersededByRef: key, reason: text,
    },
    required: ['directive', 'status'],
    objectParameters: { directive: 'LearningDirective' },
    criteria: [['LearningDirectiveTransitionIsValid', {
      directive: p('directive'), status: p('status'), supersededByRef: p('supersededByRef'),
    }, 'Only an active LearningDirective may be superseded or archived, and supersededByRef must name a different existing LearningDirective']],
  }),
  editAction('ApproveResearchPlan', 'Independently approve a ResearchPlanVersion (four-eyes + active unmarked directive re-check) and move Study to Executing', {
    parameters: { study: refSchema, plan: refSchema, approver: text },
    required: ['study', 'plan', 'approver'],
    objectParameters: { study: 'Study', plan: 'ResearchPlanVersion' },
    criteria: [['PlanApproverIsIndependent', {
      study: p('study'), plan: p('plan'), approver: p('approver'),
    }, 'Approver must differ from plan proposer, plan must be proposed for this Study, and all active unmarked LearningDirectives must be addressed']],
  }),
  editAction('RecordResearchEvidence', 'Record verifiable Evidence linked to a Study', {
    parameters: {
      evidenceId: key, title: text, study: refSchema, kind: text, source: text,
      digest: sha256, receiptRef: key, reportRef: key,
    },
    required: ['evidenceId', 'title', 'study', 'kind', 'source', 'digest'],
    objectParameters: { study: 'Study' },
  }),
  editAction('RecordResearchEvaluation', 'Record an independent ResearchEvaluation preserving all BacktestReport markings', {
    parameters: {
      evaluationId: key, title: text, study: refSchema, report: refSchema, protocolVersion: text,
      conclusion: oneOf('meets_objectives', 'does_not_meet', 'inconclusive'),
      failureReasons: text, thresholdResults: text, evidenceRefs: list(key), evaluatorRole: text,
      markings: list(oneOf('FOLD_VALIDATION', 'SEALED_HOLDOUT')),
    },
    required: ['evaluationId', 'title', 'study', 'report', 'protocolVersion', 'conclusion', 'evaluatorRole', 'markings'],
    objectParameters: { study: 'Study', report: 'BacktestReport' },
    criteria: [['EvaluationKeepsReportMarkings', { report: p('report'), markings: p('markings') },
      'ResearchEvaluation must preserve every marking on its BacktestReport']],
  }),
  editAction('AdvanceStudyLifecycle', 'Advance a Study across Executing, AwaitingEvidence, Reviewing, Blocked or Stopped', {
    parameters: { study: refSchema, targetState: oneOf('Executing', 'AwaitingEvidence', 'Reviewing', 'Blocked', 'Stopped') },
    required: ['study', 'targetState'],
    objectParameters: { study: 'Study' },
  }),
  editAction('ConcludeStudy', 'Record a ResearchDecision and conclude a Reviewing Study once evidence exists and compute leases are settled', {
    parameters: {
      study: refSchema, decisionId: key, title: text, decision: oneOf('continue', 'adjust', 'stop', 'propose_strategy'),
      reason: text, basisVersion: text, approvalRef: text,
    },
    required: ['study', 'decisionId', 'title', 'decision', 'reason'],
    objectParameters: { study: 'Study' },
    criteria: [['StudyReadyToConclude', { study: p('study') }, 'Study requires linked Evidence and zero active ComputeLeases before concluding']],
  }),
  editAction('RequestDataPreparation', 'Open a DataPreparationRequest for a Study and Dataset', {
    parameters: { requestId: key, title: text, study: refSchema, dataset: refSchema, requestedBy: text },
    required: ['requestId', 'title', 'study', 'dataset', 'requestedBy'],
    objectParameters: { study: 'Study', dataset: 'Dataset' },
  }),
  editAction('SubmitDataPreparation', 'Submit a DataPreparationRequest for permission (Machinery requires active Study)', {
    parameters: { request: refSchema },
    required: ['request'],
    objectParameters: { request: 'DataPreparationRequest' },
  }),
  editAction('AdvanceDataPreparation', 'Advance DataPreparationRequest across Preparing and QualityReview', {
    parameters: { request: refSchema, targetState: oneOf('Preparing', 'QualityReview') },
    required: ['request', 'targetState'],
    objectParameters: { request: 'DataPreparationRequest' },
  }),
  editAction('ResolveDataPreparation', 'Accept (with passing DataQualityReport) or Reject a DataPreparationRequest', {
    parameters: { request: refSchema, targetState: oneOf('Accepted', 'Rejected'), qualityReportId: key },
    required: ['request', 'targetState'],
    objectParameters: { request: 'DataPreparationRequest' },
    criteria: [['DataPrepResolutionIsValid', { request: p('request'), targetState: p('targetState'), qualityReportId: p('qualityReportId') },
      'Accepting a DataPreparationRequest requires a passing DataQualityReport']],
  }),
  editAction('ClaimHoldout', 'Reserve an untouched holdout window as a frozen ValidationSplit for a Study and Dataset (refuses any overlap with exposed or claimed dates)', {
    parameters: {
      splitId: key, title: text, study: refSchema, dataset: refSchema, datasetVersionRef: key,
      rangeFrom: text, rangeTo: text, statement: text,
    },
    required: ['splitId', 'title', 'study', 'dataset', 'rangeFrom', 'rangeTo'],
    objectParameters: { study: 'Study', dataset: 'Dataset' },
    criteria: [['HoldoutWindowIsUntouched', {
      study: p('study'), dataset: p('dataset'), datasetVersionRef: p('datasetVersionRef'),
      rangeFrom: p('rangeFrom'), rangeTo: p('rangeTo'),
    }, 'Holdout window overlaps an already-exposed or actively-claimed interval on this Dataset; inspect with InspectDataWindow']],
  }),
  editAction('WithdrawHoldoutClaim', 'Release an active, unexposed holdout ValidationSplit claim so its dates become untouched again', {
    parameters: { split: refSchema, reason: text },
    required: ['split'],
    objectParameters: { split: 'ValidationSplit' },
    criteria: [['HoldoutClaimMayBeWithdrawn', { split: p('split') }, 'Only an active, unexposed holdout claim can be withdrawn']],
  }),
  editAction('RecordDataExposure', 'Declare a DataExposureRecord gated by ExposureRespectsHoldout (refuses overlapping another study\'s active holdout or double-looking a sealed holdout)', {
    parameters: {
      exposureId: key, title: text, principalRef: text, studyRef: key, datasetVersion: refSchema,
      rangeFrom: instant, rangeTo: instant, purpose: text, exposedAt: instant, experimentRef: key, splitRef: key,
    },
    required: ['exposureId', 'title', 'principalRef', 'studyRef', 'datasetVersion', 'rangeFrom', 'rangeTo', 'purpose', 'exposedAt'],
    objectParameters: { datasetVersion: 'DatasetVersion' },
    criteria: [['ExposureRespectsHoldout', {
      studyRef: p('studyRef'), datasetVersion: p('datasetVersion'), splitRef: p('splitRef'),
      rangeFrom: p('rangeFrom'), rangeTo: p('rangeTo'), purpose: p('purpose'),
    }, 'Exposure overlaps another study\'s active claimed holdout window or attempts to double-look a sealed holdout']],
  }),

  // --- §4.6 & §8.2 Compute Governance ---
  editAction('RequestComputeLease', 'Create a ComputeLease request linked to a Study and Budget', {
    parameters: {
      leaseId: key, title: text, requestId: text, study: refSchema, budget: refSchema, poolRef: key, expiresAt: instant,
    },
    required: ['leaseId', 'title', 'requestId', 'study', 'budget', 'poolRef'],
    objectParameters: { study: 'Study', budget: 'Budget' },
  }),
  editAction('AuthorizeComputeLease', 'Authorize a ComputeLease (Machinery requires linked Study in active planning/execution and zero-fit pre-compute baseline Evidence)', {
    parameters: { lease: refSchema },
    required: ['lease'],
    objectParameters: { lease: 'ComputeLease' },
    criteria: [['ZeroFitEvidenceExists', { lease: p('lease') },
      'Linked Study must record zero-fit / pre-compute baseline Evidence with a valid SHA-256 digest before authorizing a ComputeLease']],
  }),
  editAction('ReserveComputeBudget', 'Reserve Budget headroom for an Authorized ComputeLease', {
    parameters: { lease: refSchema, estimatedAmount: number },
    required: ['lease', 'estimatedAmount'],
    objectParameters: { lease: 'ComputeLease' },
    criteria: [['BudgetCoversComputeLease', { lease: p('lease'), estimatedAmount: p('estimatedAmount') },
      'Linked Budget does not have enough remaining limit to reserve this ComputeLease']],
  }),
  editAction('StartComputeAllocation', 'Mark a BudgetReserved ComputeLease as Allocating prior to external sandbox allocation', {
    parameters: { lease: refSchema },
    required: ['lease'],
    objectParameters: { lease: 'ComputeLease' },
  }),
  editAction('RecordComputeAllocated', 'Record verified external sandbox compute allocation receipt and move ComputeLease to Allocated', {
    parameters: { lease: refSchema, receipt: refSchema, externalLeaseId: text, allocationRef: text },
    required: ['lease', 'receipt', 'externalLeaseId'],
    objectParameters: { lease: 'ComputeLease', receipt: 'ExecutionReceipt' },
    criteria: [['ExecutionReceiptIsVerified', {
      receipt: p('receipt'),
      expectedStatuses: lit(['allocated', 'assigned']),
      expectedOperations: lit(['AllocateCompute']),
    }, 'ComputeLease allocation requires a verified external ExecutionReceipt']],
  }),
  editAction('RequestComputeRelease', 'Mark an Allocated ComputeLease as Releasing', {
    parameters: { lease: refSchema },
    required: ['lease'],
    objectParameters: { lease: 'ComputeLease' },
  }),
  editAction('RecordComputeReleased', 'Record verified external release receipt and move ComputeLease to Released', {
    parameters: { lease: refSchema, receipt: refSchema },
    required: ['lease', 'receipt'],
    objectParameters: { lease: 'ComputeLease', receipt: 'ExecutionReceipt' },
    criteria: [['ExecutionReceiptIsVerified', {
      receipt: p('receipt'),
      expectedStatuses: lit(['released', 'stopped']),
      expectedOperations: lit(['ReleaseCompute']),
    }, 'ComputeLease release requires a verified external ExecutionReceipt']],
  }),
  editAction('FailComputeLease', 'Mark an in-flight ComputeLease as Failed', {
    parameters: { lease: refSchema, observedState: text },
    required: ['lease'],
    objectParameters: { lease: 'ComputeLease' },
  }),
  editAction('ReconcileComputeLease', 'Reconcile a Released or Failed ComputeLease and optionally record metered UsageRecord', {
    parameters: {
      lease: refSchema, usageId: key, meteredQuantity: number, unit: text, actualCost: number, currency: text, sourceReceiptId: key,
    },
    required: ['lease'],
    objectParameters: { lease: 'ComputeLease' },
  }),
  editAction('CreateResearchEnvironment', 'Create a ResearchEnvironmentInstance in Preparing state on a ComputeLease', {
    parameters: {
      environmentInstanceId: key, title: text, environmentSpecRef: key, computeLease: refSchema, expiresAt: instant,
    },
    required: ['environmentInstanceId', 'title', 'environmentSpecRef', 'computeLease'],
    objectParameters: { computeLease: 'ComputeLease' },
  }),
  editAction('VerifyResearchEnvironment', 'Advance ResearchEnvironmentInstance to Verifying or Ready (Machinery requires Allocated ComputeLease)', {
    parameters: {
      environment: refSchema, targetState: oneOf('Verifying', 'Ready'), receiptId: key,
      health: oneOf('healthy', 'degraded', 'unhealthy', 'unknown'),
    },
    required: ['environment', 'targetState'],
    objectParameters: { environment: 'ResearchEnvironmentInstance' },
  }),
  editAction('RetireResearchEnvironment', 'Transition ResearchEnvironmentInstance to Expired, Failed or Reclaimed', {
    parameters: { environment: refSchema, targetState: oneOf('Expired', 'Failed', 'Reclaimed') },
    required: ['environment', 'targetState'],
    objectParameters: { environment: 'ResearchEnvironmentInstance' },
  }),
  editAction('RecordComputeJob', 'Record or update a sandbox ComputeJob with its input digest, external job id, status and receipt', {
    parameters: {
      jobId: key, title: text, kind: oneOf('training', 'backtest', 'data_preparation', 'evaluation', 'other'),
      envInstance: refSchema, capabilityRef: key, budget: refSchema, inputDigest: sha256,
      externalJobId: text, status: oneOf('accepted', 'running', 'succeeded', 'failed', 'canceled', 'unknown'),
      receipt: refSchema, experimentRef: key, artifactRefs: list(key),
    },
    required: ['jobId', 'title', 'kind', 'envInstance', 'capabilityRef', 'budget', 'inputDigest', 'externalJobId', 'status', 'receipt'],
    objectParameters: { envInstance: 'ResearchEnvironmentInstance', budget: 'Budget', receipt: 'ExecutionReceipt' },
    criteria: [['ExecutionReceiptIsVerified', {
      receipt: p('receipt'),
      expectedOperations: lit(['SubmitComputeJob']),
    }, 'ComputeJob requires a verified ExecutionReceipt']],
  }),

  // --- §7.2 & §7.3 Strategy Validation, Portfolio, Risk & Governance-Only Deployment/Resume ---
  editAction('SubmitStrategyValidation', 'Create a StrategyValidation in Submitted state', {
    parameters: {
      validationId: key, title: text, version: refSchema, protocol: refSchema, proposalRef: key,
      environment: text, windowFrom: instant, windowTo: instant,
    },
    required: ['validationId', 'title', 'version', 'protocol'],
    objectParameters: { version: 'StrategyVersion', protocol: 'ValidationProtocol' },
  }),
  editAction('AdvanceStrategyValidation', 'Advance StrategyValidation across review, Paper, Shadow and portfolio eligibility', {
    parameters: {
      validation: refSchema,
      targetState: oneOf('ReviewingEvidence', 'Validating', 'PaperRequested', 'PaperRunning', 'PaperEvaluated',
        'ShadowRequested', 'ShadowRunning', 'EligibleForPortfolioReview', 'NeedsEvidence', 'Rejected', 'Blocked', 'Canceled'),
      conclusion: text,
    },
    required: ['validation', 'targetState'],
    objectParameters: { validation: 'StrategyValidation' },
    criteria: [['ValidationReadyForPortfolio', { validation: p('validation'), targetState: p('targetState'), conclusion: p('conclusion') },
      'EligibleForPortfolioReview requires a non-empty conclusion and a StrategyVersion codeDigest']],
  }),
  editAction('RecordPromotionDecision', 'Record a governed PromotionDecision for a StrategyVersion and StrategyValidation (gated by EligibleForPortfolioReview when eligible)', {
    parameters: {
      promotionId: key, title: text, version: refSchema, validation: refSchema, allocationProposalRef: key,
      environment: text, thresholds: text, approver: text, conclusion: oneOf('eligible', 'not_eligible'), validUntil: instant,
    },
    required: ['promotionId', 'title', 'version', 'validation', 'environment', 'approver', 'conclusion'],
    objectParameters: { version: 'StrategyVersion', validation: 'StrategyValidation' },
    criteria: [['PromotionDecisionIsAuthorized', {
      version: p('version'), validation: p('validation'), allocationProposalRef: p('allocationProposalRef'),
      conclusion: p('conclusion'), approver: p('approver'), validUntil: p('validUntil'),
    }, 'Eligible PromotionDecision requires StrategyValidation in EligibleForPortfolioReview, pinned StrategyVersion codeDigest, valid AllocationProposal (if given), and unexpired validUntil']],
  }),
  editAction('RequestAllocationProposal', 'Create an AllocationProposal in Requested state', {
    parameters: {
      proposalId: key, title: text, version: refSchema, validation: refSchema, portfolio: refSchema,
      amount: number, currency: text, riskLimits: text,
    },
    required: ['proposalId', 'title', 'version', 'validation', 'portfolio', 'amount', 'currency'],
    objectParameters: { version: 'StrategyVersion', validation: 'StrategyValidation', portfolio: 'Portfolio' },
  }),
  editAction('AdvanceAllocationProposal', 'Advance AllocationProposal across SnapshotReady, Assessing, ReviewRequired and Blocked', {
    parameters: {
      proposal: refSchema, targetState: oneOf('SnapshotReady', 'Assessing', 'ReviewRequired', 'Blocked', 'Requested'),
      portfolioSnapshotId: key,
    },
    required: ['proposal', 'targetState'],
    objectParameters: { proposal: 'AllocationProposal' },
    criteria: [['AllocationSnapshotIsReconciled', { proposal: p('proposal'), targetState: p('targetState'), portfolioSnapshotId: p('portfolioSnapshotId') },
      'SnapshotReady requires a reconciled PortfolioSnapshot belonging to the proposal portfolio']],
  }),
  editAction('ApproveAllocationProposal', 'Independently approve an AllocationProposal (Machinery requires EligibleForPortfolioReview validation + four-eyes)', {
    parameters: { proposal: refSchema },
    required: ['proposal'],
    objectParameters: { proposal: 'AllocationProposal' },
    criteria: [['AllocationApproverIsIndependent', { proposal: p('proposal') }, 'AllocationProposal approver must differ from requester']],
  }),
  editAction('RejectOrExpireAllocationProposal', 'Reject or Expire an AllocationProposal', {
    parameters: { proposal: refSchema, targetState: oneOf('Rejected', 'Expired') },
    required: ['proposal', 'targetState'],
    objectParameters: { proposal: 'AllocationProposal' },
  }),
  editAction('RecordRiskAssessment', 'Record a RiskAssessment for a PortfolioSnapshot, StrategyVersion, AllocationProposal and RiskPolicy', {
    parameters: {
      assessmentId: key, title: text, portfolioSnapshot: refSchema, strategyVersion: refSchema,
      allocationProposal: refSchema, policy: refSchema, artifactDigest: sha256, dataAsOf: instant,
      result: oneOf('pass', 'fail', 'unknown'), validUntil: instant, evidenceRefs: list(key),
    },
    required: ['assessmentId', 'title', 'portfolioSnapshot', 'strategyVersion', 'allocationProposal', 'policy', 'dataAsOf', 'result', 'validUntil'],
    objectParameters: { portfolioSnapshot: 'PortfolioSnapshot', strategyVersion: 'StrategyVersion', allocationProposal: 'AllocationProposal', policy: 'RiskPolicy' },
  }),
  editAction('RecordRiskApproval', 'Record an independent RiskApproval bound to a passing RiskAssessment, portfolio revision and deployment digest', {
    parameters: {
      approvalId: key, title: text, assessment: refSchema, approver: text, portfolioRevision: text,
      deploymentDigest: sha256, amount: number, validUntil: instant,
    },
    required: ['approvalId', 'title', 'assessment', 'approver', 'portfolioRevision', 'deploymentDigest', 'amount', 'validUntil'],
    objectParameters: { assessment: 'RiskAssessment' },
    criteria: [['RiskApprovalIsIndependent', { assessment: p('assessment'), approver: p('approver'), deploymentDigest: p('deploymentDigest'), validUntil: p('validUntil') },
      'RiskApproval requires a passing unexpired RiskAssessment, unexpired validUntil and an independent approver']],
  }),

  // §7.3 Governance-Only StrategyDeployment lifecycle (Foundry records intents, approvals, transitions and receipts ONLY)
  editAction('RequestDeployment', 'Record a §7.3 StrategyDeployment governance request in Requested state (never deploys live code or places orders)', {
    parameters: {
      deploymentId: key, title: text, strategyVersion: refSchema, targetPortfolio: refSchema,
      tradingAccount: refSchema, targetRuntimeDeploymentRef: key, environmentRef: key,
      allocationProposal: refSchema, configDigest: sha256,
    },
    required: ['deploymentId', 'title', 'strategyVersion', 'targetPortfolio', 'tradingAccount', 'targetRuntimeDeploymentRef', 'environmentRef', 'allocationProposal', 'configDigest'],
    objectParameters: {
      strategyVersion: 'StrategyVersion', targetPortfolio: 'Portfolio', tradingAccount: 'TradingAccount',
      allocationProposal: 'AllocationProposal',
    },
    criteria: [['DeploymentRequestIsValid', { strategyVersion: p('strategyVersion'), targetPortfolio: p('targetPortfolio'), allocationProposal: p('allocationProposal') },
      'AllocationProposal must match the StrategyVersion and target Portfolio']],
  }),
  editAction('SubmitDeploymentForRisk', 'Move StrategyDeployment from Requested or Blocked to AwaitingPortfolioRisk', {
    parameters: { deployment: refSchema },
    required: ['deployment'],
    objectParameters: { deployment: 'StrategyDeployment' },
  }),
  editAction('SubmitDeploymentForApproval', 'Bind a passing RiskAssessment and move StrategyDeployment to AwaitingApproval (requires Approved AllocationProposal)', {
    parameters: { deployment: refSchema, riskAssessment: refSchema },
    required: ['deployment', 'riskAssessment'],
    objectParameters: { deployment: 'StrategyDeployment', riskAssessment: 'RiskAssessment' },
    criteria: [['DeploymentRiskAssessmentIsValid', { deployment: p('deployment'), riskAssessment: p('riskAssessment') },
      'RiskAssessment must pass, be unexpired and match the StrategyDeployment version and AllocationProposal']],
  }),
  editAction('ApproveDeployment', 'Independently authorize a StrategyDeployment with a matching RiskApproval (four-eyes + Approved AllocationProposal)', {
    parameters: { deployment: refSchema, riskApproval: refSchema },
    required: ['deployment', 'riskApproval'],
    objectParameters: { deployment: 'StrategyDeployment', riskApproval: 'RiskApproval' },
    criteria: [['DeploymentApproverIsIndependent', { deployment: p('deployment'), riskApproval: p('riskApproval') },
      'Deployment approval requires four-eyes independence and a matching unexpired RiskApproval']],
  }),
  editAction('ActivateStrategy', 'Record §7.3 governance handoff moving an Authorized StrategyDeployment to Activating (external Monday executor performs deployment)', {
    parameters: { deployment: refSchema },
    required: ['deployment'],
    objectParameters: { deployment: 'StrategyDeployment' },
    criteria: [['DeploymentIsAuthorizedForActivation', { deployment: p('deployment') },
      'ActivateStrategy requires an Authorized deployment with valid unexpired RiskAssessment and RiskApproval']],
  }),
  editAction('RecordDeploymentActivated', 'Record an external executor activation ExecutionReceipt moving StrategyDeployment from Activating to Active', {
    parameters: { deployment: refSchema, receipt: refSchema, externalDeploymentId: text },
    required: ['deployment', 'receipt', 'externalDeploymentId'],
    objectParameters: { deployment: 'StrategyDeployment', receipt: 'ExecutionReceipt' },
    criteria: [['ExecutionReceiptIsVerified', {
      receipt: p('receipt'),
      expectedStatuses: lit(['activated', 'active']),
      expectedOperations: lit(['ActivateStrategy']),
      forbiddenPrefixes: lit(['colab', 'gcp', 'governance']),
    }, 'Active state requires a verified external activation ExecutionReceipt']],
  }),
  editAction('RecordDeploymentActivationFailed', 'Record an external activation failure receipt moving StrategyDeployment to ActivationFailed', {
    parameters: { deployment: refSchema, receipt: refSchema },
    required: ['deployment', 'receipt'],
    objectParameters: { deployment: 'StrategyDeployment', receipt: 'ExecutionReceipt' },
    criteria: [['ExecutionReceiptIsVerified', {
      receipt: p('receipt'),
      expectedStatuses: lit(['failed', 'activation_failed', 'rejected']),
      expectedOperations: lit(['ActivateStrategy']),
      forbiddenPrefixes: lit(['colab', 'gcp', 'governance']),
    }, 'Activation failure requires a verified external ExecutionReceipt']],
  }),
  editAction('RequestSuspendDeployment', 'Record governance intent to suspend an Active StrategyDeployment (external executor pauses trading)', {
    parameters: { deployment: refSchema },
    required: ['deployment'],
    objectParameters: { deployment: 'StrategyDeployment' },
  }),
  editAction('RecordDeploymentSuspended', 'Record verified external suspension ExecutionReceipt moving StrategyDeployment to Suspended', {
    parameters: { deployment: refSchema, receipt: refSchema },
    required: ['deployment', 'receipt'],
    objectParameters: { deployment: 'StrategyDeployment', receipt: 'ExecutionReceipt' },
    criteria: [['ExecutionReceiptIsVerified', {
      receipt: p('receipt'),
      expectedStatuses: lit(['suspended', 'paused']),
      expectedOperations: lit(['SuspendStrategy', 'PauseStrategy']),
      forbiddenPrefixes: lit(['colab', 'gcp', 'governance']),
    }, 'Suspended state requires a verified external suspension ExecutionReceipt']],
  }),
  editAction('RequestResume', 'Record §7.3 governance resume request from Suspended back to AwaitingPortfolioRisk (requires fresh risk assessment and approval; never jumps to Active)', {
    parameters: { deployment: refSchema },
    required: ['deployment'],
    objectParameters: { deployment: 'StrategyDeployment' },
  }),
  editAction('RequestRetireDeployment', 'Record governance intent to retire an Active or Suspended StrategyDeployment', {
    parameters: { deployment: refSchema },
    required: ['deployment'],
    objectParameters: { deployment: 'StrategyDeployment' },
  }),
  editAction('RecordDeploymentRetired', 'Record verified external retirement ExecutionReceipt moving StrategyDeployment to Retired', {
    parameters: { deployment: refSchema, receipt: refSchema },
    required: ['deployment', 'receipt'],
    objectParameters: { deployment: 'StrategyDeployment', receipt: 'ExecutionReceipt' },
    criteria: [['ExecutionReceiptIsVerified', {
      receipt: p('receipt'),
      expectedStatuses: lit(['retired', 'stopped', 'canceled']),
      expectedOperations: lit(['RetireStrategy', 'CancelStrategy', 'StopStrategy']),
      forbiddenPrefixes: lit(['colab', 'gcp', 'governance']),
    }, 'Retired state requires a verified external retirement ExecutionReceipt']],
  }),
  editAction('BlockOrCancelDeployment', 'Block, request cancellation, or confirm cancellation of a pre-active StrategyDeployment', {
    parameters: { deployment: refSchema, targetState: oneOf('Blocked', 'CancelRequested', 'Retired'), receiptId: key },
    required: ['deployment', 'targetState'],
    objectParameters: { deployment: 'StrategyDeployment' },
  }),
  editAction('StartDeploymentReconciliation', 'Move a StrategyDeployment into Reconciling state to confirm observed external runtime state', {
    parameters: { deployment: refSchema },
    required: ['deployment'],
    objectParameters: { deployment: 'StrategyDeployment' },
  }),
  editAction('ResolveDeploymentReconciliation', 'Resolve a Reconciling StrategyDeployment to Active, Suspended, Retired (with external receipt) or Unknown', {
    parameters: { deployment: refSchema, targetState: oneOf('Active', 'Suspended', 'Retired', 'Unknown'), receiptId: key, externalDeploymentId: text },
    required: ['deployment', 'targetState'],
    objectParameters: { deployment: 'StrategyDeployment' },
    criteria: [['DeploymentReconciliationIsValid', { deployment: p('deployment'), targetState: p('targetState'), receiptId: p('receiptId') },
      'Resolving reconciliation to Active, Suspended or Retired requires a verified external ExecutionReceipt']],
  }),

  // --- §8.2 Incident Response & Reconciliation Governance ---
  editAction('OpenRiskIncident', 'Record a RiskIncident in Detected state', {
    parameters: { incidentId: key, title: text, severity: oneOf('low', 'medium', 'high', 'critical'), evidence: text, deploymentRef: key },
    required: ['incidentId', 'title', 'severity', 'evidence'],
  }),
  editAction('AdvanceRiskIncident', 'Advance a RiskIncident across Contained, Investigating, MitigationRequested, Mitigated, Verified and Closed', {
    parameters: {
      incident: refSchema, targetState: oneOf('Contained', 'Investigating', 'MitigationRequested', 'Mitigated', 'Verified', 'Closed'),
      receiptId: key, review: text,
    },
    required: ['incident', 'targetState'],
    objectParameters: { incident: 'RiskIncident' },
    criteria: [['IncidentCloseHasEvidence', { incident: p('incident'), targetState: p('targetState'), receiptId: p('receiptId'), review: p('review') },
      'Closing a RiskIncident requires a verified ExecutionReceipt and a written review']],
  }),
  editAction('OpenSecurityIncident', 'Record a SecurityIncident in Detected state', {
    parameters: { incidentId: key, title: text, severity: oneOf('low', 'medium', 'high', 'critical'), scope: text, evidence: text },
    required: ['incidentId', 'title', 'severity', 'scope', 'evidence'],
  }),
  editAction('AdvanceSecurityIncident', 'Advance a SecurityIncident across Contained, Investigating, MitigationRequested, Mitigated, Verified and Closed', {
    parameters: {
      incident: refSchema, targetState: oneOf('Contained', 'Investigating', 'MitigationRequested', 'Mitigated', 'Verified', 'Closed'),
      receiptId: key,
    },
    required: ['incident', 'targetState'],
    objectParameters: { incident: 'SecurityIncident' },
    criteria: [['IncidentCloseHasEvidence', { incident: p('incident'), targetState: p('targetState'), receiptId: p('receiptId') },
      'Closing a SecurityIncident requires a verified ExecutionReceipt']],
  }),
  editAction('OpenInfrastructureIncident', 'Record an InfrastructureIncident in Detected state', {
    parameters: {
      incidentId: key, title: text, resourceRef: externalKey, severity: oneOf('low', 'medium', 'high', 'critical'),
      evidence: text, responseOwner: text,
    },
    required: ['incidentId', 'title', 'severity'],
  }),
  editAction('AdvanceInfrastructureIncident', 'Advance an InfrastructureIncident across Assessing, Repairing, Verified and Closed', {
    parameters: {
      incident: refSchema, targetState: oneOf('Assessing', 'Repairing', 'Verified', 'Closed'), responseOwner: text, evidence: text,
    },
    required: ['incident', 'targetState'],
    objectParameters: { incident: 'InfrastructureIncident' },
  }),
  editAction('OpenReconciliationCase', 'Open a ReconciliationCase in Opened state for an account and trading runtime', {
    parameters: { caseId: key, title: text, account: refSchema, runtime: refSchema, evidence: text },
    required: ['caseId', 'title', 'account', 'runtime', 'evidence'],
    objectParameters: { account: 'TradingAccount', runtime: 'TradingRuntime' },
  }),
  editAction('AdvanceReconciliationCase', 'Advance a ReconciliationCase across Investigating, Resolved and Confirmed', {
    parameters: { reconciliationCase: refSchema, targetState: oneOf('Investigating', 'Resolved', 'Confirmed'), evidence: text },
    required: ['reconciliationCase', 'targetState'],
    objectParameters: { reconciliationCase: 'ReconciliationCase' },
  }),
  editAction('RecordOperationalReview', 'Record an OperationalReview for a StrategyDeployment', {
    parameters: { reviewId: key, title: text, deployment: refSchema, assessment: text, recommendations: text, outcome: text },
    required: ['reviewId', 'title', 'deployment', 'assessment'],
    objectParameters: { deployment: 'StrategyDeployment' },
  }),

  // --- §11 Automated Governance / Reconciliation / Alerting Actions (strictly read/alert/review — never trades or deploys) ---
  editAction('ReviewOpportunityCandidate', 'Open one pending cost review per public quote digest using a double gas stress test', {
    parameters: { candidate: refSchema }, required: ['candidate'], objectParameters: { candidate: 'OpportunityCandidate' },
    criteria: [['CandidateEvidenceIsConsistent', { candidate: p('candidate') }, 'Inconsistent public quote evidence']],
  }),
  editAction('ReviewPaperSession', 'Record a pending review for a completed paper checkpoint without granting trading authority', {
    parameters: { session: refSchema }, required: ['session'], objectParameters: { session: 'PaperSession' },
  }),
  editAction('ReviewMarketCoverage', 'Record one coverage review per failed public market snapshot. No trading or research approval', {
    parameters: { report: refSchema }, required: ['report'], objectParameters: { report: 'DataQualityReport' },
  }),
  editAction('OpenAutomatedOperationalReview', 'Idempotently open an OperationalReview when Automate detects a committed StrategyDeployment transition (ActivationFailed or Suspended)', {
    parameters: { deployment: refSchema, deploymentRef: key, trigger: text, transitionId: text, reason: text, recommendations: text },
    required: ['reason'],
  }),
  editAction('OpenAutomatedRiskIncident', 'Idempotently open a RiskIncident in Detected state when Automate detects an unhandled deployment failure or unknown state', {
    parameters: { deployment: refSchema, severity: oneOf('low', 'medium', 'high', 'critical'), evidence: text },
    required: ['deployment', 'severity', 'evidence'],
    objectParameters: { deployment: 'StrategyDeployment' },
  }),
  editAction('OpenAutomatedInfraIncident', 'Idempotently open an InfrastructureIncident in Detected state when Automate detects a failed ComputeLease or unhealthy resource', {
    parameters: { lease: refSchema, severity: oneOf('low', 'medium', 'high', 'critical'), evidence: text },
    required: ['lease', 'severity', 'evidence'],
    objectParameters: { lease: 'ComputeLease' },
  }),

  // --- P4 V1 -> V2 Lossless Ledger Migration (operator-only; strictly limited to the 9 V1 research ledger target types) ---
  editAction('MigrateV1LedgerObject', 'Operator-only idempotent V1-to-V2 ledger migration writer for the 9 mapped V1 research ledger object types and their links', {
    parameters: {
      objectType: oneOf('Dataset', 'DatasetVersion', 'Study', 'Hypothesis', 'Evidence', 'DataExposureRecord', 'ValidationSplit', 'BacktestReport', 'Finding'),
      objectId: key,
      properties: { type: 'object' },
      links: {
        type: 'array',
        items: obj({ linkType: text, targetType: text, targetId: key }, ['linkType', 'targetType', 'targetId']),
      },
    },
    required: ['objectType', 'objectId', 'properties'],
  }),
];

export const GOVERNANCE_FUNCTIONS = [...GUARD_FUNCTIONS, ...QUERY_FUNCTIONS, ...ACTIONS.map(entry => entry.fn)];
export const GOVERNANCE_ACTIONS = ACTIONS.map(entry => entry.action);

// §12 Agent Profiles: discoverable, least-privilege Domain & Action scopes for each V2 Agent.
const tradingEvidence = [
  'Asset', 'BlockchainNetwork', 'AssetRepresentation', 'ProtocolDeployment', 'Market', 'MarketObservation',
  'SearchRun', 'OpportunityCandidate', 'StrategyRunMetrics', 'PaperSession', 'SearcherStrategy', 'TradingOpportunity',
  'TradingRoute', 'OpportunityLeg', 'MarketState', 'OrderBookSnapshot', 'ExecutionCostEstimate', 'OpportunitySimulation',
  'OpportunityOutcome',
];
export const AGENT_PROFILES = [
  {
    apiName: 'ResearchAgent',
    terms: ['research', 'study', 'hypothesis', 'plan', 'experiment', 'evidence', 'compute lease', 'learning directive', '研究', '实验'],
    objects: ['Study', 'ResearchPlanVersion', 'Hypothesis', 'Experiment', 'ExperimentRun', 'ResearchArtifact', 'BacktestReport',
      'Evidence', 'Finding', 'ResearchDecision', 'LearningDirective', 'ComputePool', 'ComputeLease', 'ResearchEnvironmentSpec', 'ResearchEnvironmentInstance',
      'ResourceCapability', 'Budget', 'Dataset', 'DatasetVersion', 'ValidationSplit', 'DataExposureRecord', 'DataPreparationRequest'],
    actions: ['CreateStudy', 'RegisterHypothesis', 'StartStudyPlanning', 'SubmitResearchPlan', 'RecordResearchEvidence', 'RecordLearningDirective', 'AdvanceStudyLifecycle',
      'RequestDataPreparation', 'SubmitDataPreparation', 'ClaimHoldout', 'WithdrawHoldoutClaim', 'RecordDataExposure',
      'RequestComputeLease', 'RegisterResearchEnvironmentSpec', 'RegisterBacktestReport', 'RelateDomainRecords'],
    functions: ['InspectStudyGovernance', 'InspectDataWindow'],
    sources: ['ExperimentSource', 'ExperimentRunSource', 'ResearchArtifactSource', 'BacktestReportSource', 'EvidenceSource', 'FindingSource', 'ResearchEvaluationSource'],
    instructions: [
      { action: 'SubmitResearchPlan', text: 'Propose immutable plan versions with pinned digests addressing every active LearningDirective with compliance rationale; never approve your own plan.' },
      { action: 'ClaimHoldout', text: 'InspectDataWindow before claiming; never overlap exposed or claimed dates on the same Dataset.' },
      { action: 'RequestComputeLease', text: 'Record zero-fit pre-compute baseline Evidence on the Study before lease authorization; external allocation happens only after authorization and budget reservation.' },
    ],
  },
  {
    apiName: 'IndependentEvaluator',
    terms: ['evaluate', 'evaluation', 'backtest', 'validation', 'holdout', 'protocol', 'learning directive', '评估', '验证'],
    objects: ['Study', 'BacktestReport', 'Evidence', 'Finding', 'ResearchEvaluation', 'LearningDirective', 'StrategyVersion', 'ValidationProtocol', 'StrategyValidation',
      'Dataset', 'DatasetVersion', 'ValidationSplit', 'DataExposureRecord'],
    actions: ['RecordResearchEvaluation', 'RecordLearningDirective', 'SupersedeLearningDirective', 'RegisterValidationProtocol', 'AdvanceStrategyValidation',
      'ClaimHoldout', 'WithdrawHoldoutClaim', 'RecordDataExposure', 'RelateDomainRecords'],
    functions: ['InspectStudyGovernance', 'InspectDataWindow'],
    sources: ['ExperimentSource', 'ExperimentRunSource', 'ResearchArtifactSource', 'BacktestReportSource', 'EvidenceSource', 'FindingSource', 'ResearchEvaluationSource'],
    instructions: [
      { action: 'RecordResearchEvaluation', text: 'Preserve every security marking from BacktestReport; never modify the artifacts you evaluate or approve live promotions.' },
      { action: 'RecordDataExposure', text: 'Score sealed holdouts only against an authorized active holdout claim and never double-look.' },
    ],
  },
  {
    apiName: 'DataAgent',
    terms: ['data', 'dataset', 'snapshot', 'quality', 'exposure', 'preparation', '数据', '快照'],
    objects: ['DataSource', 'Dataset', 'DatasetVersion', 'DataQualityReport', 'DataUsagePolicy', 'ValidationSplit', 'DataExposureRecord', 'DataPreparationRequest'],
    actions: ['RegisterDataset', 'RegisterDatasetVersion', 'RegisterDataQualityReport', 'AdvanceDataPreparation', 'ResolveDataPreparation', 'RecordDataExposure', 'RelateDomainRecords'],
    functions: ['InspectDataWindow'],
    sources: ['DataSourceSource', 'DatasetSource', 'DatasetVersionSource', 'DataQualityReportSource', 'DataUsagePolicySource', 'ValidationSplitSource', 'DataExposureRecordSource'],
    instructions: [
      { action: 'ResolveDataPreparation', text: 'Accept data preparation only with a passing DataQualityReport; never bypass licensing or holdout rules.' },
    ],
  },
  {
    apiName: 'InfrastructureAgent',
    terms: ['infrastructure', 'cloud', 'gcp', 'colab', 'compute', 'lease', 'environment', 'quota', 'catalogue', '基础设施', '算力'],
    objects: ['CloudProvider', 'CloudAccount', 'CloudScope', 'CloudRegion', 'DeploymentEnvironment', 'InfrastructureResource',
      'ComputePool', 'ComputeInstance', 'ComputeLease', 'ResearchEnvironmentSpec', 'ResearchEnvironmentInstance',
      'StorageResource', 'ServiceDeployment', 'ComputeJob', 'ResourceHealthObservation', 'InfrastructureIncident',
      'SoftwareArtifact', 'ResourceCapability', 'ProviderAdapterBinding', 'ExecutionReceipt', 'CredentialBinding', 'ResourceQuota', 'Budget', 'UsageRecord'],
    actions: ['RelateProviderResources', 'RelateDomainRecords', 'RecordExecutionReceipt', 'RegisterSoftwareArtifact', 'RegisterBudget',
      'RegisterResearchEnvironmentSpec', 'RegisterDeploymentEnvironment', 'RegisterServiceDeployment',
      'ReserveComputeBudget', 'StartComputeAllocation', 'RecordComputeAllocated',
      'RequestComputeRelease', 'RecordComputeReleased', 'FailComputeLease', 'ReconcileComputeLease',
      'CreateResearchEnvironment', 'VerifyResearchEnvironment', 'RetireResearchEnvironment', 'RecordComputeJob',
      'OpenInfrastructureIncident', 'AdvanceInfrastructureIncident'],
    functions: [],
    sources: ['CloudProviderCatalogue', 'CloudAccountCatalogue', 'CloudScopeCatalogue', 'CloudRegionCatalogue',
      'InfrastructureResourceCatalogue', 'ComputePoolCatalogue', 'ComputeInstanceCatalogue', 'StorageResourceCatalogue',
      'ResourceQuotaCatalogue', 'CredentialBindingCatalogue', 'ProviderAdapterBindingCatalogue', 'ResourceCapabilityCatalogue',
      'ResourceHealthObservationSource'],
    instructions: [
      { action: 'RecordComputeAllocated', text: 'Record sandbox compute allocation only after a verified external ExecutionReceipt; never touch live production trading systems.' },
      { action: 'RelateProviderResources', text: 'Align discovered catalogue relations idempotently from object keys.' },
    ],
  },
  {
    apiName: 'StrategyOperationsAgent',
    terms: ['strategy', 'deployment', 'activate', 'suspend', 'resume', 'retire', 'validation', '策略', '部署'],
    objects: ['Strategy', 'StrategyProposal', 'StrategyVersion', 'ValidationProtocol', 'StrategyValidation', 'TrialDeployment',
      'PromotionDecision', 'StrategyDeployment', 'AllocationProposal', 'Portfolio', 'TradingAccount', 'TradingRuntime',
      'RiskAssessment', 'RiskApproval', 'ExecutionReceipt'],
    actions: ['RegisterStrategy', 'RegisterStrategyProposal', 'RegisterStrategyVersion', 'SubmitStrategyValidation', 'AdvanceStrategyValidation',
      'RequestDeployment', 'SubmitDeploymentForRisk', 'ActivateStrategy',
      'RecordDeploymentActivated', 'RecordDeploymentActivationFailed', 'RequestSuspendDeployment', 'RecordDeploymentSuspended',
      'RequestResume', 'RequestRetireDeployment', 'RecordDeploymentRetired', 'BlockOrCancelDeployment',
      'StartDeploymentReconciliation', 'ResolveDeploymentReconciliation', 'RecordExecutionReceipt', 'RelateDomainRecords'],
    functions: ['InspectDeploymentReadiness'],
    sources: ['StrategySource', 'StrategyVersionSource', 'TrialDeploymentSource', 'PerformanceObservationSource', 'TrialReportSource'],
    instructions: [
      { action: 'RequestDeployment', text: 'Governance-only: record deployment requests and approvals in Foundry; external Monday executors perform all real deployments and trading.' },
      { action: 'RequestResume', text: 'Resuming a suspended deployment always returns to AwaitingPortfolioRisk for fresh risk assessment and independent approval.' },
    ],
  },
  {
    apiName: 'PortfolioAgent',
    terms: ['portfolio', 'allocation', 'snapshot', 'capital', '组合', '资金配置'],
    objects: ['Portfolio', 'TradingAccount', 'Position', 'Balance', 'PortfolioSnapshot', 'CapitalAllocation', 'AllocationProposal',
      'StrategyVersion', 'StrategyValidation', 'RiskPolicy', 'RiskAssessment'],
    actions: ['RegisterPortfolio', 'RegisterTradingAccount', 'RegisterPortfolioSnapshot', 'RequestAllocationProposal', 'AdvanceAllocationProposal', 'RelateDomainRecords'],
    functions: ['InspectDeploymentReadiness'],
    sources: ['PortfolioSource', 'TradingAccountSource', 'PositionSource', 'BalanceSource', 'PortfolioSnapshotSource', 'CapitalAllocationSource'],
    instructions: [
      { action: 'AdvanceAllocationProposal', text: 'Advance to SnapshotReady only with a reconciled PortfolioSnapshot; never move capital or approve your own proposal.' },
    ],
  },
  {
    apiName: 'RiskReviewer',
    terms: ['risk', 'approval', 'assessment', 'incident', 'policy', '风控', '风险审批'],
    objects: ['RiskPolicy', 'RiskLimit', 'RiskAssessment', 'StressTestReport', 'RiskApproval', 'RiskObservation', 'RiskIncident',
      'Portfolio', 'PortfolioSnapshot', 'AllocationProposal', 'StrategyVersion', 'StrategyValidation', 'PromotionDecision', 'StrategyDeployment', 'TradingRuntime', 'ExecutionReceipt'],
    actions: ['RecordRiskAssessment', 'RecordRiskApproval', 'RecordPromotionDecision', 'ApproveAllocationProposal', 'RejectOrExpireAllocationProposal',
      'SubmitDeploymentForApproval', 'ApproveDeployment', 'OpenRiskIncident', 'AdvanceRiskIncident', 'RecordExecutionReceipt', 'RelateDomainRecords'],
    functions: ['InspectDeploymentReadiness'],
    sources: ['RiskPolicySource', 'RiskLimitSource', 'RiskObservationSource', 'StressTestReportSource'],
    instructions: [
      { action: 'ApproveDeployment', text: 'Independent four-eyes approval only; never loosen live risk limits or directly start/resume live trading.' },
    ],
  },
  {
    apiName: 'SecurityAgent',
    terms: ['security', 'incident', 'isolation', 'credential', 'audit', '安全', '安全事件'],
    objects: ['SecurityPolicy', 'SecurityObservation', 'SecurityIncident', 'CredentialBinding', 'AccessGrant', 'InfrastructureResource', 'ServiceDeployment', 'ExecutionReceipt'],
    actions: ['OpenSecurityIncident', 'AdvanceSecurityIncident', 'RecordExecutionReceipt'],
    functions: [],
    instructions: [
      { action: 'AdvanceSecurityIncident', text: 'Track security containment and require verified ExecutionReceipts before closing; never print secrets or mutate cloud IAM.' },
    ],
  },
  {
    apiName: 'TradingOperationsAgent',
    terms: ['trading', 'candidate', 'gas', 'market observations', '模拟研究', 'reconciliation', 'runtime', 'venue', 'operational review', '交易运营', '对账'],
    objects: [...tradingEvidence, 'TradingRuntime', 'ExecutionVenue', 'Instrument', 'Order', 'Fill', 'TradingPerformanceSnapshot',
      'ExecutionHealthObservation', 'ReconciliationCase', 'OperationalReview', 'Portfolio', 'TradingAccount', 'StrategyDeployment', 'ExecutionReceipt'],
    actions: ['RegisterExecutionVenue', 'RegisterTradingRuntime', 'OpenReconciliationCase', 'AdvanceReconciliationCase',
      'RecordOperationalReview', 'StartDeploymentReconciliation', 'ResolveDeploymentReconciliation', 'RecordExecutionReceipt', 'RelateDomainRecords'],
    functions: ['CompareCandidateGas'],
    sources: [...tradingEvidence.map(type => type + 'Source'), 'ExecutionVenueSource', 'InstrumentSource', 'TradingRuntimeSource', 'OrderSource', 'FillSource', 'TradingPerformanceSnapshotSource', 'ExecutionHealthObservationSource'],
    instructions: [
      { action: 'ResolveDeploymentReconciliation', text: 'Reconcile observed external runtime state using verified ExecutionReceipts only; never enter the order path.' },
    ],
  },
];
