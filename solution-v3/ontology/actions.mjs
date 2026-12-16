// MondayV3 ActionTypes:
// - Platform Scenario review & atomic merge actions (`scenarioReviewDefinitions`)
// - Declarative `applyScenario` merge actions (Allocation & RiskPolicy counterfactual trials)
// - Declarative `createObject` / `editStruct` rules (zero JS handler boilerplate!)
// - Polymorphic Interface actions (`OpenOperationalReview` on `Reviewable`, `ConfirmTradingDecisionOutcome` on `DecisionRecord`)
// - Native `reservation` actions (`Hold`/`Commit`/`Release` ComputeBudgetReservation)
// - Wire-compatible `monday-executor` deployment actions
// §7.3 invariant: ZERO external dispatch effects (`effects === undefined`), ZERO Order/Fill/Position/Balance/RiskLimit mutations.
import { scenarioReviewDefinitions } from '@mdn-foundry/engine/packages/ontology/scenario-definition.js';
import { V3_DOMAINS } from '../resources/sources.mjs';
import { OPEN_REVIEW_INTERFACE_PARAMS } from './interfaces.mjs';

const key = { type: 'string', pattern: '^[A-Za-z0-9][A-Za-z0-9._:/-]{0,199}$' };
const sha256 = { type: 'string', pattern: '^[a-f0-9]{64}$' };
const instant = { type: 'string', format: 'date-time' };
const text = { type: 'string', minLength: 1, maxLength: 4000 };
const uuid = { type: 'string', format: 'uuid' };
const p = (parameter, path) => (path ? { parameter, path } : { parameter });
const lit = (literal) => ({ literal });
const objRef = (type) => ({
  type: 'object',
  required: ['type', 'id'],
  additionalProperties: false,
  properties: {
    type: type ? { type: 'string', enum: Array.isArray(type) ? type : [type] } : { type: 'string', minLength: 1, maxLength: 80 },
    id: { type: 'string', minLength: 1, maxLength: 200 },
  },
});

const reservationAllocations = {
  type: 'array',
  minItems: 1,
  maxItems: 20,
  items: {
    type: 'object',
    additionalProperties: false,
    required: ['allocation', 'resource', 'start', 'end'],
    properties: {
      allocation: { type: 'string', minLength: 1, maxLength: 200 },
      resource: { type: 'string', minLength: 1, maxLength: 200 },
      start: instant,
      end: instant,
    },
  },
};

const deploymentTransitionAction = (apiName, description, toStates, extraProps = {}, extraObjParams = {}) => {
  const allowed = Array.isArray(toStates) ? toStates : [toStates];
  const singleTarget = allowed.length === 1;
  return {
    apiName,
    description,
    parameters: {
      type: 'object',
      additionalProperties: false,
      required: ['deployment', ...(singleTarget ? [] : ['toState']), ...(extraProps.receipt ? ['receipt'] : []), ...(extraProps.externalDeploymentId ? ['externalDeploymentId'] : [])],
      properties: {
        deployment: objRef('StrategyDeployment'),
        ...(singleTarget ? {} : { toState: { type: 'string', enum: allowed } }),
        ...extraProps,
      },
    },
    objectParameters: { deployment: 'StrategyDeployment', ...extraObjParams },
    submissionCriteria: [],
    function: singleTarget ? apiName : 'TransitionStrategyDeployment',
    typeClasses: [{ kind: 'domain', name: 'strategy' }],
  };
};

export const V3_ACTIONS = [
  // 1. Platform Scenario review & atomic merge actions (5)
  ...scenarioReviewDefinitions,

  // 2. Domain `applyScenario` declarative merge actions (Counterfactual Allocation & Risk Policy Trials!)
  {
    apiName: 'ApplyAllocationScenario',
    description: 'Atomically merge an approved counterfactual CapitalAllocation / AllocationProposal Scenario into live governance state',
    parameters: {
      type: 'object',
      additionalProperties: false,
      required: ['scenario', 'expectedRevision'],
      properties: { scenario: uuid, expectedRevision: { type: 'integer', minimum: 1 } },
    },
    objectParameters: {},
    submissionCriteria: [],
    rules: [{
      op: 'applyScenario',
      scenario: p('scenario'),
      expectedRevision: p('expectedRevision'),
      objectTypes: ['AllocationProposal', 'CapitalAllocation', 'RiskAssessment'],
      linkTypes: ['AllocationProposalPortfolio', 'AllocationProposalPortfolioSnapshot', 'CapitalAllocationPortfolio'],
    }],
    result: { type: 'OntologyScenario', id: p('scenario') },
    typeClasses: [{ kind: 'action-kind', name: 'scenario-merge' }],
    renderHints: { category: 'scenario', confirmRequired: true },
  },
  {
    apiName: 'ApplyRiskPolicyScenario',
    description: 'Atomically merge an approved counterfactual RiskPolicy / ValidationProtocol Scenario (mirror governance only; never mutates live Rust hard limits)',
    parameters: {
      type: 'object',
      additionalProperties: false,
      required: ['scenario', 'expectedRevision'],
      properties: { scenario: uuid, expectedRevision: { type: 'integer', minimum: 1 } },
    },
    objectParameters: {},
    submissionCriteria: [],
    rules: [{
      op: 'applyScenario',
      scenario: p('scenario'),
      expectedRevision: p('expectedRevision'),
      objectTypes: ['RiskPolicy', 'ValidationProtocol'],
      linkTypes: [],
    }],
    result: { type: 'OntologyScenario', id: p('scenario') },
    typeClasses: [{ kind: 'action-kind', name: 'scenario-merge' }],
    renderHints: { category: 'scenario', confirmRequired: true },
  },

  // 3. Declarative rule-backed Actions (Zero JS handler boilerplate!)
  {
    apiName: 'CreateStudy',
    description: 'Declaratively create a new research Study in Proposed state',
    parameters: {
      type: 'object',
      additionalProperties: false,
      required: ['studyId', 'title', 'owner', 'problem', 'targetMetric', 'targetThreshold'],
      properties: {
        studyId: key,
        title: text,
        owner: text,
        problem: text,
        targetMetric: text,
        targetThreshold: { type: 'number' },
      },
    },
    objectParameters: {},
    submissionCriteria: [],
    rules: [{
      op: 'createObject',
      object: { type: 'Study', id: p('studyId') },
      properties: {
        studyId: p('studyId'),
        title: p('title'),
        owner: p('owner'),
        problem: p('problem'),
        targetMetric: p('targetMetric'),
        targetThreshold: p('targetThreshold'),
        state: lit('Proposed'),
      },
    }],
    result: { type: 'Study', id: p('studyId') },
    typeClasses: [{ kind: 'action-kind', name: 'declarative-create' }],
  },
  {
    apiName: 'CreateLearningDirective',
    description: 'Declaratively record a durable LearningDirective with native classificationProperty',
    parameters: {
      type: 'object',
      additionalProperties: false,
      required: ['directiveId', 'title', 'scope', 'summary', 'falsifiedClaim', 'recordedAt', 'recordedBy', 'dataClassification', 'markings'],
      properties: {
        directiveId: key,
        title: text,
        scope: text,
        summary: text,
        falsifiedClaim: text,
        recordedAt: instant,
        recordedBy: text,
        dataClassification: {
          type: 'object',
          additionalProperties: false,
          required: ['sensitivity', 'compartments'],
          properties: {
            sensitivity: { type: 'string', enum: ['PUBLIC', 'INTERNAL', 'CONFIDENTIAL', 'RESTRICTED'] },
            compartments: { type: 'array', items: { type: 'string', enum: ['FOLD_VALIDATION', 'SEALED_HOLDOUT'] }, uniqueItems: true },
          },
        },
        markings: { type: 'array', items: { type: 'string', enum: ['FOLD_VALIDATION', 'SEALED_HOLDOUT'] }, uniqueItems: true },
      },
    },
    objectParameters: {},
    submissionCriteria: [],
    rules: [{
      op: 'createObject',
      object: { type: 'LearningDirective', id: p('directiveId') },
      properties: {
        directiveId: p('directiveId'),
        title: p('title'),
        status: lit('active'),
        scope: p('scope'),
        summary: p('summary'),
        falsifiedClaim: p('falsifiedClaim'),
        recordedAt: p('recordedAt'),
        recordedBy: p('recordedBy'),
        dataClassification: p('dataClassification'),
        markings: p('markings'),
      },
    }],
    result: { type: 'LearningDirective', id: p('directiveId') },
    typeClasses: [{ kind: 'action-kind', name: 'declarative-create' }],
  },
  {
    apiName: 'UpdateOpportunityCostAssumption',
    description: 'Declaratively update structured ExecutionCostBreakdown on an Opportunity inside a Scenario for counterfactual analysis',
    parameters: {
      type: 'object',
      additionalProperties: false,
      required: ['opportunity', 'expectedRevision', 'venueFeeBps', 'networkFeeBps', 'slippageBps', 'totalCostBps', 'coverage'],
      properties: {
        opportunity: objRef('Opportunity'),
        expectedRevision: { type: 'integer', minimum: 1 },
        venueFeeBps: { type: 'number', minimum: 0 },
        networkFeeBps: { type: 'number', minimum: 0 },
        slippageBps: { type: 'number', minimum: 0 },
        totalCostBps: { type: 'number' },
        coverage: { type: 'string', enum: ['complete', 'partial', 'unknown'] },
      },
    },
    objectParameters: { opportunity: 'Opportunity' },
    submissionCriteria: [],
    rules: [{
      op: 'editStruct',
      object: p('opportunity'),
      expectedRevision: p('expectedRevision'),
      property: 'costBreakdown',
      fields: {
        venueFeeBps: p('venueFeeBps'),
        networkFeeBps: p('networkFeeBps'),
        slippageBps: p('slippageBps'),
        totalCostBps: p('totalCostBps'),
        coverage: p('coverage'),
      },
    }],
    result: { type: 'Opportunity', id: p('opportunity', ['id']) },
    typeClasses: [{ kind: 'action-kind', name: 'declarative-edit-struct' }],
  },

  // 4. Polymorphic Interface Actions
  {
    apiName: 'OpenOperationalReview',
    description: 'Polymorphically open an OperationalReview linked to any Reviewable object (DataQualityReport, Opportunity, SearchSession, StrategyDeployment, ReconciliationCase, RiskIncident)',
    parameters: OPEN_REVIEW_INTERFACE_PARAMS,
    objectParameters: { target: 'Reviewable' },
    submissionCriteria: [{
      function: 'CanOpenOperationalReview',
      arguments: { reviewId: p('reviewId'), target: p('target') },
      message: 'Target must exist as a Reviewable object and reviewId must be governance-writable',
    }],
    function: 'OpenOperationalReview',
    typeClasses: [{ kind: 'action-kind', name: 'polymorphic-interface-action' }],
    renderHints: { category: 'governance', prominent: true },
  },
  {
    apiName: 'ConfirmTradingDecisionOutcome',
    description: 'Polymorphically confirm a DecisionRecord outcome against an independent DecisionOutcomeObservation',
    parameters: {
      type: 'object',
      additionalProperties: false,
      required: ['decision', 'revision', 'observation', 'assessment', 'lesson', 'appliesWhen'],
      properties: {
        decision: { type: 'object', required: ['type', 'id'], additionalProperties: false, properties: { type: { type: 'string' }, id: { type: 'string' } } },
        revision: { type: 'integer', minimum: 1 },
        observation: { type: 'object', required: ['type', 'id'], additionalProperties: false, properties: { type: { type: 'string' }, id: { type: 'string' } } },
        assessment: { type: 'string', enum: ['supported', 'refuted', 'insufficient'] },
        lesson: { type: 'string' },
        appliesWhen: { type: 'string' },
      },
    },
    objectParameters: { decision: 'DecisionRecord', observation: 'DecisionOutcomeObservation' },
    submissionCriteria: [{
      function: 'DecisionOutcomeIsVerifiable',
      arguments: { decision: p('decision'), observation: p('observation') },
      message: 'Decision must be open for review and linked observation must match decisionId',
    }],
    function: 'ConfirmTradingDecisionOutcome',
    typeClasses: [{ kind: 'action-kind', name: 'decision-loop-action' }],
  },

  // 5. Native Foundry Resource Reservation Actions (ComputeBudget)
  {
    apiName: 'HoldComputeBudgetReservation',
    description: 'Hold an exclusive compute budget reservation via Foundry native Action.reservation and advance ComputeLease to BudgetReserved',
    parameters: {
      type: 'object',
      additionalProperties: false,
      required: ['lease', 'allocations'],
      properties: {
        lease: objRef('ComputeLease'),
        allocations: reservationAllocations,
      },
    },
    objectParameters: { lease: 'ComputeLease' },
    submissionCriteria: [{
      function: 'ComputeLeaseFitsBudget',
      arguments: { lease: p('lease') },
      message: 'ComputeLease estimatedCost exceeds remaining Budget capacity',
    }],
    reservation: { holderParameter: 'lease', allocationsParameter: 'allocations', state: 'held' },
    function: 'HoldComputeBudgetReservation',
    typeClasses: [{ kind: 'action-kind', name: 'native-reservation' }],
  },
  {
    apiName: 'CommitComputeBudgetReservation',
    description: 'Commit a held compute budget reservation via Foundry native Action.reservation and advance ComputeLease to Allocated',
    parameters: {
      type: 'object',
      additionalProperties: false,
      required: ['lease', 'allocations'],
      properties: {
        lease: objRef('ComputeLease'),
        allocations: reservationAllocations,
      },
    },
    objectParameters: { lease: 'ComputeLease' },
    submissionCriteria: [],
    reservation: { holderParameter: 'lease', allocationsParameter: 'allocations', state: 'committed' },
    function: 'CommitComputeBudgetReservation',
    typeClasses: [{ kind: 'action-kind', name: 'native-reservation' }],
  },
  {
    apiName: 'ReleaseComputeBudgetReservation',
    description: 'Release a compute budget reservation via Foundry native Action.reservation and advance ComputeLease to Released',
    parameters: {
      type: 'object',
      additionalProperties: false,
      required: ['lease', 'allocations'],
      properties: {
        lease: objRef('ComputeLease'),
        allocations: reservationAllocations,
      },
    },
    objectParameters: { lease: 'ComputeLease' },
    submissionCriteria: [],
    reservation: { holderParameter: 'lease', allocationsParameter: 'allocations', state: 'released' },
    function: 'ReleaseComputeBudgetReservation',
    typeClasses: [{ kind: 'action-kind', name: 'native-reservation' }],
  },

  // 6. Domain reconciliation & governance lifecycle Actions
  {
    apiName: 'RelateV3DomainRecords',
    description: 'Idempotently reconcile graph links from ingested source keys for one V3 domain',
    parameters: {
      type: 'object',
      additionalProperties: false,
      required: ['domain'],
      properties: { domain: { type: 'string', enum: V3_DOMAINS } },
    },
    objectParameters: {},
    submissionCriteria: [],
    function: 'RelateV3DomainRecords',
  },
  {
    apiName: 'RecordDataExposure',
    description: 'Append an immutable pre-look DataExposureRecord guarded by ExposureRespectsHoldout',
    parameters: {
      type: 'object',
      additionalProperties: false,
      required: ['exposureId', 'study', 'datasetVersion', 'rangeFrom', 'rangeTo', 'purpose'],
      properties: {
        exposureId: key,
        study: objRef('Study'),
        datasetVersion: objRef('DatasetVersion'),
        split: objRef('ValidationSplit'),
        rangeFrom: instant,
        rangeTo: instant,
        purpose: text,
        exposedAt: instant,
      },
    },
    objectParameters: { study: 'Study', datasetVersion: 'DatasetVersion' },
    submissionCriteria: [{
      function: 'ExposureRespectsHoldout',
      arguments: {
        datasetVersion: p('datasetVersion'),
        rangeFrom: p('rangeFrom'),
        rangeTo: p('rangeTo'),
        purpose: p('purpose'),
      },
      message: 'Unapproved exposure into a frozen holdout ValidationSplit is forbidden',
    }],
    function: 'RecordDataExposure',
  },
  {
    apiName: 'SubmitResearchPlan',
    description: 'Submit an immutable ResearchPlanVersion guarded by PlanAddressesActiveDirectives',
    parameters: {
      type: 'object',
      additionalProperties: false,
      required: ['planVersionId', 'study', 'version', 'codeDigest', 'addressedDirectiveRefs', 'complianceRationale'],
      properties: {
        planVersionId: key,
        study: objRef('Study'),
        version: text,
        codeDigest: sha256,
        addressedDirectiveRefs: { type: 'array', items: key },
        complianceRationale: text,
      },
    },
    objectParameters: { study: 'Study' },
    submissionCriteria: [{
      function: 'PlanAddressesActiveDirectives',
      arguments: { addressedDirectiveRefs: p('addressedDirectiveRefs') },
      message: 'ResearchPlanVersion must address every active unmarked LearningDirective',
    }],
    function: 'SubmitResearchPlan',
  },
  {
    apiName: 'AdvanceStudyState',
    description: 'Transition a Study along its governed Machinery lifecycle',
    parameters: {
      type: 'object',
      additionalProperties: false,
      required: ['study', 'toState'],
      properties: {
        study: objRef('Study'),
        toState: { type: 'string', enum: ['Planning', 'AwaitingPlanApproval', 'Executing', 'AwaitingEvidence', 'Reviewing', 'Concluded', 'Stopped', 'Blocked'] },
      },
    },
    objectParameters: { study: 'Study' },
    submissionCriteria: [],
    function: 'AdvanceStudyState',
  },
  {
    apiName: 'AdvanceComputeLeaseState',
    description: 'Transition ComputeLease across Authorized / Allocating / Releasing / Failed / Reconciled',
    parameters: {
      type: 'object',
      additionalProperties: false,
      required: ['lease', 'toState'],
      properties: {
        lease: objRef('ComputeLease'),
        toState: { type: 'string', enum: ['Authorized', 'Allocating', 'Releasing', 'Failed', 'Reconciled'] },
      },
    },
    objectParameters: { lease: 'ComputeLease' },
    submissionCriteria: [],
    function: 'AdvanceComputeLeaseState',
  },
  {
    apiName: 'AdvanceStrategyValidation',
    description: 'Transition StrategyValidation across Paper/Shadow/Eligibility lifecycle states',
    parameters: {
      type: 'object',
      additionalProperties: false,
      required: ['validation', 'toState'],
      properties: {
        validation: objRef('StrategyValidation'),
        toState: {
          type: 'string',
          enum: [
            'ReviewingEvidence', 'Validating', 'PaperRequested', 'PaperRunning', 'PaperEvaluated',
            'ShadowRequested', 'ShadowRunning', 'EligibleForPortfolioReview', 'NeedsEvidence', 'Rejected', 'Blocked', 'Canceled',
          ],
        },
        conclusion: { type: 'string', enum: ['pending', 'eligible', 'needs_evidence', 'rejected'] },
      },
    },
    objectParameters: { validation: 'StrategyValidation' },
    submissionCriteria: [],
    function: 'AdvanceStrategyValidation',
  },
  {
    apiName: 'AdvanceAllocationProposal',
    description: 'Transition AllocationProposal across its Machinery lifecycle',
    parameters: {
      type: 'object',
      additionalProperties: false,
      required: ['proposal', 'toState'],
      properties: {
        proposal: objRef('AllocationProposal'),
        toState: { type: 'string', enum: ['Requested', 'SnapshotReady', 'Assessing', 'ReviewRequired', 'Approved', 'Rejected', 'Expired', 'Blocked'] },
      },
    },
    objectParameters: { proposal: 'AllocationProposal' },
    submissionCriteria: [],
    function: 'AdvanceAllocationProposal',
  },
  {
    apiName: 'RecordExecutionReceipt',
    description: 'Record a verified external ExecutionReceipt from pull-only monday-executor (Contract 3)',
    parameters: {
      type: 'object',
      additionalProperties: false,
      required: ['receiptId', 'title', 'operationId', 'externalId', 'providerRef', 'status', 'sequence', 'observedAt', 'payloadDigest', 'verifiedSource'],
      properties: {
        receiptId: key,
        title: text,
        operationId: text,
        externalId: text,
        providerRef: text,
        status: text,
        sequence: { type: 'integer', minimum: 0 },
        observedAt: instant,
        payloadDigest: sha256,
        verifiedSource: text,
      },
    },
    objectParameters: {},
    submissionCriteria: [{
      function: 'ExecutionReceiptIsVerified',
      arguments: { receiptId: p('receiptId'), operationId: p('operationId'), payloadDigest: p('payloadDigest') },
      message: 'ExecutionReceipt failed external source / digest verification',
    }],
    function: 'RecordExecutionReceipt',
  },
  {
    apiName: 'ApproveDeployment',
    description: 'Independent four-eyes approval advancing StrategyDeployment to Authorized',
    parameters: {
      type: 'object',
      additionalProperties: false,
      required: ['deployment', 'approval'],
      properties: {
        deployment: objRef('StrategyDeployment'),
        approval: objRef('RiskApproval'),
      },
    },
    objectParameters: { deployment: 'StrategyDeployment', approval: 'RiskApproval' },
    submissionCriteria: [{
      function: 'DeploymentApprovalIsIndependent',
      arguments: { deployment: p('deployment'), approval: p('approval') },
      message: 'Four-eyes approval requires independent approver, passing RiskAssessment, approved AllocationProposal, and reconciled PortfolioSnapshot',
    }],
    function: 'ApproveDeployment',
  },

  // Wire-compatible StrategyDeployment lifecycle actions consumed by monday-executor
  deploymentTransitionAction('SubmitDeploymentForRisk', 'Submit StrategyDeployment to portfolio risk review', 'AwaitingPortfolioRisk'),
  deploymentTransitionAction('SubmitDeploymentForApproval', 'Submit StrategyDeployment for four-eyes approval', 'AwaitingApproval'),
  deploymentTransitionAction('ActivateStrategy', 'Record desired activation intent (Activating); pull-only monday-executor applies host state', 'Activating'),
  deploymentTransitionAction(
    'RecordDeploymentActivated',
    'Confirm Active observed state from verified host receipt (called by monday-executor)',
    'Active',
    { receipt: objRef('ExecutionReceipt'), externalDeploymentId: text },
    { receipt: 'ExecutionReceipt' },
  ),
  deploymentTransitionAction(
    'RecordDeploymentActivationFailed',
    'Confirm ActivationFailed observed state from verified host receipt (called by monday-executor)',
    'ActivationFailed',
    { receipt: objRef('ExecutionReceipt') },
    { receipt: 'ExecutionReceipt' },
  ),
  deploymentTransitionAction('RequestSuspendDeployment', 'Record desired suspension intent (SuspensionRequested)', 'SuspensionRequested'),
  deploymentTransitionAction(
    'RecordDeploymentSuspended',
    'Confirm Suspended observed state from verified host receipt (called by monday-executor)',
    'Suspended',
    { receipt: objRef('ExecutionReceipt') },
    { receipt: 'ExecutionReceipt' },
  ),
  deploymentTransitionAction('RequestResume', 'Structurally route Suspended deployment back through AwaitingPortfolioRisk for fresh four-eyes approval', 'AwaitingPortfolioRisk'),
  deploymentTransitionAction('RequestRetireDeployment', 'Record desired retirement intent (RetirementRequested)', 'RetirementRequested'),
  deploymentTransitionAction(
    'RecordDeploymentRetired',
    'Confirm Retired observed state from verified host receipt (called by monday-executor)',
    'Retired',
    { receipt: objRef('ExecutionReceipt') },
    { receipt: 'ExecutionReceipt' },
  ),
  deploymentTransitionAction('StartDeploymentReconciliation', 'Start out-of-band deployment reconciliation', 'Reconciling'),
  deploymentTransitionAction('ResolveDeploymentReconciliation', 'Resolve deployment reconciliation to observed state', ['Active', 'Suspended', 'Retired', 'Unknown']),
  deploymentTransitionAction('BlockOrCancelDeployment', 'Block or cancel a pre-activation StrategyDeployment', ['Blocked', 'CancelRequested', 'Retired']),

  {
    apiName: 'AdvanceRiskIncident',
    description: 'Advance RiskIncident through containment, mitigation, verification, and closure',
    parameters: {
      type: 'object',
      additionalProperties: false,
      required: ['incident', 'toState'],
      properties: {
        incident: objRef('RiskIncident'),
        toState: { type: 'string', enum: ['Contained', 'Investigating', 'MitigationRequested', 'Mitigated', 'Verified', 'Closed'] },
      },
    },
    objectParameters: { incident: 'RiskIncident' },
    submissionCriteria: [],
    function: 'AdvanceRiskIncident',
  },
  {
    apiName: 'AdvanceReconciliationCase',
    description: 'Advance ReconciliationCase through investigation, resolution, and confirmation',
    parameters: {
      type: 'object',
      additionalProperties: false,
      required: ['reconciliationCase', 'toState'],
      properties: {
        reconciliationCase: objRef('ReconciliationCase'),
        toState: { type: 'string', enum: ['Investigating', 'Resolved', 'Confirmed'] },
      },
    },
    objectParameters: { reconciliationCase: 'ReconciliationCase' },
    submissionCriteria: [],
    function: 'AdvanceReconciliationCase',
  },
];
