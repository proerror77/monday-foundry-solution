// MondayV3 FunctionTypes:
// 1. Declarative `ontology_sql` analytics Functions (cross-interface & domain SQL, verified by parseOntologySql)
// 2. Polymorphic JS read-only analytics & DecisionPolicy Functions (declaring dependencies.interfaceTypes)
// 3. Pure submission-guard Functions (re-evaluated under write lock)
// 4. Atomic governance edit Functions (zero hot-path execution, zero external I/O)
import { V3_DOMAINS } from '../resources/sources.mjs';

const empty = { type: 'object', additionalProperties: false, properties: {} };
const key = { type: 'string', pattern: '^[A-Za-z0-9][A-Za-z0-9._:/-]{0,199}$' };
const sha256 = { type: 'string', pattern: '^[a-f0-9]{64}$' };
const instant = { type: 'string', format: 'date-time' };
const text = { type: 'string', minLength: 1, maxLength: 4000 };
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
      resource: objRef('Budget'),
      start: instant,
      end: instant,
    },
  },
};

const releaseReservationAllocations = {
  type: 'array',
  maxItems: 0,
  items: reservationAllocations.items,
};

const sqlRowsReturn = {
  type: 'object',
  properties: {
    columns: { type: 'array', items: { type: 'object' } },
    rows: { type: 'array', items: { type: 'object' } },
  },
};

export const SQL_FUNCTIONS = [
  {
    apiName: 'QueryObservableFeed',
    version: '1.0.0',
    description: 'Cross-type Ontology SQL feed over all Observable objects ordered by source event time',
    parameters: empty,
    returns: sqlRowsReturn,
    dependencies: { interfaceTypes: ['Observable'] },
    implementation: {
      kind: 'ontology_sql',
      sql: 'SELECT "eventAt", "knownAt", "sourceSystem" FROM "Observable" ORDER BY "eventAt" DESC',
      maxRows: 200,
    },
    typeClasses: [{ kind: 'function-kind', name: 'analytics-sql' }],
    renderHints: { category: 'observation' },
  },
  {
    apiName: 'QueryEvidenceLineage',
    version: '1.0.0',
    description: 'Cross-domain Ontology SQL provenance audit over all EvidenceBacked objects',
    parameters: empty,
    returns: sqlRowsReturn,
    dependencies: { interfaceTypes: ['EvidenceBacked'] },
    implementation: {
      kind: 'ontology_sql',
      sql: 'SELECT "evidenceDigest", "sourceSystem", "knownAt" FROM "EvidenceBacked" ORDER BY "knownAt" DESC',
      maxRows: 200,
    },
    typeClasses: [{ kind: 'function-kind', name: 'analytics-sql' }],
    renderHints: { category: 'provenance' },
  },
  {
    apiName: 'QueryUnreconciledLedgerItems',
    version: '1.0.0',
    description: 'Cross-type Ontology SQL audit finding any Position, Balance, or PortfolioSnapshot not yet reconciled',
    parameters: empty,
    returns: sqlRowsReturn,
    dependencies: { interfaceTypes: ['Reconcilable'] },
    implementation: {
      kind: 'ontology_sql',
      sql: 'SELECT "reconciliationStatus", "asOf", "nativeSource" FROM "Reconcilable" WHERE "reconciliationStatus" != \'reconciled\' ORDER BY "asOf" DESC',
      maxRows: 200,
    },
    typeClasses: [{ kind: 'function-kind', name: 'analytics-sql' }],
    renderHints: { category: 'reconciliation' },
  },
  {
    apiName: 'QueryProcessTransitions',
    version: '1.0.0',
    description: 'Cross-process Machinery SQL stream over all ProcessLog entries',
    parameters: empty,
    returns: sqlRowsReturn,
    dependencies: { interfaceTypes: ['ProcessLog'] },
    implementation: {
      kind: 'ontology_sql',
      sql: 'SELECT "processId", "property", "oldState", "newState", "actor", "action", "timestamp" FROM "ProcessLog" ORDER BY "timestamp" DESC',
      maxRows: 200,
    },
    typeClasses: [{ kind: 'function-kind', name: 'analytics-sql' }],
    renderHints: { category: 'machinery' },
  },
  {
    apiName: 'QueryActiveDeployments',
    version: '1.0.0',
    description: 'Ontology SQL view of currently active StrategyDeployments and their pinned version digests',
    parameters: empty,
    returns: sqlRowsReturn,
    dependencies: { objectTypes: ['StrategyDeployment'] },
    implementation: {
      kind: 'ontology_sql',
      sql: 'SELECT "deploymentId", "title", "environment", "state", "desiredState", "observedState", "strategyVersionRef", "configDigest" FROM "StrategyDeployment" WHERE "state" = \'Active\'',
      maxRows: 100,
    },
    typeClasses: [{ kind: 'function-kind', name: 'analytics-sql' }],
    renderHints: { category: 'trading' },
  },
  {
    apiName: 'QueryOpportunityCostAudit',
    version: '1.0.0',
    description: 'Ontology SQL audit of non-executable opportunities with gross edge, cost coverage, and rejection reasons',
    parameters: empty,
    returns: sqlRowsReturn,
    dependencies: { objectTypes: ['Opportunity'] },
    implementation: {
      kind: 'ontology_sql',
      sql: 'SELECT "opportunityId", "title", "opportunityFamily", "estimatedEdgeBps", "estimatedCostBps", "costCoverage", "executable", "detectedAt" FROM "Opportunity" WHERE "executable" = false ORDER BY "detectedAt" DESC',
      maxRows: 200,
    },
    typeClasses: [{ kind: 'function-kind', name: 'analytics-sql' }],
    renderHints: { category: 'opportunity' },
  },
];

export const ANALYTICS_AND_DECISION_FUNCTIONS = [
  {
    apiName: 'ReadV3DomainSource',
    description: 'Authoritative read-only projection source function fed through Foundry Data Connections and Pipelines',
    parameters: empty,
    returns: { type: 'object' },
  },
  {
    apiName: 'InspectDeploymentReadiness',
    description: 'Wire-compatible governance readiness summary consumed by pull-only monday-executor before host activation',
    parameters: {
      type: 'object',
      additionalProperties: false,
      required: ['deployment'],
      properties: { deployment: objRef('StrategyDeployment') },
    },
    returns: {
      type: 'object',
      required: ['deploymentId', 'state', 'desiredState', 'observedState', 'allocationApproved', 'riskPassed', 'approvalValid', 'hasExternalReceipt', 'governanceOnly'],
      properties: {
        deploymentId: { type: 'string' },
        state: { type: 'string' },
        desiredState: { type: 'string' },
        observedState: { type: 'string' },
        allocationApproved: { type: 'boolean' },
        riskPassed: { type: 'boolean' },
        approvalValid: { type: 'boolean' },
        hasExternalReceipt: { type: 'boolean' },
        governanceOnly: { type: 'boolean', enum: [true] },
      },
    },
    dependencies: { objectTypes: ['StrategyDeployment', 'AllocationProposal', 'RiskAssessment', 'RiskApproval', 'ExecutionReceipt'] },
    typeClasses: [{ kind: 'function-kind', name: 'readiness-inspection' }],
  },
  {
    apiName: 'InspectObservableFreshness',
    description: 'Polymorphic freshness & staleness check across all Observable implementations against a caller-supplied cutoff',
    parameters: {
      type: 'object',
      additionalProperties: false,
      required: ['asOf', 'maxAgeSeconds'],
      properties: {
        asOf: instant,
        maxAgeSeconds: { type: 'integer', minimum: 1, maximum: 86_400 * 30 },
      },
    },
    returns: { type: 'object' },
    dependencies: { interfaceTypes: ['Observable'] },
    typeClasses: [{ kind: 'function-kind', name: 'interface-analytics' }],
  },
  {
    apiName: 'InspectEvidenceLineage',
    description: 'Polymorphic SHA-256 digest provenance lookup across all EvidenceBacked objects',
    parameters: {
      type: 'object',
      additionalProperties: false,
      required: ['digest'],
      properties: { digest: sha256 },
    },
    returns: { type: 'object' },
    dependencies: { interfaceTypes: ['EvidenceBacked'] },
    typeClasses: [{ kind: 'function-kind', name: 'interface-analytics' }],
  },
  {
    apiName: 'InspectProcessBottlenecks',
    description: 'Cross-process Machinery health summary aggregating committed transitions and state distributions via ProcessLog',
    parameters: empty,
    returns: { type: 'object' },
    dependencies: { interfaceTypes: ['ProcessLog'] },
    typeClasses: [{ kind: 'function-kind', name: 'interface-analytics' }],
  },
  {
    apiName: 'InspectDataWindow',
    description: 'Holdout isolation and exposure overlap inspection for a Dataset date window',
    parameters: {
      type: 'object',
      additionalProperties: false,
      required: ['dataset', 'rangeFrom', 'rangeTo'],
      properties: { dataset: objRef('Dataset'), rangeFrom: instant, rangeTo: instant },
    },
    returns: { type: 'object' },
    dependencies: { objectTypes: ['Dataset', 'DatasetVersion', 'ValidationSplit', 'DataExposureRecord'] },
    typeClasses: [{ kind: 'function-kind', name: 'holdout-inspection' }],
  },
  {
    apiName: 'SimulateOpportunitySensitivity',
    description: 'Asset-agnostic counterfactual cost & slippage stress calculator for any Opportunity (read-only)',
    parameters: {
      type: 'object',
      additionalProperties: false,
      required: ['opportunity', 'costMultiplier'],
      properties: {
        opportunity: objRef('Opportunity'),
        costMultiplier: { type: 'number', exclusiveMinimum: 0, maximum: 100 },
        extraSlippageBps: { type: 'number', minimum: 0, maximum: 10_000 },
      },
    },
    returns: { type: 'object' },
    dependencies: { objectTypes: ['Opportunity', 'OpportunityLeg'] },
    typeClasses: [{ kind: 'function-kind', name: 'counterfactual-analytics' }],
  },
  {
    apiName: 'MatchTradingDecision',
    description: 'Native DecisionPolicy matchFunction classifying reviewed Scenarios into trading/allocation/research decision recall buckets',
    parameters: {
      type: 'object',
      properties: {
        policy: { type: 'string' },
        owner: { type: 'string' },
        reviewer: { type: 'string' },
        review: { type: 'object' },
      },
    },
    returns: { type: 'object' },
    dependencies: { interfaceTypes: ['DecisionRecord'] },
    typeClasses: [{ kind: 'function-kind', name: 'decision-policy-match' }],
  },
  {
    apiName: 'EvaluateTradingDecisionOutcome',
    description: 'Native DecisionPolicy evaluateOutcomeFunction comparing realized DecisionObservation metrics against expected judgment thresholds',
    parameters: {
      type: 'object',
      properties: {
        decision: { type: 'object' },
        observation: { type: 'object' },
      },
    },
    returns: { type: 'object' },
    dependencies: { interfaceTypes: ['DecisionRecord', 'DecisionOutcomeObservation'] },
    typeClasses: [{ kind: 'function-kind', name: 'decision-policy-eval' }],
  },
];

export const GUARD_FUNCTIONS = [
  {
    apiName: 'CanOpenOperationalReview',
    description: 'Validates that the polymorphic Reviewable target exists and reviewId is governance-writable',
    parameters: {
      type: 'object',
      additionalProperties: false,
      required: ['reviewId', 'target'],
      properties: { reviewId: key, target: objRef() },
    },
    returns: { type: 'boolean' },
    dependencies: { interfaceTypes: ['Reviewable'] },
    typeClasses: [{ kind: 'function-kind', name: 'submission-guard' }],
  },
  {
    apiName: 'ExposureRespectsHoldout',
    description: 'Fail-closed guard blocking unapproved or overlapping looks into frozen holdout ValidationSplits',
    parameters: {
      type: 'object',
      additionalProperties: false,
      required: ['datasetVersion', 'rangeFrom', 'rangeTo', 'purpose'],
      properties: {
        datasetVersion: objRef('DatasetVersion'),
        rangeFrom: instant,
        rangeTo: instant,
        purpose: text,
      },
    },
    returns: { type: 'boolean' },
    dependencies: { objectTypes: ['DatasetVersion', 'ValidationSplit'] },
    typeClasses: [{ kind: 'function-kind', name: 'submission-guard' }],
  },
  {
    apiName: 'PlanAddressesActiveDirectives',
    description: 'Requires every submitted ResearchPlanVersion to address all active unmarked LearningDirectives',
    parameters: {
      type: 'object',
      additionalProperties: false,
      required: ['addressedDirectiveRefs'],
      properties: {
        addressedDirectiveRefs: { type: 'array', items: key },
      },
    },
    returns: { type: 'boolean' },
    dependencies: { objectTypes: ['LearningDirective'] },
    typeClasses: [{ kind: 'function-kind', name: 'submission-guard' }],
  },
  {
    apiName: 'DeploymentApprovalIsIndependent',
    description: 'Enforces four-eyes separation: approver must differ from requester and hold a valid unexpired passing RiskAssessment & reconciled PortfolioSnapshot',
    parameters: {
      type: 'object',
      additionalProperties: false,
      required: ['deployment', 'approval'],
      properties: {
        deployment: objRef('StrategyDeployment'),
        approval: objRef('RiskApproval'),
      },
    },
    returns: { type: 'boolean' },
    dependencies: { objectTypes: ['StrategyDeployment', 'RiskApproval', 'RiskAssessment', 'PortfolioSnapshot', 'AllocationProposal'] },
    typeClasses: [{ kind: 'function-kind', name: 'submission-guard' }],
  },
  {
    apiName: 'ExecutionReceiptIsVerified',
    description: 'Validates that a host ExecutionReceipt carries an allowed external operationId prefix and valid SHA-256 payloadDigest',
    parameters: {
      type: 'object',
      additionalProperties: false,
      required: ['receiptId', 'operationId', 'payloadDigest'],
      properties: {
        receiptId: key,
        operationId: text,
        payloadDigest: sha256,
      },
    },
    returns: { type: 'boolean' },
    dependencies: { objectTypes: ['ExecutionReceipt'] },
    typeClasses: [{ kind: 'function-kind', name: 'submission-guard' }],
  },
  {
    apiName: 'ComputeLeaseFitsBudget',
    description: 'Ensures compute lease estimatedCost fits within remaining Budget headroom before reserving',
    parameters: {
      type: 'object',
      additionalProperties: false,
      required: ['lease'],
      properties: { lease: objRef('ComputeLease') },
    },
    returns: { type: 'boolean' },
    dependencies: { objectTypes: ['ComputeLease', 'Budget'] },
    typeClasses: [{ kind: 'function-kind', name: 'submission-guard' }],
  },
  {
    apiName: 'DecisionOutcomeIsVerifiable',
    description: 'Ensures DecisionObservation matches DecisionLog and DecisionLog is in pending_observation or ready_for_review state',
    parameters: {
      type: 'object',
      additionalProperties: false,
      required: ['decision', 'observation'],
      properties: {
        decision: objRef(),
        observation: objRef(),
      },
    },
    returns: { type: 'boolean' },
    dependencies: { interfaceTypes: ['DecisionRecord', 'DecisionOutcomeObservation'] },
    typeClasses: [{ kind: 'function-kind', name: 'submission-guard' }],
  },
];

export const EDIT_FUNCTIONS = [
  {
    apiName: 'RelateV3DomainRecords',
    description: 'Idempotently reconcile graph links from key properties for ingested records in one V3 Domain',
    parameters: {
      type: 'object',
      additionalProperties: false,
      required: ['domain'],
      properties: { domain: { type: 'string', enum: V3_DOMAINS } },
    },
    returns: { type: 'object' },
    edits: true,
  },
  {
    apiName: 'OpenOperationalReview',
    description: 'Polymorphically create an idempotent OperationalReview linked to any Reviewable target',
    parameters: {
      type: 'object',
      additionalProperties: false,
      required: ['reviewId', 'target', 'reason'],
      properties: {
        reviewId: key,
        target: objRef(),
        reason: text,
        recommendations: text,
      },
    },
    returns: objRef('OperationalReview'),
    edits: true,
    dependencies: { interfaceTypes: ['Reviewable'], objectTypes: ['OperationalReview'] },
  },
  {
    apiName: 'RecordDataExposure',
    description: 'Append an immutable pre-look DataExposureRecord with holdout classification',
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
    returns: objRef('DataExposureRecord'),
    edits: true,
  },
  {
    apiName: 'AdvanceStudyState',
    description: 'Transition a Study along its Machinery lifecycle',
    parameters: {
      type: 'object',
      additionalProperties: false,
      required: ['study', 'toState'],
      properties: {
        study: objRef('Study'),
        toState: { type: 'string', enum: ['Planning', 'AwaitingPlanApproval', 'Executing', 'AwaitingEvidence', 'Reviewing', 'Concluded', 'Stopped', 'Blocked'] },
      },
    },
    returns: objRef('Study'),
    edits: true,
  },
  {
    apiName: 'SubmitResearchPlan',
    description: 'Register an immutable ResearchPlanVersion addressing active LearningDirectives and move Study to AwaitingPlanApproval',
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
    returns: objRef('ResearchPlanVersion'),
    edits: true,
  },
  {
    apiName: 'HoldComputeBudgetReservation',
    description: 'Reserve compute budget natively via Foundry Action.reservation (state: held) and advance ComputeLease to BudgetReserved',
    parameters: {
      type: 'object',
      additionalProperties: false,
      required: ['lease', 'allocations'],
      properties: {
        lease: objRef('ComputeLease'),
        allocations: reservationAllocations,
      },
    },
    returns: objRef('ComputeLease'),
    edits: true,
  },
  {
    apiName: 'CommitComputeBudgetReservation',
    description: 'Commit reserved compute capacity (state: committed) and advance ComputeLease to Allocated',
    parameters: {
      type: 'object',
      additionalProperties: false,
      required: ['lease', 'allocations'],
      properties: {
        lease: objRef('ComputeLease'),
        allocations: reservationAllocations,
      },
    },
    returns: objRef('ComputeLease'),
    edits: true,
  },
  {
    apiName: 'UpdateOpportunityCostAssumption',
    description: 'Atomically update costBreakdown, estimatedCostBps, and costCoverage on an Opportunity for Scenario counterfactual analysis',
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
    returns: objRef('Opportunity'),
    edits: true,
    dependencies: { objectTypes: ['Opportunity'] },
  },
  {
    apiName: 'ReleaseComputeBudgetReservation',
    description: 'Release compute reservation (state: released, empty allocations) and advance ComputeLease to Released',
    parameters: {
      type: 'object',
      additionalProperties: false,
      required: ['lease', 'allocations'],
      properties: {
        lease: objRef('ComputeLease'),
        allocations: releaseReservationAllocations,
      },
    },
    returns: objRef('ComputeLease'),
    edits: true,
  },
  {
    apiName: 'AdvanceComputeLeaseState',
    description: 'Transition ComputeLease across non-reservation lifecycle steps (Authorized, Allocating, Releasing, Failed, Reconciled)',
    parameters: {
      type: 'object',
      additionalProperties: false,
      required: ['lease', 'toState'],
      properties: {
        lease: objRef('ComputeLease'),
        toState: { type: 'string', enum: ['Authorized', 'Allocating', 'Releasing', 'Failed', 'Reconciled'] },
      },
    },
    returns: objRef('ComputeLease'),
    edits: true,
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
    returns: objRef('StrategyValidation'),
    edits: true,
  },
  {
    apiName: 'AdvanceAllocationProposal',
    description: 'Transition AllocationProposal across SnapshotReady/Assessing/ReviewRequired/Approved/Rejected/Expired/Blocked',
    parameters: {
      type: 'object',
      additionalProperties: false,
      required: ['proposal', 'toState'],
      properties: {
        proposal: objRef('AllocationProposal'),
        toState: { type: 'string', enum: ['Requested', 'SnapshotReady', 'Assessing', 'ReviewRequired', 'Approved', 'Rejected', 'Expired', 'Blocked'] },
      },
    },
    returns: objRef('AllocationProposal'),
    edits: true,
  },
  {
    apiName: 'RecordExecutionReceipt',
    description: 'Record a verified external execution receipt from pull-only monday-executor (Contract 3 wire-compatible)',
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
    returns: objRef('ExecutionReceipt'),
    edits: true,
  },
  {
    apiName: 'ApproveDeployment',
    description: 'Four-eyes approval advancing StrategyDeployment from AwaitingApproval to Authorized',
    parameters: {
      type: 'object',
      additionalProperties: false,
      required: ['deployment', 'approval'],
      properties: {
        deployment: objRef('StrategyDeployment'),
        approval: objRef('RiskApproval'),
      },
    },
    returns: objRef('StrategyDeployment'),
    edits: true,
  },
  {
    apiName: 'TransitionStrategyDeployment',
    description: 'Governed multi-target desired/observed state transition for StrategyDeployment',
    parameters: {
      type: 'object',
      additionalProperties: false,
      required: ['deployment', 'toState'],
      properties: {
        deployment: objRef('StrategyDeployment'),
        toState: {
          type: 'string',
          enum: [
            'AwaitingPortfolioRisk', 'AwaitingApproval', 'Activating', 'Active', 'ActivationFailed',
            'SuspensionRequested', 'Suspended', 'RetirementRequested', 'Retired',
            'Reconciling', 'Unknown', 'Blocked', 'CancelRequested',
          ],
        },
        receipt: objRef('ExecutionReceipt'),
        externalDeploymentId: text,
      },
    },
    returns: objRef('StrategyDeployment'),
    edits: true,
  },
  ...[
    ['SubmitDeploymentForRisk', 'Submit StrategyDeployment to portfolio risk review', {}],
    ['SubmitDeploymentForApproval', 'Submit StrategyDeployment for four-eyes approval', {}],
    ['ActivateStrategy', 'Record desired activation intent (Activating)', {}],
    ['RecordDeploymentActivated', 'Confirm Active observed state from verified host receipt (monday-executor wire contract)', { receipt: objRef('ExecutionReceipt'), externalDeploymentId: text }],
    ['RecordDeploymentActivationFailed', 'Confirm ActivationFailed observed state from verified host receipt', { receipt: objRef('ExecutionReceipt') }],
    ['RequestSuspendDeployment', 'Record desired suspension intent (SuspensionRequested)', {}],
    ['RecordDeploymentSuspended', 'Confirm Suspended observed state from verified host receipt', { receipt: objRef('ExecutionReceipt') }],
    ['RequestResume', 'Route Suspended deployment back to AwaitingPortfolioRisk', {}],
    ['RequestRetireDeployment', 'Record desired retirement intent (RetirementRequested)', {}],
    ['RecordDeploymentRetired', 'Confirm Retired observed state from verified host receipt', { receipt: objRef('ExecutionReceipt') }],
    ['StartDeploymentReconciliation', 'Start out-of-band deployment reconciliation', {}],
  ].map(([apiName, description, extra]) => ({
    apiName,
    description,
    parameters: {
      type: 'object',
      additionalProperties: false,
      required: ['deployment', ...Object.keys(extra)],
      properties: { deployment: objRef('StrategyDeployment'), ...extra },
    },
    returns: objRef('StrategyDeployment'),
    edits: true,
  })),
  {
    apiName: 'AdvanceRiskIncident',
    description: 'Advance a RiskIncident across Detected -> Contained -> Investigating -> MitigationRequested -> Mitigated -> Verified -> Closed',
    parameters: {
      type: 'object',
      additionalProperties: false,
      required: ['incident', 'toState'],
      properties: {
        incident: objRef('RiskIncident'),
        toState: { type: 'string', enum: ['Contained', 'Investigating', 'MitigationRequested', 'Mitigated', 'Verified', 'Closed'] },
      },
    },
    returns: objRef('RiskIncident'),
    edits: true,
  },
  {
    apiName: 'AdvanceReconciliationCase',
    description: 'Advance a ReconciliationCase across Opened -> Investigating -> Resolved -> Confirmed',
    parameters: {
      type: 'object',
      additionalProperties: false,
      required: ['reconciliationCase', 'toState'],
      properties: {
        reconciliationCase: objRef('ReconciliationCase'),
        toState: { type: 'string', enum: ['Investigating', 'Resolved', 'Confirmed'] },
      },
    },
    returns: objRef('ReconciliationCase'),
    edits: true,
  },
  {
    apiName: 'ConfirmTradingDecisionOutcome',
    description: 'Close a DecisionRecord loop by binding a verified DecisionObservation and distilled lesson (implements DecisionRecord.confirmOutcome)',
    parameters: {
      type: 'object',
      additionalProperties: false,
      required: ['decision', 'revision', 'observation', 'assessment', 'lesson', 'appliesWhen'],
      properties: {
        decision: objRef(),
        revision: { type: 'integer', minimum: 1 },
        observation: objRef(),
        assessment: { type: 'string', enum: ['supported', 'refuted', 'insufficient'] },
        lesson: { type: 'string' },
        appliesWhen: { type: 'string' },
      },
    },
    returns: objRef('DecisionLog'),
    edits: true,
    dependencies: { interfaceTypes: ['DecisionRecord', 'DecisionOutcomeObservation'], objectTypes: ['DecisionLog', 'DecisionObservation'] },
  },
];

export const V3_FUNCTIONS = [
  ...SQL_FUNCTIONS,
  ...ANALYTICS_AND_DECISION_FUNCTIONS,
  ...GUARD_FUNCTIONS,
  ...EDIT_FUNCTIONS,
];
