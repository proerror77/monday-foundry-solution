// Research: what is studied and why, which experiments and evidence exist, and what was concluded.
import { domain, entity, field, history, instant, lifecycle, list, number, oneOf, ref, refs, sha256, text } from '../define.mjs';

/** Who may see an outcome: shared with later model selection, or of a scored holdout. A result derived from it keeps them. */
const markings = field('Markings a reader must hold', list(oneOf('FOLD_VALIDATION', 'SEALED_HOLDOUT')), true);

/** One objective of a Study: a metric, its direction and threshold, the window and basis it is measured on. Kept with the Study. */
const objective = {
  type: 'object', additionalProperties: false, required: ['metric', 'direction', 'basis', 'hard'],
  properties: {
    metric: text, direction: { type: 'string', enum: ['maximize', 'minimize', 'at_least', 'at_most'] }, threshold: number,
    window: text, basis: { type: 'string', enum: ['net_of_costs', 'gross'] }, hard: { type: 'boolean' }, version: text,
  },
};

export const research = domain('Research', '研究', 'What is studied and why, which experiments and evidence exist, and what was concluded', [
  entity('Study', 'Study', 'A research question with its objectives after costs, constraints, budget, time range and stop criteria', {
    id: 'studyId',
    problem: field('Market and question, and where an answer would apply', text, true),
    objectives: field('Objectives; a value not yet given is to be confirmed, and no Agent changes a constraint', { type: 'array', items: objective }),
    measurement: field('Units, windows, net or gross, market and account, test set, benchmark and confidence'),
    constraints: field('Constraints: drawdown, turnover, inventory risk'), complianceLimits: field('Risk and compliance limits'),
    owner: field('Owner', text, true), budgetRef: ref('Budget', 'studies', 'Budget'),
    periodFrom: field('From', instant), periodTo: field('Until', instant),
    stopCriteria: field('When it stops: resources spent, evidence lacking, hypothesis refuted, strategy failed, policy forbids'),
    datasetVersionRefs: refs('DatasetVersion', 'studies', 'Snapshots it uses', 'StudyUsesDataset'),
    originReviewRef: ref('OperationalReview', 'studies', 'The review that started it'),
    state: lifecycle('Where the research stands', ['Proposed', 'Planning', 'AwaitingPlanApproval', 'Executing', 'AwaitingEvidence', 'Reviewing', 'Concluded', 'Stopped', 'Blocked']),
  }),
  entity('ResearchPlanVersion', 'Research Plan Version', 'An immutable version of a plan: methods, data and resources, dependencies, budget, validation, and its approval', {
    id: 'planVersionId',
    studyRef: ref('Study', 'planVersions', 'Study'), version: field('Version', text, true), proposedBy: field('Proposed by', text, true),
    methods: field('Candidate methods'), dependencies: field('How its steps depend on each other'),
    datasetVersionRefs: refs('DatasetVersion', 'plans', 'Snapshots it fixes'),
    environmentSpecRef: ref('ResearchEnvironmentSpec', 'plans', 'Environment it fixes'), codeDigest: field('Digest of the code it fixes', sha256),
    capabilityRefs: refs('ResourceCapability', 'plans', 'Capability versions it fixes'), budgetRef: ref('Budget', 'plans', 'Budget it fixes'),
    validationProtocol: field('How it is evaluated'),
    addressedDirectiveRefs: refs('LearningDirective', 'addressingPlans', 'Active learning directives explicitly addressed by this plan version'),
    directiveComplianceRationale: field('How this plan complies with or avoids each referenced active LearningDirective'),
    approvalState: field('Approval', oneOf('proposed', 'approved', 'revision_requested', 'superseded'), true), approvedBy: field('Approved by'),
  }),
  entity('Hypothesis', 'Hypothesis', 'A statement, where it should hold, how it is tested, and where it came from', {
    id: 'hypothesisId',
    studyRef: ref('Study', 'hypotheses', 'Study'), statement: field('Statement', text, true), conditions: field('Where it should hold'),
    method: field('How it is tested'), source: field('Where it came from'),
  }),
  entity('Experiment', 'Experiment', 'One experiment of a plan version: its snapshots, code and configuration, and the metrics registered before it ran', {
    id: 'experimentId',
    planVersionRef: ref('ResearchPlanVersion', 'experiments', 'Plan version'),
    datasetVersionRefs: refs('DatasetVersion', 'experiments', 'Snapshots it uses', 'ExperimentUsesDataset'),
    codeDigest: field('Digest of its code', sha256), configDigest: field('Digest of its configuration', sha256),
    preregisteredMetrics: field('Metrics registered before it ran', list(text)), externalExperimentId: field('What the engine calls it'),
  }),
  entity('ExperimentRun', 'Experiment Run', 'What the research engine says about one run: inputs, status, seed, environment and receipt', {
    id: 'runId',
    experimentRef: ref('Experiment', 'runs', 'Experiment'), externalRunId: field('What the engine calls it', text, true),
    inputDigest: field('Digest of its inputs', sha256), status: field('Status', oneOf('accepted', 'running', 'succeeded', 'failed', 'canceled', 'unknown'), true),
    seed: field('Random seed'), computeJobRef: ref('ComputeJob', 'runs', 'Compute job'),
    environmentRef: ref('ResearchEnvironmentInstance', 'runs', 'Environment'), receiptRef: ref('ExecutionReceipt', 'runs', 'Receipt'),
  }),
  entity('ResearchArtifact', 'Research Artifact', 'An immutable model, factor, feature, code, training log or report, with where it is stored and its hash', {
    id: 'artifactId',
    runRef: ref('ExperimentRun', 'artifacts', 'Run'),
    kind: field('Kind', oneOf('model', 'factor', 'feature', 'code', 'training_log', 'backtest_report', 'other'), true),
    storageRef: history('StorageResource', 'Where it is stored'), digest: field('Digest', sha256, true),
  }),
  entity('BacktestReport', 'Backtest Report', 'A backtest: method, snapshot, return, volume, cost and risk, and where it does not apply', {
    id: 'reportId',
    artifactRefs: refs('ResearchArtifact', 'reports', 'Artifacts it is made of'), datasetVersionRef: ref('DatasetVersion', 'reports', 'Snapshot'),
    version: field('Version', text, true), method: field('Method'), returnSummary: field('Return'), volumeSummary: field('Real volume'),
    costSummary: field('Costs'), riskSummary: field('Risk'), limitations: field('Where it does not apply'), markings,
  }),
  entity('Evidence', 'Evidence', 'A verifiable output, evaluation report or receipt, and its source', {
    id: 'evidenceId',
    studyRef: ref('Study', 'evidence', 'Study'), kind: field('Kind', text, true), source: field('Source', text, true),
    digest: field('Digest', sha256), receiptRef: ref('ExecutionReceipt', 'evidence', 'Receipt'), reportRef: ref('BacktestReport', 'evidence', 'Report'),
  }),
  entity('Finding', 'Finding', 'A conclusion, positive, negative or none, about a hypothesis, with its evidence and limits', {
    id: 'findingId',
    studyRef: ref('Study', 'findings', 'Study'), hypothesisRef: ref('Hypothesis', 'findings', 'Hypothesis'),
    verdict: field('Verdict', oneOf('supports', 'refutes', 'inconclusive'), true), statement: field('Statement', text, true),
    evidenceRefs: refs('Evidence', 'findings', 'Evidence'), limitations: field('Limits'), markings,
  }),
  entity('ResearchEvaluation', 'Research Evaluation', 'An independent evaluation of a report under a protocol version: conclusion, failures and thresholds', {
    id: 'evaluationId',
    reportRef: ref('BacktestReport', 'evaluations', 'Report'), studyRef: ref('Study', 'evaluations', 'Study'),
    protocolVersion: field('Protocol version', text, true), conclusion: field('Conclusion', oneOf('meets_objectives', 'does_not_meet', 'inconclusive'), true),
    failureReasons: field('Why it failed'), thresholdResults: field('Thresholds, met or not'),
    evidenceRefs: refs('Evidence', 'evaluations', 'Evidence'), evaluatorRole: field('Role of the evaluator', text, true), markings,
  }),
  entity('ResearchDecision', 'Research Decision', 'Continue, adjust, stop, or propose a strategy: why, on which version, under which approval', {
    id: 'decisionId',
    studyRef: ref('Study', 'decisions', 'Study'), decision: field('Decision', oneOf('continue', 'adjust', 'stop', 'propose_strategy'), true),
    reason: field('Why', text, true), basisVersion: field('Version it rests on'), approvalRef: field('Approval or policy'),
  }),
  entity('LearningDirective', 'Learning Directive', 'A durable governance directive distilled from falsified claims and evidence that future research plans must explicitly address', {
    id: 'directiveId',
    status: field('Directive lifecycle status', oneOf('active', 'superseded', 'archived'), true),
    scope: field('Markets, horizons, execution styles or research areas governed by this directive', text, true),
    summary: field('Concise operational rule future ResearchPlanVersions must address', text, true),
    falsifiedClaim: field('Prior hypothesis or assumption falsified by recorded evidence', text, true),
    evidenceRefs: refs('Evidence', 'learningDirectives', 'Evidence supporting this directive'),
    findingRefs: refs('Finding', 'learningDirectives', 'Findings supporting this directive'),
    supersededByRef: ref('LearningDirective', 'supersedes', 'Newer LearningDirective that supersedes this directive'),
    recordedAt: field('When this directive was recorded', instant, true),
    recordedBy: field('Principal who recorded this directive'),
    markings,
  }),
]);
