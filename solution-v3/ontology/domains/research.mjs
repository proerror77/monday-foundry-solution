// Research, Data & Closed-Loop Decision Domain.
// Integrates holdout/marking classificationProperty, native DecisionRecord & DecisionOutcomeObservation
// closed-loop learning, LearningDirective institutional memory, and reserved ComputeLease/Budget.
import {
  decisionOutcomeObservationInterface,
  decisionRecordInterface,
} from '@mdn-foundry/engine/packages/ontology/decision-definition.js';
import {
  count, domain, entity, field, flag, history, lifecycle, list, number, oneOf,
  ref, refs, reqRef, sharedField, structField, text, valueField,
} from '../define.mjs';
import { reviewableImpl } from '../interfaces.mjs';

const decisionRecordProps = Object.fromEntries(
  Object.entries(decisionRecordInterface.properties)
    .filter(([k]) => !['id', 'name', 'state'].includes(k))
    .map(([k, v]) => [k, { ...v }]),
);

const decisionObsProps = Object.fromEntries(
  Object.entries(decisionOutcomeObservationInterface.properties)
    .filter(([k]) => k !== 'id')
    .map(([k, v]) => [k, { ...v }]),
);

export const researchDomain = domain(
  'Research',
  '数据与投研闭环',
  'Data lineage, holdout isolation with native classificationProperty, studies, frozen evaluations, native DecisionPolicies closed-loop records, and reserved compute budgets',
  [
    entity('DataSource', 'Data Source', 'Authoritative market or alternative data vendor/feed registry', {
      id: 'dataSourceId',
      vendor: field('Upstream data provider', text, true),
      dataOwner: field('Internal data owner', text, true),
      license: field('License and usage scope', text),
      connectionRid: field('Foundry Data Connection identifier', text),
      updateFrequency: field('Expected refresh cadence', text),
    }),

    entity('Dataset', 'Dataset', 'Canonical versioned dataset catalog entry', {
      id: 'datasetId',
      dataSourceRef: reqRef('DataSource', 'datasets', 'Upstream data source'),
      assetClass: field('Asset class covered', oneOf('crypto', 'tokenized_security', 'prediction_market', 'multi_asset'), true),
      venueCode: sharedField('venueCode', false),
      granularity: field('Time or event granularity (e.g. tick, l2_book, 1m_bar)', text, true),
      schemaRef: field('Pinned dataset schema reference', text),
    }),

    entity('DatasetVersion', 'Dataset Version', 'Immutable, bitemporal dataset snapshot bound to SHA-256 content hash', {
      id: 'snapshotId',
      bitemporal: true,
      datasetRef: reqRef('Dataset', 'versions', 'Parent dataset'),
      version: field('Snapshot version identifier', text, true),
      coverageFrom: sharedField('windowFrom', true),
      coverageTo: sharedField('windowTo', true),
      asOf: sharedField('knownAt', true),
      hash: sharedField('evidenceDigest', true),
      storageUri: field('Content-addressed storage URI (no secrets)', text),
      interfaces: {
        EvidenceBacked: {
          properties: {
            evidenceDigest: 'hash',
            knownAt: 'asOf',
          },
          links: {},
          actions: {},
        },
      },
    }),

    entity('DataQualityReport', 'Data Quality Report', 'Structured completeness, gap, duplicate, and clock-skew quality report', {
      id: 'reportId',
      datasetVersionRef: reqRef('DatasetVersion', 'qualityReports', 'Assessed dataset snapshot'),
      metrics: structField('Structured quality and coverage metrics', 'DataQualityMetrics', true),
      result: field('Quality gate outcome', oneOf('pass', 'fail'), true),
      checkedAt: sharedField('eventAt', true),
      interfaces: {
        Reviewable: reviewableImpl('reviews'),
      },
    }),

    entity('ValidationSplit', 'Validation Split', 'Frozen train/validation/holdout date partition enforcing strict holdout isolation', {
      id: 'splitId',
      datasetVersionRef: reqRef('DatasetVersion', 'splits', 'Partitioned snapshot'),
      role: field('Split partition role', oneOf('train', 'validation', 'holdout'), true),
      rangeFrom: sharedField('windowFrom', true),
      rangeTo: sharedField('windowTo', true),
      frozen: field('Whether the split boundary is immutable', flag, true),
      rule: field('Partition rule or claim provenance', text),
    }),

    entity('DataExposureRecord', 'Data Exposure Record', 'Immutable pre-look record tracking every principal look at a dataset range (never deleted)', {
      id: 'exposureId',
      classificationProperty: 'dataClassification',
      principalRef: field('Authenticated principal looking at data', text, true),
      studyRef: reqRef('Study', 'exposures', 'Owning study'),
      datasetVersionRef: reqRef('DatasetVersion', 'exposures', 'Accessed dataset version'),
      splitRef: ref('ValidationSplit', 'exposures', 'Referenced split when applicable'),
      rangeFrom: sharedField('windowFrom', true),
      rangeTo: sharedField('windowTo', true),
      purpose: field('Declared look purpose (train, inner_dev, validation, holdout_scored)', text, true),
      exposedAt: sharedField('eventAt', true),
      dataClassification: sharedField('dataClassification', false),
    }),

    entity('Budget', 'Budget', 'Time-bounded compute or research spend ceiling with native reservation compatibility', {
      id: 'budgetId',
      owner: field('Budget owner', text, true),
      currency: valueField('Budget currency', 'AssetCode', true),
      limitAmount: field('Total budget limit', number, true),
      reservedAmount: field('Currently held/committed amount', number, true),
      periodFrom: sharedField('windowFrom', true),
      periodTo: sharedField('windowTo', true),
    }),

    entity('Study', 'Study', 'Bounded quantitative research study governed by Machinery lifecycle and stop criteria', {
      id: 'studyId',
      owner: field('Study owner principal', text, true),
      problem: field('Market, hypothesis, and target trading domain', text, true),
      targetMetric: field('Primary net-of-cost metric name', text, true),
      targetThreshold: field('Required quantitative threshold after costs', number, true),
      budgetRef: ref('Budget', 'studies', 'Allocated compute budget'),
      datasetVersionRefs: refs('DatasetVersion', 'studies', 'Pinned input dataset snapshots'),
      periodFrom: sharedField('windowFrom', false),
      periodTo: sharedField('windowTo', false),
      state: lifecycle('Study Machinery state', [
        'Proposed', 'Planning', 'AwaitingPlanApproval', 'Executing', 'AwaitingEvidence', 'Reviewing', 'Concluded', 'Stopped', 'Blocked',
      ]),
    }),

    entity('ResearchPlanVersion', 'Research Plan Version', 'Immutable approved research plan addressing all active LearningDirectives', {
      id: 'planVersionId',
      studyRef: reqRef('Study', 'planVersions', 'Parent study'),
      version: field('Plan semantic version', text, true),
      proposedBy: field('Author principal', text, true),
      codeDigest: valueField('Pinned research worker code SHA-256', 'Sha256Digest', true),
      addressedDirectiveRefs: refs('LearningDirective', 'addressingPlans', 'Active directives explicitly addressed'),
      complianceRationale: field('How this plan avoids prior falsified hypotheses', text),
      approvalState: field('Approval status', oneOf('proposed', 'approved', 'revision_requested', 'superseded'), true),
      approvedBy: field('Approving principal', text),
    }),

    entity('ComputeLease', 'Compute Lease', 'Bounded sandbox GPU/CPU lease paired with Foundry native Action reservations', {
      id: 'leaseId',
      studyRef: reqRef('Study', 'computeLeases', 'Parent study'),
      budgetRef: reqRef('Budget', 'computeLeases', 'Funding budget'),
      provider: field('Compute provider (e.g. colab_gpu, ack_cpu_spot)', text, true),
      accelerator: field('Declared accelerator class (never ad-hoc GPU)', oneOf('cpu_spot', 'cuda_gpu'), true),
      estimatedCost: field('Estimated lease spend', number, true),
      state: lifecycle('ComputeLease Machinery state', [
        'Requested', 'Authorized', 'BudgetReserved', 'Allocating', 'Allocated', 'Releasing', 'Released', 'Failed', 'Reconciled',
      ]),
    }),

    entity('ExperimentRun', 'Experiment Run', 'One bounded training or scoring run bound to code, data, seed, and Compute Registry artifact', {
      id: 'runId',
      studyRef: reqRef('Study', 'experimentRuns', 'Parent study'),
      planVersionRef: reqRef('ResearchPlanVersion', 'experimentRuns', 'Approved plan version'),
      computeLeaseRef: ref('ComputeLease', 'experimentRuns', 'Backing compute lease'),
      externalRunId: field('Foundry TrainingRun or external job identifier', text, true),
      inputDigest: valueField('Canonical input dataset/config digest', 'Sha256Digest', true),
      status: field('Run status', oneOf('accepted', 'running', 'succeeded', 'failed', 'canceled', 'unknown'), true),
      startedAt: sharedField('eventAt', true),
    }),

    entity('ResearchArtifact', 'Research Artifact', 'Immutable frozen model, feature set, or diagnostic artifact bound to SHA-256 digest', {
      id: 'artifactId',
      runRef: reqRef('ExperimentRun', 'artifacts', 'Producing run'),
      kind: field('Artifact kind', oneOf('model', 'feature_schema', 'zero_fit_diagnostic', 'candidate_bundle', 'code', 'other'), true),
      digest: sharedField('evidenceDigest', true),
      storageUri: field('Content-addressed storage location', text, true),
      knownAt: sharedField('knownAt', true),
      interfaces: {
        EvidenceBacked: {
          properties: {
            evidenceDigest: 'digest',
            knownAt: 'knownAt',
          },
          links: {},
          actions: {},
        },
      },
    }),

    entity('EvaluationReport', 'Evaluation Report', 'Independent structured evaluation report enforcing native classificationProperty holdout isolation', {
      id: 'reportId',
      classificationProperty: 'dataClassification',
      studyRef: reqRef('Study', 'evaluations', 'Evaluated study'),
      artifactRef: ref('ResearchArtifact', 'evaluations', 'Evaluated model/candidate artifact'),
      datasetVersionRef: reqRef('DatasetVersion', 'evaluations', 'Evaluation dataset snapshot'),
      protocolVersion: field('Frozen evaluation protocol version', text, true),
      evaluatorRole: field('Independent evaluator role', text, true),
      metrics: structField('Structured quantitative evaluation metrics after costs', 'PerformanceMetrics', true),
      costBreakdown: structField('Cost assumptions applied during evaluation', 'ExecutionCostBreakdown'),
      conclusion: field('Independent evaluation verdict', oneOf('meets_objectives', 'does_not_meet', 'inconclusive'), true),
      evidenceDigest: sharedField('evidenceDigest', true),
      dataClassification: sharedField('dataClassification', true),
      markings: sharedField('markings', true),
      interfaces: {
        EvidenceBacked: {
          properties: { evidenceDigest: 'evidenceDigest' },
          links: {},
          actions: {},
        },
      },
    }),

    entity('LearningDirective', 'Learning Directive', 'Durable institutional lesson distilled from falsified claims or DecisionLog outcomes', {
      id: 'directiveId',
      classificationProperty: 'dataClassification',
      status: field('Directive lifecycle status', oneOf('active', 'superseded', 'archived'), true),
      scope: field('Markets, horizons, or strategy families governed', text, true),
      summary: field('Actionable rule future ResearchPlanVersions must address', text, true),
      falsifiedClaim: field('Prior assumption or hypothesis falsified by evidence', text, true),
      supersededByRef: ref('LearningDirective', 'supersedes', 'Replacement directive'),
      recordedAt: sharedField('eventAt', true),
      recordedBy: field('Recording principal', text, true),
      dataClassification: sharedField('dataClassification', true),
      markings: sharedField('markings', true),
    }),

    // Native Foundry Decision Closed-Loop Observation implementing `DecisionOutcomeObservation` + `Observable`.
    entity('DecisionObservation', 'Decision Observation', 'Independent post-decision observation closing the Foundry DecisionPolicy feedback loop', {
      id: 'id',
      ...decisionObsProps,
      sourceSystem: sharedField('sourceSystem', false),
      deploymentRef: history('StrategyDeployment', 'Observed deployment when applicable'),
      rollupRef: history('ExecutionQualityRollup', 'Supporting Contract 4 execution quality rollup'),
      interfaces: {
        DecisionOutcomeObservation: {
          properties: {
            id: 'id',
            decisionId: 'decisionId',
            observedAt: 'observedAt',
            evidence: 'evidence',
            metrics: 'metrics',
          },
          links: {},
          actions: {},
        },
        Observable: {
          properties: {
            eventAt: 'observedAt',
            sourceSystem: 'sourceSystem',
          },
          links: {},
          actions: {},
        },
      },
    }),

    // Native Foundry Decision Closed-Loop Record implementing `DecisionRecord` with Machinery autoObserve!
    entity('DecisionLog', 'Decision Log', 'Platform-standard closed-loop trading/research decision record bound to a reviewed Scenario, independent observation, and reusable lesson', {
      id: 'id',
      title: 'name',
      ...decisionRecordProps,
      state: lifecycle('Decision closed-loop lifecycle state', [
        'pending_observation', 'ready_for_review', 'verified', 'expired',
      ]),
      studyRef: ref('Study', 'decisionLogs', 'Related study when research decision'),
      deploymentRef: ref('StrategyDeployment', 'decisionLogs', 'Related deployment when promotion/allocation decision'),
      observationRef: ref('DecisionObservation', 'decisions', 'Linked independent outcome observation', 'DecisionLogObservation'),
      adoptedFromRef: ref('DecisionLog', 'adoptedBy', 'Prior verified DecisionLog lesson adopted here', 'DecisionLogAdoptedFrom'),
      interfaces: {
        DecisionRecord: {
          properties: {
            id: 'id',
            name: 'name',
            decisionKind: 'decisionKind',
            matchKey: 'matchKey',
            date: 'date',
            release: 'release',
            scenarioId: 'scenarioId',
            scenarioRevision: 'scenarioRevision',
            snapshot: 'snapshot',
            reviewer: 'reviewer',
            approvedAt: 'approvedAt',
            verifyBy: 'verifyBy',
            state: 'state',
            judgment: 'judgment',
            adoptedLesson: 'adoptedLesson',
            outcome: 'outcome',
          },
          links: {
            observation: 'observation',
            adoptedFrom: 'adoptedFrom',
          },
          actions: {
            confirmOutcome: {
              action: 'ConfirmTradingDecisionOutcome',
              parameters: {
                decision: 'decision',
                revision: 'revision',
                observation: 'observation',
                assessment: 'assessment',
                lesson: 'lesson',
                appliesWhen: 'appliesWhen',
              },
            },
          },
        },
      },
    }),
  ],
);
