// 域 6：多云后置进化、盲测门禁与决策记忆域（6 个核心对象）
// 数据管道与文件版本全部归位 Foundry 原生 Resources（InputSnapshot / Pipeline / Colab & ACK TrainingRun / ModelArtifact）；
// 本体层只保留高价值投研课题、SEALED_HOLDOUT 机密盲测切分、独立评估报告与四眼审批决策记忆闭环。
import {
  decisionOutcomeObservationInterface,
  decisionRecordInterface,
} from '@mdn-foundry/engine/packages/ontology/decision-definition.js';
import {
  domain, entity, field, flag, lifecycle, list, number, oneOf,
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
  '多云进化、盲测与决策记忆',
  '调度 Colab GPU / 阿里云 ACK 的后置研究课题、原生 SEALED_HOLDOUT 盲测隔离、独立评估报告（产出 sealedEvaluationHash）及四眼审批决策记忆闭环',
  [
    entity('Study', '多云研究与进化课题', '围绕特定市场假设与执行原语开展的后置挖掘与模型/规则训练课题（算力与数据快照直接绑定 Foundry 原生多云 Resources）', {
      id: 'studyId',
      owner: field('课题负责人或发起智能体', text, true),
      problem: field('研究目标市场、交易范式与核心量化假设', text, true),
      targetMetric: field('扣除全摩擦后的核心评估指标名称', text, true),
      targetThreshold: field('晋升所需的最低量化达标阈值', number, true),
      inputSnapshotResourceIds: field('引用的 Foundry 原生 InputSnapshot 数据快照资源 ID 列表', list(text)),
      trainingRunResourceIds: field('调度的 Google Colab GPU / 阿里云 ACK 原生 TrainingRun 资源 ID 列表', list(text)),
      addressedDirectiveRefs: refs('LearningDirective', 'addressingStudies', '立项时已显式核对遵守的历史教训指令', 'StudyAddressedDirectives'),
      periodFrom: sharedField('windowFrom', false),
      periodTo: sharedField('windowTo', false),
      state: lifecycle('投研课题状态机', [
        'Proposed', 'Planning', 'AwaitingPlanApproval', 'Executing', 'RunningOnCloud',
        'AwaitingEvidence', 'Reviewing', 'Concluded', 'Stopped', 'Blocked',
      ]),
      interfaces: {
        Reviewable: reviewableImpl('reviews'),
      },
    }),

    entity('ValidationSplit', '样本切分与盲测隔离', '冻结的训练集/验证集/封存盲测集时间窗切分，通过原生 classificationProperty 在引擎底层对投研智能体硬件级隐藏 SEALED_HOLDOUT', {
      id: 'splitId',
      classificationProperty: 'dataClassification',
      studyRef: ref('Study', 'splits', '所属研究课题', 'ValidationSplitStudy'),
      inputSnapshotResourceId: field('绑定的 Foundry 原生 InputSnapshot 资源 ID', text),
      role: field('样本切分角色', oneOf('train', 'inner_dev', 'validation', 'holdout', 'sealed_holdout'), true),
      rangeFrom: sharedField('windowFrom', true),
      rangeTo: sharedField('windowTo', true),
      frozen: field('时间边界是否已永久冻结不可篡改', flag, true),
      rule: field('切分防泄漏规则与间隔（Purge/Embargo）说明', text),
      evidenceDigest: sharedField('evidenceDigest', false),
      knownAt: sharedField('knownAt', false),
      dataClassification: sharedField('dataClassification', false),
      markings: sharedField('markings', false),
    }),

    entity('EvaluationReport', '独立盲测与压力评估报告', '由独立评估官在 GCP 隔离环境内出具的盲测与成本压力测试成绩单，产出 Rust 实盘验签必需的 sealedEvaluationHash', {
      id: 'reportId',
      classificationProperty: 'dataClassification',
      studyRef: reqRef('Study', 'evaluations', '所属研究课题', 'EvaluationReportStudy'),
      programRef: ref('PlaybookProgram', 'evaluations', '被评估的可执行剧本程序', 'EvaluationReportProgram'),
      splitRef: ref('ValidationSplit', 'evaluations', '使用的冻结样本切分', 'EvaluationReportSplit'),
      modelArtifactResourceId: field('被评估的 Foundry 原生 ModelArtifact 资源 ID', text),
      protocolVersion: field('冻结评估协议版本', text, true),
      evaluatorRole: field('执行评估的独立角色身份', text, true),
      metrics: structField('扣除全摩擦后的实测收益、夏普、胜率与回撤指标', 'PerformanceMetrics', true),
      costBreakdown: structField('评估所采用的摩擦成本假设', 'ExecutionCostBreakdown'),
      conclusion: field('独立评估裁定结论', oneOf('meets_objectives', 'does_not_meet', 'inconclusive'), true),
      sealedEvaluationHash: valueField('写入 monday.runtime_bundle.v1 的盲测放行哈希摘要', 'Sha256Digest'),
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

    entity('LearningDirective', '历史教训与规则约束', '从被证伪假设或前线实测复盘中提炼出的永久制度化教训，在后续新建剧本或审阅 Scenario 方案时自动强制召回', {
      id: 'directiveId',
      classificationProperty: 'dataClassification',
      status: field('教训生效状态', oneOf('active', 'superseded', 'archived'), true),
      scope: field('受约束的市场、交易范式或执行原语范围', text, true),
      summary: field('后续剧本与研究计划必须遵守的可执行硬规则', text, true),
      falsifiedClaim: field('已被真实证据证伪的旧假设', text, true),
      supersededByRef: ref('LearningDirective', 'supersedes', '替代本条的新教训指令', 'LearningDirectiveSupersededBy'),
      recordedAt: sharedField('eventAt', true),
      recordedBy: field('记录主体', text, true),
      dataClassification: sharedField('dataClassification', true),
      markings: sharedField('markings', true),
    }),

    entity('DecisionObservation', '决策事后实测观测', '四眼审批决策生效后，从前线 Rust 驻场遥测或独立盲测回传的事后客观表现证据，用于闭环核验当初决策对错', {
      id: 'id',
      ...decisionObsProps,
      sourceSystem: sharedField('sourceSystem', false),
      mandateRef: ref('TradingMandate', 'decisionObservations', '关联的前线驻场作战令', 'DecisionObservationMandate'),
      telemetryRef: ref('ExecutionTelemetry', 'decisionObservations', '支撑该观测的微观执行遥测记录', 'DecisionObservationTelemetry'),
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

    entity('DecisionLog', '四眼审批决策档案', '每次 Scenario 沙箱推演获四眼审批通过时自动生成的决策闭环档案：挂载预期指标、追踪事后观测并将经验回灌制度记忆', {
      id: 'id',
      title: 'name',
      ...decisionRecordProps,
      state: lifecycle('决策闭环核验状态机', [
        'pending_observation', 'ready_for_review', 'verified', 'expired',
      ]),
      studyRef: ref('Study', 'decisionLogs', '关联投研课题', 'DecisionLogStudy'),
      mandateRef: ref('TradingMandate', 'decisionLogs', '关联前线驻场作战令', 'DecisionLogMandate'),
      observationRef: ref('DecisionObservation', 'decisions', '关联事后独立实测观测', 'DecisionLogObservation'),
      adoptedFromRef: ref('DecisionLog', 'adoptedBy', '本次审批采纳的过往已核验决策经验', 'DecisionLogAdoptedFrom'),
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
