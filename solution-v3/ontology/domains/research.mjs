// 域 6：投研进化、盲测门禁与决策记忆域（6 个核心对象）
// 数据管道与文件版本全部归位 Foundry 原生 Resources（InputSnapshot / Pipeline / Colab & ACK TrainingRun / ModelArtifact）；
// 本体层只保留高价值投研课题、SEALED_HOLDOUT 机密盲测切分、独立评估报告与四眼审批决策记忆闭环。
import {
  decisionOutcomeObservationInterface,
  decisionRecordInterface,
} from '@mdn-foundry/engine/packages/ontology/decision-definition.js';
import {
  count, domain, entity, field, flag, lifecycle, list, number, oneOf,
  ref, refs, reqRef, sharedField, shortText, structField, text, ui, valueField,
} from '../define.mjs';
import { reviewableImpl } from '../interfaces.mjs';

const DECISION_RECORD_LABELS = {
  decisionKind: '决策类别',
  matchKey: '经验匹配键',
  date: '决策日期',
  release: '本体发布版本',
  scenarioId: '关联推演方案 ID',
  scenarioRevision: '方案修订号',
  snapshot: '方案快照摘要',
  reviewer: '四眼审批人',
  approvedAt: '审批通过时间',
  verifyBy: '最晚事后核验时间',
  judgment: '事前判断与预期指标',
  adoptedLesson: '采纳历史教训摘要',
  outcome: '事后核验结论与复盘',
};

const DECISION_OBS_LABELS = {
  decisionId: '关联决策档案 ID',
  observedAt: '实测采样时间',
  evidence: '客观观测证据说明',
  metrics: '实测表现指标',
};

const decisionRecordProps = Object.fromEntries(
  Object.entries(decisionRecordInterface.properties)
    .filter(([k]) => !['id', 'name', 'state'].includes(k))
    .map(([k, v]) => [
      k,
      {
        ...v,
        renderHints: {
          ...(v.renderHints ?? {}),
          label: DECISION_RECORD_LABELS[k] ?? k,
          group: k === 'outcome' ? '事后闭环核验' : '事前审批档案',
          ...(k === 'outcome' ? { visibleWhenField: 'state', visibleWhenIn: 'verified' } : {}),
        },
      },
    ]),
);

const decisionObsProps = Object.fromEntries(
  Object.entries(decisionOutcomeObservationInterface.properties)
    .filter(([k]) => k !== 'id')
    .map(([k, v]) => [
      k,
      {
        ...v,
        renderHints: {
          ...(v.renderHints ?? {}),
          label: DECISION_OBS_LABELS[k] ?? k,
          group: '事后观测指标',
        },
      },
    ]),
);

export const researchDomain = domain(
  'Research',
  '投研盲测与决策记忆',
  '调度 Colab GPU / 阿里云 ACK 的后置研究课题、原生 SEALED_HOLDOUT 盲测隔离、独立评估报告（产出 sealedEvaluationHash）及四眼审批决策记忆闭环',
  [
    entity('Study', '投研课题', '围绕特定市场假设与执行原语开展的后置挖掘与模型/规则训练课题（算力与数据快照直接绑定 Foundry 原生多云 Resources）', {
      id: 'studyId',
      addressedDirectiveRefs: refs('LearningDirective', 'addressingStudies', '立项时已显式核对遵守的历史教训指令', 'StudyAddressedDirectives', ui('已核对历史教训', '关联关系')),
      state: lifecycle('投研课题状态机', [
        'Proposed', 'Planning', 'AwaitingPlanApproval', 'Executing', 'RunningOnCloud',
        'AwaitingEvidence', 'Reviewing', 'Concluded', 'Stopped', 'Blocked',
      ], ui('课题阶段', '课题目标', { prominent: true })),
      owner: field('课题负责人或发起智能体', text, true, ui('课题负责人', '课题目标')),
      paradigm: field('课题所属交易范式（用于按范式聚合试错预算与 OAG 外环方向调度）', oneOf(
        'trend_alpha', 'cross_arb_carry', 'hft_microstructure', 'onchain_mev', 'prediction_parity', 'risk_rebalance',
      ), false, ui('所属交易范式', '课题目标')),
      hypothesisAxis: field('本课题聚焦的外环假设维度（供 OAG Bandit 预算分配统计与对照评估）', oneOf(
        'data_readiness', 'representation', 'horizon', 'calibration', 'model_family', 'cost_decision_rule',
      ), false, ui('外环假设维度', '课题目标')),
      researchAllocationMode: field('研究方向分配模式（显式区分 OAG Bandit 引导臂与无引导对照臂）', oneOf(
        'bandit_guided', 'unguided_control', 'manual',
      ), false, ui('预算调度模式', '课题目标')),
      targetMetric: field('扣除全摩擦后的核心评估指标名称', text, true, ui('核心考核指标', '课题目标')),
      targetThreshold: field('晋升所需的最低量化达标阈值', number, true, ui('最低晋升阈值', '课题目标')),
      problem: field('研究目标市场、交易范式与核心量化假设', text, true, ui('研究问题与核心假设', '课题目标')),
      periodFrom: sharedField('windowFrom', false, ui('样本时间窗起点', '数据与多云训练')),
      periodTo: sharedField('windowTo', false, ui('样本时间窗终点', '数据与多云训练')),
      datasetFamily: field('所属数据集家族标识（防止每日滚动快照哈希绕过跨课题防泄漏校验）', text, false, ui('数据集家族', '数据与多云训练')),
      inputSnapshotResourceIds: field('引用的 Foundry 原生 InputSnapshot 数据快照资源 ID 列表', list(text), false, ui('输入数据快照资源', '数据与多云训练')),
      trainingRunResourceIds: field('调度的 Google Colab GPU / 阿里云 ACK 原生 TrainingRun 资源 ID 列表', list(text), false, ui('云端训练任务资源', '数据与多云训练')),
      knownAt: sharedField('knownAt', false, ui('立项获知时间', '数据与多云训练')),
      interfaces: {
        Reviewable: reviewableImpl('reviews'),
      },
    }),

    entity('ValidationSplit', '样本切分与盲测集', '冻结的训练集/验证集/封存盲测集时间窗切分及权威非敏感受保护边界投影（boundary_projection），通过原生 classificationProperty 在引擎底层对投研智能体硬件级隐藏 SEALED_HOLDOUT', {
      id: 'splitId',
      classificationProperty: 'dataClassification',
      studyRef: ref('Study', 'splits', '所属研究课题', 'ValidationSplitStudy', ui('所属投研课题', '关联关系')),
      role: field('样本切分角色', oneOf('train', 'inner_dev', 'validation', 'holdout', 'sealed_holdout', 'boundary_projection'), true, ui('切分样本角色', '切分边界', { prominent: true })),
      frozen: field('时间边界是否已永久冻结不可篡改', flag, true, ui('边界已永久冻结', '切分边界', { prominent: true })),
      rangeFrom: sharedField('windowFrom', true, ui('切分起始时间', '切分边界')),
      rangeTo: sharedField('windowTo', true, ui('切分截止时间', '切分边界')),
      datasetFamily: field('所属数据集家族标识（跨课题防泄漏匹配键，缺失时按全局 fail-closed 校验）', text, false, ui('数据集家族', '切分边界')),
      rule: field('切分防泄漏规则与间隔（Purge/Embargo）说明', text, false, ui('Purge/Embargo 防泄漏规则', '切分边界')),
      inputSnapshotResourceId: field('绑定的 Foundry 原生 InputSnapshot 资源 ID', text, false, ui('绑定数据快照 ID', '证据与密级')),
      boundaryProjectionVersion: field('受保护时间窗边界投影契约版本（仅 role=boundary_projection 使用）', shortText, false, ui('边界投影契约版本', '受保护边界投影')),
      boundaryAuthorityProducer: field('边界投影权威签发方（仅允许 proerror77/monday、independent-evaluator、operator）', shortText, false, ui('边界投影签发方', '受保护边界投影')),
      boundaryCompleteness: field('边界投影完整度（仅 complete 可通过门禁；partial/unknown 一律 fail-closed）', oneOf('complete', 'partial', 'unknown'), false, ui('边界投影完整度', '受保护边界投影')),
      boundaryGeneratedAt: valueField('边界投影权威生成时间（UTC）', 'UtcTimestamp', false, ui('边界生成时间', '受保护边界投影')),
      boundaryExpiresAt: valueField('边界投影有效截止时间（UTC，过期即 fail-closed 阻断）', 'UtcTimestamp', false, ui('边界失效时间', '受保护边界投影')),
      protectedWindowCount: field('受保护时间窗区间条目精确计数（必须等于 protectedWindowsJson 长度）', count, false, ui('受保护窗口数', '受保护边界投影')),
      protectedWindowsJson: field('非敏感受保护时间窗边界列表 JSON（仅含 windowId/role/rangeFrom/rangeTo/purgeGapSeconds，零盲测指标）', { type: 'string', minLength: 2, maxLength: 65536 }, false, ui('受保护时间窗边界 JSON', '受保护边界投影')),
      restrictedRefDigestsJson: field('受限切分与评估报告 ID 的 SHA-256 摘要集合 JSON（零读取机密行阻断泄漏引用）', { type: 'string', minLength: 2, maxLength: 65536 }, false, ui('受限引用摘要集 JSON', '受保护边界投影')),
      boundaryIntegrityDigest: valueField('边界投影规范化载荷的确定性 SHA-256 完整性摘要', 'Sha256Digest', false, ui('边界完整性 SHA-256', '受保护边界投影')),
      dataClassification: sharedField('dataClassification', false, ui('行级密级分类', '证据与密级')),
      markings: sharedField('markings', false, ui('盲测隔离标签', '证据与密级')),
      knownAt: sharedField('knownAt', false, ui('冻结登记时间', '证据与密级')),
      evidenceDigest: sharedField('evidenceDigest', false, ui('快照证据 SHA-256', '证据与密级')),
    }),

    entity('EvaluationReport', '独立盲测评估报告', '由独立评估官在 GCP 隔离环境内出具的盲测与成本压力测试成绩单，产出 Rust 实盘验签必需的 sealedEvaluationHash', {
      id: 'reportId',
      classificationProperty: 'dataClassification',
      studyRef: reqRef('Study', 'evaluations', '所属研究课题', 'EvaluationReportStudy', ui('所属投研课题', '关联关系')),
      programRef: ref('PlaybookProgram', 'evaluations', '被评估的策略剧本程序', 'EvaluationReportProgram', ui('被评估策略剧本', '关联关系')),
      splitRef: ref('ValidationSplit', 'evaluations', '使用的冻结样本切分', 'EvaluationReportSplit', ui('使用样本切分集', '关联关系')),
      conclusion: field('独立评估裁定结论', oneOf('meets_objectives', 'does_not_meet', 'inconclusive'), true, ui('独立裁定结论', '评估结论', { prominent: true })),
      evaluatorRole: field('执行评估的独立角色身份', text, true, ui('独立评估角色', '评估结论')),
      protocolVersion: field('冻结评估协议版本', text, true, ui('评估协议版本', '评估结论')),
      modelArtifactResourceId: field('被评估的 Foundry 原生 ModelArtifact 资源 ID', text, false, ui('被评估模型产物 ID', '评估结论')),
      restatesReportId: field('本报告所重述的原始不可变评估报告 ID（保留原报告不覆盖）', text, false, ui('重述原报告 ID', '评估结论')),
      restatementBasis: field('重述会计口径说明（如 pre_all_costs_reconciliation_v36）', text, false, ui('重述口径说明', '评估结论')),
      reconciliationMethod: field('重述对账证据等级与方法（显式区分逐笔未封存回放与模型代数边界）', text, false, ui('对账证据方法', '评估结论')),
      metrics: structField('扣除全摩擦后的实测收益、夏普、胜率与回撤指标', 'PerformanceMetrics', true, ui('实测绩效成绩单', '盲测指标与成本')),
      costBreakdown: structField('评估所采用的摩擦成本假设', 'ExecutionCostBreakdown', false, ui('压力测试摩擦假设', '盲测指标与成本')),
      sealedEvaluationHash: valueField('写入 monday.runtime_bundle.v1 的盲测放行哈希摘要', 'Sha256Digest', false, ui('盲测放行凭证哈希', '盲测签章与密级')),
      evidenceDigest: sharedField('evidenceDigest', true, ui('评估证据 SHA-256', '盲测签章与密级')),
      knownAt: sharedField('knownAt', false, ui('评估报告获知时间', '盲测签章与密级')),
      dataClassification: sharedField('dataClassification', true, ui('行级密级分类', '盲测签章与密级')),
      markings: sharedField('markings', true, ui('盲测隔离标签', '盲测签章与密级')),
      interfaces: {
        EvidenceBacked: {
          properties: { evidenceDigest: 'evidenceDigest', knownAt: 'knownAt' },
          links: {},
          actions: {},
        },
      },
    }),

    entity('LearningDirective', '历史教训约束', '从被证伪假设或前线实测复盘中提炼出的永久制度化教训，在后续新建剧本或审阅 Scenario 方案时自动强制召回', {
      id: 'directiveId',
      classificationProperty: 'dataClassification',
      supersededByRef: ref('LearningDirective', 'supersedes', '替代本条的新教训指令', 'LearningDirectiveSupersededBy', ui('替代新教训', '关联关系')),
      status: field('教训生效状态', oneOf('active', 'superseded', 'archived'), true, ui('生效状态', '教训规则', { prominent: true })),
      scope: field('受约束的市场、交易范式或执行原语范围', text, true, ui('约束适用范围', '教训规则')),
      summary: field('后续剧本与研究计划必须遵守的可执行硬规则', text, true, ui('强制执行硬规则', '教训规则')),
      falsifiedClaim: field('已被真实证据证伪的旧假设', text, true, ui('已被证伪的旧假设', '教训规则')),
      recordedBy: field('记录主体', text, true, ui('提炼记录人', '审计与密级')),
      recordedAt: sharedField('eventAt', true, ui('记录生效时间', '审计与密级')),
      dataClassification: sharedField('dataClassification', true, ui('行级密级分类', '审计与密级')),
      markings: sharedField('markings', true, ui('盲测隔离标签', '审计与密级')),
    }),

    entity('DecisionObservation', '决策事后观测', '四眼审批决策生效后，从前线 Rust 驻场遥测或受控内部研究评估回传的事后客观表现证据，严格按 observationDomain 隔离研究评估与交易盈亏', {
      id: 'id',
      mandateRef: ref('TradingMandate', 'decisionObservations', '关联的前线驻场作战令（仅交易盈亏观测使用）', 'DecisionObservationMandate', ui('关联驻场作战令', '关联关系')),
      telemetryRef: ref('ExecutionTelemetry', 'decisionObservations', '支撑该观测的执行质量遥测记录（仅交易盈亏观测使用）', 'DecisionObservationTelemetry', ui('支撑执行遥测', '关联关系')),
      studyRef: ref('Study', 'decisionObservations', '关联的投研课题（仅研究决策观测使用）', 'DecisionObservationStudy', ui('关联投研课题', '关联关系')),
      evaluationReportRef: ref('EvaluationReport', 'decisionObservations', '支撑研究决策核验的评估报告（仅研究决策观测使用）', 'DecisionObservationEvaluation', ui('关联评估报告', '关联关系')),
      splitRef: ref('ValidationSplit', 'decisionObservations', '支撑研究决策核验的样本切分（仅限未污染 train/inner_dev）', 'DecisionObservationSplit', ui('关联样本切分', '关联关系')),
      observationDomain: field('决策观测所属治理域（严格区分研究假设评估与交易盈亏观测，防止无关联 Paper 记录进入研究反馈）', oneOf(
        'research_evaluation', 'trading_pnl',
      ), false, ui('观测治理域', '事后观测指标', { prominent: true })),
      ...decisionObsProps,
      sourceSystem: sharedField('sourceSystem', false, ui('客观观测来源', '时间与证据')),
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

    entity('DecisionLog', '四眼审批决策档案', '每次 Scenario 沙箱推演获四眼审批通过时自动生成的决策闭环档案：严格按 decisionDomain 区分研究决策评估与交易盈亏执行决策', {
      id: 'id',
      title: 'name',
      studyRef: ref('Study', 'decisionLogs', '关联投研课题', 'DecisionLogStudy', ui('关联投研课题', '关联关系')),
      mandateRef: ref('TradingMandate', 'decisionLogs', '关联前线驻场作战令', 'DecisionLogMandate', ui('关联驻场作战令', '关联关系')),
      evaluationReportRef: ref('EvaluationReport', 'decisionLogs', '关联的研究评估报告（仅研究决策使用）', 'DecisionLogEvaluation', ui('关联评估报告', '关联关系')),
      splitRef: ref('ValidationSplit', 'decisionLogs', '关联的研究样本切分（仅研究决策使用）', 'DecisionLogSplit', ui('关联样本切分', '关联关系')),
      observationRef: ref('DecisionObservation', 'decisions', '关联事后独立实测观测', 'DecisionLogObservation', ui('事后实测观测', '关联关系')),
      adoptedFromRef: ref('DecisionLog', 'adoptedBy', '本次审批采纳的过往已核验决策经验', 'DecisionLogAdoptedFrom', ui('采纳过往决策', '关联关系')),
      decisionDomain: field('决策档案所属治理域（严格区分研究假设评估与交易盈亏决策）', oneOf(
        'research_evaluation', 'trading_pnl',
      ), false, ui('决策治理域', '事前审批档案', { prominent: true })),
      state: lifecycle('决策闭环核验状态机', [
        'pending_observation', 'ready_for_review', 'verified', 'expired',
      ], ui('闭环核验状态', '事前审批档案', { prominent: true })),
      ...decisionRecordProps,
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
