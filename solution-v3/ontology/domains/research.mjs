// 域 6：投研进化、盲测门禁与决策记忆域（7 个核心对象）
// 数据管道与文件版本全部归位 Foundry 原生 Resources（InputSnapshot / Pipeline / Colab & ACK TrainingRun / ModelArtifact）；
// 本体层只保留高价值投研课题、外部历史市场数据源目录与受控回补血缘凭证、SEALED_HOLDOUT 机密盲测切分、独立评估报告与四眼审批决策记忆闭环。
import {
  decisionOutcomeObservationInterface,
  decisionRecordInterface,
} from '@mdn-foundry/engine/packages/ontology/decision-definition.js';
import {
  count, domain, entity, field, flag, history, lifecycle, list, number, oneOf,
  ref, refs, reqRef, sharedField, shortText, structField, text, ui, valueField,
} from '../define.mjs';
import { replayStudyProperties, researchRun } from '../cex-replay.mjs';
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
    entity('Study', '投研课题', '围绕特定市场假设与执行原语开展的后置挖掘与模型/规则训练课题（算力与数据快照直接绑定 Foundry 原生多云 Resources，支持统一编号、分阶段推进、思维分叉谱系与事前方案预算门禁）', {
      id: 'studyId',
      parentStudyRef: ref('Study', 'childStudies', '父级研究课题或思维分叉源课题（按课题树有界收敛）', 'StudyParentStudy', ui('父课题/分叉源', '关联关系')),
      ...replayStudyProperties,
      addressedDirectiveRefs: refs('LearningDirective', 'addressingStudies', '立项时已显式核对遵守的历史教训指令', 'StudyAddressedDirectives', ui('已核对历史教训', '关联关系')),
      state: lifecycle('投研课题状态机', [
        'Proposed', 'Planning', 'AwaitingPlanApproval', 'Executing', 'RunningOnCloud',
        'AwaitingEvidence', 'Reviewing', 'Concluded', 'Stopped', 'Blocked',
      ], ui('课题阶段', '课题目标', { prominent: true })),
      owner: field('课题负责人或发起智能体', text, true, ui('课题负责人', '课题目标')),
      studySlug: valueField('规范化课题短代号（如 r007-fed-warsh-wallets，与目录/分支/Issue 命名同轨）', 'EntityKey', false, ui('课题短代号', '课题目标', { prominent: true })),
      stageKey: field('课题当前推进阶段编号（如 01-theory / 02-screening / 03-in-sample / 04-oos / 05-synthesis）', shortText, false, ui('阶段编号', '课题目标', { prominent: true })),
      branchRole: field('课题分支角色（主干研究 / 阶段子课题 / 假设分叉探索）', oneOf(
        'mainline', 'stage', 'hypothesis_fork',
      ), false, ui('分支角色', '课题目标')),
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
      falsifiableHypothesis: field('事前声明的可证伪假设（明确何种实测结果将推翻本课题）', text, false, ui('可证伪假设', '方案评审与预算')),
      acceptanceCriteria: field('推进下一阶段或结题所需满足的客观量化验收标准', text, false, ui('客观验收标准', '方案评审与预算')),
      screeningSpecDigest: valueField('经评审冻结的样本/钱包/市场筛选方案 SHA-256 摘要', 'Sha256Digest', false, ui('筛选方案 SHA-256', '方案评审与预算')),
      budgetCapJson: field('算力、Token 与最大试错轮次预算上限契约 JSON（防未评审方案空烧预算）', { type: 'string', minLength: 2, maxLength: 8192 }, false, ui('预算上限契约 JSON', '方案评审与预算')),
      gitBranch: field('绑定的 Git 研究分支名（如 r007-fed-warsh-wallets/02-screening）', shortText, false, ui('Git 研究分支', 'Git 与报告锚点')),
      gitCommitSha: field('关键决议或筛选方案冻结对应的 Git Commit SHA（7-64 位小写十六进制）', { type: 'string', pattern: '^[a-f0-9]{7,64}$' }, false, ui('Git Commit SHA', 'Git 与报告锚点')),
      externalIssueOrPrRef: field('关联的外部 GitHub Issue / PR 引用（如 #3 或 proerror77/monday#179）', shortText, false, ui('外部 Issue/PR 引用', 'Git 与报告锚点')),
      reportArtifactUri: field('研究结论 Markdown 报告外部引用 URI/路径（正文以仓库为单一事实源）', { type: 'string', minLength: 1, maxLength: 512 }, false, ui('结论报告引用 URI', 'Git 与报告锚点')),
      reportArtifactDigest: valueField('研究结论 Markdown 报告原文字节 SHA-256 摘要', 'Sha256Digest', false, ui('结论报告 SHA-256', 'Git 与报告锚点')),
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

    entity('HistoricalDataSource', '历史外部数据源目录', '经治理准入的外部历史市场数据源目录与按需回补血缘摘要（仅登记官方索引元数据、场所白名单、字段物理单位、分区布局、许可协议、已知缺口与分区回补 SHA-256 血缘凭证，绝不在本体层存储原始行情行或混合盲测包）', {
      id: 'sourceId',
      bitemporal: true,
      sourceSlug: valueField('数据源规范唯一短代号（如 alphapilot）', 'EntityKey', true, ui('数据源短代号', '身份与索引', { prominent: true })),
      providerName: field('上游数据提供方名称（如 AlphaPilot / AlphaPilotHQ）', shortText, true, ui('数据提供方', '身份与索引')),
      status: field('数据源治理启用状态', oneOf('active', 'quarantined', 'deprecated'), true, ui('数据源状态', '身份与索引', { prominent: true })),
      indexUrl: field('官方文件索引权威 URL（如 https://data.alphapilot.tech/index.json）', text, true, ui('官方索引 URL', '身份与索引')),
      docsUrl: field('官方文档与口径说明 URL', text, false, ui('官方文档 URL', '身份与索引')),
      repositoryUrl: field('官方代码与数据变更记录仓库 URL', text, false, ui('官方仓库 URL', '身份与索引')),
      indexSha256: valueField('官方 index.json 原文字节 SHA-256 摘要', 'Sha256Digest', true, ui('官方索引 SHA-256', '身份与索引', { prominent: true })),
      changelogRevision: field('官方 DATA_CHANGELOG 版本日期或修订标识', shortText, true, ui('变更日志版本', '身份与索引')),
      datasetFamily: field('绑定的受保护时间窗边界投影数据集家族（用于下载前强制核验 ProtectedWindowBoundary）', shortText, true, ui('受保护边界数据集家族', '范围与分区契约')),
      supportedVenues: field('官方索引真实支持的场所/市场白名单（严禁填入官方缺失场所如 bybit，严禁跨市场替代）', list(shortText), true, ui('官方支持场所白名单', '范围与分区契约', { prominent: true })),
      excludedVenues: field('显式声明官方索引缺失且严禁跨市场替代的场所列表（如 bybit）', list(shortText), false, ui('显式排除/禁替代场所', '范围与分区契约')),
      supportedGranularities: field('官方索引支持的时间或事件粒度列表（如 1h、1d、tick、event、l2_delta）', list(shortText), true, ui('支持时间粒度', '范围与分区契约')),
      supportedSeriesJson: field('官方数据集系列清单 JSON（含 seriesPath、venue、marketKind、quote、granularity、partitionUnit、urlTemplate、columns、physicalUnits、symbolCount、delistedCount、sampleSymbols、coverageStartUtc、coverageEndUtc、syncedUntilUtc）', { type: 'string', minLength: 2, maxLength: 65536 }, true, ui('官方系列与字段单位清单 JSON', '范围与分区契约')),
      partitioningSpecJson: field('确定性分区布局与下载前整包边界门禁规格 JSON（含 partitionedUrlTemplate、unpartitionedUrlTemplate、monthBoundsRule、yearBoundsRule、forbidMixedProtectedBundle=true）', { type: 'string', minLength: 2, maxLength: 16384 }, true, ui('确定性分区契约 JSON', '范围与分区契约')),
      coverageStartUtc: valueField('官方索引最早历史覆盖起点（UTC）', 'UtcTimestamp', true, ui('历史覆盖起点 (UTC)', '时间覆盖与许可')),
      coverageEndUtc: valueField('官方索引最新覆盖截止时间（UTC）', 'UtcTimestamp', true, ui('历史覆盖终点 (UTC)', '时间覆盖与许可')),
      upstreamUpdatedAt: valueField('上游索引最近同步更新时间（UTC）', 'UtcTimestamp', true, ui('上游最近更新时间', '时间覆盖与许可')),
      licenseSpdx: field('官方开源/数据许可协议标识（如 Apache-2.0）', shortText, true, ui('许可协议 SPDX', '时间覆盖与许可')),
      attributionTerms: field('署名、缓存与使用限制条款说明', text, true, ui('署名与使用条款', '时间覆盖与许可')),
      knownIssuesJson: field('结构化官方已知缺口与口径差异 JSON（源自 DATA_KNOWN_ISSUES.zh-CN.md，含 issueId、scope、severity、summary、caveatRule）', { type: 'string', minLength: 2, maxLength: 65536 }, true, ui('已知数据缺口与口径 JSON', '质量与回补血缘')),
      backfillReceiptCount: field('已登记的受控按需回补血缘凭证累计数', count, false, ui('已登记回补凭证数', '质量与回补血缘')),
      backfillReceiptsJson: field('有界受控按需回补血缘摘要列表 JSON（仅存 receiptId、sourceUri、partitionPeriod、partitionStartUtc、partitionEndUtc、partitionSha256、indexSha256、changelogRevision、venue、symbol、granularity、gapStartUtc、gapEndUtc、filledSlotCount、conflictCount、remainingGaps、recordedAt；严禁存原始行情行）', { type: 'string', minLength: 2, maxLength: 262144 }, false, ui('按需回补血缘凭证列表 JSON', '质量与回补血缘')),
      createdAt: valueField('首次治理登记时间（UTC，用于严格 PIT 截面）', 'UtcTimestamp', true, ui('首次登记时间', '时间与证据')),
      knownAt: sharedField('knownAt', true, ui('系统获知时间', '时间与证据', { prominent: true })),
      sourceSystem: sharedField('sourceSystem', true, ui('权威登记来源', '时间与证据')),
      interfaces: {
        EvidenceBacked: {
          properties: {
            evidenceDigest: 'indexSha256',
            sourceSystem: 'sourceSystem',
            knownAt: 'knownAt',
          },
          links: {},
          actions: {},
        },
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

    entity('EvaluationReport', '研究评估报告', '保留诊断、训练、内部开发与独立评估结果。通过 InspectEvaluationReport 核实证据用途。结论本身不授权晋升。', {
      id: 'reportId',
      classificationProperty: 'dataClassification',
      studyRef: reqRef('Study', 'evaluations', '所属研究课题', 'EvaluationReportStudy', ui('所属投研课题', '关联关系')),
      programRef: ref('PlaybookProgram', 'evaluations', '被评估的策略剧本程序', 'EvaluationReportProgram', ui('被评估策略剧本', '关联关系')),
      splitRef: ref('ValidationSplit', 'evaluations', '使用的冻结样本切分', 'EvaluationReportSplit', ui('使用样本切分集', '关联关系')),
      conclusion: field('该评估协议下的结论', oneOf('meets_objectives', 'does_not_meet', 'inconclusive'), true, ui('评估结论', '评估结论', { prominent: true })),
      evaluatorRole: field('报告声明的评估角色', text, true, ui('评估角色', '评估结论')),
      protocolVersion: field('冻结评估协议版本', text, true, ui('评估协议版本', '评估结论')),
      modelArtifactResourceId: field('被评估的 Foundry 原生 ModelArtifact 资源 ID', text, false, ui('被评估模型产物 ID', '评估结论')),
      restatesReportId: field('本报告所重述的原始不可变评估报告 ID（保留原报告不覆盖）', text, false, ui('重述原报告 ID', '评估结论')),
      restatementBasis: field('重述会计口径说明（如 pre_all_costs_reconciliation_v36）', text, false, ui('重述口径说明', '评估结论')),
      reconciliationMethod: field('重述对账证据等级与方法（显式区分逐笔未封存回放与模型代数边界）', text, false, ui('对账证据方法', '评估结论')),
      metrics: structField('扣除全摩擦后的实测收益、夏普、胜率与回撤指标', 'PerformanceMetrics', true, ui('实测绩效成绩单', '评估指标与成本')),
      costBreakdown: structField('评估所采用的摩擦成本假设', 'ExecutionCostBreakdown', false, ui('压力测试摩擦假设', '评估指标与成本')),
      predictionMetrics: structField('预测市场概率校准（Brier / Log-Loss / ECE）、扣除 V2 费率与无风险利率年化超额、NegRisk 单纯形漂移及 Maker 排队敏感度指标', 'PredictionMetricsSpec', false, ui('预测市场专项指标', '评估指标与成本')),
      predictionMetricsJson: field('预测市场专项评估完整结构化明细 JSON（含分到期桶 ECE、Maker 排队成交率折损敏感度曲线与 NegRisk 篮子一致性明细）', { type: 'string', minLength: 2, maxLength: 32768 }, false, ui('预测市场专项明细 JSON', '评估指标与成本')),
      sealedEvaluationHash: valueField('写入 monday.runtime_bundle.v1 的盲测放行哈希摘要', 'Sha256Digest', false, ui('盲测放行凭证哈希', '证据与密级')),
      evidenceDigest: sharedField('evidenceDigest', true, ui('评估证据 SHA-256', '证据与密级')),
      knownAt: sharedField('knownAt', false, ui('评估报告获知时间', '证据与密级')),
      dataClassification: sharedField('dataClassification', true, ui('行级密级分类', '证据与密级')),
      markings: sharedField('markings', true, ui('盲测隔离标签', '证据与密级')),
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
      registeredBy: field('合约回放教训的认证登记主体', text, false, ui('认证登记人', '审计与密级')),
      registeredAt: valueField('服务端登记合约回放教训的时间', 'UtcTimestamp', false, ui('服务端登记时间', '审计与密级')),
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

    entity('Factor', '因子逻辑资产', '跨模型可复用的稳定因子逻辑定义身份（严格将经济假设、逻辑公式与变换/模型超参解耦，永不删除被证伪因子而是以 falsified_retained 留痕）', {
      id: 'factorId',
      latestVersionRef: ref('FactorVersion', 'latestForFactors', '最新登记的不可变因子版本指针（O(1) 有界指针）', 'FactorLatestVersion', ui('最新版本', '关联关系')),
      falsifyingEvaluationRef: ref('EvaluationReport', 'falsifiedFactors', '证伪该因子资产的独立评估报告', 'FactorFalsifyingEvaluation', ui('证伪评估报告', '关联关系')),
      falsifyingDirectiveRef: ref('LearningDirective', 'falsifiedFactors', '沉淀该因子证伪教训的历史指令', 'FactorFalsifyingDirective', ui('证伪教训指令', '关联关系')),
      canonicalSlug: field('因子规范化唯一短名（如 r28_ret_4h）', shortText, true, ui('规范短名', '因子定义', { prominent: true })),
      family: field('所属因子家族或研究线（如 r28_xs_perp）', shortText, true, ui('因子家族', '因子定义', { prominent: true })),
      paradigm: field('适用交易范式', oneOf(
        'trend_alpha', 'cross_arb_carry', 'hft_microstructure', 'onchain_mev', 'prediction_parity', 'risk_rebalance',
      ), true, ui('适用交易范式', '因子定义')),
      factorCategory: field('经济含义分类', oneOf(
        'price_momentum', 'volatility', 'funding_carry', 'basis_premium',
        'open_interest', 'liquidity_microstructure', 'cross_sectional_macro',
      ), true, ui('因子分类', '因子定义', { prominent: true })),
      hypothesis: field('经济学假设与预期收益来源说明（必填非空）', text, true, ui('经济假设与机理', '因子定义')),
      definitionSpecJson: field('规范化逻辑定义 JSON（仅描述输入字段与逻辑公式，严禁混入变换或模型超参）', { type: 'string', minLength: 2, maxLength: 16384 }, true, ui('逻辑定义规格 JSON', '因子定义')),
      canonicalDefinitionDigest: valueField('规范化 { family, factorCategory, definitionSpec } 的 SHA-256 摘要（用于去重与身份锚定）', 'Sha256Digest', true, ui('逻辑定义 SHA-256', '证据与状态')),
      status: field('因子资产生命周期状态（被证伪后永久保留为 falsified_retained，永不物理删除）', oneOf(
        'active', 'deprecated', 'falsified_retained',
      ), true, ui('资产状态', '证据与状态', { prominent: true })),
      datasetFamily: field('所属数据集家族标识（跨课题防泄漏与受保护边界投影匹配键）', shortText, true, ui('数据集家族', '证据与状态')),
      falsifiedReason: field('被证伪或弃用的原因摘要（falsified_retained 时必填留痕）', text, false, ui('证伪/弃用原因', '证据与状态')),
      statusLedgerJson: field('受治理因子状态变迁只追加台账 JSON（支持严格 PIT asOf 历史状态重建，绝不抹除过往证伪状态）', { type: 'string', minLength: 2, maxLength: 32768 }, false, ui('状态变迁台账 JSON', '证据与状态')),
      knownAt: sharedField('knownAt', true, ui('系统获知时间', '证据与状态')),
      createdAt: valueField('因子逻辑资产登记创建时间 (UTC)', 'UtcTimestamp', true, ui('创建时间', '证据与状态')),
      interfaces: {
        EvidenceBacked: {
          properties: {
            evidenceDigest: 'canonicalDefinitionDigest',
            knownAt: 'knownAt',
          },
          links: {},
          actions: {},
        },
      },
    }),

    entity('FactorVersion', '不可变因子版本', '绑定严格分离的可执行表达式/变换参数/周期映射、PIT 样本切分与源码/参数/特征矩阵引用摘要的不可变因子实现版本（矩阵与模型仅存引用与 SHA-256 摘要，支持跨模型共享消费与正反向血缘追溯）', {
      id: 'factorVersionId',
      factorRef: { ...history('Factor', '归属的稳定因子逻辑资产主键（仅保留 history 标量主键，不建随时间无限扇出的反向 versions 关系边；最新版本指针由 FactorLatestVersion 有界维护）', 'FactorVersionFactor', ui('所属因子资产', '关联锚点')), required: true },
      splitRef: reqRef('ValidationSplit', 'factorVersions', '登记验证绑定的非机密 train/inner_dev 样本切分', 'FactorVersionSplit', ui('绑定样本切分', '关联关系')),
      studyRef: ref('Study', 'factorVersions', '孵化该因子版本的投研课题', 'FactorVersionStudy', ui('来源投研课题', '关联关系')),
      evaluationReportRefs: refs('EvaluationReport', 'evaluatedFactorVersions', '关联的独立 pre_all_costs 评估报告列表', 'FactorVersionEvaluations', ui('独立评估报告', '关联关系')),
      failureDirectiveRef: ref('LearningDirective', 'falsifiedFactorVersions', '证伪失败留痕关联的历史教训指令', 'FactorVersionFailureDirective', ui('证伪教训指令', '关联关系')),
      consumedByProgramRefs: refs('PlaybookProgram', 'consumedFactorVersions', '消费该因子版本的策略剧本程序列表', 'FactorVersionPrograms', ui('消费策略剧本', '关联关系')),
      version: field('不可变版本号或标签（如 1.0.0）', shortText, true, ui('版本标签', '版本与不可变摘要', { prominent: true })),
      immutabilityDigest: valueField('规范化不可变内容载荷的确定性 SHA-256 摘要（防篡改与跨 ID 去重锚点）', 'Sha256Digest', true, ui('不可变内容 SHA-256', '版本与不可变摘要', { prominent: true })),
      lifecycleState: field('因子版本评估与留痕状态（仅允许独立评估官推进，绝不篡改不可变内容；无独立盲测放行凭证时仅可处于 pending_independent_review 或 falsified_retained）', oneOf(
        'registered', 'pending_independent_review', 'evaluated_supported', 'falsified_retained', 'superseded',
      ), true, ui('版本生命周期态', '版本与不可变摘要', { prominent: true })),
      expressionKind: field('可执行表达式类别（rust_factor_ast 强制校验 Rust FactorAst 契约）', oneOf(
        'rust_factor_ast', 'python_panel_transform',
      ), true, ui('表达式类型', '表达式与配置分离')),
      expressionAstJson: field('可执行因子表达式 AST JSON（严禁混入策略配置或模型超参）', { type: 'string', minLength: 2, maxLength: 16384 }, false, ui('可执行表达式 AST JSON', '表达式与配置分离')),
      transformConfigJson: field('显式特征变换参数 JSON（横截面鲁棒 Z / 168h 时序 Z / 截断等，与逻辑定义和 AST 严格分离）', { type: 'string', minLength: 2, maxLength: 16384 }, true, ui('变换配置参数 JSON', '表达式与配置分离')),
      productionSchema: field('特征生产契约版本，历史空值表示未知', shortText, false, ui('生产契约版本', '生产契约')),
      eventClock: field('输入时间戳的业务语义', oneOf('bar_open_utc'), false, ui('事件时钟', '生产契约')),
      nullPolicy: field('计算中缺失与非有限值的处理方式', shortText, false, ui('缺失值处理', '生产契约')),
      inputColumns: field('按逻辑定义顺序列出的因子输入，单位与精度见生产契约', list(shortText), false, ui('输入列', '生产契约')),
      availabilityBasis: field('行情可用时间依据，未知时不得推定逐行采集时间', oneOf('bar_close', 'unknown'), false, ui('可用时点依据', '生产契约')),
      outputPrecision: field('特征矩阵元素精度', oneOf('float32', 'float64'), false, ui('输出精度', '生产契约')),
      labelHorizons: field('标签前瞻周期', list(shortText), false, ui('标签周期', '生产契约')),
      labelCostBasis: field('标签已包含的摩擦成本范围', shortText, false, ui('标签成本口径', '生产契约')),
      labelExecution: field('标签价格采样约定，不代表可成交价格', shortText, false, ui('标签参考价格', '生产契约')),
      purgeGapHours: field('标签隔离间隔小时数', number, false, ui('隔离间隔（小时）', '生产契约')),
      parityEvidenceDigest: valueField('离线实现与 Rust 对照报告摘要，登记本身不证明一致', 'Sha256Digest', false, ui('一致性证据摘要', '生产契约')),
      horizonMappingJson: field('Bar 周期、回望窗口、标签周期与隔离间隔，含版本化 productionContract（输入列与单位、时钟、缺失值、输出精度、标签、可选 Rust 对照证据）', { type: 'string', minLength: 2, maxLength: 8192 }, true, ui('周期与预测窗口映射 JSON', '表达式与配置分离')),
      datasetFamily: field('所属数据集家族标识（须与 Factor 与 ValidationSplit 严格一致）', shortText, true, ui('数据集家族', 'PIT 与源码血缘')),
      codeRepo: field('因子实现代码仓库（如 proerror77/monday-foundry-solution）', shortText, true, ui('代码仓库', 'PIT 与源码血缘')),
      codeCommitSha: field('因子实现 Git Commit SHA（7-64 位小写十六进制）', { type: 'string', pattern: '^[a-f0-9]{7,64}$' }, true, ui('代码 Commit SHA', 'PIT 与源码血缘')),
      codePath: field('因子实现源码路径（如 research-pipeline/pipeline_worker_r28_xs_dl_foundry.py）', shortText, true, ui('源码文件路径', 'PIT 与源码血缘')),
      codeDigest: valueField('因子实现源码文件 SHA-256 摘要', 'Sha256Digest', true, ui('源码 SHA-256', 'PIT 与源码血缘')),
      paramsDigest: valueField('变换与参数配置 SHA-256 摘要', 'Sha256Digest', true, ui('参数配置 SHA-256', 'PIT 与源码血缘')),
      featureMatrixRef: field('特征矩阵外部引用 URI/路径（仅存引用，严禁内联原始矩阵数组）', { type: 'string', minLength: 1, maxLength: 512 }, true, ui('特征矩阵引用 URI', '引用摘要存储')),
      featureMatrixDigest: valueField('特征矩阵产物 SHA-256 摘要（仅存引用与摘要）', 'Sha256Digest', true, ui('特征矩阵 SHA-256', '引用摘要存储')),
      knownAt: sharedField('knownAt', true, ui('版本获知时间', 'PIT 与源码血缘')),
      createdAt: valueField('因子版本登记创建时间 (UTC)', 'UtcTimestamp', true, ui('创建时间', 'PIT 与源码血缘')),
      failureRationale: field('证伪失败留痕理由（仅 falsified_retained 时由独立评估官写入，不删除版本）', text, false, ui('证伪留痕说明', '评估与消费台账')),
      evaluationLedgerJson: field('受治理独立评估记录台账 JSON（保留全部支持与证伪记录及时间戳）', { type: 'string', minLength: 2, maxLength: 32768 }, false, ui('独立评估台账 JSON', '评估与消费台账')),
      admissionReviewLedgerJson: field('受治理工厂候选准入复核台账 JSON（记录累计多重检验分母、DSR、BH-FDR q 值、正交化增量价值、淘汰阶段与防自动晋升结论）', { type: 'string', minLength: 2, maxLength: 32768 }, false, ui('工厂准入复核台账 JSON', '评估与消费台账')),
      consumptionLedgerJson: field('受治理跨模型消费台账 JSON（仅存 TrainingRun / ModelArtifact URI+SHA-256 / PlaybookProgram 引用摘要）', { type: 'string', minLength: 2, maxLength: 32768 }, false, ui('跨模型消费台账 JSON', '评估与消费台账')),
      interfaces: {
        EvidenceBacked: {
          properties: {
            evidenceDigest: 'immutabilityDigest',
            knownAt: 'knownAt',
          },
          links: {},
          actions: {},
        },
      },
    }),

    researchRun,

    entity('FactorFactoryRun', '因子自动化工厂批次台账', '受治理的预算约束因子挖掘批次运行台账：冻结事前评估规则 SHA-256、硬算力与搜索预算、两阶段去重漏斗、全摩擦与正交化增量价值门禁、单调递增的累计多重检验总分母（N_cumulative）及零自动晋升准入台账', {
      id: 'factoryRunId',
      studyRef: reqRef('Study', 'factoryRuns', '所属投研课题（按课题有界收敛）', 'FactorFactoryRunStudy', ui('所属投研课题', '关联关系')),
      trainSplitRef: { ...history('ValidationSplit', '相关性去重与正交化拟合绑定的无标记 train 切分标量主键（不建无界扇出边）', 'FactorFactoryRunTrainSplit', ui('训练切分主键', '切分与规则锚点')), required: true },
      innerDevSplitRef: { ...history('ValidationSplit', '全摩擦与增量价值评估绑定的无标记 inner_dev 切分标量主键（不建无界扇出边）', 'FactorFactoryRunInnerDevSplit', ui('验证切分主键', '切分与规则锚点')), required: true },
      datasetFamily: field('所属数据集家族标识（受保护时间窗边界投影匹配键）', shortText, true, ui('数据集家族', '切分与规则锚点', { prominent: true })),
      factorFamily: field('目标因子家族标识（如 r28_xs_perp）', shortText, true, ui('因子家族', '切分与规则锚点', { prominent: true })),
      frozenRulesDigest: valueField('事前冻结评估规则契约（p3-r28-factory-rules）的规范化 SHA-256 摘要', 'Sha256Digest', true, ui('冻结规则 SHA-256', '切分与规则锚点', { prominent: true })),
      sourceShardDigest: valueField('唯一授权非封存输入数据分片的 SHA-256 摘要', 'Sha256Digest', true, ui('输入分片 SHA-256', '切分与规则锚点')),
      stopReason: field('批次运行终止原因', oneOf(
        'completed_queue', 'budget_exhausted', 'zero_candidates_after_filters', 'aborted_safety',
      ), true, ui('运行终止原因', '预算与漏斗统计', { prominent: true })),
      maxCandidatesGenerated: field('候选因子生成硬上限', count, true, ui('候选生成上限', '预算与漏斗统计')),
      maxInnerDevEvaluations: field('inner_dev 评估次数硬上限', count, true, ui('验证评估上限', '预算与漏斗统计')),
      maxCpuSeconds: field('CPU 计算耗时硬上限（秒）', number, true, ui('CPU 秒数上限', '预算与漏斗统计')),
      maxWallSeconds: field('墙钟运行耗时硬上限（秒）', number, false, ui('墙钟秒数上限', '预算与漏斗统计')),
      consumedCpuSeconds: field('实际消耗 CPU 秒数（须 <= maxCpuSeconds）', number, true, ui('实耗 CPU 秒数', '预算与漏斗统计')),
      consumedWallSeconds: field('实际消耗墙钟秒数（须 <= maxWallSeconds）', number, false, ui('实耗墙钟秒数', '预算与漏斗统计')),
      generatedCount: field('实际进入队列的候选因子总数（须 <= maxCandidatesGenerated）', count, true, ui('生成候选数', '预算与漏斗统计')),
      pitCoverageRejectedCount: field('因因果前缀不变性（PIT Lookahead）或覆盖率/退化截面被淘汰数', count, true, ui('因果与覆盖淘汰数', '预算与漏斗统计')),
      exprDedupRejectedCount: field('因逻辑定义或不可变表达式摘要精确重复被淘汰数（Stage 1 去重）', count, true, ui('表达式去重淘汰数', '预算与漏斗统计')),
      corrDedupRejectedCount: field('因 train 集截面秩相关性超阈值被淘汰数（Stage 2 去重，零 inner_dev 窥探）', count, true, ui('相关性去重淘汰数', '预算与漏斗统计')),
      innerDevEvaluatedCount: field('实际进入 inner_dev 全摩擦与增量价值评估的候选数（须 <= maxInnerDevEvaluations）', count, true, ui('实际评估候选数', '预算与漏斗统计')),
      budgetSkippedCount: field('因触达预算上限而跳过未进入 inner_dev 评估的候选数', count, true, ui('预算耗尽跳过数', '预算与漏斗统计')),
      pendingIndependentReviewCount: field('通过全部事前门禁进入待独立盲测复核（pending_independent_review）的候选数（绝不自动晋升）', count, true, ui('待独立复核候选数', '多重检验与准入结论', { prominent: true })),
      falsifiedRetainedCount: field('未通过全摩擦、增量价值或累计多重检验门禁而留痕（falsified_retained）的候选数', count, true, ui('证伪留痕候选数', '多重检验与准入结论', { prominent: true })),
      priorCumulativeTrials: field('本次运行前同数据集血缘累计历史假设评估分母（单调不减，永不归零）', count, true, ui('前序累计试错分母', '多重检验与准入结论')),
      newEvaluatedTrials: field('本次运行新增计入多重检验分母的评估次数（包含全部失败评估）', count, true, ui('新增评估试错数', '多重检验与准入结论')),
      cumulativeTrialsDenominator: field('本次运行后累计多重检验总分母（严格等于 priorCumulativeTrials + newEvaluatedTrials）', count, true, ui('累计多重检验总分母', '多重检验与准入结论', { prominent: true })),
      candidateLedgerJson: field('逐候选淘汰阶段、相关性、增量价值与多重检验审计摘要台账 JSON（禁存原始矩阵与权重）', { type: 'string', minLength: 2, maxLength: 65536 }, true, ui('候选漏斗明细台账 JSON', '审计台账与基线')),
      baselineContextJson: field('基线因子池与保留的负面模型基线上下文 JSON（如 arm0 Ridge / arm2 TCN 负向实测记录）', { type: 'string', minLength: 2, maxLength: 32768 }, false, ui('保留基线上下文 JSON', '审计台账与基线')),
      runDigest: valueField('工厂批次规范化载荷的确定性 SHA-256 幂等与完整性摘要', 'Sha256Digest', true, ui('运行完整性 SHA-256', '证据与时间')),
      knownAt: sharedField('knownAt', true, ui('系统获知时间', '证据与时间')),
      startedAt: valueField('工厂批次启动时间 (UTC)', 'UtcTimestamp', true, ui('批次启动时间', '证据与时间')),
      completedAt: valueField('工厂批次完成时间 (UTC)', 'UtcTimestamp', true, ui('批次完成时间', '证据与时间')),
      recordedBy: field('执行登记角色身份', shortText, true, ui('登记主体', '证据与时间')),
      interfaces: {
        EvidenceBacked: {
          properties: {
            evidenceDigest: 'runDigest',
            knownAt: 'knownAt',
          },
          links: {},
          actions: {},
        },
      },
    }),
  ],
);
