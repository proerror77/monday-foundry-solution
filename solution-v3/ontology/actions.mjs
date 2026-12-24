// MondayV3 (v3.1.0) ActionTypes:
// - Platform Scenario review & atomic merge actions (`scenarioReviewDefinitions`)
// - Declarative `applyScenario` merge actions (Mandate & RiskPolicy counterfactual trials)
// - Declarative `createObject` actions (`CreateStudy`, `CreateLearningDirective`)
// - Polymorphic Interface actions (`OpenOperationalReview` on `Reviewable`, `ConfirmTradingDecisionOutcome` on `DecisionRecord`)
// - Controlled Brain -> Rust Mandate lifecycle & Multi-Leg PositionGroup actions
// §7.3 invariant: ZERO external dispatch effects, ZERO direct live order submission, ZERO live Rust hard-limit override.
import { scenarioReviewDefinitions } from '@mdn-foundry/engine/packages/ontology/scenario-definition.js';
import { V3_DOMAINS } from '../resources/sources.mjs';
import { OPEN_REVIEW_INTERFACE_PARAMS } from './interfaces.mjs';

const key = { type: 'string', pattern: '^[A-Za-z0-9][A-Za-z0-9._:/-]{0,199}$' };
const sha256 = { type: 'string', pattern: '^[a-f0-9]{64}$' };
const instant = { type: 'string', format: 'date-time' };
const text = { type: 'string', minLength: 1, maxLength: 4000 };
const assetCode = { type: 'string', pattern: '^[A-Za-z0-9][A-Za-z0-9._:/-]{0,119}$' };
const signedDecimal = { type: 'string', pattern: '^-?(?:0|[1-9][0-9]*)(?:\\.[0-9]+)?$', maxLength: 100 };
const uuid = { type: 'string', format: 'uuid' };
const p = (parameter) => ({ parameter });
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

const mandateTransitionAction = (apiName, description, toStates, extraProps = {}, extraObjParams = {}, criteria = []) => {
  const allowed = Array.isArray(toStates) ? toStates : [toStates];
  const singleTarget = allowed.length === 1;
  return {
    apiName,
    description,
    parameters: {
      type: 'object',
      additionalProperties: false,
      required: ['mandate', ...(singleTarget ? [] : ['toState']), ...(extraProps.receipt ? ['receipt'] : [])],
      properties: {
        mandate: objRef('TradingMandate'),
        ...(singleTarget ? {} : { toState: { type: 'string', enum: allowed } }),
        ...extraProps,
      },
    },
    objectParameters: { mandate: 'TradingMandate', ...extraObjParams },
    submissionCriteria: criteria,
    function: singleTarget ? apiName : 'TransitionTradingMandate',
    typeClasses: [{ kind: 'domain', name: 'strategy' }],
  };
};

export const V3_ACTIONS = [
  // 1. Platform Scenario review & atomic merge actions (5)
  ...scenarioReviewDefinitions,

  // 2. Domain `applyScenario` declarative merge actions (all enforce four-eyes Scenario approval!)
  {
    apiName: 'ApplyMandateScenario',
    description: '将经四眼审批通过的前线驻场作战令或可执行剧本反事实推演方案原子合并至治理层状态',
    parameters: {
      type: 'object',
      additionalProperties: false,
      required: ['scenario', 'expectedRevision'],
      properties: { scenario: uuid, expectedRevision: { type: 'integer', minimum: 1 } },
    },
    objectParameters: {},
    submissionCriteria: [{
      function: 'ScenarioIsApprovedForMerge',
      arguments: { scenario: p('scenario'), expectedRevision: p('expectedRevision') },
      message: '合并前必须先由独立审阅人完成该 Scenario 当前 revision 的四眼审批（reviewStatus=approved）',
    }],
    rules: [{
      op: 'applyScenario',
      scenario: p('scenario'),
      expectedRevision: p('expectedRevision'),
      objectTypes: ['PlaybookProgram', 'TradingMandate'],
      linkTypes: [
        'PlaybookProgramUnderlyings',
        'PlaybookProgramDirectives',
        'TradingMandateProgram',
        'TradingMandatePortfolio',
        'TradingMandateRiskPolicy',
        'TradingMandateMarkets',
        'TradingMandateMarginAccounts',
        'TradingMandateLastReceipt',
        'TradingMandateLastTelemetry',
      ],
    }],
    result: { type: 'OntologyScenario', id: p('scenario') },
    typeClasses: [{ kind: 'action-kind', name: 'scenario-merge' }],
    renderHints: { category: 'scenario', confirmRequired: true },
  },
  {
    apiName: 'ApplyRiskPolicyScenario',
    description: '将经四眼审批通过的风控契约反事实推演方案原子合并至治理镜像层（不越权直接修改运行中 Rust 热路径内存限额）',
    parameters: {
      type: 'object',
      additionalProperties: false,
      required: ['scenario', 'expectedRevision'],
      properties: { scenario: uuid, expectedRevision: { type: 'integer', minimum: 1 } },
    },
    objectParameters: {},
    submissionCriteria: [{
      function: 'ScenarioIsApprovedForMerge',
      arguments: { scenario: p('scenario'), expectedRevision: p('expectedRevision') },
      message: '合并前必须先由独立审阅人完成该 Scenario 当前 revision 的四眼审批（reviewStatus=approved）',
    }],
    rules: [{
      op: 'applyScenario',
      scenario: p('scenario'),
      expectedRevision: p('expectedRevision'),
      objectTypes: ['RiskPolicy'],
      linkTypes: [],
    }],
    result: { type: 'OntologyScenario', id: p('scenario') },
    typeClasses: [{ kind: 'action-kind', name: 'scenario-merge' }],
    renderHints: { category: 'scenario', confirmRequired: true },
  },
  {
    apiName: 'ApplyOpportunityTriageScenario',
    description: '将经四眼审阅通过的跨所套利机会会诊 Scenario 方案原子合并至治理态（严格保持 executable=false）',
    parameters: {
      type: 'object',
      additionalProperties: false,
      required: ['opportunity', 'scenarioId', 'revision'],
      properties: {
        opportunity: objRef('Opportunity'),
        scenarioId: uuid,
        revision: { type: 'integer', minimum: 1 },
      },
    },
    objectParameters: { opportunity: 'Opportunity' },
    submissionCriteria: [{
      function: 'ScenarioIsApprovedForMerge',
      arguments: { scenario: p('scenarioId'), expectedRevision: p('revision') },
      message: '合并前必须先由独立审阅人完成该 Scenario 当前 revision 的四眼审批（reviewStatus=approved）',
    }],
    rules: [{
      op: 'applyScenario',
      scenario: p('scenarioId'),
      expectedRevision: p('revision'),
      objectTypes: ['Opportunity', 'OperationalReview'],
      linkTypes: ['OperationalReviewOpportunity'],
    }],
    result: { type: 'OntologyScenario', id: p('scenarioId') },
    typeClasses: [{ kind: 'action-kind', name: 'scenario-merge' }],
    renderHints: { category: 'scenario', confirmRequired: true },
  },

  // 3. Governance creation Actions (single-writer key guard + automatic Link emission)
  {
    apiName: 'CreateStudy',
    description: '创建新的多云研究与规则进化课题（初始状态为 Proposed），强校验治理命名空间并自动建立历史教训关联边',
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
        addressedDirectiveRefs: { type: 'array', items: key },
        periodFrom: instant,
        periodTo: instant,
        inputSnapshotResourceIds: { type: 'array', items: text },
        trainingRunResourceIds: { type: 'array', items: text },
      },
    },
    objectParameters: {},
    submissionCriteria: [{
      function: 'CanCreateGovernanceRecord',
      arguments: { id: p('studyId') },
      message: 'studyId 必须属于治理可写命名空间（禁止使用 src:/sync:/ledger:/rollup:/mirror: 只读源前缀）',
    }],
    function: 'CreateStudy',
    typeClasses: [{ kind: 'action-kind', name: 'governance-create' }],
  },
  {
    apiName: 'CreateLearningDirective',
    description: '沉淀带原生机密隔离标签的历史决策教训与规则生成约束（LearningDirective），强校验治理命名空间并支持自动建立替代关系边',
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
        supersededByRef: key,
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
    submissionCriteria: [{
      function: 'CanCreateLearningDirective',
      arguments: {
        directiveId: p('directiveId'),
        dataClassification: p('dataClassification'),
        markings: p('markings'),
        supersededByRef: p('supersededByRef'),
      },
      message: 'directiveId 必须属于治理可写命名空间、markings 与 dataClassification.compartments 必须严格一致，且新建 active 教训不可自带 supersededByRef',
    }],
    function: 'CreateLearningDirective',
    typeClasses: [{ kind: 'action-kind', name: 'governance-create' }],
  },
  {
    apiName: 'TransitionLearningDirectiveStatus',
    description: '受控将历史教训指令置为 superseded 或 archived，并在替代时自动建立 LearningDirectiveSupersededBy 关系边（不再永久阻塞后续剧本登记）',
    parameters: {
      type: 'object',
      additionalProperties: false,
      required: ['directive', 'toStatus'],
      properties: {
        directive: objRef('LearningDirective'),
        toStatus: { type: 'string', enum: ['superseded', 'archived'] },
        supersededBy: objRef('LearningDirective'),
      },
    },
    objectParameters: { directive: 'LearningDirective' },
    submissionCriteria: [{
      function: 'CanTransitionLearningDirectiveStatus',
      arguments: {
        directive: p('directive'),
        toStatus: p('toStatus'),
        supersededBy: p('supersededBy'),
      },
      message: '教训指令流转非法：不可从 archived 回退，且 superseded 必须绑定存在且不同于自身的替代指令',
    }],
    function: 'TransitionLearningDirectiveStatus',
    typeClasses: [{ kind: 'domain', name: 'research' }],
  },
  {
    apiName: 'RecordProgramEvaluationAttestation',
    description: '由独立评估官在隔离盲测完成后向 PlaybookProgram 签发无泄漏放行凭证（仅写入裁定结论与 sealedEvaluationHash，不暴露盲测明细指标，彻底消除 MAC 污染与门禁盲区）',
    parameters: {
      type: 'object',
      additionalProperties: false,
      required: ['program', 'conclusion', 'evidenceDigest'],
      properties: {
        program: objRef('PlaybookProgram'),
        conclusion: { type: 'string', enum: ['meets_objectives', 'does_not_meet', 'inconclusive'] },
        sealedEvaluationHash: sha256,
        evidenceDigest: sha256,
        attestedAt: instant,
      },
    },
    objectParameters: { program: 'PlaybookProgram' },
    submissionCriteria: [{
      function: 'CanRecordProgramEvaluationAttestation',
      arguments: {
        program: p('program'),
        conclusion: p('conclusion'),
        sealedEvaluationHash: p('sealedEvaluationHash'),
      },
      message: '签发 meets_objectives 盲测凭证时必须提供有效的 64 位 SHA-256 sealedEvaluationHash，且目标剧本必须存在',
    }],
    function: 'RecordProgramEvaluationAttestation',
    typeClasses: [{ kind: 'domain', name: 'research' }],
  },
  {
    apiName: 'UpdateRiskPolicy',
    description: '在 Scenario 沙箱或治理层受控更新全范式硬风控契约镜像（严格 §7.3 治理镜像，绝不直接改写运行中 Rust 热路径内存限额）',
    parameters: {
      type: 'object',
      additionalProperties: false,
      required: ['riskPolicy', 'expectedRevision', 'version'],
      properties: {
        riskPolicy: objRef('RiskPolicy'),
        expectedRevision: { type: 'integer', minimum: 1 },
        version: text,
        maxOrderNotionalUsd: { type: 'number', exclusiveMinimum: 0 },
        maxSlippageBps: { type: 'number', minimum: 0 },
        maxAbsDeltaUsd: { type: 'number', minimum: 0 },
        maxAbsGammaUsd: { type: 'number', minimum: 0 },
        maxSingleLegUnhedgedMs: { type: 'number', minimum: 0 },
        minMarginBufferRatio: { type: 'number', exclusiveMinimum: 0 },
        maxInventorySkewRatio: { type: 'number', minimum: 0, maximum: 1 },
        maxEventJumpLossUsd: { type: 'number', minimum: 0 },
        allowCrossOracleBasis: { type: 'boolean' },
        dailyKillSwitchPct: { type: 'number', minimum: 0 },
        allowLiveExecution: { type: 'boolean' },
        validFrom: instant,
        validUntil: instant,
      },
    },
    objectParameters: { riskPolicy: 'RiskPolicy' },
    submissionCriteria: [{
      function: 'CanUpdateRiskPolicy',
      arguments: {
        riskPolicy: p('riskPolicy'),
        validFrom: p('validFrom'),
        validUntil: p('validUntil'),
      },
      message: '仅允许更新治理命名空间内的 RiskPolicy，且若同时指定 validFrom/validUntil 则必须满足 validUntil > validFrom',
    }],
    function: 'UpdateRiskPolicy',
    typeClasses: [{ kind: 'domain', name: 'risk' }],
  },
  {
    apiName: 'UpdateOpportunityCostAssumption',
    description: '在 Scenario 沙箱内更新交易机会的摩擦成本假设与成本覆盖度以做反事实对比',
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
    function: 'UpdateOpportunityCostAssumption',
    typeClasses: [{ kind: 'action-kind', name: 'counterfactual-cost-edit' }],
  },

  // 4. Polymorphic Interface Actions
  {
    apiName: 'OpenOperationalReview',
    description: '在任意实现 Reviewable 接口的业务对象上多态创建异常拦截与复核工单',
    parameters: OPEN_REVIEW_INTERFACE_PARAMS,
    objectParameters: { target: 'Reviewable' },
    submissionCriteria: [{
      function: 'CanOpenOperationalReview',
      arguments: { reviewId: p('reviewId'), target: p('target') },
      message: '目标对象必须存在并实现 Reviewable 接口，且 reviewId 必须属于治理可写命名空间',
    }],
    function: 'OpenOperationalReview',
    typeClasses: [{ kind: 'action-kind', name: 'polymorphic-interface-action' }],
    renderHints: { category: 'governance', prominent: true },
  },
  {
    apiName: 'AdvanceOperationalReview',
    description: '按 OperationalReviewLifecycle 状态机受控推进异常复核工单处置状态并记录核查意见',
    parameters: {
      type: 'object',
      additionalProperties: false,
      required: ['review', 'toStatus'],
      properties: {
        review: objRef('OperationalReview'),
        toStatus: { type: 'string', enum: ['acknowledged', 'investigating', 'mitigated', 'resolved', 'dismissed', 'hard_blocked'] },
        recommendations: text,
      },
    },
    objectParameters: { review: 'OperationalReview' },
    submissionCriteria: [{
      function: 'OperationalReviewTransitionIsValid',
      arguments: { review: p('review'), toStatus: p('toStatus') },
      message: '异常复核工单状态跃迁不符合 OperationalReviewLifecycle 状态机规则（如不可从终态回退或跳步直接关闭）',
    }],
    function: 'AdvanceOperationalReview',
  },
  {
    apiName: 'ConfirmTradingDecisionOutcome',
    description: '对照独立事后实测观测（DecisionObservation）闭环核验四眼审批决策档案（DecisionRecord）',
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
      message: '决策档案必须处于待核验状态，且观测记录的 decisionId 必须精确匹配',
    }],
    function: 'ConfirmTradingDecisionOutcome',
    typeClasses: [{ kind: 'action-kind', name: 'decision-loop-action' }],
  },

  // 5. Domain graph reconciliation, Playbook compilation & Mandate dispatch Actions
  {
    apiName: 'RelateV3DomainRecords',
    description: '幂等补齐业务域（默认仅扫描只读源投影类型以隔离机密标签）或显式指定 objectTypes（含 Study/LearningDirective/DecisionLog/OperationalReview 等治理类型）的外键关联。提供 objectIds 时，objectTypes 须指定一个类型，每批处理 1 至 32 个对象；可用 relationNames 指定关联名，additionsOnly 只补缺失关联，pruneMany 清理陈旧多值边，遇到冲突的单值关联则取消整批。',
    parameters: {
      type: 'object',
      additionalProperties: false,
      required: ['domain'],
      properties: {
        domain: { type: 'string', enum: V3_DOMAINS },
        objectTypes: { type: 'array', items: { type: 'string', minLength: 1, maxLength: 80 }, minItems: 1, uniqueItems: true },
        objectIds: { type: 'array', items: key, minItems: 1, maxItems: 32, uniqueItems: true },
        relationNames: { type: 'array', items: { type: 'string', minLength: 1, maxLength: 80 }, minItems: 1, maxItems: 32, uniqueItems: true },
        additionsOnly: { type: 'boolean' },
        pruneMany: { type: 'boolean' },
      },
    },
    objectParameters: {},
    submissionCriteria: [],
    function: 'RelateV3DomainRecords',
  },
  {
    apiName: 'RecordOpportunityTriage',
    description: '记录跨所套利或事件预测机会的风险分诊结论、拒绝原因与标准预测评估契约（严格保持 executable=false，供 Cognitive/Graph 工作流与 AI Evolve 试跑调用）',
    parameters: {
      type: 'object',
      additionalProperties: false,
      required: ['opportunity', 'riskState', 'rejectionReason'],
      properties: {
        opportunity: objRef('Opportunity'),
        riskState: { type: 'string', enum: ['bounded', 'partial_cost_unverified', 'rule_basis_exposed', 'rejected'] },
        rejectionReason: {
          type: 'string',
          enum: ['none', 'no_gross_edge', 'cost_exceeds_edge', 'thin_liquidity', 'stale_quote', 'rule_basis_mismatch'],
        },
        triageNotes: { type: 'string', minLength: 1, maxLength: 990 },
        estimatedEdgeBps: { type: 'number' },
        totalCostBps: { type: 'number', minimum: 0 },
        forecastAssessment: {
          type: 'object',
          additionalProperties: false,
          required: ['domainArchetype', 'modelId', 'marketAnchorProb', 'posteriorProb', 'windowRegime', 'invalidationShockVeto', 'recommendedExecutionTier', 'assessedAt'],
          properties: {
            domainArchetype: { type: 'string', enum: ['sports_inplay', 'weather_ensemble', 'hierarchical_tally', 'catalyst_actor', 'pre_event_parity'] },
            modelId: { type: 'string', minLength: 1, maxLength: 160 },
            modelArtifactDigest: sha256,
            marketAnchorProb: { type: 'number', minimum: 0, maximum: 1 },
            posteriorProb: { type: 'number', minimum: 0, maximum: 1 },
            uncertaintyProb: { type: 'number', minimum: 0, maximum: 1 },
            posteriorShiftBps: { type: 'number' },
            windowRegime: { type: 'string', enum: ['quiescent_safe', 'live_latency_exposed', 'frozen'] },
            invalidationShockVeto: { type: 'boolean' },
            recommendedExecutionTier: { type: 'string', enum: ['no_trade', 'maker_zero_fee_bid', 'taker_shock_snipe', 'blocked_by_gate'] },
            cancelBeforeLiveResume: { type: 'boolean' },
            causalSummary: { type: 'string', maxLength: 1000 },
            assessedAt: instant,
          },
        },
      },
    },
    objectParameters: { opportunity: 'Opportunity' },
    submissionCriteria: [],
    function: 'RecordOpportunityTriage',
    typeClasses: [{ kind: 'domain', name: 'opportunity' }],
  },
  {
    apiName: 'RecordVenueApiNoticeTriage',
    description: '登记场所外部接口变更公告的工程/运维分诊与适配状态（关闭为 mitigated/verified 时必须绑定 PR 或 Commit 引用，绝不修改上游不可变公告事实）',
    parameters: {
      type: 'object',
      additionalProperties: false,
      required: ['notice', 'mitigationStatus'],
      properties: {
        notice: objRef('VenueApiChangeNotice'),
        mitigationStatus: {
          type: 'string',
          enum: ['acknowledged', 'action_required', 'mitigated', 'not_applicable', 'verified'],
        },
        remediationRef: { type: 'string', minLength: 1, maxLength: 200 },
        triageNotes: { type: 'string', minLength: 1, maxLength: 2000 },
      },
    },
    objectParameters: { notice: 'VenueApiChangeNotice' },
    submissionCriteria: [{
      function: 'VenueApiNoticeTriageIsValid',
      arguments: {
        notice: p('notice'),
        mitigationStatus: p('mitigationStatus'),
        remediationRef: p('remediationRef'),
      },
      message: '目标公告必须存在；将变更标记为 mitigated 或 verified 时必须提供非空的 remediationRef（如 PR 或 Commit 引用）',
    }],
    function: 'RecordVenueApiNoticeTriage',
    typeClasses: [{ kind: 'domain', name: 'market' }],
  },
  {
    apiName: 'AdvanceStudyState',
    description: '按 ResearchLifecycle 状态机受控推进多云研究课题生命周期',
    parameters: {
      type: 'object',
      additionalProperties: false,
      required: ['study', 'toState'],
      properties: {
        study: objRef('Study'),
        toState: {
          type: 'string',
          enum: ['Planning', 'AwaitingPlanApproval', 'Executing', 'RunningOnCloud', 'AwaitingEvidence', 'Reviewing', 'Concluded', 'Stopped', 'Blocked'],
        },
      },
    },
    objectParameters: { study: 'Study' },
    submissionCriteria: [{
      function: 'StudyTransitionIsValid',
      arguments: { study: p('study'), toState: p('toState') },
      message: '研究课题状态跃迁不符合 ResearchLifecycle 状态机规则（终态不可逆转；从 AwaitingPlanApproval 进入 Executing/RunningOnCloud 须独立于课题 owner 四眼审批）',
    }],
    function: 'AdvanceStudyState',
  },
  {
    apiName: 'RegisterPlaybookProgram',
    description: '登记新的可执行剧本程序（受治理主键与 ProgramAddressesActiveDirectives 门禁保护，强制遵守所有生效中的无标记历史教训）',
    parameters: {
      type: 'object',
      additionalProperties: false,
      required: ['programId', 'title', 'archetype', 'paradigm', 'objective', 'codeDigest', 'legFailurePolicy', 'addressedDirectiveRefs'],
      properties: {
        programId: key,
        title: text,
        archetype: { type: 'string', enum: ['TargetExposure', 'ContinuousQuoting', 'SynchronizedMultiLeg', 'AtomicOnchain'] },
        paradigm: { type: 'string', enum: ['trend_alpha', 'cross_arb_carry', 'hft_microstructure', 'onchain_mev', 'prediction_parity', 'risk_rebalance'] },
        objective: text,
        codeDigest: sha256,
        factorAstJson: text,
        modelArtifactResourceId: text,
        toxicityGuardMode: { type: 'string', enum: ['off', 'pull_quotes', 'widen_spread', 'halt_mandate'] },
        legFailurePolicy: { type: 'string', enum: ['atomic_revert', 'ioc_unwind_immediately', 'passive_flatten', 'halt_and_alert'] },
        maxLegUnhedgedMs: { type: 'integer', minimum: 0 },
        targetUnderlyingRefs: { type: 'array', items: key },
        addressedDirectiveRefs: { type: 'array', items: key },
      },
    },
    objectParameters: {},
    submissionCriteria: [
      {
        function: 'CanCreateGovernanceRecord',
        arguments: { id: p('programId') },
        message: 'programId 必须属于治理可写命名空间（禁止使用只读源前缀）',
      },
      {
        function: 'ProgramAddressesActiveDirectives',
        arguments: { addressedDirectiveRefs: p('addressedDirectiveRefs') },
        message: '新登记的 PlaybookProgram 必须显式遵守每一条生效中的无标记 LearningDirective',
      },
    ],
    function: 'RegisterPlaybookProgram',
  },
  {
    apiName: 'CreateTradingMandate',
    description: '创建派往前端云 ECS Rust 节点的驻场作战令（shadow/paper 可建草稿或非实盘侦察态；live_small/live 强制以 Draft 草稿态创建，必须经四眼审批与盲测放行后方可激活）',
    parameters: {
      type: 'object',
      additionalProperties: false,
      required: ['mandateId', 'title', 'program', 'portfolio', 'riskPolicy', 'computeEndpointResourceId', 'environment', 'capitalAsset', 'capitalAmount', 'configDigest'],
      properties: {
        mandateId: key,
        title: text,
        program: objRef('PlaybookProgram'),
        portfolio: objRef('Portfolio'),
        riskPolicy: objRef('RiskPolicy'),
        computeEndpointResourceId: text,
        environment: { type: 'string', enum: ['shadow', 'paper', 'live_small', 'live'] },
        initialState: { type: 'string', enum: ['Draft', 'ShadowProbing', 'PaperSimulating'] },
        capitalAsset: assetCode,
        capitalAmount: signedDecimal,
        configDigest: sha256,
        targetMarketRefs: { type: 'array', items: key },
        marginAccountRefs: { type: 'array', items: key },
      },
    },
    objectParameters: { program: 'PlaybookProgram', portfolio: 'Portfolio', riskPolicy: 'RiskPolicy' },
    submissionCriteria: [{
      function: 'CanCreateTradingMandate',
      arguments: {
        mandateId: p('mandateId'),
        environment: p('environment'),
        initialState: p('initialState'),
        targetMarketRefs: p('targetMarketRefs'),
        marginAccountRefs: p('marginAccountRefs'),
      },
      message: 'mandateId 必须属于治理可写命名空间；live/live_small 档位仅允许以 Draft 草稿态创建；所引用的 Market 与 MarginAccount 必须真实存在',
    }],
    function: 'CreateTradingMandate',
  },
  {
    apiName: 'UpdateTradingMandateConfig',
    description: '在非运行态（Draft / Suspended / ActivationFailed / PausedByRegimeOrRisk）受控更新作战令环境档位、配置摘要、风控契约、授权市场与保证金池（支持在 Scenario 内发起实盘晋升）',
    parameters: {
      type: 'object',
      additionalProperties: false,
      required: ['mandate', 'expectedRevision'],
      properties: {
        mandate: objRef('TradingMandate'),
        expectedRevision: { type: 'integer', minimum: 1 },
        environment: { type: 'string', enum: ['shadow', 'paper', 'live_small', 'live'] },
        riskPolicy: objRef('RiskPolicy'),
        capitalAsset: assetCode,
        capitalAmount: signedDecimal,
        configDigest: sha256,
        targetMarketRefs: { type: 'array', items: key },
        marginAccountRefs: { type: 'array', items: key },
      },
    },
    objectParameters: { mandate: 'TradingMandate' },
    submissionCriteria: [{
      function: 'CanUpdateTradingMandateConfig',
      arguments: {
        mandate: p('mandate'),
        riskPolicy: p('riskPolicy'),
        targetMarketRefs: p('targetMarketRefs'),
        marginAccountRefs: p('marginAccountRefs'),
      },
      message: '仅允许对治理命名空间内处于 Draft / Suspended / ActivationFailed / PausedByRegimeOrRisk 态的作战令更新配置，且引用的风控契约/市场/保证金池必须存在',
    }],
    function: 'UpdateTradingMandateConfig',
    typeClasses: [{ kind: 'domain', name: 'strategy' }],
  },
  {
    apiName: 'RecordExecutionReceipt',
    description: '记录前线 Rust 宿主机守护进程回写的验签执行回执（支持记录标量 mandateRef 归属主键，避免高频回执关系边随时间无限扇出）',
    parameters: {
      type: 'object',
      additionalProperties: false,
      required: ['receiptId', 'title', 'operationId', 'externalId', 'providerRef', 'status', 'sequence', 'observedAt', 'payloadDigest', 'verifiedSource'],
      properties: {
        receiptId: key,
        title: text,
        mandateRef: key,
        operationId: text,
        externalId: text,
        providerRef: text,
        computeEndpointResourceId: text,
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
      message: '宿主机执行回执未能通过执行器来源前缀或 SHA-256 摘要校验',
    }],
    function: 'RecordExecutionReceipt',
  },
  {
    apiName: 'RecordMandateHeartbeat',
    description: '记录前线 Rust 宿主机守护进程对运行中治理作战令的只读回读心跳（不改变状态机状态、不新增无界 ExecutionReceipt，仅刷新 observedState/observedAt/observedDigest/syncDriftStatus/heartbeatAgeSeconds）',
    parameters: {
      type: 'object',
      additionalProperties: false,
      required: ['mandate', 'operationId', 'observedState', 'observedAt', 'evidenceDigest', 'verifiedSource'],
      properties: {
        mandate: objRef('TradingMandate'),
        operationId: text,
        observedState: { type: 'string', enum: ['active', 'suspended', 'retired', 'unknown'] },
        observedAt: instant,
        observedDigest: sha256,
        evidenceDigest: sha256,
        verifiedSource: text,
      },
    },
    objectParameters: { mandate: 'TradingMandate' },
    submissionCriteria: [{
      function: 'MandateHeartbeatIsValid',
      arguments: {
        mandate: p('mandate'),
        operationId: p('operationId'),
        observedState: p('observedState'),
        observedAt: p('observedAt'),
        observedDigest: p('observedDigest'),
        evidenceDigest: p('evidenceDigest'),
        verifiedSource: p('verifiedSource'),
      },
      message: '仅允许对运行中的治理命名空间作战令（ShadowProbing/PaperSimulating/LiveGuarded）写入有效执行器前缀、时间单调且通过 SHA-256 摘要校验的只读心跳',
    }],
    function: 'RecordMandateHeartbeat',
    typeClasses: [{ kind: 'domain', name: 'strategy' }],
  },
  {
    apiName: 'ApproveMandate',
    description: '独立四眼审批通过驻场作战令（要求当前态为 AwaitingApproval，受 MandateApprovalIsEligible 门禁保护：无未决复核单、无对账差异、审批人与发起人分离）',
    parameters: {
      type: 'object',
      additionalProperties: false,
      required: ['mandate'],
      properties: { mandate: objRef('TradingMandate') },
    },
    objectParameters: { mandate: 'TradingMandate' },
    submissionCriteria: [{
      function: 'MandateApprovalIsEligible',
      arguments: { mandate: p('mandate') },
      message: '四眼审批要求：作战令必须处于 AwaitingApproval 态、审批人独立于发起人、无未关闭异常复核工单、且关联保证金池全部账实一致（reconciled）',
    }],
    function: 'ApproveMandate',
  },
  mandateTransitionAction(
    'RejectMandate',
    '驳回或撤回待审批作战令（AwaitingApproval -> Draft），重置期望态为 suspended 以便修订后重新提审',
    'Draft',
    {},
    {},
    [{
      function: 'MandateTransitionIsValid',
      arguments: { mandate: p('mandate'), action: lit('RejectMandate'), toState: lit('Draft') },
      message: '仅允许对处于 AwaitingApproval 态的作战令执行驳回或撤回（AwaitingApproval -> Draft）',
    }],
  ),
  mandateTransitionAction(
    'TransitionTradingMandate',
    '按 FrontlineMandateLifecycle 状态机受控推进或挂起前线驻场作战令状态（ShadowProbing / PaperSimulating / AwaitingApproval / PausedByRegimeOrRisk）',
    ['ShadowProbing', 'PaperSimulating', 'AwaitingApproval', 'PausedByRegimeOrRisk'],
    {},
    {},
    [{
      function: 'MandateTransitionIsValid',
      arguments: { mandate: p('mandate'), action: lit('TransitionTradingMandate'), toState: p('toState') },
      message: '作战令状态跃迁不符合 FrontlineMandateLifecycle 合法路径',
    }],
  ),
  mandateTransitionAction(
    'ActivateMandate',
    '下达激活期望态（Activating），强制要求作战令已经过四眼审批处于 Authorized 态，由前线 Rust 守护进程验签执行',
    'Activating',
    {},
    {},
    [{
      function: 'MandateCanActivate',
      arguments: { mandate: p('mandate') },
      message: '仅允许已通过四眼审批处于 Authorized 态、风控契约有效、无漂移且无未关闭异常复核单的作战令下达激活',
    }],
  ),
  mandateTransitionAction(
    'RecordMandateActivated',
    '根据宿主机验签回执确认作战令进入活跃运行态（要求前置态为 Activating、回执归属/状态/摘要/序号一致，且 live/live_small 必须 allowLiveExecution=true）',
    'LiveGuarded',
    { receipt: objRef('ExecutionReceipt') },
    { receipt: 'ExecutionReceipt' },
    [{
      function: 'MandateTransitionIsValid',
      arguments: { mandate: p('mandate'), action: lit('RecordMandateActivated'), receipt: p('receipt') },
      message: '仅允许处于 Activating 态的作战令凭匹配的宿主机激活回执确认运行，且实盘档位要求 RiskPolicy.allowLiveExecution 为 true',
    }],
  ),
  mandateTransitionAction(
    'RecordMandateActivationFailed',
    '根据宿主机回执确认作战令激活失败（要求前置态为 Activating 且回执归属与失败状态匹配）',
    'ActivationFailed',
    { receipt: objRef('ExecutionReceipt') },
    { receipt: 'ExecutionReceipt' },
    [{
      function: 'MandateTransitionIsValid',
      arguments: { mandate: p('mandate'), action: lit('RecordMandateActivationFailed'), toState: lit('ActivationFailed'), receipt: p('receipt') },
      message: '仅允许处于 Activating 态的作战令凭匹配的失败回执记录 ActivationFailed',
    }],
  ),
  mandateTransitionAction(
    'RequestSuspendMandate',
    '下达暂停期望态（SuspensionRequested）让前线 Rust 停火',
    'SuspensionRequested',
    {},
    {},
    [{
      function: 'MandateTransitionIsValid',
      arguments: { mandate: p('mandate'), action: lit('RequestSuspendMandate'), toState: lit('SuspensionRequested') },
      message: '当前作战令状态不允许发起暂停请求（需处于审批态、运行态、挂起态或激活失败态）',
    }],
  ),
  mandateTransitionAction(
    'RecordMandateSuspended',
    '根据宿主机回执确认作战令已暂停（要求前置态为 SuspensionRequested 且回执归属与停火状态匹配）',
    'Suspended',
    { receipt: objRef('ExecutionReceipt') },
    { receipt: 'ExecutionReceipt' },
    [{
      function: 'MandateTransitionIsValid',
      arguments: { mandate: p('mandate'), action: lit('RecordMandateSuspended'), toState: lit('Suspended'), receipt: p('receipt') },
      message: '仅允许处于 SuspensionRequested 态的作战令凭匹配的停火回执确认进入 Suspended',
    }],
  ),
  mandateTransitionAction(
    'RequestRetireMandate',
    '下达退役期望态（RetirementRequested）',
    'RetirementRequested',
    {},
    {},
    [{
      function: 'MandateTransitionIsValid',
      arguments: { mandate: p('mandate'), action: lit('RequestRetireMandate'), toState: lit('RetirementRequested') },
      message: '当前作战令状态不允许发起退役请求',
    }],
  ),
  mandateTransitionAction(
    'RecordMandateRetired',
    '根据宿主机回执确认作战令已退役（要求前置态为 RetirementRequested 且回执归属与退役状态匹配）',
    'Retired',
    { receipt: objRef('ExecutionReceipt') },
    { receipt: 'ExecutionReceipt' },
    [{
      function: 'MandateTransitionIsValid',
      arguments: { mandate: p('mandate'), action: lit('RecordMandateRetired'), toState: lit('Retired'), receipt: p('receipt') },
      message: '仅允许处于 RetirementRequested 态的作战令凭匹配的退役回执确认进入终态 Retired',
    }],
  ),
  {
    apiName: 'AdvancePositionGroup',
    description: '按 MultiLegPositionGroupLifecycle 状态机推进多腿协同头寸包的生命周期状态（BalancedActive / LegImbalanced / RebalancingMargin / Unwinding / Closed）',
    parameters: {
      type: 'object',
      additionalProperties: false,
      required: ['positionGroup', 'toState'],
      properties: {
        positionGroup: objRef('PositionGroup'),
        toState: { type: 'string', enum: ['BalancedActive', 'LegImbalanced', 'RebalancingMargin', 'Unwinding', 'Closed'] },
      },
    },
    objectParameters: { positionGroup: 'PositionGroup' },
    submissionCriteria: [{
      function: 'PositionGroupTransitionIsValid',
      arguments: { positionGroup: p('positionGroup'), toState: p('toState') },
      message: '多腿头寸包状态跃迁不符合 MultiLegPositionGroupLifecycle 状态机规则（如终态 Closed 不可逆转）',
    }],
    function: 'AdvancePositionGroup',
  },
];
