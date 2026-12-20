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

const mandateTransitionAction = (apiName, description, toStates, extraProps = {}, extraObjParams = {}) => {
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
    submissionCriteria: [],
    function: singleTarget ? apiName : 'TransitionTradingMandate',
    typeClasses: [{ kind: 'domain', name: 'strategy' }],
  };
};

export const V3_ACTIONS = [
  // 1. Platform Scenario review & atomic merge actions (5)
  ...scenarioReviewDefinitions,

  // 2. Domain `applyScenario` declarative merge actions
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
    submissionCriteria: [],
    rules: [{
      op: 'applyScenario',
      scenario: p('scenario'),
      expectedRevision: p('expectedRevision'),
      objectTypes: ['PlaybookProgram', 'TradingMandate'],
      linkTypes: ['TradingMandateProgram', 'TradingMandatePortfolio', 'TradingMandateRiskPolicy', 'TradingMandateMarkets', 'TradingMandateMarginAccounts'],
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
    submissionCriteria: [],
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
    submissionCriteria: [],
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

  // 3. Declarative rule-backed Actions
  {
    apiName: 'CreateStudy',
    description: '创建新的多云研究与规则进化课题（初始状态为 Proposed）',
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
    description: '沉淀带原生机密隔离标签的历史决策教训与规则生成约束（LearningDirective）',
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
    description: '推进异常复核工单处置状态并记录核查意见',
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
    submissionCriteria: [],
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
    description: '幂等补齐业务域或指定类型的外键关联。提供 objectIds 时，objectTypes 须指定一个类型，每批处理 1 至 32 个对象。此时可用 relationNames 指定关联名，additionsOnly 只补缺失关联，遇到冲突的单值关联则取消整批。',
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
      },
    },
    objectParameters: {},
    submissionCriteria: [],
    function: 'RelateV3DomainRecords',
  },
  {
    apiName: 'RecordOpportunityTriage',
    description: '记录跨所资金费率套利机会的风险分诊结论与拒绝原因（严格保持 executable=false，供 Cognitive/Graph 工作流与 AI Evolve 试跑调用）',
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
    description: '推进多云研究课题的状态机生命周期',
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
    submissionCriteria: [],
    function: 'AdvanceStudyState',
  },
  {
    apiName: 'RegisterPlaybookProgram',
    description: '登记新的可执行剧本程序（受 ProgramAddressesActiveDirectives 门禁保护，强制遵守所有生效中的无标记历史教训）',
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
    submissionCriteria: [{
      function: 'ProgramAddressesActiveDirectives',
      arguments: { addressedDirectiveRefs: p('addressedDirectiveRefs') },
      message: '新登记的 PlaybookProgram 必须显式遵守每一条生效中的无标记 LearningDirective',
    }],
    function: 'RegisterPlaybookProgram',
  },
  {
    apiName: 'CreateTradingMandate',
    description: '创建派往前端云 ECS Rust 节点的驻场作战令（初始仅允许 Shadow 侦察或 Paper 纸面验证档位）',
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
        environment: { type: 'string', enum: ['shadow', 'paper'] },
        initialState: { type: 'string', enum: ['Draft', 'ShadowProbing', 'PaperSimulating'] },
        capitalAsset: text,
        capitalAmount: text,
        configDigest: sha256,
        targetMarketRefs: { type: 'array', items: key },
        marginAccountRefs: { type: 'array', items: key },
      },
    },
    objectParameters: { program: 'PlaybookProgram', portfolio: 'Portfolio', riskPolicy: 'RiskPolicy' },
    submissionCriteria: [],
    function: 'CreateTradingMandate',
  },
  {
    apiName: 'RecordExecutionReceipt',
    description: '记录前线 Rust 宿主机守护进程回写的验签执行回执',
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
    apiName: 'ApproveMandate',
    description: '独立四眼审批通过驻场作战令（受 MandateApprovalIsEligible 门禁保护：无未决复核单、无对账差异、审批人与发起人分离）',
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
      message: '四眼审批要求：审批人必须独立于发起人、无未关闭异常复核工单、且关联保证金池全部账实一致（reconciled）',
    }],
    function: 'ApproveMandate',
  },
  mandateTransitionAction(
    'TransitionTradingMandate',
    '受控推进或挂起前线驻场作战令状态（ShadowProbing / PaperSimulating / AwaitingApproval / PausedByRegimeOrRisk）',
    ['ShadowProbing', 'PaperSimulating', 'AwaitingApproval', 'PausedByRegimeOrRisk'],
  ),
  mandateTransitionAction('ActivateMandate', '下达激活期望态（Activating），由前线 Rust 守护进程验签执行', 'Activating'),
  mandateTransitionAction(
    'RecordMandateActivated',
    '根据宿主机验签回执确认作战令进入 LiveGuarded 状态',
    'LiveGuarded',
    { receipt: objRef('ExecutionReceipt') },
    { receipt: 'ExecutionReceipt' },
  ),
  mandateTransitionAction(
    'RecordMandateActivationFailed',
    '根据宿主机回执确认作战令激活失败（ActivationFailed）',
    'ActivationFailed',
    { receipt: objRef('ExecutionReceipt') },
    { receipt: 'ExecutionReceipt' },
  ),
  mandateTransitionAction('RequestSuspendMandate', '下达暂停期望态（SuspensionRequested）让前线 Rust 停火', 'SuspensionRequested'),
  mandateTransitionAction(
    'RecordMandateSuspended',
    '根据宿主机回执确认作战令已暂停（Suspended）',
    'Suspended',
    { receipt: objRef('ExecutionReceipt') },
    { receipt: 'ExecutionReceipt' },
  ),
  mandateTransitionAction('RequestRetireMandate', '下达退役期望态（RetirementRequested）', 'RetirementRequested'),
  mandateTransitionAction(
    'RecordMandateRetired',
    '根据宿主机回执确认作战令已退役（Retired）',
    'Retired',
    { receipt: objRef('ExecutionReceipt') },
    { receipt: 'ExecutionReceipt' },
  ),
  {
    apiName: 'AdvancePositionGroup',
    description: '推进多腿协同头寸包的生命周期状态（BalancedActive / LegImbalanced / RebalancingMargin / Unwinding / Closed）',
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
    submissionCriteria: [],
    function: 'AdvancePositionGroup',
  },
];
