// MondayV3 (v3.1.0) polymorphic Domain Interfaces with Chinese displayNames.
// Unifies Trend, Cross-Venue Arbitrage, HFT Market Making, On-Chain MEV, Options/Synthetics,
// and Prediction Markets under shared contracts consumed by SQL, Functions, ObjectSets, Automate, and Agents.
import { sharedField } from './define.mjs';

const refParam = {
  type: 'object',
  required: ['type', 'id'],
  additionalProperties: false,
  properties: {
    type: { type: 'string', minLength: 1, maxLength: 80 },
    id: { type: 'string', minLength: 1, maxLength: 200 },
  },
};

export const OPEN_REVIEW_INTERFACE_PARAMS = {
  type: 'object',
  required: ['reviewId', 'target', 'reason'],
  additionalProperties: false,
  properties: {
    reviewId: { type: 'string', pattern: '^[A-Za-z0-9][A-Za-z0-9._:/-]{0,199}$' },
    target: refParam,
    reason: { type: 'string', minLength: 1, maxLength: 4000 },
    recommendations: { type: 'string', minLength: 1, maxLength: 4000 },
    priority: { type: 'string', enum: ['P0', 'P1', 'P2'] },
    triggerCategory: {
      type: 'string',
      enum: [
        'partial_cost', 'leg_imbalance', 'margin_low', 'negative_markout_toxicity',
        'regime_mismatch', 'ledger_mismatch', 'oracle_rule_dispute', 'activation_failure',
        'heartbeat_lost', 'state_or_digest_drift', 'upstream_invalidation', 'transfer_corridor_paused',
        'venue_api_change', 'venue_api_surface_drift', 'promotion_velocity_lock',
        'research_hypothesis_review', 'screening_design_review', 'exploratory_recheck', 'workflow_convergence',
        'manual',
      ],
    },
    studyStage: { type: 'string', minLength: 1, maxLength: 200 },
    impactedDecision: { type: 'string', minLength: 1, maxLength: 4000 },
    verificationCondition: { type: 'string', minLength: 1, maxLength: 4000 },
    externalRef: { type: 'string', minLength: 1, maxLength: 200 },
  },
};

// DataFusion supplies $objectType on polymorphic views. Pair it with the
// implementor's actual primary key to totally order rows from different types.
const objectKey = { description: '对象主键', schema: { type: 'string' }, required: true };

export const DOMAIN_INTERFACES = [
  {
    apiName: 'ExecutionSurface',
    description: '【可执行交易面】统一抽象 CEX 订单簿、链上 AMM/CLMM 池与预测市场 CTF 盘口的时间体制与交易状态',
    properties: {
      objectKey,
      timeRegime: {
        description: '时间体制（连续毫秒撮合 vs 离散区块 Slot）',
        schema: { type: 'string', enum: ['continuous_clob', 'discrete_block', 'hybrid'] },
        required: false,
      },
      status: {
        description: '场所或市场当前可用状态',
        schema: { type: 'string' },
        required: false,
      },
    },
    optionalProperties: ['timeRegime', 'status'],
    links: {},
    actions: {},
    typeClasses: [{ kind: 'role', name: 'execution-surface' }],
    renderHints: { category: 'market', prominent: true },
  },
  {
    apiName: 'Observable',
    description: '【可观测截面】任何锚定物理事件发生时间（eventAt）的市场体制、执行遥测或决策观测事实',
    properties: {
      objectKey,
      eventAt: sharedField('eventAt', true),
      knownAt: sharedField('knownAt', false),
      sourceSystem: sharedField('sourceSystem', false),
    },
    optionalProperties: ['knownAt', 'sourceSystem'],
    links: {},
    actions: {},
    typeClasses: [{ kind: 'role', name: 'observable' }],
    renderHints: { category: 'observation', prominent: true },
  },
  {
    apiName: 'EvidenceBacked',
    description: '【不可变证据锚定】任何绑定 SHA-256 原始证据摘要与获知时间（knownAt）的事实、剧本、回执或评估报告',
    properties: {
      objectKey,
      evidenceDigest: sharedField('evidenceDigest', true),
      sourceSystem: sharedField('sourceSystem', false),
      knownAt: sharedField('knownAt', false),
    },
    optionalProperties: ['sourceSystem', 'knownAt'],
    links: {},
    actions: {},
    typeClasses: [{ kind: 'role', name: 'provenance' }],
    renderHints: { category: 'provenance', prominent: true },
  },
  {
    apiName: 'PointInTimeObservation',
    description: '【严格无未来函数截面观测】同时继承 Observable(eventAt) 与 EvidenceBacked(evidenceDigest) 的严格 PIT 截面事实',
    extends: ['Observable', 'EvidenceBacked'],
    properties: {},
    optionalProperties: [],
    links: {},
    actions: {},
    typeClasses: [{ kind: 'role', name: 'pit-observation' }],
    renderHints: { category: 'observation', prominent: true },
  },
  {
    apiName: 'Reconcilable',
    description: '【可对账账本实体】跨 CEX 托管账本与多链自托管钱包参与实时账实一致性核对的保证金池、余额或头寸',
    properties: {
      objectKey,
      reconciliationStatus: sharedField('reconciliationStatus', true),
      asOf: sharedField('eventAt', true),
      nativeSource: sharedField('sourceSystem', true),
    },
    optionalProperties: [],
    links: {},
    actions: {},
    typeClasses: [{ kind: 'role', name: 'reconciliation' }],
    renderHints: { category: 'trading', prominent: true },
  },
  {
    apiName: 'RiskBearing',
    description: '【全范式风险承载实体】承载多维 Greeks、单腿/回滚风险、库存偏斜、预测事件跳变与保证金缓冲的组合、头寸组、头寸、作战令或机会',
    properties: {
      riskState: { description: '当前风险或运行健康状态', schema: { type: 'string' }, required: false },
    },
    optionalProperties: ['riskState'],
    links: {},
    actions: {},
    typeClasses: [{ kind: 'role', name: 'risk-bearing' }],
    renderHints: { category: 'risk', prominent: true },
  },
  {
    apiName: 'Reviewable',
    description: '【可挂载异常复核实体】支持通过多态 OpenOperationalReview 自动或人工挂载异常拦截与复核工单的业务实体',
    properties: {},
    optionalProperties: [],
    links: {
      reviews: { target: 'OperationalReview', cardinality: 'many', required: true },
    },
    actions: {
      openReview: {
        parameters: OPEN_REVIEW_INTERFACE_PARAMS,
        objectParameters: { target: 'Reviewable' },
        required: true,
      },
    },
    typeClasses: [{ kind: 'role', name: 'reviewable' }],
    renderHints: { category: 'governance', prominent: true },
  },
];

export const reviewableImpl = (reviewsLink = 'reviews') => ({
  properties: {},
  links: { reviews: reviewsLink },
  actions: {
    openReview: {
      action: 'OpenOperationalReview',
      parameters: {
        reviewId: 'reviewId',
        target: 'target',
        reason: 'reason',
        recommendations: 'recommendations',
        priority: 'priority',
        triggerCategory: 'triggerCategory',
        studyStage: 'studyStage',
        impactedDecision: 'impactedDecision',
        verificationCondition: 'verificationCondition',
        externalRef: 'externalRef',
      },
    },
  },
});
