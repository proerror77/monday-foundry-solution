// MondayV3 polymorphic Domain Interfaces.
// Every interface has >= 2 concrete implementing ObjectTypes and real SQL/Function/Action/Automate/Agent consumers.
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
  },
};

export const DOMAIN_INTERFACES = [
  {
    apiName: 'Observable',
    description: 'Any market, execution, risk, or portfolio observation anchored to an event timestamp',
    properties: {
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
    description: 'Any fact, artifact, evaluation, receipt, or approval cryptographically bound to immutable source evidence',
    properties: {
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
    description: 'Strict PIT observation inheriting both Observable (eventAt) and EvidenceBacked (evidenceDigest)',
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
    description: 'Any account-ledger projection subject to exchange reconciliation verification',
    properties: {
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
    description: 'Any portfolio, strategy deployment, or allocation proposal carrying governed risk exposure',
    properties: {
      riskState: { description: 'Current operational or governance risk state', schema: { type: 'string' }, required: false },
    },
    optionalProperties: ['riskState'],
    links: {},
    actions: {},
    typeClasses: [{ kind: 'role', name: 'risk-bearing' }],
    renderHints: { category: 'risk', prominent: true },
  },
  {
    apiName: 'Reviewable',
    description: 'Any object that can accumulate governed OperationalReview records via the polymorphic OpenOperationalReview action',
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

/** Helper for binding the standard Reviewable interface on concrete ObjectTypes. */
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
      },
    },
  },
});
