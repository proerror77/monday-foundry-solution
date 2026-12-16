// Risk & Governance Core Domain: RiskPolicy, RiskLimit, RiskAssessment,
// RiskApproval, RiskObservation, RiskIncident, OperationalReview.
// §7.3 invariant: governance mirror & four-eyes approvals only; hot-path hard risk stays in pure Rust.
import {
  count, derivedField, domain, entity, field, history, lifecycle, number, oneOf,
  ref, reqRef, sharedField, structField, text, valueField,
} from '../define.mjs';
import { reviewableImpl } from '../interfaces.mjs';

export const riskDomain = domain(
  'Risk',
  '风控与复核',
  'Bitemporal governance mirrors of risk policies and limits, independent assessments and four-eyes approvals, incidents, and polymorphic operational reviews',
  [
    entity('RiskPolicy', 'Risk Policy', 'Bitemporal versioned risk policy mirror; live hard limits remain authoritative inside Rust risk-control', {
      id: 'policyId',
      bitemporal: true,
      version: field('Policy version or config SHA prefix', text, true),
      scope: field('Target scope (portfolio, strategy, or runtime)', text, true),
      authority: field('Authoritative engine owning enforcement', text, true),
      validFrom: valueField('Effective start timestamp', 'UtcTimestamp'),
      validUntil: valueField('Expiration timestamp', 'UtcTimestamp'),
      limitCount: derivedField(
        'Number of RiskLimits bound to this policy',
        count,
        { op: 'linked', path: [{ link: 'limits' }], aggregate: 'count' },
      ),
    }),

    entity('RiskLimit', 'Risk Limit', 'Bitemporal structured mirror of one hard risk limit (never mutated by Foundry actions)', {
      id: 'limitId',
      bitemporal: true,
      policyRef: reqRef('RiskPolicy', 'limits', 'Owning risk policy'),
      spec: structField('Structured measure, numeric threshold, unit, and scope', 'RiskThresholdSpec', true),
      validUntil: valueField('Expiration timestamp', 'UtcTimestamp'),
    }),

    entity('RiskAssessment', 'Risk Assessment', 'Independent risk assessment binding one reconciled PortfolioSnapshot, StrategyVersion, AllocationProposal, and RiskPolicy', {
      id: 'assessmentId',
      portfolioSnapshotRef: reqRef('PortfolioSnapshot', 'assessments', 'Reconciled baseline portfolio snapshot'),
      strategyVersionRef: reqRef('StrategyVersion', 'assessments', 'Candidate strategy version'),
      allocationProposalRef: reqRef('AllocationProposal', 'assessments', 'Target allocation proposal'),
      policyRef: reqRef('RiskPolicy', 'assessments', 'Applied risk policy version'),
      artifactDigest: valueField('SHA-256 digest of evaluated runtime bundle or model artifact', 'Sha256Digest', true),
      dataAsOf: sharedField('eventAt', true),
      validUntil: valueField('Assessment expiry timestamp', 'UtcTimestamp', true),
      result: field('Independent assessment verdict', oneOf('pass', 'fail', 'unknown'), true),
      stressDrawdownPct: valueField('Worst-case stressed drawdown percentage', 'Percentage'),
      stressSummary: field('Concise stress scenario rationale', text),
      interfaces: {
        EvidenceBacked: {
          properties: {
            evidenceDigest: 'artifactDigest',
            knownAt: 'dataAsOf',
          },
          links: {},
          actions: {},
        },
      },
    }),

    entity('RiskApproval', 'Risk Approval', 'Four-eyes independent risk approval bound to exact portfolioRevision, deploymentDigest, amount, and expiry', {
      id: 'approvalId',
      assessmentRef: reqRef('RiskAssessment', 'approvals', 'Passing risk assessment'),
      approver: field('Independent approver identity (must differ from requester)', text, true),
      portfolioRevision: field('Pinned portfolio snapshot revision', text, true),
      deploymentDigest: valueField('Pinned SHA-256 deployment config/bundle digest', 'Sha256Digest', true),
      amount: field('Approved capital ceiling in portfolio base asset', number, true),
      validUntil: valueField('Approval expiration timestamp', 'UtcTimestamp', true),
      interfaces: {
        EvidenceBacked: {
          properties: { evidenceDigest: 'deploymentDigest' },
          links: {},
          actions: {},
        },
      },
    }),

    entity('RiskObservation', 'Risk Observation', 'Point-in-time risk measure reported by the native Rust risk engine or Sentinel', {
      id: 'observationId',
      deploymentRef: history('StrategyDeployment', 'Target deployment'),
      portfolioRef: history('Portfolio', 'Target portfolio'),
      measure: field('Risk metric name (e.g. drawdown_pct, daily_loss_usd, gross_exposure)', text, true),
      value: field('Numeric observed risk reading', number, true),
      state: field('Native risk engine status', oneOf('normal', 'warning', 'breached', 'halted', 'unknown'), true),
      observedAt: sharedField('eventAt', true),
      sourceSystem: sharedField('sourceSystem', true),
      interfaces: {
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

    entity('RiskIncident', 'Risk Incident', 'Governed risk incident tracking containment, mitigation, verification, and closure', {
      id: 'incidentId',
      objectScope: null,
      deploymentRef: ref('StrategyDeployment', 'riskIncidents', 'Affected strategy deployment'),
      severity: field('Incident severity', oneOf('low', 'medium', 'high', 'critical'), true),
      evidence: field('Evidence summary raising this incident', text, true),
      evidenceDigest: sharedField('evidenceDigest', false),
      state: lifecycle('RiskIncident Machinery state', [
        'Detected', 'Contained', 'Investigating', 'MitigationRequested', 'Mitigated', 'Verified', 'Closed',
      ]),
      interfaces: {
        Reviewable: reviewableImpl('reviews'),
      },
    }),

    entity('OperationalReview', 'Operational Review', 'Unified operational review record created polymorphically via Reviewable.openReview across domains', {
      id: 'reviewId',
      objectScope: null,
      targetType: field('Concrete Reviewable ObjectType reviewed', oneOf(
        'DataQualityReport', 'Opportunity', 'SearchSession', 'StrategyDeployment', 'ReconciliationCase', 'RiskIncident',
        'Position', 'Balance', 'PortfolioSnapshot',
      ), true),
      targetId: valueField('Concrete Reviewable primary key reviewed', 'EntityKey', true),
      dataQualityReportRef: ref('DataQualityReport', 'reviews', 'Reviewed data quality report'),
      opportunityRef: ref('Opportunity', 'reviews', 'Reviewed opportunity'),
      searchSessionRef: ref('SearchSession', 'reviews', 'Reviewed search session'),
      deploymentRef: ref('StrategyDeployment', 'reviews', 'Reviewed strategy deployment'),
      reconciliationCaseRef: ref('ReconciliationCase', 'reviews', 'Reviewed reconciliation case'),
      riskIncidentRef: ref('RiskIncident', 'reviews', 'Reviewed risk incident'),
      positionRef: ref('Position', 'reviews', 'Reviewed unreconciled position'),
      balanceRef: ref('Balance', 'reviews', 'Reviewed unreconciled balance'),
      portfolioSnapshotRef: ref('PortfolioSnapshot', 'reviews', 'Reviewed unreconciled portfolio snapshot'),
      status: field('Review disposition status', oneOf('pending_review', 'acknowledged', 'resolved', 'dismissed'), true),
      assessment: field('Review trigger and findings', text, true),
      recommendations: field('Actionable follow-up recommendations', text),
      openedBy: field('Principal or Automate rule that opened this review', text, true),
      openedAt: sharedField('eventAt', true),
    }),
  ],
);
