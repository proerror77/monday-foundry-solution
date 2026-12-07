// Risk: whether portfolios and strategies keep to policy, and when to intervene. Real-time protection stays native.
import { domain, entity, field, history, instant, lifecycle, number, oneOf, ref, refs, sha256, text } from '../define.mjs';

export const risk = domain('Risk', '风险', 'Whether portfolios and strategies keep to risk policy, and when to intervene', [
  entity('RiskPolicy', 'Risk Policy', 'A versioned risk policy: what it applies to, its thresholds, who may set it, and how long it holds', {
    id: 'policyId',
    version: field('Version', text, true), scope: field('What it applies to', text, true), authority: field('Who may set it', text, true),
    validFrom: field('Valid from', instant), validUntil: field('Valid until', instant),
  }),
  entity('RiskLimit', 'Risk Limit', 'One limit of a policy: what it applies to, the measure, the threshold and who may set it', {
    id: 'limitId',
    policyRef: ref('RiskPolicy', 'limits', 'Policy'), scope: field('What it applies to', text, true), measure: field('Measure', text, true),
    threshold: field('Threshold', number, true), unit: field('Unit'), validUntil: field('Valid until', instant),
  }),
  entity('RiskAssessment', 'Risk Assessment', 'A portfolio snapshot, a candidate version, an allocation and a policy version, assessed: pass, fail or unknown, and until when', {
    id: 'assessmentId',
    portfolioSnapshotRef: ref('PortfolioSnapshot', 'assessments', 'Snapshot'), strategyVersionRef: ref('StrategyVersion', 'assessments', 'Version'),
    allocationProposalRef: ref('AllocationProposal', 'assessments', 'Allocation proposal'), policyRef: ref('RiskPolicy', 'assessments', 'Policy version'),
    artifactDigest: field('Digest of the strategy artifact', sha256), dataAsOf: field('Data as of', instant, true),
    result: field('Result', oneOf('pass', 'fail', 'unknown'), true), validUntil: field('Valid until', instant, true), evidenceRefs: refs('Evidence', 'riskAssessments', 'Evidence'),
  }),
  entity('StressTestReport', 'Stress Test Report', 'Assumptions, shocks, results and model version of a stress test', {
    id: 'reportId',
    assessmentRef: ref('RiskAssessment', 'stressTests', 'Assessment'), assumptions: field('Assumptions', text, true), scenarios: field('Shocks'),
    results: field('Results'), modelVersion: field('Model version'), evidenceRefs: refs('Evidence', 'stressTests', 'Evidence'),
  }),
  entity('RiskApproval', 'Risk Approval', 'An independent approver approves one assessment for one portfolio revision and deployment digest, up to an amount and a time', {
    id: 'approvalId',
    assessmentRef: ref('RiskAssessment', 'approvals', 'Assessment'), approver: field('Approver', text, true),
    portfolioRevision: field('Portfolio revision', text, true), deploymentDigest: field('Deployment digest', sha256, true),
    amount: field('Amount', number, true), validUntil: field('Valid until', instant, true),
  }),
  entity('RiskObservation', 'Risk Observation', 'A risk measure the native risk engine reports: value, state, time and source', {
    id: 'observationId',
    deploymentRef: history('StrategyDeployment', 'Deployment it is about'), portfolioRef: history('Portfolio', 'Portfolio it is about'),
    measure: field('Measure', text, true), value: field('Value', number), state: field('State'),
    observedAt: field('Observed at', instant, true), source: field('Source', text, true),
  }),
  entity('RiskIncident', 'Risk Incident', 'A risk event: severity, the evidence that raised it, how it was handled, receipts and review', {
    id: 'incidentId', objectScope: null,
    severity: field('Severity', oneOf('low', 'medium', 'high', 'critical'), true), evidence: field('Evidence that raised it', text, true),
    observationRefs: refs('RiskObservation', 'incidents', 'Observations'), deploymentRef: ref('StrategyDeployment', 'riskIncidents', 'Deployment'),
    receiptRefs: refs('ExecutionReceipt', 'riskIncidents', 'Receipts of what was done'), review: field('Review'),
    state: lifecycle('Where the response stands', ['Detected', 'Contained', 'Investigating', 'MitigationRequested', 'Mitigated', 'Verified', 'Closed']),
  }),
]);
