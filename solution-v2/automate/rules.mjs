// §11 Declarative Automate rules for Monday V2.
//
// Strictly scoped to governance observation, alerting, triage and operational review:
// zero rule ever places an order, modifies live risk limits, approves a deployment, or activates/resumes trading.

export const AUTOMATE_RULES = [
  {
    name: 'ReviewActivationFailedDeployment',
    description: 'Open an OperationalReview whenever a StrategyDeployment reports ActivationFailed',
    workflow: {
      name: 'ReviewActivationFailedDeploymentWorkflow',
      description: 'Idempotently opens an OperationalReview linked to a deployment whose external activation failed',
      steps: [
        {
          name: 'OpenReview',
          action: 'OpenAutomatedOperationalReview',
          input: {
            deployment: { object: true },
            trigger: { literal: 'ActivationFailed' },
            transitionId: { property: 'lastReceiptRef' },
            reason: { literal: 'External deployment activation failed; reconcile observed runtime state before any retry.' },
            recommendations: { literal: 'Inspect external Monday executor receipt and run StartDeploymentReconciliation.' },
          },
        },
      ],
    },
    rule: {
      name: 'ReviewActivationFailedDeployment',
      query: { type: 'StrategyDeployment', where: { state: 'ActivationFailed' } },
      enabled: true,
    },
  },
  {
    name: 'EscalateUnknownDeployment',
    description: 'Open a high-severity RiskIncident whenever a StrategyDeployment enters Unknown state',
    workflow: {
      name: 'EscalateUnknownDeploymentWorkflow',
      description: 'Idempotently opens a RiskIncident in Detected state for a deployment in Unknown state',
      steps: [
        {
          name: 'OpenIncident',
          action: 'OpenAutomatedRiskIncident',
          input: {
            deployment: { object: true },
            severity: { literal: 'high' },
            evidence: { literal: 'StrategyDeployment observed state became Unknown; manual reconciliation with external runtime required.' },
          },
        },
      ],
    },
    rule: {
      name: 'EscalateUnknownDeployment',
      query: { type: 'StrategyDeployment', where: { state: 'Unknown' } },
      enabled: true,
    },
  },
  {
    name: 'AlertFailedComputeLease',
    description: 'Open an InfrastructureIncident whenever a sandbox ComputeLease enters Failed state',
    workflow: {
      name: 'AlertFailedComputeLeaseWorkflow',
      description: 'Idempotently opens an InfrastructureIncident in Detected state for a failed sandbox ComputeLease',
      steps: [
        {
          name: 'OpenInfraIncident',
          action: 'OpenAutomatedInfraIncident',
          input: {
            lease: { object: true },
            severity: { literal: 'medium' },
            evidence: { literal: 'Sandbox ComputeLease entered Failed state; verify external release and reconcile reserved budget.' },
          },
        },
      ],
    },
    rule: {
      name: 'AlertFailedComputeLease',
      query: { type: 'ComputeLease', where: { state: 'Failed' } },
      enabled: true,
    },
  },
  {
    name: 'ReviewSuspendedDeployment',
    description: 'Open an OperationalReview whenever a StrategyDeployment reaches Suspended state',
    workflow: {
      name: 'ReviewSuspendedDeploymentWorkflow',
      description: 'Idempotently opens an OperationalReview for a suspended deployment before any resume cycle',
      steps: [
        {
          name: 'OpenSuspendedReview',
          action: 'OpenAutomatedOperationalReview',
          input: {
            deployment: { object: true },
            trigger: { literal: 'Suspended' },
            transitionId: { property: 'lastReceiptRef' },
            reason: { literal: 'StrategyDeployment reached Suspended state; operational review required prior to RequestResume.' },
            recommendations: { literal: 'Review suspension receipt and obtain fresh RiskAssessment and independent RiskApproval before resuming.' },
          },
        },
      ],
    },
    rule: {
      name: 'ReviewSuspendedDeployment',
      query: { type: 'StrategyDeployment', where: { state: 'Suspended' } },
      enabled: true,
    },
  },
];
