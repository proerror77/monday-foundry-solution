// MondayV3 Declarative Automate Rules.
// Exercises native Interface-level rule queries (`Reconcilable`) plus structured metric &
// Machinery ProcessLog triggers — zero rule ever places an order, mutates live risk limits,
// or activates/resumes trading (§7.3 invariant).

export const V3_AUTOMATE_RULES = [
  {
    name: 'ReviewUnreconciledLedgerState',
    description: 'Interface-level rule: monitor all Reconcilable objects (Position, Balance, PortfolioSnapshot) for exchange mismatches',
    workflow: {
      name: 'ReviewUnreconciledLedgerStateWorkflow',
      description: 'Record an OperationalReview whenever any Reconcilable ledger item reports reconciliationStatus=mismatch',
      steps: [
        {
          name: 'OpenMismatchReview',
          action: 'OpenOperationalReview',
          input: {
            reviewId: { literal: 'auto-review:reconciliation-mismatch:' },
            target: { object: true },
            reason: { literal: 'Reconcilable ledger projection reported exchange mismatch; investigate before approving allocations or deployments.' },
            recommendations: { literal: 'Inspect AccountLedgerProjectionV1 sequence and open or update a ReconciliationCase.' },
          },
        },
      ],
    },
    rule: {
      name: 'ReviewUnreconciledLedgerState',
      query: { type: 'Reconcilable', where: { reconciliationStatus: 'mismatch' } },
      enabled: true,
    },
  },
  {
    name: 'ReviewPartialCostOpportunity',
    description: 'Open an idempotent OperationalReview whenever a non-executable Opportunity has partial cost coverage',
    workflow: {
      name: 'ReviewPartialCostOpportunityWorkflow',
      description: 'Keep the Opportunity immutable and open a polymorphic Reviewable operational review',
      steps: [
        {
          name: 'OpenCostReview',
          action: 'OpenOperationalReview',
          input: {
            reviewId: { literal: 'auto-review:opportunity-partial-cost:' },
            target: { object: true },
            reason: { literal: 'Opportunity carries costCoverage=partial and executable=false; verify missing fees, gas, or inclusion assumptions.' },
            recommendations: { literal: 'Run SimulateOpportunitySensitivity and verify complete cost coverage before any study promotion.' },
          },
        },
      ],
    },
    rule: {
      name: 'ReviewPartialCostOpportunity',
      query: { type: 'Opportunity', where: { costCoverage: 'partial', executable: false } },
      enabled: true,
    },
  },
  {
    name: 'ReviewFailedDataQuality',
    description: 'Open a polymorphic OperationalReview whenever a DataQualityReport fails',
    workflow: {
      name: 'ReviewFailedDataQualityWorkflow',
      description: 'Attach a pending OperationalReview to the failing DataQualityReport without granting holdout access',
      steps: [
        {
          name: 'OpenQualityReview',
          action: 'OpenOperationalReview',
          input: {
            reviewId: { literal: 'auto-review:data-quality-fail:' },
            target: { object: true },
            reason: { literal: 'DataQualityReport failed completeness, gap, or clock-consistency gate.' },
            recommendations: { literal: 'Inspect DataQualityMetrics struct and quarantine incomplete dataset windows.' },
          },
        },
      ],
    },
    rule: {
      name: 'ReviewFailedDataQuality',
      query: { type: 'DataQualityReport', where: { result: 'fail' } },
      enabled: true,
    },
  },
  {
    name: 'ReviewDeploymentActivationFailure',
    description: 'Open an OperationalReview whenever StrategyDeploymentStateLog records ActivationFailed',
    workflow: {
      name: 'ReviewDeploymentActivationFailureWorkflow',
      description: 'Link an OperationalReview to a deployment transition entering ActivationFailed',
      steps: [
        {
          name: 'StartReconciliation',
          action: 'StartDeploymentReconciliation',
          input: {
            deployment: { object: true },
          },
        },
      ],
    },
    rule: {
      name: 'ReviewDeploymentActivationFailure',
      query: { type: 'StrategyDeployment', where: { state: 'ActivationFailed' } },
      enabled: true,
    },
  },
  {
    name: 'ReviewSuspendedDeployment',
    description: 'Open a polymorphic OperationalReview whenever a StrategyDeployment enters Suspended state',
    workflow: {
      name: 'ReviewSuspendedDeploymentWorkflow',
      description: 'Attach an operational review prior to any RequestResume cycle',
      steps: [
        {
          name: 'OpenSuspensionReview',
          action: 'OpenOperationalReview',
          input: {
            reviewId: { literal: 'auto-review:deployment-suspended:' },
            target: { object: true },
            reason: { literal: 'StrategyDeployment reached Suspended state; operational review and fresh four-eyes risk approval required prior to RequestResume.' },
            recommendations: { literal: 'Verify host suspension receipt and ExecutionQualityRollup markouts before resuming.' },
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
  {
    name: 'ReviewUnknownDeploymentState',
    description: 'Open an OperationalReview whenever a StrategyDeployment enters Unknown observed state',
    workflow: {
      name: 'ReviewUnknownDeploymentStateWorkflow',
      description: 'Flag Unknown observed deployment state for immediate out-of-band host reconciliation',
      steps: [
        {
          name: 'OpenUnknownStateReview',
          action: 'OpenOperationalReview',
          input: {
            reviewId: { literal: 'auto-review:deployment-unknown:' },
            target: { object: true },
            reason: { literal: 'StrategyDeployment observed state became Unknown; manual reconciliation with host runtime required.' },
            recommendations: { literal: 'Verify host process identity and run StartDeploymentReconciliation.' },
          },
        },
      ],
    },
    rule: {
      name: 'ReviewUnknownDeploymentState',
      query: { type: 'StrategyDeployment', where: { state: 'Unknown' } },
      enabled: true,
    },
  },
];
