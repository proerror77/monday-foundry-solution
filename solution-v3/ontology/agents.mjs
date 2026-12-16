// MondayV3 Trading-Native AgentProfiles.
// Every AgentProfile explicitly declares `interfaces` alongside `objects`, `functions`, `actions`, and `instructions`
// so AI Agents and AI FDE can discover polymorphic trading capabilities natively.

export const V3_AGENT_PROFILES = [
  {
    apiName: 'MarketIntelligenceAgent',
    terms: ['market', 'venue', 'instrument', 'observation', 'opportunity', 'spread', 'cex', 'dex', 'prediction', 'cost'],
    objects: ['Asset', 'BlockchainNetwork', 'AssetRepresentation', 'ExecutionVenue', 'ProtocolDeployment', 'Instrument', 'Market', 'MarketObservation', 'SearchSession', 'Opportunity', 'OpportunityLeg', 'OpportunitySimulation'],
    interfaces: ['Observable', 'PointInTimeObservation', 'EvidenceBacked', 'Reviewable'],
    functions: ['QueryObservableFeed', 'QueryEvidenceLineage', 'QueryOpportunityCostAudit', 'InspectObservableFreshness', 'InspectEvidenceLineage', 'SimulateOpportunitySensitivity'],
    actions: ['OpenOperationalReview', 'UpdateOpportunityCostAssumption', 'RelateV3DomainRecords'],
    instructions: [
      { function: 'QueryObservableFeed', text: 'Query Observable across all venues and run InspectObservableFreshness before comparing market prices.' },
      { function: 'SimulateOpportunitySensitivity', text: 'Run counterfactual cost/slippage stress before escalating any Opportunity; never treat executable=false quotes as tradeable.' },
      { action: 'OpenOperationalReview', text: 'Use polymorphic Reviewable.openReview to flag partial-cost or stale-quote findings.' },
    ],
  },
  {
    apiName: 'ResearchAgent',
    terms: ['study', 'research', 'plan', 'dataset', 'holdout', 'directive', 'compute', 'lease', 'budget', 'experiment'],
    objects: ['DataSource', 'Dataset', 'DatasetVersion', 'DataQualityReport', 'ValidationSplit', 'DataExposureRecord', 'Study', 'ResearchPlanVersion', 'ExperimentRun', 'ResearchArtifact', 'LearningDirective', 'ComputeLease', 'Budget'],
    interfaces: ['EvidenceBacked', 'Reviewable', 'ProcessLog', 'DecisionRecord'],
    functions: ['InspectDataWindow', 'InspectEvidenceLineage', 'InspectProcessBottlenecks', 'QueryEvidenceLineage', 'QueryProcessTransitions'],
    actions: ['CreateStudy', 'SubmitResearchPlan', 'AdvanceStudyState', 'RecordDataExposure', 'HoldComputeBudgetReservation', 'CommitComputeBudgetReservation', 'ReleaseComputeBudgetReservation', 'AdvanceComputeLeaseState', 'CreateLearningDirective', 'OpenOperationalReview'],
    instructions: [
      { function: 'InspectDataWindow', text: 'Always inspect Dataset holdout splits and prior exposures before calling RecordDataExposure.' },
      { action: 'SubmitResearchPlan', text: 'Address every active unmarked LearningDirective in addressedDirectiveRefs before executing new compute.' },
      { action: 'HoldComputeBudgetReservation', text: 'Reserve compute budget via native Foundry Action.reservation before allocating external GPU/CPU capacity.' },
    ],
  },
  {
    apiName: 'IndependentEvaluatorAgent',
    terms: ['evaluation', 'validation', 'protocol', 'paper', 'shadow', 'holdout', 'decision', 'lesson'],
    objects: ['Strategy', 'StrategyVersion', 'ValidationProtocol', 'StrategyValidation', 'EvaluationReport', 'ExecutionQualityRollup', 'DecisionLog', 'DecisionObservation', 'LearningDirective'],
    interfaces: ['EvidenceBacked', 'PointInTimeObservation', 'DecisionRecord', 'DecisionOutcomeObservation', 'ProcessLog'],
    functions: ['InspectDataWindow', 'InspectEvidenceLineage', 'MatchTradingDecision', 'EvaluateTradingDecisionOutcome', 'QueryProcessTransitions'],
    actions: ['AdvanceStrategyValidation', 'ConfirmTradingDecisionOutcome', 'CreateLearningDirective', 'ApproveScenarioReview', 'RejectScenarioReview'],
    instructions: [
      { action: 'AdvanceStrategyValidation', text: 'Verify quantitative ValidationProtocol thresholds strictly after costs before marking EligibleForPortfolioReview.' },
      { action: 'ConfirmTradingDecisionOutcome', text: 'Close every DecisionLog against independent DecisionObservation evidence to feed institutional memory.' },
    ],
  },
  {
    apiName: 'PortfolioRiskAgent',
    terms: ['portfolio', 'allocation', 'risk', 'policy', 'limit', 'approval', 'scenario', 'drawdown', 'reconciliation'],
    objects: ['Portfolio', 'TradingAccount', 'Position', 'Balance', 'PortfolioSnapshot', 'CapitalAllocation', 'AllocationProposal', 'RiskPolicy', 'RiskLimit', 'RiskAssessment', 'RiskApproval', 'RiskObservation', 'RiskIncident', 'OntologyScenario'],
    interfaces: ['RiskBearing', 'Reconcilable', 'Observable', 'EvidenceBacked', 'Reviewable', 'Scenario', 'DecisionRecord'],
    functions: ['QueryUnreconciledLedgerItems', 'QueryObservableFeed', 'InspectDeploymentReadiness', 'InspectObservableFreshness'],
    actions: ['AdvanceAllocationProposal', 'ApproveDeployment', 'AdvanceRiskIncident', 'OpenOperationalReview', 'SubmitScenarioReview', 'SubmitScenarioReviewForMerge', 'ApproveScenarioReview', 'ApproveAndMergeScenarioReview', 'RejectScenarioReview', 'ApplyAllocationScenario', 'ApplyRiskPolicyScenario'],
    instructions: [
      { function: 'QueryUnreconciledLedgerItems', text: 'Block capital allocation or deployment approval whenever Reconcilable items show mismatch or pending status.' },
      { action: 'ApplyAllocationScenario', text: 'Model capital allocation changes inside an isolated Scenario and merge only after independent ScenarioReview approval.' },
      { action: 'ApproveDeployment', text: 'Enforce strict four-eyes separation; Foundry never mutates live Rust hard limits.' },
    ],
  },
  {
    apiName: 'StrategyDeploymentAgent',
    terms: ['deployment', 'activate', 'suspend', 'retire', 'resume', 'receipt', 'runtime', 'version'],
    objects: ['Strategy', 'StrategyVersion', 'StrategyValidation', 'StrategyDeployment', 'ExecutionReceipt', 'TradingRuntime', 'ExecutionQualityRollup', 'OntologyScenario'],
    interfaces: ['RiskBearing', 'Reviewable', 'EvidenceBacked', 'ProcessLog', 'Scenario'],
    functions: ['QueryActiveDeployments', 'QueryProcessTransitions', 'InspectDeploymentReadiness', 'InspectProcessBottlenecks'],
    actions: [
      'SubmitDeploymentForRisk', 'SubmitDeploymentForApproval', 'ActivateStrategy',
      'RecordExecutionReceipt', 'RecordDeploymentActivated', 'RecordDeploymentActivationFailed',
      'RequestSuspendDeployment', 'RecordDeploymentSuspended', 'RequestResume',
      'RequestRetireDeployment', 'RecordDeploymentRetired', 'StartDeploymentReconciliation',
      'ResolveDeploymentReconciliation', 'BlockOrCancelDeployment', 'OpenOperationalReview',
    ],
    instructions: [
      { function: 'InspectDeploymentReadiness', text: 'Inspect deployment readiness before recording desired state transitions; pull-only monday-executor owns host execution.' },
      { action: 'RequestResume', text: 'Resuming a Suspended deployment structurally re-enters AwaitingPortfolioRisk for fresh four-eyes approval.' },
    ],
  },
  {
    apiName: 'TradingOperationsAgent',
    terms: ['order', 'fill', 'position', 'balance', 'rollup', 'markout', 'health', 'reconciliation', 'incident', 'review'],
    objects: ['TradingRuntime', 'Portfolio', 'TradingAccount', 'Position', 'Balance', 'PortfolioSnapshot', 'Order', 'Fill', 'ExecutionQualityRollup', 'ExecutionHealthObservation', 'ReconciliationCase', 'OperationalReview', 'RiskIncident'],
    interfaces: ['Observable', 'PointInTimeObservation', 'Reconcilable', 'Reviewable', 'EvidenceBacked', 'ProcessLog'],
    functions: ['QueryObservableFeed', 'QueryUnreconciledLedgerItems', 'QueryActiveDeployments', 'QueryProcessTransitions', 'InspectObservableFreshness', 'InspectProcessBottlenecks'],
    actions: ['AdvanceReconciliationCase', 'OpenOperationalReview', 'StartDeploymentReconciliation', 'ResolveDeploymentReconciliation', 'RecordExecutionReceipt', 'RelateV3DomainRecords'],
    instructions: [
      { function: 'QueryUnreconciledLedgerItems', text: 'Triage any unreconciled Position, Balance, or PortfolioSnapshot via ReconciliationCase and OperationalReview.' },
      { function: 'InspectProcessBottlenecks', text: 'Audit ProcessLog transitions for ActivationFailed, Unknown, or SLA-breaching states across all workflows.' },
    ],
  },
];
