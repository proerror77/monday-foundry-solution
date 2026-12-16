// Native Foundry DecisionPolicies powering closed-loop learning across
// Strategy Promotion, Capital Allocation, and Research Decisions.
// Each policy binds `DecisionLog` (implements `DecisionRecord`) to `DecisionObservation`
// (implements `DecisionOutcomeObservation`), automatically recalling prior verified lessons
// at Scenario review time and tracking post-decision outcomes via Machinery `autoObserve`.

export const DECISION_POLICIES = [
  {
    apiName: 'StrategyPromotionDecisionLoop',
    description: 'Recall prior promotion lessons during StrategyDeployment/StrategyValidation Scenario review and verify outcomes against subsequent ExecutionQualityRollup observations',
    decisionType: 'DecisionLog',
    observationType: 'DecisionObservation',
    observationSource: 'DecisionObservationSource',
    observationLink: 'observation',
    adoptedFromLink: 'adoptedFrom',
    matchFunction: 'MatchTradingDecision',
    evaluateOutcomeFunction: 'EvaluateTradingDecisionOutcome',
    maxPriorLessons: 5,
    verifyWindowSeconds: 7 * 86_400,
    autoObserve: {
      process: 'DecisionLogStateLog',
      complete: ['verified'],
      stop: ['expired'],
      maxSilenceSeconds: 7 * 86_400,
    },
    sandboxOnly: false,
  },
  {
    apiName: 'AllocationDecisionLoop',
    description: 'Track capital allocation Scenario approvals against realized PortfolioSnapshot drawdown and PnL outcomes',
    decisionType: 'DecisionLog',
    observationType: 'DecisionObservation',
    observationSource: 'DecisionObservationSource',
    observationLink: 'observation',
    adoptedFromLink: 'adoptedFrom',
    matchFunction: 'MatchTradingDecision',
    evaluateOutcomeFunction: 'EvaluateTradingDecisionOutcome',
    maxPriorLessons: 5,
    verifyWindowSeconds: 14 * 86_400,
    autoObserve: {
      process: 'DecisionLogStateLog',
      complete: ['verified'],
      stop: ['expired'],
      maxSilenceSeconds: 14 * 86_400,
    },
    sandboxOnly: false,
  },
  {
    apiName: 'ResearchDecisionLoop',
    description: 'Recall prior falsified research assumptions and verify Study direction decisions against independent EvaluationReports',
    decisionType: 'DecisionLog',
    observationType: 'DecisionObservation',
    observationSource: 'DecisionObservationSource',
    observationLink: 'observation',
    adoptedFromLink: 'adoptedFrom',
    matchFunction: 'MatchTradingDecision',
    evaluateOutcomeFunction: 'EvaluateTradingDecisionOutcome',
    maxPriorLessons: 5,
    verifyWindowSeconds: 14 * 86_400,
    autoObserve: {
      process: 'DecisionLogStateLog',
      complete: ['verified'],
      stop: ['expired'],
      maxSilenceSeconds: 14 * 86_400,
    },
    sandboxOnly: false,
  },
];
