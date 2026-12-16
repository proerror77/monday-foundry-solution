// Declarative Foundry operational configuration for MondayV3:
// - Pipeline Sync Schedules (replacing manual ad-hoc `run_pipeline`)
// - Data Health Checks & Quarantine policies (isolating bad rows instead of dropping whole domains)
// - External TimeSeries Sync bindings (QuestDB <-> Foundry TimeSeries)
// - Semantic Search auto-indexing for institutional memory & operational reviews
// - Saved Object Sets for core trading desks and AI Agents
import { V3_DATA_HEALTH_CHECKS, V3_SOURCES, V3_TIMESERIES_SYNCS } from '../resources/sources.mjs';

export function buildV3OperationsSpec() {
  const pipelineSyncSchedules = Object.entries(V3_SOURCES).map(([objectType, cfg]) => ({
    pipeline: `${objectType}Pipeline`,
    source: `${objectType}Source`,
    domain: cfg.domain,
    cronExpression: cfg.cadenceMinutes >= 60 ? '0 * * * *' : `*/${cfg.cadenceMinutes} * * * *`,
    quarantineOnSchemaError: true,
    enabled: true,
  }));

  const semanticSearchIndexes = [
    {
      objectType: 'LearningDirective',
      fields: ['title', 'scope', 'summary', 'falsifiedClaim'],
      autoIndex: true,
      rationale: 'Enable AI Agents to semantically recall prior falsified trading assumptions',
    },
    {
      objectType: 'DecisionLog',
      fields: ['name', 'matchKey'],
      autoIndex: true,
      rationale: 'Enable semantic recall over closed-loop DecisionRecord rationale and verified lessons',
    },
    {
      objectType: 'OperationalReview',
      fields: ['title', 'assessment', 'recommendations'],
      autoIndex: true,
      rationale: 'Enable cross-domain root-cause retrieval over operational reviews',
    },
    {
      objectType: 'RiskIncident',
      fields: ['title', 'evidence'],
      autoIndex: true,
      rationale: 'Enable incident pattern matching and post-mortem search',
    },
  ];

  const savedObjectSets = [
    {
      name: 'ActiveStrategyDeployments',
      view: 'StrategyDeployment',
      query: { type: 'StrategyDeployment', where: { state: 'Active' } },
    },
    {
      name: 'UnreconciledLedgerItems',
      view: 'Reconcilable',
      query: { type: 'Reconcilable', where: { reconciliationStatus: 'mismatch' } },
    },
    {
      name: 'PendingOperationalReviews',
      view: 'OperationalReview',
      query: { type: 'OperationalReview', where: { status: 'pending_review' } },
    },
    {
      name: 'OpenClosedLoopDecisions',
      view: 'DecisionRecord',
      query: { type: 'DecisionRecord', where: { state: 'ready_for_review' } },
    },
    {
      name: 'PartialCostOpportunities',
      view: 'Opportunity',
      query: { type: 'Opportunity', where: { costCoverage: 'partial', executable: false } },
    },
  ];

  return {
    ontology: 'MondayV3',
    version: '3.0.2',
    pipelineSyncSchedules,
    dataHealthChecks: V3_DATA_HEALTH_CHECKS,
    timeSeriesSyncs: V3_TIMESERIES_SYNCS,
    semanticSearchIndexes,
    savedObjectSets,
  };
}
