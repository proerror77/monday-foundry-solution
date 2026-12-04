// How the V1 research ledger maps into V2. The mapping is the contract; the migration itself runs later, in an isolated
// ledger, and keeps every source identity. No history becomes approved, active or passed by being migrated.
export const TYPES = {
  Market: { to: 'Dataset', note: 'a venue and product line whose data is looked at together' },
  MarketMonth: { to: ['DataExposureRecord', 'ValidationSplit'], note: 'days that were looked at become exposure ranges; days claimed for a holdout become a frozen holdout split' },
  Study: { to: 'Study', states: { planned: 'Planning', running: 'Executing', reported: 'Concluded', superseded: 'Stopped' } },
  Exposure: { to: 'DataExposureRecord', note: 'never removed; a later look keeps its own record' },
  HoldoutClaim: { to: 'ValidationSplit', note: 'role holdout and frozen; a disputed or broken claim keeps its exposure records, and its days are never untouched again' },
  Hypothesis: { to: 'Hypothesis' },
  CostModel: { to: ['Study.measurement', 'BacktestReport.costSummary'], note: 'costs are how an objective is measured, not a business object' },
  Finding: { to: 'Finding', keeps: ['markings'] },
  Dataset: { to: 'DatasetVersion', note: 'a frozen, content-addressed input is a snapshot' },
  Evidence: { to: 'Evidence' },
};

/** Markings keep their meaning and travel with what they protect. */
export const MARKINGS = { FOLD_VALIDATION: 'FOLD_VALIDATION', SEALED_HOLDOUT: 'SEALED_HOLDOUT' };

/** Who did what in V1, and who does it in V2. Nobody gains a marking by moving. */
export const ROLES = {
  operator: { to: 'operator' },
  'study-runner': { to: ['research-agent', 'independent-evaluator'], note: 'running approved experiments is the research agent; reading marked outcomes is the evaluator' },
  'research-agent': { to: 'research-agent', note: 'generates candidates; sees no marked outcome' },
};
