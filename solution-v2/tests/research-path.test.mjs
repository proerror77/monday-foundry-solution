import assert from 'node:assert/strict';
import { test } from 'node:test';
import { document } from '../ontology/index.mjs';
import { researchCoverage, researchPath, researchTypes } from '../integrations/research-path.mjs';

function sample() {
  return {
    StrategyVersion: [{ versionId: 'v', proposalRef: 'proposal', evidenceRefs: ['e'] }],
    StrategyProposal: [{ proposalId: 'proposal', studyRefs: ['study'], findingRefs: ['f'], evidenceRefs: ['e2'] }],
    Finding: [{ findingId: 'f', hypothesisRef: 'h', studyRef: 'study', evidenceRefs: ['e'], verdict: 'inconclusive', markings: [] }],
    Hypothesis: [{ hypothesisId: 'h', statement: 'Test the spread', studyRef: 'study' },
      { hypothesisId: 'other', statement: 'Unrelated', studyRef: 'another' }],
    Evidence: [{ evidenceId: 'e', reportRef: 'report' }, { evidenceId: 'e2', kind: 'telemetry' }],
    BacktestReport: [{ reportId: 'report', artifactRefs: ['a'], datasetVersionRef: 'dataset', markings: [] }],
    ResearchArtifact: [{ artifactId: 'a', kind: 'backtest_report', runRef: 'r' }],
    ExperimentRun: [{ runId: 'r', experimentRef: 'x', status: 'succeeded' }],
    Experiment: [{ experimentId: 'x', planVersionRef: 'plan', datasetVersionRefs: ['input'] }],
    ResearchPlanVersion: [{ planVersionId: 'plan', studyRef: 'study', approvalState: 'approved' }],
    Study: [{ studyId: 'study', objectives: [{ metric: 'net_return' }] }],
    ResearchEvaluation: [{ evaluationId: 'eval', reportRef: 'report', conclusion: 'does_not_meet', markings: [] }],
    TrialDeployment: [{ trialId: 't', versionRef: 'v', environment: 'paper', validationRef: 'val', receiptRef: 'receipt' }],
    StrategyValidation: [{ validationId: 'val', versionRef: 'v', protocolRef: 'proto', environment: 'paper:site', state: 'PaperRunning', conclusion: 'Test the policy' }],
    ValidationProtocol: [{ protocolId: 'proto', thresholds: 'stable latency', frozenAt: '2026-08-01T00:00:00Z' }],
    PerformanceObservation: [{ observationId: 'p', trialRef: 't', windowTo: '2026-10-02T13:00:00Z', source: 'paper' }],
    TrialReport: [{ trialReportId: 'tr', trialRef: 't', summary: 'Preliminary observations' }],
  };
}
const path = records => researchPath(records.StrategyVersion[0], records);

test('query paths use registered types and separate study context from trial evidence', () => {
  for (const name of researchTypes) assert.ok(document.objectTypes.some(t => t.apiName === name), name);
  const records = sample();
  const original = structuredClone(records);
  const p = path(records);
  assert.deepEqual(records, original);
  assert.deepEqual(p.gaps, []);
  assert.deepEqual(p.evidence.map(e => e.evidenceId), ['e', 'e2']);
  assert.deepEqual(p.evidence[0].linkedFrom, [{ type: 'StrategyVersion', id: 'v' }, { type: 'Finding', id: 'f' }]);
  assert.deepEqual(p.evidence[1].linkedFrom, [{ type: 'StrategyProposal', id: 'proposal' }]);
  assert.equal(p.reports[0].artifacts[0].run.experiment.plan.studyRef, 'study');
  assert.equal(p.reports[0].evaluations[0].conclusion, 'does_not_meet');
  assert.deepEqual(p.studies[0].hypotheses, [{ hypothesisId: 'h', statement: 'Test the spread', association: 'study_context' }]);
  assert.equal(p.validations[0].protocol.thresholds, 'stable latency');
  assert.equal(p.trials[0].reports[0].summary, 'Preliminary observations');
  assert.equal(p.expectationAssessment, 'not_evaluated');
  for (const counts of Object.values(researchCoverage(records))) {
    assert.deepEqual(counts, { total: 1, resolved: 1, missing: 0 });
  }
});

test('wrong object type, absent plan and broken report references remain explicit gaps', () => {
  const rows = sample();
  rows.StrategyProposal[0].studyRefs = ['x'];
  rows.StrategyVersion[0].evidenceRefs.push('a');
  rows.BacktestReport[0].artifactRefs.push('missing');
  delete rows.Experiment[0].planVersionRef;
  const p = path(rows);
  assert.deepEqual(p.gaps.filter(g => g.reason === 'wrong_type').map(g => [g.ref, g.expectedType, g.foundTypes]), [
    ['a', 'Evidence', ['ResearchArtifact']], ['x', 'Study', ['Experiment']],
  ]);
  assert.deepEqual(p.gaps.find(g => g.ref === 'x').linkedFrom, [{ type: 'StrategyProposal', id: 'proposal' }]);
  assert.deepEqual(p.gaps.find(g => g.ref === 'a').linkedFrom, [{ type: 'StrategyVersion', id: 'v' }]);
  assert.ok(p.gaps.some(g => g.expectedType === 'ResearchPlanVersion' && g.reason === 'missing_reference'));
  assert.ok(p.gaps.some(g => g.ref === 'missing' && g.reason === 'unresolved'));
  assert.equal(p.reports[0].artifacts[0].run.experiment.plan, undefined);
  assert.equal(p.reports[0].artifacts[1].resolved, false);
  const counts = researchCoverage(rows);
  assert.equal(counts.artifactRunExperimentPlanStudy.missing, 1);
  assert.equal(counts.experimentPlan.resolved, 0);
  assert.equal(counts.runExperiment.resolved, 1);
});

test('trial joins do not use a similar version, a deployment or an unrelated validation', () => {
  const rows = sample();
  delete rows.TrialDeployment[0].validationRef;
  rows.TrialDeployment.push({ trialId: 'another', versionRef: 'v2', environment: 'shadow' });
  rows.PerformanceObservation.push(
    { observationId: 'other', trialRef: 'another' }, { observationId: 'live', deploymentRef: 't' },
    { observationId: 'earlier', trialRef: 't', windowTo: '2026-10-01T12:00:00Z', costSummary: '2 bps' });
  const p = path(rows);
  assert.equal(p.trials.length, 1);
  assert.deepEqual(p.trials[0].observations.map(o => o.observationId), ['earlier', 'p']);
  assert.equal(p.trials[0].observations[0].costSummary, '2 bps');
  assert.equal(p.trials[0].validationRef, undefined);
  assert.equal(p.validations.length, 1);
  assert.ok(p.gaps.some(g => g.reason === 'no_linked_validation_conclusion'));
  assert.ok(p.gaps.some(g => g.expectedType === 'StrategyValidation' && g.reason === 'missing_reference'));
  assert.deepEqual(researchCoverage(rows).observationTrialVersion, { total: 4, resolved: 2, missing: 2 });
  rows.TrialDeployment[0].validationRef = 'val';
  rows.StrategyValidation[0].versionRef = 'v2';
  assert.ok(path(rows).gaps.some(g => g.reason === 'validation_version_mismatch'));
  assert.deepEqual(path(rows).validations, []);
});

test('sealed findings, report results, evaluations and private properties stay out of projections', () => {
  const rows = sample();
  Object.assign(rows.BacktestReport[0], { markings: ['SEALED_HOLDOUT'], returnSummary: 'restricted',
    method: 'restricted', limitations: 'restricted', version: 'restricted' });
  rows.Experiment[0].preregisteredMetrics = 'restricted';
  Object.assign(rows.Finding[0], { markings: ['SEALED_HOLDOUT'], statement: 'restricted' });
  Object.assign(rows.PerformanceObservation[0], { password: 'restricted', source: 'paper by user@example.org' });
  rows.ResearchEvaluation[0].thresholdResults = 'restricted';
  const p = path(rows);
  assert.doesNotMatch(JSON.stringify(p), /restricted|user@example.org|does_not_meet/);
  assert.deepEqual(p.findings, [{ findingId: 'f', markings: ['SEALED_HOLDOUT'] }]);
  assert.equal(p.reports[0].evaluations[0].evaluationId, 'eval');
  assert.equal(p.reports[0].artifacts[0].run.experiment.plan.studyRef, 'study');
  assert.equal(p.reports[0].datasetVersionRef, 'dataset');
  rows.BacktestReport[0].markings = [];
  rows.ResearchEvaluation[0].markings = ['SEALED_HOLDOUT'];
  assert.deepEqual(path(rows).reports[0].evaluations[0], {
    evaluationId: 'eval', reportRef: 'report', markings: ['SEALED_HOLDOUT'],
  });
});

test('sparse evidence cannot create a false result and ambiguous duplicate IDs fail closed', () => {
  const rows = { StrategyVersion: [{ versionId: 'v' }] };
  const p = path(rows);
  assert.ok(p.gaps.some(g => g.reason === 'no_trial'));
  assert.ok(p.gaps.some(g => g.reason === 'no_study_hypothesis'));
  assert.deepEqual(researchCoverage(rows).runExperiment, { total: 0, resolved: 0, missing: 0 });
  rows.StrategyVersion.push({ versionId: 'v' });
  assert.throws(() => path(rows), /duplicate identity/);
});

test('trial validation requires a matching paper or shadow environment', () => {
  const rows = sample();
  rows.TrialDeployment[0].environment = 'shadow';
  for (const environment of [undefined, '', 'live', 'paper', 'paper:site', 'shadowy', 'shadow:']) {
    rows.StrategyValidation[0].environment = environment;
    const p = path(rows);
    assert.ok(p.gaps.some(g => g.reason === 'validation_environment_mismatch'));
    assert.ok(p.gaps.some(g => g.reason === 'no_linked_validation_conclusion'));
    assert.equal(p.validations.length, 1);
  }
  for (const environment of ['shadow', 'shadow:site']) {
    rows.StrategyValidation[0].environment = environment;
    assert.deepEqual(path(rows).gaps, []);
  }
});

test('a dual-owner observation retains both diagnostic keys but does not count as a trial outcome', () => {
  const rows = sample();
  Object.assign(rows.PerformanceObservation[0], { deploymentRef: 'd', returnSummary: 'ambiguous result' });
  const p = path(rows);
  assert.deepEqual(p.trials[0].observations, []);
  assert.deepEqual(p.gaps.find(g => g.reason === 'conflicting_observation_owners'),
    { source: 'p', reason: 'conflicting_observation_owners', trialRef: 't', deploymentRef: 'd' });
  assert.doesNotMatch(JSON.stringify(p), /ambiguous result/);
  assert.deepEqual(researchCoverage(rows).observationTrialVersion, { total: 1, resolved: 0, missing: 1 });
});
