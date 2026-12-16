// Read only the caller's visible properties. A matching title, digest or shared
// Study cannot substitute for a typed reference in a research or trial path.
import { document } from '../ontology/index.mjs';
import { sanitizeValue } from './redact.mjs';

export const researchTypes = [
  'StrategyVersion', 'StrategyProposal', 'Finding', 'Evidence', 'BacktestReport', 'ResearchArtifact',
  'ExperimentRun', 'Experiment', 'ResearchPlanVersion', 'Study', 'Hypothesis', 'ResearchEvaluation',
  'TrialDeployment', 'StrategyValidation', 'ValidationProtocol', 'PerformanceObservation', 'TrialReport', 'PromotionDecision',
];

const primary = Object.fromEntries(document.objectTypes.map(t => [t.apiName, t.primaryKey]));
const pick = (row, fields) => Object.fromEntries(fields.split(' ').filter(k => row[k] != null)
  .map(k => [k, sanitizeValue(row[k])]));
// Preserve every declared origin, even where a reference does not resolve.
function addRefs(map, sourceType, row, ids) {
  for (const id of ids ?? []) {
    if (!map.has(id)) map.set(id, []);
    map.get(id).push({ type: sourceType, id: row[primary[sourceType]] });
  }
}
const windowFields = 'windowFrom windowTo';
const sealed = row => row.markings?.includes('SEALED_HOLDOUT');
const dualOwner = row => row.trialRef != null && row.deploymentRef != null;
const trialMode = environment => typeof environment === 'string' && /^(paper|shadow)(?::[^:\s]+)*$/.exec(environment)?.[1];

function index(records) {
  const byType = {};
  for (const type of researchTypes) {
    const byId = byType[type] = new Map();
    for (const row of records[type] ?? []) {
      const id = row[primary[type]];
      if (!id || byId.has(id)) throw new Error('Missing or duplicate identity in ' + type);
      byId.set(id, row);
    }
  }
  return byType;
}

// Coverage measures reference resolution in this read, including diagnostics.
// A failed experiment can have complete lineage. It has not passed validation.
export function researchCoverage(records) {
  const byType = index(records);
  function count(from, ...steps) {
    const rows = records[from] ?? [];
    const resolved = rows.filter(row => {
      if (from === 'PerformanceObservation' && dualOwner(row)) return false;
      return steps.reduce((parent, [key, type]) => byType[type].get(parent?.[key]), row);
    }).length;
    return { total: rows.length, resolved, missing: rows.length - resolved };
  }
  const experiment = ['experimentRef', 'Experiment'], plan = ['planVersionRef', 'ResearchPlanVersion'];
  return {
    observationTrialVersion: count('PerformanceObservation', ['trialRef', 'TrialDeployment'], ['versionRef', 'StrategyVersion']),
    evaluationReport: count('ResearchEvaluation', ['reportRef', 'BacktestReport']),
    runExperiment: count('ExperimentRun', experiment),
    experimentPlan: count('Experiment', plan),
    artifactRunExperimentPlanStudy: count('ResearchArtifact', ['runRef', 'ExperimentRun'], experiment, plan, ['studyRef', 'Study']),
  };
}

export function researchPath(version, records) {
  if (!version?.versionId) throw new Error('Missing strategy version identity');
  const byType = index(records);
  const gaps = [];
  const rows = type => records[type] ?? [];
  const forVersion = type => rows(type).filter(r => r.versionRef === version.versionId);
  const gap = (source, reason) => gaps.push({ source, reason });

  function resolve(expectedType, ref, source, linkedFrom) {
    const row = byType[expectedType].get(ref);
    if (!row) {
      const foundTypes = researchTypes.filter(type => byType[type].has(ref));
      const reason = !ref ? 'missing_reference' : foundTypes.length ? 'wrong_type' : 'unresolved';
      gaps.push({ source, reason, expectedType, ref: ref ?? null, foundTypes, ...(linkedFrom && { linkedFrom }) });
    }
    return row;
  }

  const studyRefs = new Map(), evidenceRefs = new Map(), reportRefs = new Map();
  function artifactPath(id, reportId, restricted) {
    const artifact = resolve('ResearchArtifact', id, reportId);
    if (!artifact) return { artifactId: id, resolved: false };
    const path = { ...pick(artifact, restricted ? 'artifactId runRef' : 'artifactId kind digest runRef'), resolved: true };
    const run = resolve('ExperimentRun', artifact.runRef, id);
    if (!run) return path;
    path.run = pick(run, restricted ? 'runId experimentRef' : 'runId status experimentRef inputDigest');
    const exp = resolve('Experiment', run.experimentRef, run.runId);
    if (!exp) return path;
    path.run.experiment = pick(exp, restricted ? 'experimentId planVersionRef datasetVersionRefs' :
      'experimentId planVersionRef datasetVersionRefs preregisteredMetrics');
    const plan = resolve('ResearchPlanVersion', exp.planVersionRef, exp.experimentId);
    if (!plan) return path;
    path.run.experiment.plan = pick(plan, restricted ? 'planVersionId studyRef datasetVersionRefs' :
      'planVersionId version studyRef approvalState datasetVersionRefs');
    if (plan.studyRef) addRefs(studyRefs, 'ResearchPlanVersion', plan, [plan.studyRef]);
    else gap(plan.planVersionId, 'missing_plan_study');
    return path;
  }

  const proposal = resolve('StrategyProposal', version.proposalRef, version.versionId);
  addRefs(studyRefs, 'StrategyProposal', proposal, proposal?.studyRefs);
  addRefs(evidenceRefs, 'StrategyVersion', version, version.evidenceRefs);
  addRefs(evidenceRefs, 'StrategyProposal', proposal, proposal?.evidenceRefs);
  const findings = (proposal?.findingRefs ?? []).flatMap(id => {
    const finding = resolve('Finding', id, proposal.proposalId);
    if (!finding) return [];
    if (sealed(finding)) return [pick(finding, 'findingId markings')];
    if (finding.studyRef) addRefs(studyRefs, 'Finding', finding, [finding.studyRef]);
    addRefs(evidenceRefs, 'Finding', finding, finding.evidenceRefs);
    const hypothesis = resolve('Hypothesis', finding.hypothesisRef, id);
    if (hypothesis && (!finding.studyRef || hypothesis.studyRef !== finding.studyRef)) gap(id, 'hypothesis_study_mismatch');
    return [pick(finding, 'findingId studyRef hypothesisRef statement verdict limitations evidenceRefs markings')];
  });
  const evidence = [...evidenceRefs].flatMap(([id, linkedFrom]) => {
    const item = resolve('Evidence', id, linkedFrom[0].id, linkedFrom);
    if (!item) return [];
    if (item.studyRef) addRefs(studyRefs, 'Evidence', item, [item.studyRef]);
    if (item.reportRef) addRefs(reportRefs, 'Evidence', item, [item.reportRef]);
    return [{ ...pick(item, 'evidenceId kind source digest studyRef reportRef receiptRef'), linkedFrom }];
  });
  if (!evidence.length) gap(version.versionId, 'no_resolved_evidence');

  const reports = [...reportRefs].flatMap(([id, linkedFrom]) => {
    const report = resolve('BacktestReport', id, linkedFrom[0].id, linkedFrom);
    if (!report) return [];
    const restricted = sealed(report);
    const artifacts = (report.artifactRefs ?? []).map(ref => artifactPath(ref, id, restricted));
    if (!artifacts.length) gap(id, 'no_report_artifacts');
    const evaluations = rows('ResearchEvaluation').filter(e => e.reportRef === id).map(e =>
      pick(e, restricted || sealed(e) ? 'evaluationId reportRef markings' :
        'evaluationId reportRef studyRef protocolVersion conclusion thresholdResults failureReasons markings'));
    const fields = restricted ? 'reportId datasetVersionRef markings' : 'reportId version method limitations datasetVersionRef markings';
    return [{ ...pick(report, fields), linkedFrom, artifacts, evaluations }];
  });
  if (!reports.length) gap(version.versionId, 'no_linked_backtest_report');
  const studies = [...studyRefs].flatMap(([id, linkedFrom]) => {
    const study = resolve('Study', id, linkedFrom[0].id, linkedFrom);
    if (!study) return [];
    const hypotheses = rows('Hypothesis').filter(h => h.studyRef === id)
      .map(h => ({ ...pick(h, 'hypothesisId statement conditions method'), association: 'study_context' }));
    return [{ ...pick(study, 'studyId problem objectives measurement state'), linkedFrom, hypotheses }];
  });
  if (!studies.some(s => s.hypotheses.length)) gap(version.versionId, 'no_study_hypothesis');

  const validations = forVersion('StrategyValidation').map(v => {
    const protocol = resolve('ValidationProtocol', v.protocolRef, v.validationId);
    if (!protocol?.thresholds) gap(v.validationId, 'no_validation_thresholds');
    if (!protocol?.frozenAt) gap(v.validationId, 'no_protocol_freeze_evidence');
    return { ...pick(v, 'validationId versionRef proposalRef protocolRef environment state conclusion ' + windowFields),
      protocol: protocol ? pick(protocol, 'protocolId version frozenAt thresholds costs paperShadow') : null };
  });
  if (!validations.length) gap(version.versionId, 'no_version_validation');
  const promotions = forVersion('PromotionDecision').map(p =>
    pick(p, 'promotionId versionRef validationRef environment thresholds conclusion validUntil'));
  const trials = forVersion('TrialDeployment').map(t => {
    const validation = resolve('StrategyValidation', t.validationRef, t.trialId);
    if (validation && validation.versionRef !== version.versionId) gap(t.trialId, 'validation_version_mismatch');
    const mode = trialMode(validation?.environment);
    if (validation && (!mode || mode !== t.environment)) gap(t.trialId, 'validation_environment_mismatch');
    if (!validation || validation.versionRef !== version.versionId || !mode || mode !== t.environment || !validation.conclusion) {
      gap(t.trialId, 'no_linked_validation_conclusion');
    }
    const conflictingObservationIds = [];
    const observations = rows('PerformanceObservation').filter(o => {
      if (o.trialRef !== t.trialId) return false;
      if (!dualOwner(o)) return true;
      conflictingObservationIds.push(o.observationId);
      gaps.push({ source: o.observationId, reason: 'conflicting_observation_owners',
        trialRef: o.trialRef, deploymentRef: o.deploymentRef });
      return false;
    })
      .map(o => pick(o, 'observationId title trialRef source returnSummary costSummary volumeSummary riskSummary executionQuality ' + windowFields))
      .sort((a, b) => Date.parse(a.windowTo) - Date.parse(b.windowTo));
    const reports = rows('TrialReport').filter(r => r.trialRef === t.trialId)
      .map(r => pick(r, 'trialReportId trialRef summary evidenceRefs'));
    if (!observations.length) gap(t.trialId, 'no_observations');
    if (!reports.length) gap(t.trialId, 'no_trial_report');
    if (!t.receiptRef) gap(t.trialId, 'no_trial_receipt_reference');
    return { ...pick(t, 'trialId versionRef validationRef environment receiptRef ' + windowFields), observations, reports,
      ...(conflictingObservationIds.length ? { conflictingObservationIds } : {}) };
  });
  if (!trials.length) gap(version.versionId, 'no_trial');
  // TrialReport.summary is free text. Even a recorded validation conclusion
  // is not a structured comparison of each observed window to its threshold.
  return {
    proposal: proposal ? pick(proposal, 'proposalId objective status findingRefs studyRefs evidenceRefs') : null,
    findings, evidence, reports, studies, validations, trials, promotions, gaps,
    expectationAssessment: 'not_evaluated',
  };
}
