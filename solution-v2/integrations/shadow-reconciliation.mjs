// An append-only TrialReport associates observations with independent shadow
// arms. It does not replace the source trial, certify the ledger, or approve it.
import { createHash } from 'node:crypto';

const prefix = 'src:trial-report:r25-arm-v1:';
const sha = text => createHash('sha256').update(text).digest('hex');
const digest = value => typeof value === 'string' && /^[a-f0-9]{64}$/.test(value);
const fields = ['observationId', 'trialRef', 'source', 'windowFrom', 'windowTo',
  'returnSummary', 'riskSummary', 'volumeSummary', 'costSummary', 'executionQuality'];

function matches(row, claim, arm) {
  if (!row || claim.observationDigest !== sha(JSON.stringify(fields.map(k => row[k])))) return false;
  const labels = [...(row.title ?? '').matchAll(/\((arm\d+_[a-z0-9_]+)\)/g)];
  if (labels.length !== 1 || labels[0][1] !== arm) return false;
  const { processStart, asOf, runId, closedTrades, ledgerDigest } = claim;
  return processStart === row.windowFrom && asOf === row.windowTo && Date.parse(processStart) <= Date.parse(asOf)
    && runId === 'r25:' + arm + ':' + processStart && digest(ledgerDigest)
    && Number.isSafeInteger(closedTrades) && closedTrades >= 0
    && /^trades=(\d+)(?:\s|$)/.exec(row.volumeSummary)?.[1] === String(closedTrades);
}

export function shadowReconciliation(trial, version) {
  const reports = trial.reports.filter(r => r.trialReportId.startsWith(prefix));
  if (!reports.length) return null;
  const invalid = reason => ({ status: 'unresolved', reason });
  if (trial.conflictingObservationIds?.length) return invalid('conflicting_observation_owners');
  if (trial.environment !== 'shadow' || trial.versionRef !== version.versionId || !digest(version.modelDigest)) {
    return invalid('trial_identity');
  }
  const rows = new Map(trial.observations.map(row => [row.observationId, row]));
  const arms = new Map(), seen = new Set();
  let ledgerStart, evidenceDigest;
  for (const { trialReportId, trialRef, summary } of reports) {
    if (trialRef !== trial.trialId) return invalid('trial_identity');
    if (typeof summary !== 'string' || trialReportId !== prefix + sha(summary)) return invalid('report_digest');
    let report;
    try { report = JSON.parse(summary); } catch { return invalid('invalid_json'); }
    if (report?.schema !== 'monday.shadow_arm_reconciliation.v1' || JSON.stringify(report) !== summary
      || report.versionRef !== version.versionId || report.modelDigest !== version.modelDigest
      || report.clockBasis !== 'earliest_verified_process_start' || typeof report.ledgerStart !== 'string'
      || !Number.isFinite(Date.parse(report.ledgerStart))
      || !digest(report.evidenceDigest) || !Array.isArray(report.observations) || !report.observations.length
      || typeof report.arm !== 'string' || !/^arm\d+_[a-z0-9_]+$/.test(report.arm)) return invalid('report_identity');
    ledgerStart ??= report.ledgerStart;
    evidenceDigest ??= report.evidenceDigest;
    if (ledgerStart !== report.ledgerStart || evidenceDigest !== report.evidenceDigest) return invalid('inconsistent_evidence');
    if (arms.has(report.arm)) return invalid('duplicate_arm');
    const observations = [];
    for (const claim of report.observations) {
      const id = claim?.observationId;
      if (seen.has(id)) return invalid('duplicate_attribution');
      const row = rows.get(id);
      if (row?.trialRef !== trialRef || !matches(row, claim, report.arm)) return invalid('observation_mismatch');
      seen.add(id);
      observations.push({ observationId: id, runId: claim.runId, processStart: claim.processStart,
        asOf: claim.asOf, closedTrades: claim.closedTrades, ledgerDigest: claim.ledgerDigest });
    }
    // A model digest binds the version, not the scorer used by each arm.
    arms.set(report.arm, { arm: report.arm, trialReportId, modelUse: 'unverified', observations });
  }
  if (seen.size !== rows.size) return invalid('incomplete_coverage');
  const earliest = trial.observations.reduce((start, row) => Math.min(start, Date.parse(row.windowFrom)), Infinity);
  if (earliest !== Date.parse(ledgerStart)) return invalid('ledger_start');
  return { status: 'matched', evidenceDigest, ledgerStart, clockBasis: 'earliest_verified_process_start', arms: [...arms.values()] };
}
