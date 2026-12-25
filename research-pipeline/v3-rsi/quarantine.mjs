// Quarantine and anti-leakage filters for MondayV3 Quant RSI research pipelines.
// Strictly blocks:
//   1. All SEALED_HOLDOUT / FOLD_VALIDATION marked directives, historical unmarked leaked directives
//      (gov:dir:funding-outerloop-20261223t063011z, gov:dir:funding-outerloop-20261225t014602z),
//      directives referencing contaminated R3/R4/r31-oos-30d-nov studies or splits, and any log/text
//      embedding independentHoldoutSummary / sealed-holdout / deltaVsControlBps leakage.
//   2. Any search/validation split overlapping any historical holdout/sealed_holdout split,
//      FOLD_VALIDATION split, or contaminated historical window (R3 inner_dev, R4 inner_dev, r31-oos-30d-nov).

export const QUARANTINED_DIRECTIVE_IDS = Object.freeze([
  'gov:dir:funding-outerloop-20261223t063011z',
  'gov:dir:funding-outerloop-20261225t014602z',
]);

export const QUARANTINED_STUDY_AND_SPLIT_IDS = Object.freeze([
  'gov:study:funding-carry-outerloop-20261224t014550z',
  'gov:study:funding-carry-outerloop-20261225t014602z',
  'src:split:funding-outerloop-20261224t014550z:inner-dev',
  'src:split:funding-outerloop-20261225t014602z:inner-dev',
  'src:split:r31-oos-30d-nov',
]);

export const HISTORICAL_PROTECTED_WINDOWS = Object.freeze([
  // FOLD_VALIDATION windows
  { splitId: 'src:split:r31-val-30d-oct', role: 'validation', marking: 'FOLD_VALIDATION', datasetFamily: 'monday.bybit_1m_183d.v1', rangeFrom: '2026-09-30T00:00:00.000Z', rangeTo: '2026-10-31T00:00:00.000Z' },
  { splitId: 'src:split:r31-oos-30d-nov', role: 'contaminated_inner_dev', marking: 'FOLD_VALIDATION', datasetFamily: 'monday.bybit_1m_183d.v1', rangeFrom: '2026-11-01T00:00:00.000Z', rangeTo: '2026-11-30T22:55:00.000Z' },
  { splitId: 'src:split:r31-inner-dev-dec1-7', role: 'inner_dev', marking: 'FOLD_VALIDATION', datasetFamily: 'monday.bybit_1m_dec1_7.v1', rangeFrom: '2026-12-01T00:00:00.000Z', rangeTo: '2026-12-07T14:00:00.000Z' },
  // Historical holdout & sealed_holdout windows
  { splitId: 'src:research:split:oi-vol:holdout', role: 'holdout', marking: null, datasetFamily: 'monday.binance_5m_oi_vol.v1', rangeFrom: '2026-11-01T00:00:00.000Z', rangeTo: '2026-11-30T23:59:59.000Z' },
  { splitId: 'gov:split:dec-2026-sealed-holdout', role: 'holdout', marking: 'SEALED_HOLDOUT', datasetFamily: null, rangeFrom: '2026-12-08T00:00:00.000Z', rangeTo: '2026-12-15T23:59:59.000Z' },
  { splitId: 'src:research:split:r30-l2:holdout', role: 'holdout', marking: null, datasetFamily: 'monday.bybit_l2_ofp.v1', rangeFrom: '2026-12-08T00:00:00.000Z', rangeTo: '2026-12-31T23:59:59.000Z' },
  { splitId: 'src:research:split:r30-ofp:holdout', role: 'holdout', marking: null, datasetFamily: 'monday.bybit_l2_ofp.v1', rangeFrom: '2026-12-08T00:00:00.000Z', rangeTo: '2026-12-31T23:59:59.000Z' },
  { splitId: 'src:split:r31-sealed-holdout-dec08-15', role: 'holdout', marking: 'SEALED_HOLDOUT', datasetFamily: 'monday.bybit_1m_183d.v1', rangeFrom: '2026-12-08T00:00:00.000Z', rangeTo: '2026-12-15T04:00:00.000Z' },
  // Contaminated R3/R4 inner_dev windows
  { splitId: 'src:split:funding-outerloop-20261224t014550z:inner-dev', role: 'contaminated_inner_dev', marking: null, datasetFamily: 'monday.funding_lake.v1', rangeFrom: '2026-12-20T21:43:56.103Z', rangeTo: '2026-12-22T07:43:56.103Z' },
  { splitId: 'src:split:funding-outerloop-20261225t014602z:inner-dev', role: 'contaminated_inner_dev', marking: null, datasetFamily: 'monday.funding_lake.v1', rangeFrom: '2026-12-21T09:43:49.109Z', rangeTo: '2026-12-23T01:43:49.109Z' },
  // Funding sealed_holdout windows R1..R4
  { splitId: 'src:split:funding-outerloop-20261223t063011z:sealed-holdout', role: 'sealed_holdout', marking: 'SEALED_HOLDOUT', datasetFamily: 'monday.funding_lake.v1', rangeFrom: '2026-12-22T02:28:47.439Z', rangeTo: '2026-12-23T06:28:47.439Z' },
  { splitId: 'src:split:funding-outerloop-20261223t104617z:sealed-holdout', role: 'sealed_holdout', marking: 'SEALED_HOLDOUT', datasetFamily: 'monday.funding_lake.v1', rangeFrom: '2026-12-22T04:44:48.708Z', rangeTo: '2026-12-23T10:44:48.708Z' },
  { splitId: 'src:split:funding-outerloop-20261224t014550z:sealed-holdout', role: 'sealed_holdout', marking: 'SEALED_HOLDOUT', datasetFamily: 'monday.funding_lake.v1', rangeFrom: '2026-12-22T15:43:56.103Z', rangeTo: '2026-12-24T01:43:56.103Z' },
  { splitId: 'src:split:funding-outerloop-20261225t014602z:sealed-holdout', role: 'sealed_holdout', marking: 'SEALED_HOLDOUT', datasetFamily: 'monday.funding_lake.v1', rangeFrom: '2026-12-23T09:43:49.109Z', rangeTo: '2026-12-25T01:43:49.109Z' },
]);

const QUARANTINED_DIRECTIVE_SET = new Set(QUARANTINED_DIRECTIVE_IDS);
const CONTAMINATED_REF_RE = /(?:funding-outerloop-20261224t014550z|funding-outerloop-20261225t014602z|funding-carry-outerloop-20261224t014550z|funding-carry-outerloop-20261225t014602z|r31-oos-30d-nov)/i;
const SEALED_LEAKAGE_RE = /(?:independentHoldoutSummary|sealed-holdout|SEALED_HOLDOUT|deltaVsControlBps|独立盲测[\s\S]{0,80}(?:差值=|bps)|较无引导对照组差值)/i;

export function filterEligibleDirectives(directives = [], { extraQuarantinedIds = [] } = {}) {
  const blockedIds = new Set([...QUARANTINED_DIRECTIVE_SET, ...extraQuarantinedIds]);
  const eligible = [];
  const quarantined = [];

  for (const raw of directives ?? []) {
    const props = raw?.properties ?? raw ?? {};
    const id = raw?.ref?.id ?? props.directiveId ?? raw?.id ?? '';
    const status = props.status ?? 'active';
    const marks = Array.isArray(props.markings) ? props.markings : [];
    const comps = Array.isArray(props.dataClassification?.compartments) ? props.dataClassification.compartments : [];
    const textBlob = [
      id,
      props.title,
      props.scope,
      props.summary,
      props.falsifiedClaim,
      JSON.stringify(props.metadata ?? ''),
    ].filter(Boolean).join('\n');

    if (status !== 'active') {
      quarantined.push({ directiveId: id, reason: `inactive_status:${status}` });
      continue;
    }
    if (marks.length > 0 || comps.length > 0) {
      quarantined.push({ directiveId: id, reason: 'marked_compartment_directive' });
      continue;
    }
    if (blockedIds.has(id)) {
      quarantined.push({ directiveId: id, reason: 'historical_unmarked_sealed_holdout_leak' });
      continue;
    }
    if (CONTAMINATED_REF_RE.test(textBlob)) {
      quarantined.push({ directiveId: id, reason: 'references_contaminated_study_or_split' });
      continue;
    }
    if (SEALED_LEAKAGE_RE.test(textBlob)) {
      quarantined.push({ directiveId: id, reason: 'contains_sealed_holdout_leakage_payload' });
      continue;
    }
    eligible.push({
      directiveId: id,
      title: props.title ?? '',
      scope: props.scope ?? '',
      summary: props.summary ?? '',
      falsifiedClaim: props.falsifiedClaim ?? '',
      recordedBy: props.recordedBy ?? '',
      recordedAt: props.recordedAt ?? '',
    });
  }

  return { eligible, quarantined };
}

export function assertNoContaminatedSplitWindow({
  rangeFrom,
  rangeTo,
  datasetFamily = null,
  purgeGapSeconds = 28800,
  additionalProtectedWindows = [],
  checkAllFamiliesGlobal = true,
}) {
  const reqStart = Date.parse(rangeFrom ?? '');
  const reqEnd = Date.parse(rangeTo ?? '');
  if (!Number.isFinite(reqStart) || !Number.isFinite(reqEnd) || reqStart >= reqEnd) {
    throw new Error(`Invalid split window: [${rangeFrom} .. ${rangeTo}]`);
  }
  const purgeMs = Math.max(0, Number(purgeGapSeconds ?? 28800)) * 1000;
  const allWindows = [...HISTORICAL_PROTECTED_WINDOWS, ...(additionalProtectedWindows ?? [])];
  const violations = [];

  for (const w of allWindows) {
    const fMs = Date.parse(w.rangeFrom ?? '');
    const tMs = Date.parse(w.rangeTo ?? '');
    if (!Number.isFinite(fMs) || !Number.isFinite(tMs)) continue;
    if (!checkAllFamiliesGlobal && datasetFamily && w.datasetFamily && datasetFamily !== w.datasetFamily) {
      continue;
    }
    const directOverlap = fMs <= reqEnd && tMs >= reqStart;
    const gapMs = directOverlap ? 0 : (reqStart > tMs ? (reqStart - tMs) : (fMs - reqEnd));
    const enforcePurge = ['holdout', 'sealed_holdout'].includes(w.role);
    if (directOverlap || (enforcePurge && purgeMs > 0 && gapMs < purgeMs)) {
      violations.push({
        protectedSplitId: w.splitId,
        role: w.role,
        marking: w.marking ?? null,
        datasetFamily: w.datasetFamily ?? null,
        rangeFrom: w.rangeFrom,
        rangeTo: w.rangeTo,
        violationKind: directOverlap ? 'temporal_overlap' : 'purge_gap_violation',
        gapSeconds: Math.max(0, Math.floor(gapMs / 1000)),
      });
    }
  }

  if (violations.length > 0) {
    const err = new Error(
      `Split window [${rangeFrom} .. ${rangeTo}] violates ${violations.length} protected/contaminated window(s): `
      + violations.map((v) => `${v.protectedSplitId}(${v.violationKind})`).join(', '),
    );
    err.violations = violations;
    throw err;
  }
  return { ok: true, checkedWindowCount: allWindows.length };
}

export function assertNoContaminatedInputs({
  directives = [],
  splitWindows = [],
  logPayloads = [],
  datasetFamily = null,
  purgeGapSeconds = 28800,
  additionalProtectedWindows = [],
  checkAllFamiliesGlobal = true,
  allowQuarantiningDirectives = false,
}) {
  const { eligible, quarantined } = filterEligibleDirectives(directives);
  if (!allowQuarantiningDirectives && quarantined.length > 0) {
    const err = new Error(
      `Contaminated or restricted directive(s) rejected: ${quarantined.map((q) => `${q.directiveId}(${q.reason})`).join(', ')}`,
    );
    err.quarantined = quarantined;
    throw err;
  }

  for (const sw of splitWindows ?? []) {
    assertNoContaminatedSplitWindow({
      rangeFrom: sw.rangeFrom ?? sw.from,
      rangeTo: sw.rangeTo ?? sw.to,
      datasetFamily: sw.datasetFamily ?? datasetFamily,
      purgeGapSeconds: sw.purgeGapSeconds ?? purgeGapSeconds,
      additionalProtectedWindows,
      checkAllFamiliesGlobal,
    });
  }

  for (const log of logPayloads ?? []) {
    const serialized = typeof log === 'string' ? log : JSON.stringify(log ?? '');
    if (SEALED_LEAKAGE_RE.test(serialized) || CONTAMINATED_REF_RE.test(serialized)) {
      throw new Error('Contaminated or sealed-holdout log payload detected (independentHoldoutSummary / deltaVsControlBps / contaminated split reference)');
    }
  }

  return { ok: true, eligibleDirectives: eligible, quarantinedDirectives: quarantined };
}

const FORBIDDEN_LEAKAGE_LOG_KEYS = new Set([
  'independentHoldoutSummary',
  'deltaVsControlBps',
  'sealedHoldoutDetail',
  'holdoutWinnerMetrics',
]);

export function stripSealedLeakageFromLog(obj, { maxDepth = 64 } = {}) {
  const seen = new WeakMap();
  const walk = (value, depth) => {
    if (value === null || typeof value !== 'object') return value;
    if (seen.has(value)) return seen.get(value);
    if (depth > maxDepth) return '[max_depth_exceeded]';
    if (Array.isArray(value)) {
      const out = [];
      seen.set(value, out);
      for (const item of value) {
        out.push(walk(item, depth + 1));
      }
      return out;
    }
    const out = {};
    seen.set(value, out);
    for (const [key, val] of Object.entries(value)) {
      if (FORBIDDEN_LEAKAGE_LOG_KEYS.has(key)) continue;
      out[key] = walk(val, depth + 1);
    }
    return out;
  };
  return walk(obj, 0);
}
