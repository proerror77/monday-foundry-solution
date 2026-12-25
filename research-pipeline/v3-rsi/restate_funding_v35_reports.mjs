#!/usr/bin/env node
// Immutable original preservation & audited companion restatement builder for historical
// MondayV3 v3.5 Funding Outer-Loop inner_dev EvaluationReports.
// Strictly separates Tier A (R1/R2 bit-for-bit unsealed replay <= 1.14e-13) from
// Tier B (R3/R4 unsealed train parity + model.json stress2x algebra; zero sealed shard reads).
// Default CLI mode is `--dry-run`; refuses remote/production hosts (loopback-only for local isolated replay).
import { createHash } from 'node:crypto';
import { readFileSync } from 'node:fs';
import { fileURLToPath } from 'node:url';

export const DEFAULT_RESTATEMENT_MAP_PATH = new URL('./funding-v35-restatement-map.json', import.meta.url);
export const TIER_A_CODE = 'bit_for_bit_unsealed_trade_replay';
export const TIER_B_CODE = 'unsealed_train_parity_plus_model_algebra_no_sealed_read';
const FORBIDDEN_PROD_HOST_RE = /(?:monday-control-plane-gcp)/i;
const LOOPBACK_HOSTNAMES = new Set(['127.0.0.1', 'localhost', '::1', '[::1]']);

function sha256Hex(value) {
  return createHash('sha256').update(typeof value === 'string' ? value : JSON.stringify(value)).digest('hex');
}

export function loadRestatementMap(mapPath = DEFAULT_RESTATEMENT_MAP_PATH) {
  return JSON.parse(readFileSync(mapPath, 'utf8'));
}

export function validateRestatementMap(map) {
  if (!map || map.schema !== 'monday.funding_v35_restatement_map.v1') {
    throw new Error('Invalid restatement map schema');
  }
  if (!Array.isArray(map.reports) || map.reports.length !== 8) {
    throw new Error(`Expected exactly 8 Funding v3.5 inner_dev reports, got ${map.reports?.length}`);
  }
  if (map.nonSealedPerTradeAuditLogFound !== false) {
    throw new Error('Expected explicit nonSealedPerTradeAuditLogFound=false provenance disclosure');
  }

  let tierACount = 0;
  let tierBCount = 0;
  let tierBApproxCount = 0;
  let tierBExactMakerCount = 0;

  for (const entry of map.reports) {
    if (!entry.originalReportId || !entry.restatedReportId) {
      throw new Error('Missing originalReportId or restatedReportId');
    }
    if (entry.originalReportId === entry.restatedReportId) {
      throw new Error(`Immutability violation: restatedReportId must differ from originalReportId (${entry.originalReportId})`);
    }
    if (!entry.restatedReportId.endsWith(':restated-v36')) {
      throw new Error(`restatedReportId must use :restated-v36 suffix: ${entry.restatedReportId}`);
    }
    if (!/^[a-f0-9]{64}$/.test(entry.original?.evidenceDigest ?? '')) {
      throw new Error(`Original evidenceDigest must be preserved verbatim (64-hex SHA-256) for ${entry.originalReportId}`);
    }

    const r = entry.restated;
    if (r.grossAccountingBasis !== 'pre_all_costs') {
      throw new Error(`Restated record must declare pre_all_costs basis for ${entry.originalReportId}`);
    }
    const costSumDiff = Math.abs(r.realizedSlippageBps + r.venueFeeBps - r.totalCostBps);
    const netDiff = Math.abs(r.preCostGrossBps - r.totalCostBps - r.netReturnBps);
    if (costSumDiff > 0.01) {
      throw new Error(`Component sum mismatch (${costSumDiff}) for ${entry.originalReportId}`);
    }
    if (netDiff > 0.01) {
      throw new Error(`Pre-cost identity mismatch (${netDiff}) for ${entry.originalReportId}`);
    }
    if (Math.abs(r.netReturnBps - entry.original.metrics.netReturnBps) > 1e-4) {
      throw new Error(`Net return drift detected (possible double-deduction) for ${entry.originalReportId}`);
    }

    if (entry.round === 'R1' || entry.round === 'R2') {
      tierACount += 1;
      if (entry.evidenceTier !== TIER_A_CODE) {
        throw new Error(`R1/R2 report ${entry.originalReportId} must use Tier A (${TIER_A_CODE})`);
      }
      if (typeof entry.errorBoundBps !== 'number' || entry.errorBoundBps > 1.14e-13) {
        throw new Error(`Tier A report ${entry.originalReportId} must have errorBoundBps <= 1.14e-13`);
      }
      if (entry.isApproximateSpreadBound !== false) {
        throw new Error(`Tier A report ${entry.originalReportId} must not be approximate`);
      }
    } else if (entry.round === 'R3' || entry.round === 'R4') {
      tierBCount += 1;
      if (entry.evidenceTier !== TIER_B_CODE) {
        throw new Error(`R3/R4 report ${entry.originalReportId} must use Tier B (${TIER_B_CODE})`);
      }
      if (entry.provenanceGap !== 'per_trade_fill_log_unpersisted_and_inner_dev_overlaps_sealed_holdout') {
        throw new Error(`Tier B report ${entry.originalReportId} must declare exact provenanceGap`);
      }
      if (entry.contaminatedInnerDevWindow !== true) {
        throw new Error(`R3/R4 inner_dev report ${entry.originalReportId} must be flagged contaminatedInnerDevWindow=true`);
      }
      if (entry.round === 'R4' && entry.legMode === 'maker') {
        tierBExactMakerCount += 1;
        if (entry.exactMakerSlippageIdentity !== true || entry.isApproximateSpreadBound !== false || entry.errorBoundBps !== 1e-4) {
          throw new Error(`R4 maker winner ${entry.originalReportId} must carry exactMakerSlippageIdentity=true and errorBoundBps=1e-4`);
        }
      } else {
        tierBApproxCount += 1;
        if (
          entry.isApproximateSpreadBound !== true
          || entry.estimatedVia !== '2x_entry_half_spread_from_stress2x_algebra'
          || entry.errorBoundBps !== null
        ) {
          throw new Error(`Tier B non-maker report ${entry.originalReportId} must explicitly flag isApproximateSpreadBound=true and errorBoundBps=null`);
        }
      }
    } else {
      throw new Error(`Unexpected round: ${entry.round}`);
    }
  }

  if (tierACount !== 4 || tierBCount !== 4 || tierBExactMakerCount !== 1 || tierBApproxCount !== 3) {
    throw new Error(`Unexpected evidence tier counts: A=${tierACount}, B=${tierBCount}, exactMaker=${tierBExactMakerCount}, approx=${tierBApproxCount}`);
  }
  return {
    ok: true,
    totalReports: map.reports.length,
    tierACount,
    tierBCount,
    tierBExactMakerCount,
    tierBApproxCount,
  };
}

export function buildRestatedEvaluationRows(map = loadRestatementMap()) {
  validateRestatementMap(map);
  return map.reports.map((entry) => {
    const r = entry.restated;
    const orig = entry.original;
    const methodSummary = entry.isApproximateSpreadBound
      ? `${entry.evidenceTier}:${entry.reconciliationMethod}:approx_spread_bound(${entry.estimatedVia})`
      : `${entry.evidenceTier}:${entry.reconciliationMethod}:err<=${entry.errorBoundBps}`;

    const metrics = {
      ...orig.metrics,
      grossReturnBps: r.preCostGrossBps,
      grossAccountingBasis: 'pre_all_costs',
      realizedSlippageBps: r.realizedSlippageBps,
      netReturnBps: r.netReturnBps,
      meanNetBps: r.netReturnBps,
    };
    const costBreakdown = {
      venueFeeBps: r.venueFeeBps,
      slippageBps: r.realizedSlippageBps,
      totalCostBps: r.totalCostBps,
      coverage: 'complete',
      ...(entry.uncertaintyNote ? { unverifiedNotes: entry.uncertaintyNote } : {}),
    };
    const payloadForDigest = {
      restatesReportId: entry.originalReportId,
      originalEvidenceDigest: orig.evidenceDigest,
      evidenceTier: entry.evidenceTier,
      reconciliationMethod: methodSummary,
      provenanceGap: entry.provenanceGap,
      metrics,
      costBreakdown,
    };

    return {
      key: entry.restatedReportId,
      reportId: entry.restatedReportId,
      title: `[Restated v3.6 pre_all_costs | ${entry.round} ${entry.isApproximateSpreadBound ? 'Tier-B-Approx' : (entry.evidenceTier === TIER_A_CODE ? 'Tier-A-Exact' : 'Tier-B-MakerExact')}] ${orig.title}`,
      studyRef: entry.studyRef,
      splitRef: entry.splitRef,
      protocolVersion: map.restatementProtocolVersion,
      evaluatorRole: 'independent-evaluator',
      restatesReportId: entry.originalReportId,
      restatementBasis: map.restatementBasis,
      reconciliationMethod: methodSummary,
      metrics,
      costBreakdown,
      conclusion: r.netReturnBps >= 5.0 && orig.metrics.tradeCount >= 10 ? 'meets_objectives' : 'does_not_meet',
      evidenceDigest: sha256Hex(payloadForDigest),
      dataClassification: { sensitivity: 'INTERNAL', compartments: [] },
      markings: [],
    };
  });
}

export function assertNonProductionUrl(url) {
  if (typeof url !== 'string' || !url.trim()) {
    throw new Error(`Refusing missing Foundry URL: ${url}. Apply is permitted on isolated loopback MondayV3 instances only.`);
  }
  if (FORBIDDEN_PROD_HOST_RE.test(url)) {
    throw new Error(`Refusing to target production host: ${url}. Apply is permitted on isolated loopback MondayV3 instances only.`);
  }
  let parsed;
  try {
    parsed = new URL(url);
  } catch {
    throw new Error(`Invalid Foundry URL: ${url}. Apply requires a valid loopback http(s) URL.`);
  }
  if (parsed.protocol !== 'http:' && parsed.protocol !== 'https:') {
    throw new Error(`Refusing non-HTTP(S) Foundry URL: ${url}.`);
  }
  if (!LOOPBACK_HOSTNAMES.has(parsed.hostname.toLowerCase())) {
    throw new Error(
      `Refusing non-loopback Foundry host (${parsed.hostname}) in ${url}. Apply is permitted on isolated loopback MondayV3 instances (127.0.0.1, localhost, ::1) only.`,
    );
  }
  return parsed.origin;
}

export async function applyRestatedEvaluationRows({
  foundryUrl,
  token,
  organization = 'monday',
  ontology = 'MondayV3',
  stream = 'monday-funding-v35-restatement-v36',
  observedAt = new Date().toISOString(),
  batchId,
  rows = buildRestatedEvaluationRows(),
  waitForApplied = true,
  maxPolls = 80,
  pollIntervalMs = 150,
  fetchImpl = fetch,
}) {
  assertNonProductionUrl(foundryUrl);
  if (!token) {
    throw new Error('--apply requires --token or MONDAY_V3_TOKEN');
  }
  const base = foundryUrl.replace(/\/$/, '');
  const resolvedBatchId = batchId
    ?? `monday-funding-v35-restatement-v36-${sha256Hex(rows.map((r) => r.evidenceDigest)).slice(0, 12)}`;
  const resp = await fetchImpl(`${base}/ontology/services/submit_stream_batch`, {
    method: 'POST',
    headers: { authorization: `Bearer ${token}`, 'content-type': 'application/json' },
    body: JSON.stringify({
      _organization: organization,
      _ontology: ontology,
      source: 'EvaluationReportSource',
      stream,
      observedAt,
      batchId: resolvedBatchId,
      mode: 'stream',
      rows: rows.map((r) => ({ key: r.key, properties: r })),
    }),
  });
  if (!resp.ok) {
    throw new Error(`submit_stream_batch failed (${resp.status}): ${await resp.text()}`);
  }
  const result = await resp.json();
  let indexStatus = null;
  if (waitForApplied && result?.id) {
    for (let i = 0; i < maxPolls; i += 1) {
      const stResp = await fetchImpl(`${base}/ontology/services/index_status`, {
        method: 'POST',
        headers: { authorization: `Bearer ${token}`, 'content-type': 'application/json' },
        body: JSON.stringify({
          _organization: organization,
          _ontology: ontology,
          id: result.id,
        }),
      });
      if (!stResp.ok) {
        throw new Error(`index_status failed (${stResp.status}): ${await stResp.text()}`);
      }
      const st = await stResp.json();
      if (st.state === 'applied') {
        indexStatus = st;
        break;
      }
      if (st.state === 'failed' || st.state === 'quarantined') {
        throw new Error(`submit_stream_batch ${result.id} ended in state=${st.state}: ${JSON.stringify(st)}`);
      }
      await new Promise((r) => setTimeout(r, pollIntervalMs));
    }
    if (!indexStatus) {
      throw new Error(`Timed out waiting for restatement batch ${result.id} to apply`);
    }
  }
  return {
    mode: 'applied-isolated',
    foundryUrl: base,
    organization,
    ontology,
    batchId: resolvedBatchId,
    count: rows.length,
    result,
    indexStatus,
  };
}

async function main() {
  const args = process.argv.slice(2);
  const apply = args.includes('--apply');
  const urlIdx = args.indexOf('--foundry-url');
  const foundryUrl = urlIdx >= 0 ? args[urlIdx + 1] : null;
  const tokenIdx = args.indexOf('--token');
  const token = tokenIdx >= 0 ? args[tokenIdx + 1] : process.env.MONDAY_V3_TOKEN;
  const orgIdx = args.indexOf('--organization');
  const organization = orgIdx >= 0 ? args[orgIdx + 1] : 'monday';
  const ontIdx = args.indexOf('--ontology');
  const ontology = ontIdx >= 0 ? args[ontIdx + 1] : 'MondayV3';

  const map = loadRestatementMap();
  const validation = validateRestatementMap(map);
  const rows = buildRestatedEvaluationRows(map);

  if (!apply) {
    console.log(JSON.stringify({
      mode: 'dry-run',
      validation,
      companionRowCount: rows.length,
      preservedOriginals: map.reports.map((r) => ({
        originalReportId: r.originalReportId,
        originalEvidenceDigest: r.original.evidenceDigest,
        restatedReportId: r.restatedReportId,
        evidenceTier: r.evidenceTier,
        isApproximateSpreadBound: r.isApproximateSpreadBound,
        errorBoundBps: r.errorBoundBps,
        provenanceGap: r.provenanceGap,
      })),
      rows,
    }, null, 2));
    return;
  }

  const applied = await applyRestatedEvaluationRows({
    foundryUrl,
    token,
    organization,
    ontology,
    rows,
    waitForApplied: !args.includes('--no-wait'),
  });
  console.log(JSON.stringify(applied, null, 2));
}

if (process.argv[1] === fileURLToPath(import.meta.url)) {
  main().catch((err) => {
    console.error(err instanceof Error ? err.message : String(err));
    process.exit(1);
  });
}
