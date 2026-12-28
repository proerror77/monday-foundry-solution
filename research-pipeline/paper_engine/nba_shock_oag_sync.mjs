// MondayV3 OAG Auto-Discovery Sync for Sub-Second NBA Shock & Breaking-Injury Shadow Tape.
//
// Reads & cryptographically verifies `/var/lib/monday-nba-shock-shadow/tape/shock_events.jsonl`
// (RFC-8785 JCS SHA-256 hash chain, fail-closed on tamper/seq break), summarizes per-signal-kind
// and per-horizon (+5s/+15s/+30s/+60s/+180s) fresh-quote realized markouts & overshoot blocks,
// and idempotently maintains the live OAG discovery Study (plus optional falsification directive
// once >=20 independent actionable snipes prove negative +180s markout) in MondayV3.
// Strictly read-only / governance-only (`SHADOW_ONLY_ZERO_REAL_MONEY`).
import { randomUUID } from 'node:crypto';
import { existsSync, readFileSync } from 'node:fs';
import { canonicalJsonPyCompatible } from './nba_cross_market_to_v3.mjs';
import { sha256Canonical, validateFoundryBaseUrl } from './nba_oag_research_sync.mjs';

export const SHOCK_TAPE_SCHEMA = 'monday.nba_subsecond_shock_tape.v1';
export const SHOCK_OAG_SUMMARY_SCHEMA = 'monday.nba_shock_oag_summary.v1';
export const SHOCK_DISCOVERY_STUDY_ID = 'gov:study:nba-subsecond-shock-discovery-2026q4';
export const SHOCK_FALSIFICATION_DIRECTIVE_ID = 'gov:dir:nba-subsecond-shock-taker-falsified';

export const NBA_SHOCK_ALL_DIRECTIVES = Object.freeze([
  'gov:dir:polymarket-v2-taker-fee-dominates-quiet-1c-nba-spread',
  'gov:dir:mute-stale-bpi-when-team-injuries-exceed-opponent',
  'gov:dir:cancel-passive-prediction-makers-60s-before-tipoff',
  'gov:dir:nba-pregame-t3m-static-taker-falsified',
  'gov:dir:nba-inplay-halftime-stern-taker-falsified',
  'gov:dir:nba-nba-player-injury-report-v1-falsified-10fe74997516',
  'gov:dir:nba-nba-cross-season-rapm-report-v1-falsified-77d0d761a7bd',
]);

const UNMARKED_INTERNAL_CLASSIFICATION = Object.freeze({
  sensitivity: 'INTERNAL',
  compartments: [],
});

function mean(arr) {
  if (!arr.length) return null;
  return Number((arr.reduce((a, b) => a + b, 0) / arr.length).toFixed(2));
}

function median(arr) {
  if (!arr.length) return null;
  const s = [...arr].sort((a, b) => a - b);
  const mid = Math.floor(s.length / 2);
  return Number((s.length % 2 === 1 ? s[mid] : 0.5 * (s[mid - 1] + s[mid])).toFixed(2));
}

function sampleStd(arr) {
  if (arr.length < 2) return null;
  const m = arr.reduce((a, b) => a + b, 0) / arr.length;
  const variance = arr.reduce((acc, v) => acc + (v - m) ** 2, 0) / (arr.length - 1);
  return Math.sqrt(variance);
}

/**
 * Reads and verifies the RFC-8785 JCS SHA-256 hash chain of `shock_events.jsonl`,
 * returning a deterministic `monday.nba_shock_oag_summary.v1` report.
 */
export function verifyAndSummarizeShockTape(tapePath) {
  if (!existsSync(tapePath)) {
    throw new Error(`Shock tape file not found: ${tapePath}`);
  }
  const raw = readFileSync(tapePath, 'utf8');
  const lines = raw.split('\n').map((l) => l.trim()).filter(Boolean);

  let expectedPrev = '0'.repeat(64);
  let expectedSeq = 1;
  let latestSession = null;
  const sessions = [];
  const injuryEvents = [];
  const crossVenueShocks = [];
  const markoutsByHorizon = new Map();
  const actionableParentIds = new Set();

  let actionableInjuryCount = 0;
  let overshootInjuryCount = 0;
  let actionableCrossVenueCount = 0;
  let overshootCrossVenueCount = 0;

  for (let i = 0; i < lines.length; i += 1) {
    const rec = JSON.parse(lines[i]);
    if (rec.schema_version !== SHOCK_TAPE_SCHEMA) {
      throw new Error(`line ${i + 1}: unexpected schema_version '${rec.schema_version}'`);
    }
    if (rec.execution_mode !== 'SHADOW_ONLY_ZERO_REAL_MONEY') {
      throw new Error(`line ${i + 1}: unexpected execution_mode '${rec.execution_mode}'`);
    }
    if (rec.seq !== expectedSeq) {
      throw new Error(`line ${i + 1}: expected seq=${expectedSeq}, got ${rec.seq}`);
    }
    if (rec.prev_record_sha256 !== expectedPrev) {
      throw new Error(`line ${i + 1}: prev_record_sha256 chain break`);
    }
    const body = {
      schema_version: rec.schema_version,
      execution_mode: rec.execution_mode,
      seq: rec.seq,
      recorded_utc_ms: rec.recorded_utc_ms,
      record_type: rec.record_type,
      payload: rec.payload,
      prev_record_sha256: rec.prev_record_sha256,
    };
    const recomputed = sha256Canonical(body);
    if (recomputed !== rec.record_sha256) {
      throw new Error(`line ${i + 1}: record_sha256 mismatch (claimed=${rec.record_sha256}, computed=${recomputed})`);
    }
    expectedPrev = rec.record_sha256;
    expectedSeq += 1;

    const p = rec.payload ?? {};
    if (rec.record_type === 'session_start') {
      latestSession = {
        session_id: p.session_id ?? null,
        source_revision: p.source_revision ?? null,
        rapm_as_of_date: p.rapm_as_of_date ?? null,
        rapm_table_sha256: p.rapm_table_sha256 ?? null,
        rapm_player_count: p.rapm_player_count ?? null,
        recorded_utc_ms: rec.recorded_utc_ms,
      };
      sessions.push(latestSession);
    } else if (rec.record_type === 'breaking_injury_rapm_signal') {
      injuryEvents.push(p);
      const verdict = p.repricing_decision?.verdict;
      if (verdict === 'actionable_shadow_snipe') {
        actionableInjuryCount += 1;
        if (p.event?.player_norm && p.event?.team_abbr) {
          actionableParentIds.add(`injury:${p.event.player_norm}:${p.event.team_abbr}:${rec.recorded_utc_ms}`);
        }
      } else if (verdict === 'overshoot_blocked') {
        overshootInjuryCount += 1;
      }
    } else if (rec.record_type === 'cross_venue_shock') {
      crossVenueShocks.push(p);
      if (p.verdict === 'actionable_shadow_snipe') {
        actionableCrossVenueCount += 1;
        if (p.event_id) actionableParentIds.add(p.event_id);
      } else if (p.verdict === 'overshoot_blocked') {
        overshootCrossVenueCount += 1;
      }
    } else if (rec.record_type === 'markout_sample') {
      const h = Number(p.horizon_secs);
      if (!Number.isFinite(h)) continue;
      if (!markoutsByHorizon.has(h)) {
        markoutsByHorizon.set(h, {
          totalSamples: 0,
          freshPolySamples: 0,
          freshKalshiSamples: 0,
          seenPolyParents: new Set(),
          seenKalshiParents: new Set(),
          allNetPolyBps: [],
          actionableNetPolyBps: [],
          allGrossKalshiBps: [],
        });
      }
      const bucket = markoutsByHorizon.get(h);
      bucket.totalSamples += 1;
      const parentId = typeof p.parent_event_id === 'string' && p.parent_event_id.trim()
        ? p.parent_event_id.trim()
        : null;
      if (p.poly_quote_fresh && Number.isFinite(p.net_markout_bps_vs_poly_mid)) {
        if (!parentId || !bucket.seenPolyParents.has(parentId)) {
          if (parentId) bucket.seenPolyParents.add(parentId);
          bucket.freshPolySamples += 1;
          bucket.allNetPolyBps.push(Number(p.net_markout_bps_vs_poly_mid));
          if (parentId && actionableParentIds.has(parentId)) {
            bucket.actionableNetPolyBps.push(Number(p.net_markout_bps_vs_poly_mid));
          }
        }
      }
      if (p.kalshi_quote_fresh && Number.isFinite(p.gross_markout_bps_vs_kalshi)) {
        if (!parentId || !bucket.seenKalshiParents.has(parentId)) {
          if (parentId) bucket.seenKalshiParents.add(parentId);
          bucket.freshKalshiSamples += 1;
          bucket.allGrossKalshiBps.push(Number(p.gross_markout_bps_vs_kalshi));
        }
      }
    }
  }

  const horizons = {};
  for (const h of [...markoutsByHorizon.keys()].sort((a, b) => a - b)) {
    const b = markoutsByHorizon.get(h);
    horizons[`${h}s`] = {
      total_samples: b.totalSamples,
      fresh_poly_samples: b.freshPolySamples,
      fresh_kalshi_samples: b.freshKalshiSamples,
      mean_net_poly_bps: mean(b.allNetPolyBps),
      median_net_poly_bps: median(b.allNetPolyBps),
      actionable_samples: b.actionableNetPolyBps.length,
      actionable_mean_net_poly_bps: mean(b.actionableNetPolyBps),
      mean_gross_kalshi_bps: mean(b.allGrossKalshiBps),
    };
  }

  // Empirical falsification gate: only falsify once >= 20 independent actionable snipes have
  // fresh +180s markout with statistically negative mean (upper 95% CI < 0)
  const h180 = markoutsByHorizon.get(180);
  const act180 = h180?.actionableNetPolyBps ?? [];
  let evaluationStatus = 'observing_accumulating_samples';
  let falsified = null;
  if (act180.length >= 20) {
    const m = act180.reduce((a, b) => a + b, 0) / act180.length;
    const sd = sampleStd(act180) ?? 0;
    const se = sd / Math.sqrt(act180.length);
    const upper95 = m + 1.96 * se;
    const lower95 = m - 1.96 * se;
    if (upper95 < 0) {
      evaluationStatus = 'falsified_negative_180s_markout';
      falsified = true;
    } else if (lower95 > 0) {
      evaluationStatus = 'promising_positive_180s_markout';
      falsified = false;
    } else {
      evaluationStatus = 'inconclusive_180s_markout';
      falsified = null;
    }
  }

  const body = {
    schema_version: SHOCK_OAG_SUMMARY_SCHEMA,
    execution_mode: 'SHADOW_ONLY_ZERO_REAL_MONEY',
    tape_path: String(tapePath),
    record_count: expectedSeq - 1,
    last_record_sha256: expectedPrev,
    session_count: sessions.length,
    latest_session: latestSession,
    breaking_injury_signals: injuryEvents.length,
    actionable_injury_snipes: actionableInjuryCount,
    overshoot_blocked_injuries: overshootInjuryCount,
    cross_venue_shocks: crossVenueShocks.length,
    actionable_cross_venue_snipes: actionableCrossVenueCount,
    overshoot_blocked_cross_venue: overshootCrossVenueCount,
    horizons,
    evaluation_status: evaluationStatus,
    falsified,
  };
  const summary_sha256 = sha256Canonical(body);
  return { ...body, summary_sha256 };
}

async function foundryPost(baseUrl, token, path, body, fetchImpl = fetch) {
  const res = await fetchImpl(`${baseUrl}${path}`, {
    method: 'POST',
    headers: {
      authorization: `Bearer ${token}`,
      'content-type': 'application/json',
    },
    body: JSON.stringify(body),
    signal: AbortSignal.timeout(30_000),
  });
  const payload = await res.json().catch(() => ({}));
  if (!res.ok) {
    throw new Error(`POST ${path} failed (${res.status}): ${JSON.stringify(payload).slice(0, 320)}`);
  }
  return payload;
}

/**
 * Syncs verified sub-second shock tape summary into MondayV3 OAG (`Study` + optional
 * falsification `LearningDirective` + `RelateV3DomainRecords` + `InspectPreGameShockOpportunities` readback).
 */
export async function syncShockTapeToMondayV3(opts = {}, { fetchImpl = fetch } = {}) {
  const summary = verifyAndSummarizeShockTape(opts.tapePath);
  const nowIso = opts.nowIso || new Date().toISOString();
  const studyId = opts.studyId || SHOCK_DISCOVERY_STUDY_ID;

  const studyPayload = {
    studyId,
    title: 'NBA 赛前亚秒级突发伤病（Bluesky/X × Ridge RAPM）与跨场所 WS L2 冲击实盘发现课题',
    owner: 'research-agent',
    paradigm: 'prediction_parity',
    hypothesisAxis: 'cost_decision_rule',
    researchAllocationMode: 'manual',
    ...(opts.datasetFamily ? { datasetFamily: opts.datasetFamily } : {}),
    problem: '检验 0-30s NBA 赛前突发伤病（Bluesky Jetstream / X × Cross-Season Ridge RAPM）与 Kalshi 领涨冲击配合硬买入上限（拦截散户过冲）在 +5s..+180s 实盘 Polymarket WS L2 Markout 扣除 Polymarket V2 费率后是否具备正期望；数据集家族 monday.nba_subsecond_shock_tape.v1，每次增量实盘 Tape 汇总以内容寻址 EvaluationReport 持久化挂载至本课题。',
    targetMetric: 'actionable_180s_fresh_net_markout_bps',
    targetThreshold: 75,
    addressedDirectiveRefs: [...NBA_SHOCK_ALL_DIRECTIVES],
    periodFrom: '2026-12-26T00:00:00.000Z',
    periodTo: '2027-04-15T23:59:59.000Z',
  };

  const h180 = summary.horizons['180s'] ?? {};
  const reportId = `src:eval:nba-subsecond-shock:${summary.summary_sha256.slice(0, 16)}`;
  const evalConclusion = summary.falsified === true
    ? 'does_not_meet'
    : summary.falsified === false
      ? 'meets_objectives'
      : 'inconclusive';
  const actionable180Count = Number(h180.actionable_samples ?? 0);
  const evaluationReportRow = {
    key: reportId,
    properties: {
      reportId,
      title: `NBA Shock Shadow Tape Snapshot (records=${summary.record_count}, injuries=${summary.breaking_injury_signals}, shocks=${summary.cross_venue_shocks}, status=${summary.evaluation_status})`,
      studyRef: studyId,
      conclusion: evalConclusion,
      evaluatorRole: 'independent-evaluator',
      protocolVersion: 'monday.nba_shock_oag_summary.v1',
      metrics: {
        tradeCount: actionable180Count,
        ...(Number.isFinite(h180.actionable_mean_net_poly_bps)
          ? { meanNetBps: h180.actionable_mean_net_poly_bps, netReturnBps: h180.actionable_mean_net_poly_bps }
          : {}),
        ...(Number.isFinite(h180.mean_gross_kalshi_bps)
          ? { grossReturnBps: h180.mean_gross_kalshi_bps, grossAccountingBasis: 'pre_all_costs' }
          : {}),
      },
      evidenceDigest: summary.summary_sha256,
      ...(opts.includeKnownAt ? { knownAt: nowIso } : {}),
      dataClassification: UNMARKED_INTERNAL_CLASSIFICATION,
      markings: [],
    },
  };

  let falsificationDirective = null;
  if (opts.autoEmitFalsificationDirective && summary.falsified === true) {
    const shortSha = summary.summary_sha256.slice(0, 12);
    falsificationDirective = {
      directiveId: SHOCK_FALSIFICATION_DIRECTIVE_ID,
      title: `NBA 赛前亚秒级冲击吃单实盘 Markout 证伪（n=${actionable180Count}）`,
      scope: 'prediction_market:nba:subsecond_shock:taker',
      summary: `基于连续实盘 L2 Markout 录制（summary_sha256=${summary.summary_sha256}），赛前突发冲击 Taker 在 +180s 扣完 Polymarket V2 费率后均值显著为负；禁止在不改执行结构的情况下继续放大吃单。`,
      // Cite canonical evidence digest (matching nba_oag_research_sync.mjs) instead of raw
      // EvaluationReport object ID so unmarked live-tape directives pass CanCreateLearningDirective
      // without requiring a historical datasetFamily boundary_projection.
      falsifiedClaim: `NBA sub-second pre-game shock taker snipes achieve positive +180s net markout after Polymarket V2 fees (evidence=${shortSha}).`,
      recordedAt: nowIso,
      recordedBy: 'independent-evaluator',
      dataClassification: UNMARKED_INTERNAL_CLASSIFICATION,
      markings: [],
    };
  }

  if (opts.dryRun) {
    return {
      ok: true,
      mode: 'dry-run',
      summary,
      studyPayload,
      evaluationReportRow,
      falsificationDirective,
      canonicalCheckBytes: canonicalJsonPyCompatible(summary).length,
    };
  }

  const baseUrl = validateFoundryBaseUrl(opts.foundryUrl || 'http://127.0.0.1:4780');
  const token = String(opts.token || '').trim();
  if (!token) {
    throw new Error('Foundry bearer token is required when not running in --dry-run mode');
  }
  const org = opts.org || 'monday';
  const ontology = opts.ontology || 'MondayV3';

  async function queryAllByType(typeName) {
    const items = [];
    let cursor = undefined;
    for (let page = 0; page < 20; page += 1) {
      const res = await foundryPost(baseUrl, token, '/ontology/query', {
        query: { type: typeName, limit: 100, ...(cursor ? { cursor } : {}) },
        organization: org,
        ontology,
      }, fetchImpl);
      if (Array.isArray(res.items)) items.push(...res.items);
      const nextToken = res.cursor ?? res.nextCursor;
      if (!nextToken || nextToken === cursor) break;
      cursor = nextToken;
    }
    return items;
  }

  const existingStudies = await queryAllByType('Study');
  const existingStudyMap = new Map();
  for (const s of existingStudies) {
    const id = s?.ref?.id ?? s?.properties?.studyId;
    if (id) existingStudyMap.set(id, s?.properties?.state ?? 'Proposed');
  }

  let studyAction = 'existing';
  if (!existingStudyMap.has(studyId)) {
    await foundryPost(baseUrl, token, '/ontology/actions', {
      action: 'CreateStudy',
      input: studyPayload,
      requestId: `nba-shock-study-${randomUUID().slice(0, 12)}`,
      organization: org,
      ontology,
    }, fetchImpl);
    studyAction = 'created';
  }

  // Persist content-addressed append-only EvaluationReport snapshot whenever summary_sha256 is new
  const existingReports = await queryAllByType('EvaluationReport');
  const existingReportIds = new Set(
    existingReports.map((r) => r?.ref?.id ?? r?.properties?.reportId).filter(Boolean),
  );
  let evaluationReportAction = 'existing';
  if (!existingReportIds.has(reportId)) {
    const batchResp = await foundryPost(baseUrl, token, '/ontology/services/submit_stream_batch', {
      source: 'EvaluationReportSource',
      stream: 'nba-subsecond-shock-oag-sync',
      observedAt: nowIso,
      batchId: `nba-shock-eval-${summary.summary_sha256.slice(0, 12)}`,
      mode: 'stream',
      rows: [evaluationReportRow],
      deleted: [],
      _organization: org,
      _ontology: ontology,
    }, fetchImpl);
    const txId = batchResp?.transactionId ?? batchResp?.id ?? batchResp?.transaction?.id ?? null;
    if (txId && batchResp?.state !== 'applied') {
      let state = batchResp?.state ?? 'pending';
      for (let attempt = 0; attempt < 60; attempt += 1) {
        const stResp = await foundryPost(baseUrl, token, '/ontology/services/index_status', {
          id: txId,
          _organization: org,
          _ontology: ontology,
        }, fetchImpl);
        state = stResp?.state ?? stResp?.status ?? state;
        if (state === 'applied' || state === 'failed' || state === 'canceled') break;
        await new Promise((r) => setTimeout(r, 200));
      }
      if (state !== 'applied') {
        throw new Error(`EvaluationReportSource batch ${txId} ended in state=${state}`);
      }
    }
    evaluationReportAction = 'submitted';
  }

  let directiveAction = 'none';
  if (falsificationDirective) {
    const existingDirs = await queryAllByType('LearningDirective');
    const dirIds = new Set(existingDirs.map((d) => d?.ref?.id ?? d?.properties?.directiveId).filter(Boolean));
    if (!dirIds.has(falsificationDirective.directiveId)) {
      await foundryPost(baseUrl, token, '/ontology/actions', {
        action: 'CreateLearningDirective',
        input: falsificationDirective,
        requestId: `nba-shock-dir-${randomUUID().slice(0, 12)}`,
        organization: org,
        ontology,
      }, fetchImpl);
      directiveAction = 'created';
    } else {
      directiveAction = 'existing';
    }
  }

  for (const [objType, objId] of [['Study', studyId], ['EvaluationReport', reportId]]) {
    await foundryPost(baseUrl, token, '/ontology/actions', {
      action: 'RelateV3DomainRecords',
      input: {
        domain: 'Research',
        objectTypes: [objType],
        objectIds: [objId],
      },
      requestId: `nba-shock-rel-${objType.toLowerCase()}-${randomUUID().slice(0, 10)}`,
      organization: org,
      ontology,
    }, fetchImpl);
  }

  const rawAudit = await foundryPost(baseUrl, token, '/ontology/functions', {
    function: 'InspectPredictionResearchDirectives',
    input: { scopeFilter: 'prediction' },
    organization: org,
    ontology,
  }, fetchImpl);
  const directiveAudit = rawAudit?.result ?? rawAudit ?? {};

  return {
    ok: true,
    mode: 'live',
    ontology,
    organization: org,
    studyId,
    studyAction,
    evaluationReportId: reportId,
    evaluationReportAction,
    directiveAction,
    summary,
    directiveAuditSummary: {
      activePredictionDirectiveCount: directiveAudit.activePredictionDirectiveCount ?? null,
      auditedStudyCount: Array.isArray(directiveAudit.auditedStudies) ? directiveAudit.auditedStudies.length : null,
      auditedProgramCount: Array.isArray(directiveAudit.auditedPrograms) ? directiveAudit.auditedPrograms.length : null,
    },
  };
}
