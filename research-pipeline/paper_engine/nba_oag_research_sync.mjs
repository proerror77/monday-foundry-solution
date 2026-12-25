// MondayV3 OAG Research Sync for NBA Prediction-Market Studies & Falsified LearningDirectives.
//
// Idempotently records empirical NBA prediction-market falsification conclusions and outer-loop
// Study proposals into MondayV3 via governed actions (`CreateLearningDirective`, `CreateStudy`,
// `RelateV3DomainRecords`) and verifies OAG closure via `InspectPredictionResearchDirectives`.
// Strictly read-only / governance-only (zero live order submission, zero hot-path coupling).
import { createHash, randomUUID } from 'node:crypto';
import { readFileSync } from 'node:fs';
import { canonicalJsonPyCompatible, NBA_ADDRESSED_DIRECTIVES } from './nba_cross_market_to_v3.mjs';

export const DEFAULT_NBA_OAG_RECORDED_AT = '2026-12-23T21:00:00.000Z';

const UNMARKED_INTERNAL_CLASSIFICATION = Object.freeze({
  sensitivity: 'INTERNAL',
  compartments: [],
});

export const NBA_V3_LEARNING_DIRECTIVES = Object.freeze([
  {
    directiveId: 'gov:dir:polymarket-v2-taker-fee-dominates-quiet-1c-nba-spread',
    title: 'Polymarket V2 抛物线吃单费吞噬常规 1¢ NBA 跨所价差',
    scope: 'prediction_market:nba:polymarket_v2:taker',
    summary: '在常规赛前平静市场中，Polymarket V2 吃单费 0.05*p*(1-p) 在 50¢ 附近达 125 bps，超过跨所常规 50-100 bps 价差；禁止无冲击锚确认的静态吃单。',
    falsifiedClaim: '常规 1¢ 跨所价差可以通过 Polymarket V2 吃单实现净正收益。',
    recordedAt: '2026-12-22T00:00:00.000Z',
    recordedBy: 'operator',
    dataClassification: UNMARKED_INTERNAL_CLASSIFICATION,
    markings: [],
  },
  {
    directiveId: 'gov:dir:mute-stale-bpi-when-team-injuries-exceed-opponent',
    title: '单边伤病显著多于对手时屏蔽滞后 ESPN BPI 先验',
    scope: 'prediction_market:nba:signal_priors:bpi',
    summary: '当任意一方已确认缺阵人数显著高于对手或存在未核验伤病时，必须屏蔽静态/滞后 BPI 胜率权重，仅采用实时真金市场锚或核验伤病后重新定价。',
    falsifiedClaim: 'ESPN BPI 赛前先验在突发核心伤病窗口内仍可稳定提供正向 alpha。',
    recordedAt: '2026-12-22T00:00:00.000Z',
    recordedBy: 'operator',
    dataClassification: UNMARKED_INTERNAL_CLASSIFICATION,
    markings: [],
  },
  {
    directiveId: 'gov:dir:cancel-passive-prediction-makers-60s-before-tipoff',
    title: '开球前 60 秒强制撤回全部被动预测市场做市挂单',
    scope: 'prediction_market:nba:execution:tipoff_freeze',
    summary: '临近开球与跳球瞬间信息不对称与毒流激增，所有赛前被动 Maker 挂单必须在开球前至少 60 秒全撤并进入 pre_resolution_jump 冻结窗口。',
    falsifiedClaim: '被动挂单可以安全保留至开球瞬间并在活球切换期维持零逆向选择成本。',
    recordedAt: '2026-12-22T00:00:00.000Z',
    recordedBy: 'operator',
    dataClassification: UNMARKED_INTERNAL_CLASSIFICATION,
    markings: [],
  },
  {
    directiveId: 'gov:dir:nba-pregame-t3m-static-taker-falsified',
    title: 'NBA 赛前 T-3min 静态跨所 L2 吃单实盘证伪（零正边际机会）',
    scope: 'prediction_market:nba:pregame_t3m:taker',
    summary: '禁止在赛前 T-3min 收盘高效窗继续微调静态 Kalshi/Sportsbook 跨所吃单参数；新假设必须前移至 T-6h~T-15m 伤病/首发突发冲击窗口，或采用真实 L2 深度验证的零费率 Maker 机制。',
    falsifiedClaim: '在赛前 T-3min 静态截面使用 Kalshi + DraftKings L2 收缩定价吃单 Polymarket V2 可产生正向净收益（55 场实盘 2026-12-16..2026-12-22 证伪：|Kalshi-Poly| 中位 50 bps、最大 100 bps，0 笔吃单触发，Polymarket Brier 0.213247 优于 L2 0.213398）。',
    recordedAt: DEFAULT_NBA_OAG_RECORDED_AT,
    recordedBy: 'independent-evaluator',
    dataClassification: UNMARKED_INTERNAL_CLASSIFICATION,
    markings: [],
  },
  {
    directiveId: 'gov:dir:nba-inplay-halftime-stern-taker-falsified',
    title: 'NBA 滚球中场/节间纯比分 Stern 模型吃单多月实盘证伪',
    scope: 'prediction_market:nba:inplay_intermission:stern_taker',
    summary: '禁止仅凭当前比分差与剩余时间的 Stern/Gabel-Redner 模型在 NBA 中场或节间休息直接吃单（实盘 ask + V2/Kalshi 费）；后续滚球研究必须引入非比分状态特征（如半场三分方差回归、球星犯规危机）或基于真实录制 L2 订单簿验证被动挂单。',
    falsifiedClaim: 'NBA 中场休息存在可由纯比分 Stern 模型吃单套利的 Favorite-Longshot 偏差（347 场 / 337 中场 / 555 节间 Kalshi 1m 实盘 top-of-book 2026-11-01..2026-12-22 证伪：全部 5 个校准桶 |z|<=0.909，Stern sigma=14 Brier 0.17040 劣于市场 0.16977，实盘 ask 吃单 216 笔 +5m markout -41.67 bps、最大回撤 28.47%）。',
    recordedAt: DEFAULT_NBA_OAG_RECORDED_AT,
    recordedBy: 'independent-evaluator',
    dataClassification: UNMARKED_INTERNAL_CLASSIFICATION,
    markings: [],
  },
]);

export const NBA_V3_STUDIES = Object.freeze([
  {
    studyId: 'gov:study:nba-pregame-t3m-parity-2026q4',
    title: 'NBA 赛前 T-3min 跨所预测定价（Polymarket V2 × Kalshi × DraftKings）实盘证伪课题',
    owner: 'research-agent',
    paradigm: 'prediction_parity',
    hypothesisAxis: 'cost_decision_rule',
    researchAllocationMode: 'manual',
    datasetFamily: 'monday.nba_prediction_parity.v1',
    problem: '检验赛前 T-3min 窗口内 Kalshi 与 DraftKings 去水锚通过 Logit-Offset L2 收缩定价是否能在扣除 Polymarket V2 抛物线费与滑点后产生稳定净边际（55 场实盘结果：已证伪，0 笔 Taker 触发，Polymarket 原始价格 Brier 0.213247 最优）。',
    targetMetric: 'post_v2_fee_net_return_bps',
    targetThreshold: 50,
    addressedDirectiveRefs: [
      'gov:dir:polymarket-v2-taker-fee-dominates-quiet-1c-nba-spread',
      'gov:dir:mute-stale-bpi-when-team-injuries-exceed-opponent',
      'gov:dir:cancel-passive-prediction-makers-60s-before-tipoff',
    ],
    periodFrom: '2026-12-16T00:00:00.000Z',
    periodTo: '2026-12-22T23:59:59.000Z',
  },
  {
    studyId: 'gov:study:nba-inplay-intermission-stern-2026q4',
    title: 'NBA 滚球死球/中场/节间纯比分 Stern 模型多月大样本证伪课题（Kalshi 1m Real Top-of-Book）',
    owner: 'research-agent',
    paradigm: 'prediction_parity',
    hypothesisAxis: 'calibration',
    researchAllocationMode: 'manual',
    datasetFamily: 'monday.nba_kalshi_inplay_1m.v1',
    problem: '在 2026-11-01 至 2026-12-22 共 347 场真实 NBA 比赛（337 次中场、555 次节间）上严格按 PIT 检验 Stern (1994) + Gabel-Redner (2012) 纯比分模型在中场/节间的校准与真实 ask 吃单收益（实盘结果：已证伪，市场全分桶 |z|<=0.909，纯比分吃单 +5m markout -41.67 bps、最大回撤 28.47%）。',
    targetMetric: 'intermission_real_ask_net_return_bps',
    targetThreshold: 100,
    addressedDirectiveRefs: [
      'gov:dir:polymarket-v2-taker-fee-dominates-quiet-1c-nba-spread',
      'gov:dir:nba-pregame-t3m-static-taker-falsified',
    ],
    periodFrom: '2026-11-01T00:00:00.000Z',
    periodTo: '2026-12-22T23:59:59.000Z',
  },
]);

export const NBA_V3_HISTORICAL_TERMINAL_STATES = Object.freeze({
  'gov:study:nba-pregame-t3m-parity-2026q4': 'Stopped',
  'gov:study:nba-inplay-intermission-stern-2026q4': 'Stopped',
});

export function sha256Canonical(value) {
  return createHash('sha256').update(canonicalJsonPyCompatible(value)).digest('hex');
}

export function validateFoundryBaseUrl(rawUrl) {
  const parsed = new URL(String(rawUrl || '').trim());
  if (parsed.username || parsed.password) {
    throw new Error('Foundry URL must not embed credentials; pass --token-file');
  }
  const host = parsed.hostname;
  const isLoopback = host === '127.0.0.1' || host === 'localhost' || host === '::1';
  if (parsed.protocol !== 'https:' && !(parsed.protocol === 'http:' && isLoopback)) {
    throw new Error(`Refusing non-HTTPS remote Foundry URL '${rawUrl}'; use HTTPS or loopback HTTP`);
  }
  return parsed.toString().replace(/\/+$/, '');
}

function toIsoStart(dateStr, fallback) {
  if (typeof dateStr === 'string' && /^\d{4}-\d{2}-\d{2}$/.test(dateStr)) {
    return `${dateStr}T00:00:00.000Z`;
  }
  return fallback;
}

function toIsoEnd(dateStr, fallback) {
  if (typeof dateStr === 'string' && /^\d{4}-\d{2}-\d{2}$/.test(dateStr)) {
    return `${dateStr}T23:59:59.000Z`;
  }
  return fallback;
}

/**
 * Converts a verified `python/nba_backtest` JSON report into deterministic MondayV3
 * `CreateStudy` (+ optional `CreateLearningDirective`) OAG payloads with canonical SHA-256 digest.
 */
export function buildOagPayloadsFromBacktestReport(report, opts = {}) {
  if (!report || typeof report !== 'object') {
    throw new Error('Backtest report must be a JSON object');
  }
  const { report_sha256: embeddedReportSha, ...reportBody } = report;
  const computedDigest = sha256Canonical(embeddedReportSha !== undefined ? reportBody : report);
  if (embeddedReportSha !== undefined) {
    if (typeof embeddedReportSha !== 'string' || !/^[a-f0-9]{64}$/.test(embeddedReportSha)) {
      throw new Error('Invalid report_sha256 in backtest report (expected 64-char hex)');
    }
    if (embeddedReportSha !== computedDigest) {
      throw new Error(
        `Backtest report_sha256 mismatch: expected ${computedDigest.slice(0, 16)}, got ${embeddedReportSha.slice(0, 16)}`,
      );
    }
  }
  const evidenceDigest = computedDigest;
  const shortHash = evidenceDigest.slice(0, 12);
  const recordedAt = opts.recordedAt || DEFAULT_NBA_OAG_RECORDED_AT;
  const recordedBy = opts.recordedBy || 'independent-evaluator';

  const dateRange = Array.isArray(report.date_range) ? report.date_range : [];
  const periodFrom = toIsoStart(dateRange[0], '2026-11-01T00:00:00.000Z');
  const periodTo = toIsoEnd(dateRange[1] ?? dateRange[0], '2026-12-22T23:59:59.000Z');

  const mode = String(report.schema_version || report.mode || report.study_kind || 'nba_backtest');
  const gamesMatched = Number(
    report.total_games ?? report.games_matched ?? report.games_evaluated ?? report.games_total ?? 0,
  );
  if (!Number.isFinite(gamesMatched) || gamesMatched <= 0) {
    throw new Error(`Backtest report has no matched/evaluated games (mode=${mode})`);
  }

  const slug = mode
    .toLowerCase()
    .replace(/^monday\./, '')
    .replace(/[^a-z0-9]+/g, '-')
    .replace(/^-|-$/g, '')
    .slice(0, 48) || 'nba-study';
  const studyId = opts.studyId || `gov:study:nba-${slug}-${shortHash}`;

  const summaryParts = [
    `schema=${mode}`,
    `games=${gamesMatched}`,
    `evidence_sha256=${evidenceDigest}`,
  ];
  if (typeof report.data_fidelity === 'string' && report.data_fidelity) {
    summaryParts.push(`fidelity=${report.data_fidelity}`);
  }
  if (typeof report.dataset_sha256 === 'string' && /^[a-f0-9]{64}$/.test(report.dataset_sha256)) {
    summaryParts.push(`dataset_sha256=${report.dataset_sha256.slice(0, 16)}`);
  }
  if (Number.isFinite(report.halftime_games)) {
    summaryParts.push(`halftime_games=${report.halftime_games}`);
  } else if (report.halftime_calibration?.n_games) {
    summaryParts.push(`halftime_games=${report.halftime_calibration.n_games}`);
  }
  if (Number.isFinite(report.total_checkpoints)) {
    summaryParts.push(`checkpoints=${report.total_checkpoints}`);
  }
  if (typeof report.falsified === 'boolean') {
    summaryParts.push(`falsified=${report.falsified}`);
  }

  const inferredHypothesisAxis = opts.hypothesisAxis
    || report.hypothesisAxis
    || (/(?:stern|calib|brier|halftime|intermission)/i.test(mode)
      ? 'calibration'
      : (/(?:model|mlp|ridge|gbdt)/i.test(mode)
        ? 'model_family'
        : (/(?:horizon|window|t3m|pregame)/i.test(mode) ? 'horizon' : 'cost_decision_rule')));
  const studyPayload = {
    studyId,
    title: opts.title || `NBA Backtest OAG Study (${slug}, n=${gamesMatched}, ${shortHash})`,
    owner: opts.owner || 'research-agent',
    paradigm: opts.paradigm || report.paradigm || 'prediction_parity',
    hypothesisAxis: inferredHypothesisAxis,
    researchAllocationMode: opts.researchAllocationMode || report.researchAllocationMode || 'manual',
    datasetFamily: opts.datasetFamily || report.datasetFamily || 'monday.nba_prediction_parity.v1',
    problem: opts.problem || `Empirical NBA prediction-market study ingested from python/nba_backtest (${summaryParts.join(', ')}).`,
    targetMetric: opts.targetMetric || 'oos_real_ask_net_return_bps',
    targetThreshold: Number.isFinite(opts.targetThreshold) ? opts.targetThreshold : 75,
    addressedDirectiveRefs: Array.isArray(opts.addressedDirectiveRefs) && opts.addressedDirectiveRefs.length > 0
      ? opts.addressedDirectiveRefs
      : [...NBA_ADDRESSED_DIRECTIVES],
    periodFrom,
    periodTo,
  };

  let directivePayload = null;
  if (opts.emitDirectiveIfFalsified !== false && report.falsified === true) {
    directivePayload = {
      directiveId: opts.directiveId || `gov:dir:nba-${slug}-falsified-${shortHash}`,
      title: opts.directiveTitle || `NBA ${slug} 假设实盘证伪（n=${gamesMatched}）`,
      scope: opts.directiveScope || `prediction_market:nba:${slug}`,
      summary: opts.directiveSummary || `基于 ${gamesMatched} 场真实历史数据（evidence=${evidenceDigest}）该假设未能扣除成本通过样本外检验；禁止在未更换特征/执行结构前重复微调同一假设。`,
      falsifiedClaim: opts.falsifiedClaim || String(report.falsified_claim || `NBA ${slug} hypothesis beats real top-of-book cost net of fees (evidence=${shortHash}).`),
      recordedAt,
      recordedBy,
      dataClassification: UNMARKED_INTERNAL_CLASSIFICATION,
      markings: [],
    };
  }

  return {
    evidenceDigest,
    mode,
    gamesMatched,
    studyPayload,
    directivePayload,
  };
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
 * Idempotently seeds NBA LearningDirectives & Studies into MondayV3, links them via
 * `RelateV3DomainRecords`, and reads back `InspectPredictionResearchDirectives`.
 */
export async function seedNbaOagResearch(opts = {}, { fetchImpl = fetch } = {}) {
  const directives = [...(opts.directives ?? NBA_V3_LEARNING_DIRECTIVES)];
  const studies = [...(opts.studies ?? NBA_V3_STUDIES)];
  const terminalStateByStudy = {
    ...NBA_V3_HISTORICAL_TERMINAL_STATES,
    ...(opts.terminalStateByStudy ?? {}),
  };
  let ingestedReport = null;

  if (opts.reportPath) {
    const rawReport = JSON.parse(readFileSync(opts.reportPath, 'utf8'));
    ingestedReport = buildOagPayloadsFromBacktestReport(rawReport, {
      recordedAt: opts.recordedAt,
      recordedBy: opts.recordedBy,
    });
    if (ingestedReport.directivePayload && !directives.some((d) => d.directiveId === ingestedReport.directivePayload.directiveId)) {
      directives.push(ingestedReport.directivePayload);
    }
    if (!studies.some((s) => s.studyId === ingestedReport.studyPayload.studyId)) {
      studies.push(ingestedReport.studyPayload);
    }
    if (rawReport.falsified === true && !terminalStateByStudy[ingestedReport.studyPayload.studyId]) {
      terminalStateByStudy[ingestedReport.studyPayload.studyId] = 'Stopped';
    }
  }

  const normalizedDirectives = directives.map((d) => ({
    ...d,
    ...(opts.recordedAt ? { recordedAt: opts.recordedAt } : {}),
  }));

  if (opts.dryRun) {
    return {
      ok: true,
      mode: 'dry-run',
      ontology: opts.ontology || 'MondayV3',
      organization: opts.org || 'monday',
      directiveCount: normalizedDirectives.length,
      studyCount: studies.length,
      directives: normalizedDirectives,
      studies,
      ingestedReport: ingestedReport
        ? { evidenceDigest: ingestedReport.evidenceDigest, mode: ingestedReport.mode, gamesMatched: ingestedReport.gamesMatched }
        : null,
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

  const existingDirItems = await queryAllByType('LearningDirective');
  const existingDirIds = new Set(
    existingDirItems.map((item) => item?.ref?.id ?? item?.properties?.directiveId).filter(Boolean),
  );

  const existingStudyItems = await queryAllByType('Study');
  const existingStudyStates = new Map();
  for (const item of existingStudyItems) {
    const id = item?.ref?.id ?? item?.properties?.studyId;
    if (id) existingStudyStates.set(id, item?.properties?.state ?? 'Proposed');
  }

  const createdDirectives = [];
  const skippedDirectives = [];
  for (const dir of normalizedDirectives) {
    if (existingDirIds.has(dir.directiveId)) {
      skippedDirectives.push(dir.directiveId);
      continue;
    }
    await foundryPost(baseUrl, token, '/ontology/actions', {
      action: 'CreateLearningDirective',
      input: dir,
      requestId: `nba-oag-dir-${dir.directiveId.slice(-24)}-${randomUUID().slice(0, 8)}`,
      organization: org,
      ontology,
    }, fetchImpl);
    createdDirectives.push(dir.directiveId);
    existingDirIds.add(dir.directiveId);
  }

  const createdStudies = [];
  const skippedStudies = [];
  const transitionedStudies = [];
  for (const study of studies) {
    let currentState = existingStudyStates.get(study.studyId);
    if (currentState !== undefined) {
      skippedStudies.push(study.studyId);
    } else {
      await foundryPost(baseUrl, token, '/ontology/actions', {
        action: 'CreateStudy',
        input: study,
        requestId: `nba-oag-study-${study.studyId.slice(-24)}-${randomUUID().slice(0, 8)}`,
        organization: org,
        ontology,
      }, fetchImpl);
      createdStudies.push(study.studyId);
      currentState = 'Proposed';
      existingStudyStates.set(study.studyId, currentState);
    }

    const desiredTerminal = terminalStateByStudy[study.studyId];
    if (desiredTerminal && !['Concluded', 'Stopped'].includes(currentState)) {
      await foundryPost(baseUrl, token, '/ontology/actions', {
        action: 'AdvanceStudyState',
        input: {
          study: { type: 'Study', id: study.studyId },
          toState: desiredTerminal,
        },
        requestId: `nba-oag-study-state-${study.studyId.slice(-24)}-${randomUUID().slice(0, 8)}`,
        organization: org,
        ontology,
      }, fetchImpl);
      transitionedStudies.push({ studyId: study.studyId, fromState: currentState, toState: desiredTerminal });
      existingStudyStates.set(study.studyId, desiredTerminal);
    }
  }

  let relateStatus = 'skipped';
  const studyIdsToRelate = studies.map((s) => s.studyId);
  for (let offset = 0; offset < studyIdsToRelate.length; offset += 32) {
    const chunk = studyIdsToRelate.slice(offset, offset + 32);
    const rel = await foundryPost(baseUrl, token, '/ontology/actions', {
      action: 'RelateV3DomainRecords',
      input: {
        domain: 'Research',
        objectTypes: ['Study'],
        objectIds: chunk,
        relationNames: ['addressedDirectives'],
      },
      requestId: `nba-oag-relate-study-${offset}-${randomUUID().slice(0, 8)}`,
      organization: org,
      ontology,
    }, fetchImpl);
    relateStatus = rel?.status || rel?.outcome || 'ok';
  }

  const auditReadback = await foundryPost(baseUrl, token, '/ontology/functions', {
    function: 'InspectPredictionResearchDirectives',
    input: { scopeFilter: 'prediction' },
    organization: org,
    ontology,
  }, fetchImpl);

  return {
    ok: true,
    mode: 'seed',
    ontology,
    organization: org,
    createdDirectives,
    skippedDirectives,
    createdStudies,
    skippedStudies,
    transitionedStudies,
    relateStatus,
    auditReadback,
    ingestedReport: ingestedReport
      ? { evidenceDigest: ingestedReport.evidenceDigest, mode: ingestedReport.mode, gamesMatched: ingestedReport.gamesMatched }
      : null,
  };
}
