// MondayV3 (v3.1.0) atomic governance edit Functions.
// Strictly §7.3 pure governance: zero live order placement, zero live risk limit mutation,
// zero signing, zero external I/O, zero Node imports (self-contained RFC-4634 SHA-256).
import { precommitForward, verifyForward } from './forward-replication.mjs';
import { freezeReplication, attestReplication, replicationMode } from './replication.mjs';
import { CEX_REPLAY_FAMILIES, cexReplayActor } from './cex-replay.mjs';
import { latestMarketRegimes, latestRegimeByEventAt, regressedRegime, assertForwardTriage, replaySplitForRequest, researchRunRef, trialBudget, trialMeasures, trialParameters, trialPlanDigest } from './guards.mjs';
import {
  canonicalizeJsonStringFactor,
  cmpCodepointFactor,
  compareFactorAdmissionReviewEntries,
  compareFactorCombinedStateEvents,
  compareFactorEvaluationLedgerEntries,
  compareFactorStatusLedgerEntries,
  compareFactorVersionChronology,
  computeCanonicalFactorDefinitionDigest,
  computeFactorFactoryRunDigest,
  computeFactorVersionImmutabilityDigest,
  factorProductionFields,
  normalizeAdmissionOutcomeToLifecycleState,
} from './factor-assets-validator.mjs';
import {
  sha256HexBoundary,
  resolveHistoricalCatalogSnapshotByDigest,
  resolveQuoteAwareHistoricalCoin,
  validateProtectedWindowBoundaryRecord,
} from './protected-window-boundary.mjs';
import {
  computeImprovementDecisionDigest,
  computeResearchEfficiencyDigest,
  computeResearchTrajectoryDigest,
  recomputeResearchEfficiencyFromTrajectories,
  resolveRegisteredP4Protocol,
  validateAddressedDirectiveRefsJson,
  validateFeedbackLineageJson,
  validateResearchTrajectoryCostAccountingJson,
  validateResearcherPolicySpecJson,
} from './researcher-improvement-validator.mjs';

const SOURCE_MIRROR_KEY_RE = /^(?:src|sync|ledger|rollup|mirror):/i;
const MAX_HEARTBEAT_AGE_SECONDS_EDIT = 120;
const STRICT_ISO_UTC_RE_EDIT = /^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d+)?(?:Z|[+-]\d{2}:\d{2})$/;

function assertOptionalStrictIsoUtcEdit(fieldName, raw) {
  if (raw === undefined || raw === null) return null;
  if (typeof raw !== 'string' || !STRICT_ISO_UTC_RE_EDIT.test(raw.trim()) || !Number.isFinite(Date.parse(raw.trim()))) {
    throw new Error(`Fail-closed: ${fieldName} must be a valid ISO-8601 UTC timestamp, got ${JSON.stringify(raw)}`);
  }
  return new Date(Date.parse(raw.trim())).toISOString();
}

async function replaceSingleLinkEdit(graph, linkType, fromRef, navName, targetRef) {
  const existing = await graph.follow(fromRef, navName);
  const targetId = targetRef?.id ?? null;
  for (const item of existing) {
    if (item.ref.id !== targetId) {
      await graph.unlink({ type: linkType, from: fromRef, to: item.ref });
    }
  }
  if (targetId && !existing.some((item) => item.ref.id === targetId) && await tryRead(graph, targetRef)) {
    await graph.link({ type: linkType, from: fromRef, to: targetRef });
  }
}

function deriveCombinedFactorVersionStateEdit(evalLedger = [], admissionLedger = []) {
  const events = [];
  for (const ev of evalLedger) {
    if (!ev || typeof ev !== 'object') continue;
    events.push({
      eventKind: 'evaluation',
      anchorId: ev.reportId ?? '',
      timestamp: ev.evaluatedAt ?? '',
      lifecycleState: ev.lifecycleState,
      failureRationale: ev.failureRationale ?? null,
      failureDirectiveRef: ev.failureDirectiveRef ?? null,
    });
  }
  for (const adm of admissionLedger) {
    if (!adm || typeof adm !== 'object') continue;
    events.push({
      eventKind: 'admission_review',
      anchorId: `${adm.factoryRunId ?? ''}|${adm.reportId ?? ''}`,
      timestamp: adm.reviewedAt ?? '',
      lifecycleState: adm.lifecycleState,
      failureRationale: adm.eliminationReason ?? null,
      failureDirectiveRef: adm.failureDirectiveRef ?? null,
    });
  }
  events.sort(compareFactorCombinedStateEvents);
  const latestEvent = events.length > 0 ? events[events.length - 1] : null;
  const latestFailure = [...events].reverse().find((e) => e.lifecycleState === 'falsified_retained') ?? null;
  return {
    lifecycleState: latestEvent ? latestEvent.lifecycleState : 'registered',
    failureRationale: latestFailure?.failureRationale ?? undefined,
    failureDirectiveRef: latestFailure?.failureDirectiveRef ?? undefined,
  };
}

const REVIEWABLE_TARGET_LINK = {
  VenueApiSurface: { prop: 'apiSurfaceRef', link: 'OperationalReviewVenueApiSurface', label: '场所接口依赖面漂移复核' },
  VenueApiChangeNotice: { prop: 'apiChangeNoticeRef', link: 'OperationalReviewVenueApiChangeNotice', label: '场所接口变更公告复核' },
  HistoricalDataSource: { prop: 'historicalDataSourceRef', link: 'OperationalReviewHistoricalDataSource', label: '历史外部数据源目录异常复核' },
  ImprovementDecision: { prop: 'improvementDecisionRef', link: 'OperationalReviewImprovementDecision', label: '研究策略改进裁定复核' },
  MarketRegime: { prop: 'marketRegimeRef', link: 'OperationalReviewMarketRegime', label: '市场体制异常' },
  TransferCorridor: { prop: 'corridorRef', link: 'OperationalReviewTransferCorridor', label: '充提与跨链通道暂停复核' },
  Opportunity: { prop: 'opportunityRef', link: 'OperationalReviewOpportunity', label: '交易机会成本复核' },
  PlaybookProgram: { prop: 'programRef', link: 'OperationalReviewPlaybookProgram', label: '上游剧本与模型失效复核' },
  TradingMandate: { prop: 'mandateRef', link: 'OperationalReviewMandate', label: '驻场作战令复核' },
  Portfolio: { prop: 'portfolioRef', link: 'OperationalReviewPortfolio', label: '投资组合风控复核' },
  MarginAccount: { prop: 'marginAccountRef', link: 'OperationalReviewMarginAccount', label: '隔离保证金与对账复核' },
  Balance: { prop: 'balanceRef', link: 'OperationalReviewBalance', label: '载体库存对账复核' },
  PositionGroup: { prop: 'positionGroupRef', link: 'OperationalReviewPositionGroup', label: '多腿头寸包失衡复核' },
  Position: { prop: 'positionRef', link: 'OperationalReviewPosition', label: '单市场头寸复核' },
  Study: { prop: 'studyRef', link: 'OperationalReviewStudy', label: '投研课题复核' },
};

function canonicalJson(value) {
  const normalize = (item) => {
    if (Array.isArray(item)) return item.map(normalize);
    if (item && typeof item === 'object') {
      return Object.fromEntries(
        Object.entries(item)
          .filter(([, v]) => v !== undefined)
          .sort(([left], [right]) => left.localeCompare(right, 'en'))
          .map(([k, v]) => [k, normalize(v)]),
      );
    }
    return item;
  };
  return JSON.stringify(normalize(value));
}

const SHA256_K = [
  0x428a2f98, 0x71374491, 0xb5c0fbcf, 0xe9b5dba5, 0x3956c25b, 0x59f111f1, 0x923f82a4, 0xab1c5ed5,
  0xd807aa98, 0x12835b01, 0x243185be, 0x550c7dc3, 0x72be5d74, 0x80deb1fe, 0x9bdc06a7, 0xc19bf174,
  0xe49b69c1, 0xefbe4786, 0x0fc19dc6, 0x240ca1cc, 0x2de92c6f, 0x4a7484aa, 0x5cb0a9dc, 0x76f988da,
  0x983e5152, 0xa831c66d, 0xb00327c8, 0xbf597fc7, 0xc6e00bf3, 0xd5a79147, 0x06ca6351, 0x14292967,
  0x27b70a85, 0x2e1b2138, 0x4d2c6dfc, 0x53380d13, 0x650a7354, 0x766a0abb, 0x81c2c92e, 0x92722c85,
  0xa2bfe8a1, 0xa81a664b, 0xc24b8b70, 0xc76c51a3, 0xd192e819, 0xd6990624, 0xf40e3585, 0x106aa070,
  0x19a4c116, 0x1e376c08, 0x2748774c, 0x34b0bcb5, 0x391c0cb3, 0x4ed8aa4a, 0x5b9cca4f, 0x682e6ff3,
  0x748f82ee, 0x78a5636f, 0x84c87814, 0x8cc70208, 0x90befffa, 0xa4506ceb, 0xbef9a3f7, 0xc67178f2,
];

function sha256Hex(str) {
  const bytes = new TextEncoder().encode(str);
  const bitLen = bytes.length * 8;
  const paddedLen = Math.ceil((bytes.length + 9) / 64) * 64;
  const buf = new Uint8Array(paddedLen);
  buf.set(bytes);
  buf[bytes.length] = 0x80;
  const view = new DataView(buf.buffer);
  view.setUint32(paddedLen - 8, Math.floor(bitLen / 0x100000000), false);
  view.setUint32(paddedLen - 4, bitLen >>> 0, false);

  let h0 = 0x6a09e667; let h1 = 0xbb67ae85; let h2 = 0x3c6ef372; let h3 = 0xa54ff53a;
  let h4 = 0x510e527f; let h5 = 0x9b05688c; let h6 = 0x1f83d9ab; let h7 = 0x5be0cd19;
  const w = new Uint32Array(64);

  for (let offset = 0; offset < paddedLen; offset += 64) {
    for (let i = 0; i < 16; i += 1) w[i] = view.getUint32(offset + i * 4, false);
    for (let i = 16; i < 64; i += 1) {
      const s0 = ((w[i - 15] >>> 7) | (w[i - 15] << 25)) ^ ((w[i - 15] >>> 18) | (w[i - 15] << 14)) ^ (w[i - 15] >>> 3);
      const s1 = ((w[i - 2] >>> 17) | (w[i - 2] << 15)) ^ ((w[i - 2] >>> 19) | (w[i - 2] << 13)) ^ (w[i - 2] >>> 10);
      w[i] = (w[i - 16] + s0 + w[i - 7] + s1) >>> 0;
    }
    let a = h0; let b = h1; let c = h2; let d = h3;
    let e = h4; let f = h5; let g = h6; let h = h7;
    for (let i = 0; i < 64; i += 1) {
      const S1 = ((e >>> 6) | (e << 26)) ^ ((e >>> 11) | (e << 21)) ^ ((e >>> 25) | (e << 7));
      const ch = (e & f) ^ (~e & g);
      const temp1 = (h + S1 + ch + SHA256_K[i] + w[i]) >>> 0;
      const S0 = ((a >>> 2) | (a << 30)) ^ ((a >>> 13) | (a << 19)) ^ ((a >>> 22) | (a << 10));
      const maj = (a & b) ^ (a & c) ^ (b & c);
      const temp2 = (S0 + maj) >>> 0;
      h = g; g = f; f = e; e = (d + temp1) >>> 0;
      d = c; c = b; b = a; a = (temp1 + temp2) >>> 0;
    }
    h0 = (h0 + a) >>> 0; h1 = (h1 + b) >>> 0; h2 = (h2 + c) >>> 0; h3 = (h3 + d) >>> 0;
    h4 = (h4 + e) >>> 0; h5 = (h5 + f) >>> 0; h6 = (h6 + g) >>> 0; h7 = (h7 + h) >>> 0;
  }
  return [h0, h1, h2, h3, h4, h5, h6, h7].map((n) => n.toString(16).padStart(8, '0')).join('');
}

function nativeDigest(value) {
  return sha256Hex(canonicalJson(value));
}

function resolveOperationalReviewId(reviewId, target) {
  if (!reviewId.endsWith(':')) return reviewId;
  const safeTargetId = String(target.id).replace(/[^A-Za-z0-9._:/-]+/g, '_');
  const candidate = `${reviewId}${target.type}:${safeTargetId}`;
  if (candidate.length <= 200) return candidate;
  const suffix = sha256Hex(`${reviewId}\0${target.type}\0${target.id}`).slice(0, 16);
  return `${candidate.slice(0, 183)}:${suffix}`;
}

function buildRecurringReviewIdEdit(baseId, occurrence) {
  const suffix = `:r${occurrence}`;
  if (baseId.length + suffix.length <= 200) return `${baseId}${suffix}`;
  const hash = sha256Hex(`${baseId}\0${occurrence}`).slice(0, 12);
  return `${baseId.slice(0, 200 - suffix.length - 13)}:${hash}${suffix}`;
}

const HIGH_SEVERITY_CATEGORIES_EDIT = new Set([
  'leg_imbalance',
  'margin_low',
  'ledger_mismatch',
  'activation_failure',
  'venue_api_change',
  'venue_api_surface_drift',
  'heartbeat_lost',
  'state_or_digest_drift',
  'upstream_invalidation',
  'transfer_corridor_paused',
  'negative_markout_toxicity',
  'promotion_velocity_lock',
]);

function isRiskPolicyActiveEdit(policyProps, nowMs = Date.now()) {
  if (!policyProps) return false;
  if (policyProps.validFrom) {
    const fromMs = Date.parse(policyProps.validFrom);
    if (!Number.isFinite(fromMs) || fromMs > nowMs) return false;
  }
  if (policyProps.validUntil) {
    const untilMs = Date.parse(policyProps.validUntil);
    if (!Number.isFinite(untilMs) || untilMs <= nowMs) return false;
  }
  return true;
}

function inferTriggerCategory(reviewId, targetType) {
  const s = String(reviewId);
  if (s.includes('partial-cost')) return 'partial_cost';
  if (s.includes('imbalance')) return 'leg_imbalance';
  if (s.includes('margin')) return 'margin_low';
  if (s.includes('toxic')) return 'negative_markout_toxicity';
  if (s.includes('mismatch') || s.includes('reconciliation')) return 'ledger_mismatch';
  if (s.includes('heartbeat')) return 'heartbeat_lost';
  if (s.includes('venue-api-surface-drift') || s.includes('api-surface')) return 'venue_api_surface_drift';
  if (s.includes('venue-api-change') || s.includes('api-notice')) return 'venue_api_change';
  if (s.includes('drift')) return 'state_or_digest_drift';
  if (s.includes('upstream')) return 'upstream_invalidation';
  if (s.includes('corridor')) return 'transfer_corridor_paused';
  if (s.includes('promotion-velocity') || s.includes('coach-lock')) return 'promotion_velocity_lock';
  if (s.includes('activation')) return 'activation_failure';
  if (s.includes('study-blocked') || s.includes('convergence')) return 'workflow_convergence';
  if (s.includes('screening')) return 'screening_design_review';
  if (s.includes('hypothesis')) return 'research_hypothesis_review';
  if (s.includes('recheck') || s.includes('exploratory')) return 'exploratory_recheck';
  if (targetType === 'VenueApiSurface') return 'venue_api_surface_drift';
  if (targetType === 'VenueApiChangeNotice') return 'venue_api_change';
  if (targetType === 'MarketRegime') return 'regime_mismatch';
  if (targetType === 'TransferCorridor') return 'transfer_corridor_paused';
  if (targetType === 'PlaybookProgram') return 'upstream_invalidation';
  return 'manual';
}

function assertGovernanceKey(type, id) {
  if (typeof id === 'string' && SOURCE_MIRROR_KEY_RE.test(id)) {
    throw new Error(`Single-writer violation: ${type} key "${id}" is reserved for read-only source pipelines`);
  }
}

async function tryRead(objects, ref) {
  try {
    return await objects.read(ref);
  } catch {
    return null;
  }
}

async function queryAll(objects, spec, maxPages = 1000) {
  const items = [];
  let cursor;
  for (let page = 0; page < maxPages; page += 1) {
    const res = await objects.query({ ...spec, limit: spec.limit ?? 100, ...(cursor ? { cursor } : {}) });
    if (!Array.isArray(res?.items)) throw new Error('Incomplete ' + spec.type + ' query');
    items.push(...res.items);
    cursor = res?.cursor;
    if (!cursor) break;
  }
  if (cursor) throw new Error('Incomplete ' + spec.type + ' query');
  return items;
}

const relationKey = (id) => typeof id === 'string' && /^[A-Za-z0-9][A-Za-z0-9._:/-]{0,199}$/.test(id);

async function readRelationObject(graph, ref) {
  const row = await graph.read(ref);
  if (row?.ref?.type !== ref.type || row.ref.id !== ref.id) {
    throw new Error('Expected an accessible relation object with the requested key');
  }
  return row;
}

export function createEdits({ domainRelations }) {
  async function ensureLinked(graph, linkType, from, nav, to, { single = false } = {}) {
    if (!to?.id) return false;
    const existing = await graph.follow(from, nav);
    if (existing.some((item) => item.ref.id === to.id)) return false;
    if (single && existing.length > 0) {
      throw new Error(`Conflicting ${linkType} link on ${from.type}:${from.id}: already linked to ${existing[0].ref.id}, cannot link ${to.id}`);
    }
    if (!(await tryRead(graph, to))) return false;
    await graph.link({ type: linkType, from, to });
    return true;
  }

  async function linkMandateReceipt(graph, mandate, receipt, recDoc) {
    // 1. Update bounded 1:1 TradingMandateLastReceipt pointer to latest receipt
    const existingLinks = await graph.follow(mandate, 'lastReceipt');
    let alreadyLinked = false;
    for (const item of existingLinks) {
      if (item.ref.id === receipt.id) {
        alreadyLinked = true;
      } else {
        await graph.unlink({ type: 'TradingMandateLastReceipt', from: mandate, to: item.ref });
      }
    }
    if (!alreadyLinked) {
      await graph.link({ type: 'TradingMandateLastReceipt', from: mandate, to: receipt });
    }
    // 2. Record key-only scalar mandateRef on the receipt so historical ownership stays queryable
    //    without fanning out an unbounded many-side relation on TradingMandate.
    if (recDoc && !recDoc.properties?.mandateRef) {
      await graph.edit(receipt, recDoc.revision, { mandateRef: mandate.id });
    }
  }

  function transitionMandate({ mandate, toState, receipt }, context) {
    return context.edit(mandate, async (graph) => {
      const doc = await graph.read(mandate);
      const patch = { state: toState };
      let recDoc = null;
      let receiptObservedAt = null;
      let receiptPayloadDigest = null;
      if (receipt) {
        recDoc = await graph.read(receipt);
        receiptObservedAt = recDoc.properties?.observedAt ?? null;
        receiptPayloadDigest = recDoc.properties?.payloadDigest ?? null;
        patch.lastReceiptRef = receipt.id;
      }
      if (['ShadowProbing', 'PaperSimulating', 'Activating', 'LiveGuarded'].includes(toState)) {
        patch.desiredState = 'active';
      } else if (toState === 'AwaitingApproval') {
        const submitter = context.principal?.actorOwner ?? context.principal?.owner;
        if (submitter && !submitter.startsWith('org:')) {
          patch.requestedBy = submitter;
        }
      } else if (toState === 'Draft') {
        patch.desiredState = 'suspended';
        if (doc.properties?.observedState && !['suspended', 'unknown'].includes(doc.properties.observedState)) {
          patch.syncDriftStatus = 'state_mismatch';
        } else {
          patch.syncDriftStatus = 'in_sync';
        }
      } else if (['PausedByRegimeOrRisk', 'SuspensionRequested', 'Suspended'].includes(toState)) {
        patch.desiredState = 'suspended';
        if (toState !== 'Suspended' && doc.properties?.observedState && doc.properties.observedState !== 'suspended') {
          patch.syncDriftStatus = 'state_mismatch';
        }
      } else if (['RetirementRequested', 'Retired'].includes(toState)) {
        patch.desiredState = 'retired';
        if (toState !== 'Retired' && doc.properties?.observedState && doc.properties.observedState !== 'retired') {
          patch.syncDriftStatus = 'state_mismatch';
        }
      }
      if (['LiveGuarded', 'ShadowProbing', 'PaperSimulating'].includes(toState) && receipt) {
        patch.observedState = 'active';
        patch.observedAt = receiptObservedAt ?? new Date().toISOString();
        if (receiptPayloadDigest) patch.observedDigest = receiptPayloadDigest;
        const digestMatches = !receiptPayloadDigest
          || !doc.properties?.configDigest
          || receiptPayloadDigest === doc.properties.configDigest;
        patch.syncDriftStatus = digestMatches ? 'in_sync' : 'digest_mismatch';
        patch.heartbeatAgeSeconds = 0;
      } else if (toState === 'Suspended') {
        patch.observedState = 'suspended';
        patch.observedAt = receiptObservedAt ?? new Date().toISOString();
        if (receiptPayloadDigest) patch.observedDigest = receiptPayloadDigest;
        patch.syncDriftStatus = 'in_sync';
      } else if (toState === 'Retired') {
        const retiredIso = receiptObservedAt ?? new Date().toISOString();
        patch.observedState = 'retired';
        patch.observedAt = retiredIso;
        patch.retiredAt = doc.properties?.retiredAt ?? retiredIso;
        if (receiptPayloadDigest) patch.observedDigest = receiptPayloadDigest;
        patch.syncDriftStatus = 'in_sync';
      } else if (toState === 'ActivationFailed') {
        patch.observedState = 'unknown';
        patch.observedAt = receiptObservedAt ?? new Date().toISOString();
        patch.syncDriftStatus = 'state_mismatch';
      }
      await graph.edit(mandate, doc.revision, patch);
      if (receipt) {
        await linkMandateReceipt(graph, mandate, receipt, recDoc);
      }
    });
  }

  const editHandlers = {
    CreateStudy({
      studyId, title, owner, parentStudyRef, studySlug, stageKey, branchRole,
      paradigm, hypothesisAxis, researchAllocationMode,
      problem, falsifiableHypothesis, acceptanceCriteria, screeningSpecDigest, budgetCapJson,
      gitBranch, gitCommitSha, externalIssueOrPrRef, reportArtifactUri, reportArtifactDigest,
      targetMetric, targetThreshold,
      addressedDirectiveRefs = [], periodFrom, periodTo, datasetFamily,
      inputSnapshotResourceIds, trainingRunResourceIds, knownAt,
    }, context) {
      assertGovernanceKey('Study', studyId);
      const validParadigms = new Set(['trend_alpha', 'cross_arb_carry', 'hft_microstructure', 'onchain_mev', 'prediction_parity', 'risk_rebalance']);
      const validAxes = new Set(['data_readiness', 'representation', 'horizon', 'calibration', 'model_family', 'cost_decision_rule']);
      const validModes = new Set(['bandit_guided', 'unguided_control', 'manual']);
      if (typeof paradigm !== 'string' || !validParadigms.has(paradigm.trim())) {
        throw new Error(`Fail-closed: CreateStudy requires a valid paradigm, got ${JSON.stringify(paradigm)}`);
      }
      if (typeof hypothesisAxis !== 'string' || !validAxes.has(hypothesisAxis.trim())) {
        throw new Error(`Fail-closed: CreateStudy requires a valid hypothesisAxis, got ${JSON.stringify(hypothesisAxis)}`);
      }
      if (typeof researchAllocationMode !== 'string' || !validModes.has(researchAllocationMode.trim())) {
        throw new Error(`Fail-closed: CreateStudy requires a valid researchAllocationMode, got ${JSON.stringify(researchAllocationMode)}`);
      }
      if (parentStudyRef && parentStudyRef === studyId) {
        throw new Error(`Fail-closed: Study ${studyId} cannot set parentStudyRef to itself`);
      }
      const normalizedKnownAt = assertOptionalStrictIsoUtcEdit('Study.knownAt', knownAt) ?? new Date().toISOString();
      const studyRef = { type: 'Study', id: studyId };
      const createdByActor = cexReplayActor(context.principal);
      return context.edit(studyRef, async (graph) => {
        await graph.create(studyRef, {
          studyId,
          title,
          owner,
          ...(createdByActor ? { createdByActor } : {}),
          ...(parentStudyRef ? { parentStudyRef } : {}),
          ...(studySlug ? { studySlug } : {}),
          ...(stageKey ? { stageKey } : {}),
          ...(branchRole ? { branchRole } : {}),
          paradigm: paradigm.trim(),
          hypothesisAxis: hypothesisAxis.trim(),
          researchAllocationMode: researchAllocationMode.trim(),
          problem,
          ...(falsifiableHypothesis ? { falsifiableHypothesis } : {}),
          ...(acceptanceCriteria ? { acceptanceCriteria } : {}),
          ...(screeningSpecDigest ? { screeningSpecDigest } : {}),
          ...(budgetCapJson ? { budgetCapJson } : {}),
          ...(gitBranch ? { gitBranch } : {}),
          ...(gitCommitSha ? { gitCommitSha } : {}),
          ...(externalIssueOrPrRef ? { externalIssueOrPrRef } : {}),
          ...(reportArtifactUri ? { reportArtifactUri } : {}),
          ...(reportArtifactDigest ? { reportArtifactDigest } : {}),
          targetMetric,
          targetThreshold,
          ...(addressedDirectiveRefs.length ? { addressedDirectiveRefs } : {}),
          ...(periodFrom ? { periodFrom } : {}),
          ...(periodTo ? { periodTo } : {}),
          ...(datasetFamily ? { datasetFamily } : {}),
          ...(inputSnapshotResourceIds?.length ? { inputSnapshotResourceIds } : {}),
          ...(trainingRunResourceIds?.length ? { trainingRunResourceIds } : {}),
          knownAt: normalizedKnownAt,
          state: 'Proposed',
        });
        if (parentStudyRef) {
          const pRef = { type: 'Study', id: parentStudyRef };
          if (await tryRead(graph, pRef)) {
            await graph.link({ type: 'StudyParentStudy', from: studyRef, to: pRef });
          }
        }
        for (const dId of addressedDirectiveRefs) {
          const dRef = { type: 'LearningDirective', id: dId };
          if (await tryRead(graph, dRef)) {
            await graph.link({ type: 'StudyAddressedDirectives', from: studyRef, to: dRef });
          }
        }
      });
    },

    UpdateStudyPlan({
      study, parentStudyRef, studySlug, stageKey, branchRole,
      problem, falsifiableHypothesis, acceptanceCriteria, screeningSpecDigest, budgetCapJson,
      gitBranch, gitCommitSha, externalIssueOrPrRef, reportArtifactUri, reportArtifactDigest,
      addressedDirectiveRefs, periodFrom, periodTo, datasetFamily,
    }, context) {
      return context.edit(study, async (graph) => {
        const current = await graph.read(study);
        const patch = {};
        if (parentStudyRef !== undefined) patch.parentStudyRef = parentStudyRef;
        if (studySlug !== undefined) patch.studySlug = studySlug;
        if (stageKey !== undefined) patch.stageKey = stageKey;
        if (branchRole !== undefined) patch.branchRole = branchRole;
        if (problem !== undefined) patch.problem = problem;
        if (falsifiableHypothesis !== undefined) patch.falsifiableHypothesis = falsifiableHypothesis;
        if (acceptanceCriteria !== undefined) patch.acceptanceCriteria = acceptanceCriteria;
        if (screeningSpecDigest !== undefined) patch.screeningSpecDigest = screeningSpecDigest;
        if (budgetCapJson !== undefined) patch.budgetCapJson = budgetCapJson;
        if (gitBranch !== undefined) patch.gitBranch = gitBranch;
        if (gitCommitSha !== undefined) patch.gitCommitSha = gitCommitSha;
        if (externalIssueOrPrRef !== undefined) patch.externalIssueOrPrRef = externalIssueOrPrRef;
        if (reportArtifactUri !== undefined) patch.reportArtifactUri = reportArtifactUri;
        if (reportArtifactDigest !== undefined) patch.reportArtifactDigest = reportArtifactDigest;
        if (addressedDirectiveRefs !== undefined) patch.addressedDirectiveRefs = addressedDirectiveRefs;
        if (periodFrom !== undefined) patch.periodFrom = periodFrom;
        if (periodTo !== undefined) patch.periodTo = periodTo;
        if (datasetFamily !== undefined) patch.datasetFamily = datasetFamily;
        if (Object.keys(patch).length > 0) {
          await graph.edit(study, current.revision, patch);
        }
        if (parentStudyRef !== undefined) {
          await replaceSingleLinkEdit(
            graph,
            'StudyParentStudy',
            study,
            'parentStudy',
            parentStudyRef ? { type: 'Study', id: parentStudyRef } : null,
          );
        }
        if (Array.isArray(addressedDirectiveRefs)) {
          const existingDirs = await graph.follow(study, 'addressedDirectives');
          const desiredSet = new Set(addressedDirectiveRefs);
          for (const item of existingDirs) {
            if (!desiredSet.has(item.ref.id)) {
              await graph.unlink({ type: 'StudyAddressedDirectives', from: study, to: item.ref });
            }
          }
          const existingSet = new Set(existingDirs.map((item) => item.ref.id));
          for (const dId of desiredSet) {
            if (!existingSet.has(dId)) {
              const dRef = { type: 'LearningDirective', id: dId };
              if (await tryRead(graph, dRef)) {
                await graph.link({ type: 'StudyAddressedDirectives', from: study, to: dRef });
              }
            }
          }
        }
      });
    },

    CreateLearningDirective({
      directiveId, title, scope, summary, falsifiedClaim, recordedAt, recordedBy,
      supersededByRef, dataClassification, markings,
    }, context) {
      assertGovernanceKey('LearningDirective', directiveId);
      const dirRef = { type: 'LearningDirective', id: directiveId };
      return context.edit(dirRef, async (graph) => {
        await graph.create(dirRef, {
          directiveId,
          title,
          status: 'active',
          scope,
          summary,
          falsifiedClaim,
          ...(supersededByRef ? { supersededByRef } : {}),
          recordedAt,
          recordedBy,
          ...([...CEX_REPLAY_FAMILIES.values()].includes(scope) && cexReplayActor(context.principal)
            ? { registeredBy: cexReplayActor(context.principal), registeredAt: new Date().toISOString() } : {}),
          dataClassification,
          markings,
        });
        if (supersededByRef) {
          const supRef = { type: 'LearningDirective', id: supersededByRef };
          if (await tryRead(graph, supRef)) {
            await graph.link({ type: 'LearningDirectiveSupersededBy', from: dirRef, to: supRef });
          }
        }
      });
    },

    RegisterValidationSplit({
      splitId, title, studyRef, datasetFamily, role, frozen = true,
      rangeFrom, rangeTo, rule, inputSnapshotResourceId,
      dataClassification, markings, knownAt, evidenceDigest,
    }, context) {
      assertGovernanceKey('ValidationSplit', splitId);
      const splitObjRef = { type: 'ValidationSplit', id: splitId };
      return context.edit(splitObjRef, async (graph) => {
        await graph.create(splitObjRef, {
          splitId,
          title,
          ...(studyRef ? { studyRef } : {}),
          ...(datasetFamily ? { datasetFamily } : {}),
          role,
          frozen: Boolean(frozen),
          rangeFrom,
          rangeTo,
          ...(rule ? { rule } : {}),
          ...(inputSnapshotResourceId ? { inputSnapshotResourceId } : {}),
          dataClassification,
          markings,
          knownAt: knownAt ?? new Date().toISOString(),
          ...(evidenceDigest ? { evidenceDigest } : {}),
        });
        if (studyRef) {
          const sRef = { type: 'Study', id: studyRef };
          if (await tryRead(graph, sRef)) {
            await graph.link({ type: 'ValidationSplitStudy', from: splitObjRef, to: sRef });
          }
        }
      });
    },

    RegisterProtectedWindowBoundary({
      boundaryId, title, datasetFamily,
      boundaryProjectionVersion, boundaryAuthorityProducer, boundaryCompleteness,
      boundaryGeneratedAt, boundaryExpiresAt,
      protectedWindowCount, protectedWindowsJson, restrictedRefDigestsJson,
      boundaryIntegrityDigest, rule, dataClassification, markings,
    }, context) {
      assertGovernanceKey('ValidationSplit', boundaryId);
      const verdict = validateProtectedWindowBoundaryRecord({
        datasetFamily,
        boundaryProjectionVersion,
        boundaryAuthorityProducer,
        boundaryCompleteness,
        boundaryGeneratedAt,
        boundaryExpiresAt,
        protectedWindowCount,
        protectedWindowsJson,
        restrictedRefDigestsJson,
        boundaryIntegrityDigest,
        dataClassification,
        markings,
      }, { nowMs: Date.now(), allowExpired: false, requireRole: false });
      if (!verdict.ok) {
        throw new Error(`Fail-closed: invalid protected-window boundary projection (${verdict.reason})`);
      }

      let rangeFrom = boundaryGeneratedAt;
      let rangeTo = boundaryExpiresAt;
      if (verdict.windows.length > 0) {
        let minMs = Number.POSITIVE_INFINITY;
        let maxMs = Number.NEGATIVE_INFINITY;
        for (const w of verdict.windows) {
          const fMs = Date.parse(w.rangeFrom);
          const tMs = Date.parse(w.rangeTo);
          if (Number.isFinite(fMs) && fMs < minMs) { minMs = fMs; rangeFrom = w.rangeFrom; }
          if (Number.isFinite(tMs) && tMs > maxMs) { maxMs = tMs; rangeTo = w.rangeTo; }
        }
      }

      const boundaryRef = { type: 'ValidationSplit', id: boundaryId };
      const props = {
        splitId: boundaryId,
        title,
        role: 'boundary_projection',
        frozen: true,
        rangeFrom,
        rangeTo,
        datasetFamily: verdict.datasetFamily,
        ...(rule ? { rule } : {}),
        boundaryProjectionVersion,
        boundaryAuthorityProducer: verdict.boundaryAuthorityProducer,
        boundaryCompleteness,
        boundaryGeneratedAt,
        boundaryExpiresAt,
        protectedWindowCount,
        protectedWindowsJson,
        restrictedRefDigestsJson: restrictedRefDigestsJson ?? '[]',
        boundaryIntegrityDigest,
        dataClassification: { sensitivity: dataClassification?.sensitivity ?? 'INTERNAL', compartments: [] },
        markings: [],
        knownAt: boundaryGeneratedAt,
        evidenceDigest: boundaryIntegrityDigest,
      };

      return context.edit(boundaryRef, async (graph) => {
        const existing = await tryRead(graph, boundaryRef);
        if (existing) {
          if (existing.properties?.role !== 'boundary_projection') {
            throw new Error(`Fail-closed: cannot overwrite non-boundary ValidationSplit ${boundaryId} with boundary_projection`);
          }
          await graph.edit(boundaryRef, existing.revision, props);
        } else {
          await graph.create(boundaryRef, props);
        }
      });
    },

    RegisterHistoricalDataSource({
      sourceId, title, sourceSlug, providerName, status,
      indexUrl, docsUrl, repositoryUrl, indexSha256, changelogRevision, datasetFamily,
      supportedVenues, excludedVenues = [], supportedGranularities,
      supportedSeriesJson, partitioningSpecJson,
      coverageStartUtc, coverageEndUtc, upstreamUpdatedAt,
      licenseSpdx, attributionTerms, knownIssuesJson,
      createdAt, knownAt, sourceSystem,
    }, context) {
      assertGovernanceKey('HistoricalDataSource', sourceId);
      const normKnownAt = assertOptionalStrictIsoUtcEdit('HistoricalDataSource.knownAt', knownAt);
      const normCreatedAt = assertOptionalStrictIsoUtcEdit('HistoricalDataSource.createdAt', createdAt);
      const normCovStart = assertOptionalStrictIsoUtcEdit('HistoricalDataSource.coverageStartUtc', coverageStartUtc);
      const normCovEnd = assertOptionalStrictIsoUtcEdit('HistoricalDataSource.coverageEndUtc', coverageEndUtc);
      const normUpdated = assertOptionalStrictIsoUtcEdit('HistoricalDataSource.upstreamUpdatedAt', upstreamUpdatedAt);
      if (!normKnownAt || !normCovStart || !normCovEnd || !normUpdated) {
        throw new Error('Fail-closed: RegisterHistoricalDataSource requires valid ISO-8601 UTC timestamps');
      }
      const slugNorm = String(sourceSlug ?? '').trim().toLowerCase();
      const normVenues = [...new Set((supportedVenues ?? []).map((v) => String(v).trim().toLowerCase()).filter(Boolean))].sort();
      const normExcluded = [...new Set((excludedVenues ?? []).map((v) => String(v).trim().toLowerCase()).filter(Boolean))].sort();
      if (slugNorm === 'alphapilot' && normVenues.includes('bybit')) {
        throw new Error('Fail-closed: AlphaPilot official index has no Bybit; cross-market substitution is forbidden');
      }
      if (normVenues.some((v) => normExcluded.includes(v))) {
        throw new Error('Fail-closed: supportedVenues must not overlap excludedVenues');
      }
      const normGranularities = [...new Set((supportedGranularities ?? []).map((g) => String(g).trim().toLowerCase()).filter(Boolean))];
      const canonicalSeriesJson = canonicalJson(JSON.parse(supportedSeriesJson));
      const canonicalPartitionJson = canonicalJson(JSON.parse(partitioningSpecJson));
      const canonicalIssuesJson = canonicalJson(JSON.parse(knownIssuesJson));

      const sourceRef = { type: 'HistoricalDataSource', id: sourceId };
      const buildSnapshot = (p, effCreatedAt) => ({
        sourceId,
        title: String(p.title ?? '').trim(),
        sourceSlug: String(p.sourceSlug ?? '').trim().toLowerCase(),
        providerName: String(p.providerName ?? '').trim(),
        status: p.status,
        indexUrl: String(p.indexUrl ?? '').trim(),
        docsUrl: p.docsUrl ? String(p.docsUrl).trim() : null,
        repositoryUrl: p.repositoryUrl ? String(p.repositoryUrl).trim() : null,
        indexSha256: p.indexSha256,
        changelogRevision: String(p.changelogRevision ?? '').trim(),
        datasetFamily: String(p.datasetFamily ?? '').trim(),
        supportedVenues: [...new Set((p.supportedVenues ?? []).map((v) => String(v).trim().toLowerCase()).filter(Boolean))].sort(),
        excludedVenues: [...new Set((p.excludedVenues ?? []).map((v) => String(v).trim().toLowerCase()).filter(Boolean))].sort(),
        supportedGranularities: [...new Set((p.supportedGranularities ?? []).map((g) => String(g).trim().toLowerCase()).filter(Boolean))],
        supportedSeriesJson: canonicalJson(JSON.parse(p.supportedSeriesJson ?? '[]')),
        partitioningSpecJson: canonicalJson(JSON.parse(p.partitioningSpecJson ?? '{}')),
        coverageStartUtc: assertOptionalStrictIsoUtcEdit('snapshot.coverageStartUtc', p.coverageStartUtc),
        coverageEndUtc: assertOptionalStrictIsoUtcEdit('snapshot.coverageEndUtc', p.coverageEndUtc),
        upstreamUpdatedAt: assertOptionalStrictIsoUtcEdit('snapshot.upstreamUpdatedAt', p.upstreamUpdatedAt),
        licenseSpdx: String(p.licenseSpdx ?? '').trim(),
        attributionTerms: String(p.attributionTerms ?? '').trim(),
        knownIssuesJson: canonicalJson(JSON.parse(p.knownIssuesJson ?? '[]')),
        createdAt: effCreatedAt,
        knownAt: assertOptionalStrictIsoUtcEdit('snapshot.knownAt', p.knownAt),
        sourceSystem: String(p.sourceSystem ?? '').trim(),
      });

      return context.edit(sourceRef, async (graph) => {
        const existing = await tryRead(graph, sourceRef);
        const effCreatedAt = existing?.properties?.createdAt ?? normCreatedAt ?? normKnownAt;
        const nextSnapshot = buildSnapshot({
          title: title.trim(),
          sourceSlug: slugNorm,
          providerName: providerName.trim(),
          status,
          indexUrl: indexUrl.trim(),
          docsUrl: docsUrl ? docsUrl.trim() : null,
          repositoryUrl: repositoryUrl ? repositoryUrl.trim() : null,
          indexSha256,
          changelogRevision: changelogRevision.trim(),
          datasetFamily: datasetFamily.trim(),
          supportedVenues: normVenues,
          excludedVenues: normExcluded,
          supportedGranularities: normGranularities,
          supportedSeriesJson: canonicalSeriesJson,
          partitioningSpecJson: canonicalPartitionJson,
          coverageStartUtc: normCovStart,
          coverageEndUtc: normCovEnd,
          upstreamUpdatedAt: normUpdated,
          licenseSpdx: licenseSpdx.trim(),
          attributionTerms: attributionTerms.trim(),
          knownIssuesJson: canonicalIssuesJson,
          knownAt: normKnownAt,
          sourceSystem: sourceSystem.trim(),
        }, effCreatedAt);

        if (existing) {
          const ep = existing.properties ?? {};
          const prevSnapshot = buildSnapshot(ep, effCreatedAt);
          if (nativeDigest(prevSnapshot) === nativeDigest(nextSnapshot)) {
            return;
          }
          const prevKnownMs = Date.parse(ep.knownAt ?? '');
          const nextKnownMs = Date.parse(normKnownAt);
          if (!Number.isFinite(prevKnownMs) || nextKnownMs <= prevKnownMs) {
            throw new Error(`Fail-closed: RegisterHistoricalDataSource update requires strictly advancing knownAt (${normKnownAt} <= ${ep.knownAt})`);
          }
          const desiredProps = {
            sourceId,
            title: title.trim(),
            sourceSlug: slugNorm,
            providerName: providerName.trim(),
            status,
            indexUrl: indexUrl.trim(),
            ...(docsUrl ? { docsUrl: docsUrl.trim() } : {}),
            ...(repositoryUrl ? { repositoryUrl: repositoryUrl.trim() } : {}),
            indexSha256,
            changelogRevision: changelogRevision.trim(),
            datasetFamily: datasetFamily.trim(),
            supportedVenues: normVenues,
            excludedVenues: normExcluded,
            supportedGranularities: normGranularities,
            supportedSeriesJson: canonicalSeriesJson,
            partitioningSpecJson: canonicalPartitionJson,
            coverageStartUtc: normCovStart,
            coverageEndUtc: normCovEnd,
            upstreamUpdatedAt: normUpdated,
            licenseSpdx: licenseSpdx.trim(),
            attributionTerms: attributionTerms.trim(),
            knownIssuesJson: canonicalIssuesJson,
            backfillReceiptCount: ep.backfillReceiptCount ?? 0,
            backfillReceiptsJson: ep.backfillReceiptsJson ?? '[]',
            createdAt: effCreatedAt,
            knownAt: normKnownAt,
            sourceSystem: sourceSystem.trim(),
          };
          if (typeof graph.ingestBatch === 'function' && !graph.model?.scenario) {
            await graph.ingestBatch([{ ref: sourceRef, properties: desiredProps }], 'historical-catalog', normKnownAt);
            const prevRcptCount = Number(ep.backfillReceiptCount ?? 0);
            if (prevRcptCount > 0 && ((!docsUrl && ep.docsUrl) || (!repositoryUrl && ep.repositoryUrl))) {
              for (let idx = 1; idx <= Math.min(prevRcptCount, 64); idx += 1) {
                await graph.ingestBatch(
                  [{ ref: sourceRef, properties: null }],
                  `z-receipt-${String(idx).padStart(4, '0')}`,
                  normKnownAt,
                );
              }
            }
          } else {
            await graph.edit(sourceRef, existing.revision, desiredProps);
          }
        } else {
          const desiredProps = {
            sourceId,
            title: title.trim(),
            sourceSlug: slugNorm,
            providerName: providerName.trim(),
            status,
            indexUrl: indexUrl.trim(),
            ...(docsUrl ? { docsUrl: docsUrl.trim() } : {}),
            ...(repositoryUrl ? { repositoryUrl: repositoryUrl.trim() } : {}),
            indexSha256,
            changelogRevision: changelogRevision.trim(),
            datasetFamily: datasetFamily.trim(),
            supportedVenues: normVenues,
            excludedVenues: normExcluded,
            supportedGranularities: normGranularities,
            supportedSeriesJson: canonicalSeriesJson,
            partitioningSpecJson: canonicalPartitionJson,
            coverageStartUtc: normCovStart,
            coverageEndUtc: normCovEnd,
            upstreamUpdatedAt: normUpdated,
            licenseSpdx: licenseSpdx.trim(),
            attributionTerms: attributionTerms.trim(),
            knownIssuesJson: canonicalIssuesJson,
            backfillReceiptCount: 0,
            backfillReceiptsJson: '[]',
            createdAt: effCreatedAt,
            knownAt: normKnownAt,
            sourceSystem: sourceSystem.trim(),
          };
          if (typeof graph.ingestBatch === 'function' && !graph.model?.scenario) {
            await graph.ingestBatch([{ ref: sourceRef, properties: desiredProps }], 'historical-catalog', normKnownAt);
          } else {
            await graph.create(sourceRef, desiredProps);
          }
        }
      });
    },

    RecordHistoricalBackfillReceipt({
      source, receiptId, seriesPath, venue, symbol, granularity,
      partitionPeriod, partitionStartUtc, partitionEndUtc, purgeGapSeconds,
      sourceUri, partitionSha256, indexSha256, changelogRevision,
      gapStartUtc, gapEndUtc, filledSlotCount, conflictCount,
      preservedAuthoritativeCount, quarantinedAnomalyCount,
      conflictTimestampsJson, remainingGapsJson, stagedOutputSha256,
      simulatedGap = false, recordedAt,
    }, context) {
      assertGovernanceKey('HistoricalDataSource', source?.id);
      assertGovernanceKey('HistoricalBackfillReceipt', receiptId);
      const normPartStart = assertOptionalStrictIsoUtcEdit('partitionStartUtc', partitionStartUtc);
      const normPartEnd = assertOptionalStrictIsoUtcEdit('partitionEndUtc', partitionEndUtc);
      const normGapStart = assertOptionalStrictIsoUtcEdit('gapStartUtc', gapStartUtc);
      const normGapEnd = assertOptionalStrictIsoUtcEdit('gapEndUtc', gapEndUtc);
      const normRecordedAt = assertOptionalStrictIsoUtcEdit('recordedAt', recordedAt);
      if (!normPartStart || !normPartEnd || !normGapStart || !normGapEnd || !normRecordedAt) {
        throw new Error('Fail-closed: RecordHistoricalBackfillReceipt requires valid ISO-8601 UTC timestamps');
      }
      const ALPHAPILOT_MIN_PURGE_MARGIN_SECONDS_EDIT = 86400;
      if (
        purgeGapSeconds !== undefined
        && (typeof purgeGapSeconds !== 'number' || !Number.isSafeInteger(purgeGapSeconds) || purgeGapSeconds < ALPHAPILOT_MIN_PURGE_MARGIN_SECONDS_EDIT)
      ) {
        throw new Error(`Fail-closed: purgeGapSeconds (${purgeGapSeconds}) must be >= ${ALPHAPILOT_MIN_PURGE_MARGIN_SECONDS_EDIT}s`);
      }
      const effPurgeSecEdit = purgeGapSeconds ?? ALPHAPILOT_MIN_PURGE_MARGIN_SECONDS_EDIT;
      if (preservedAuthoritativeCount !== conflictCount) {
        throw new Error('Fail-closed: preservedAuthoritativeCount must equal conflictCount (never overwrite authoritative values)');
      }
      const parsedConflicts = conflictTimestampsJson
        ? JSON.parse(conflictTimestampsJson).map((ts) => assertOptionalStrictIsoUtcEdit('conflictTimestamp', ts))
        : [];
      const parsedRemaining = JSON.parse(remainingGapsJson).map((rg) => ({
        startUtc: assertOptionalStrictIsoUtcEdit('remainingGap.startUtc', rg.startUtc),
        endUtc: assertOptionalStrictIsoUtcEdit('remainingGap.endUtc', rg.endUtc),
        missingSlots: Number(rg.missingSlots),
      }));

      const normalizeHistSymbolCoinEdit = (rawSym, quoteAsset, declaredSymbols = null) => (
        resolveQuoteAwareHistoricalCoin(rawSym, quoteAsset, declaredSymbols)
      );

      return context.edit(source, async (graph) => {
        const cur = await graph.read(source);
        const sp = cur.properties ?? {};
        if (sp.status !== 'active') {
          throw new Error(`Fail-closed: HistoricalDataSource '${source.id}' status is '${sp.status}' (must be 'active')`);
        }
        const venueNorm = venue.trim().toLowerCase();
        const granNorm = granularity.trim().toLowerCase();
        const headSupportedVenues = new Set((sp.supportedVenues ?? []).map((v) => String(v).trim().toLowerCase()));
        const headExcludedVenues = new Set((sp.excludedVenues ?? []).map((v) => String(v).trim().toLowerCase()));
        if (!headSupportedVenues.has(venueNorm) || headExcludedVenues.has(venueNorm)) {
          throw new Error(`Fail-closed: venue '${venueNorm}' is not supported by ${source.id} (no cross-market substitution)`);
        }

        // Resolve verified governing snapshot from Foundry engine bi-temporal history (`P1-R2-2` + Thread 1)
        const matchedSnap = await resolveHistoricalCatalogSnapshotByDigest(graph, source, sp, indexSha256);
        if (!matchedSnap || matchedSnap.status !== 'active') {
          throw new Error(`Fail-closed: indexSha256 '${indexSha256}' does not match an active catalog snapshot on '${source.id}'`);
        }
        const snapSupportedVenues = new Set((matchedSnap.supportedVenues ?? []).map((v) => String(v).trim().toLowerCase()));
        const snapExcludedVenues = new Set((matchedSnap.excludedVenues ?? []).map((v) => String(v).trim().toLowerCase()));
        if (!snapSupportedVenues.has(venueNorm) || snapExcludedVenues.has(venueNorm)) {
          throw new Error(`Fail-closed: venue '${venueNorm}' is not supported by governing snapshot on '${source.id}'`);
        }
        const declaredSeries = JSON.parse(matchedSnap.supportedSeriesJson ?? '[]');
        const matchedSeries = Array.isArray(declaredSeries)
          ? declaredSeries.find((s) => s?.seriesPath === seriesPath.trim() && String(s?.venue ?? '').toLowerCase() === venueNorm && String(s?.granularity ?? '').toLowerCase() === granNorm)
          : null;
        const canonicalSymbol = normalizeHistSymbolCoinEdit(symbol, matchedSeries?.quote ?? null, matchedSeries?.symbols ?? null);
        if (!canonicalSymbol) {
          throw new Error(`Fail-closed: symbol '${symbol}' carries an explicit quote mismatching series '${seriesPath}' quote '${matchedSeries?.quote ?? ''}'`);
        }

        const receiptCore = {
          receiptId: receiptId.trim(),
          seriesPath: seriesPath.trim(),
          venue: venueNorm,
          symbol: canonicalSymbol,
          granularity: granNorm,
          partitionPeriod: partitionPeriod.trim(),
          partitionStartUtc: normPartStart,
          partitionEndUtc: normPartEnd,
          purgeGapSeconds: effPurgeSecEdit,
          sourceUri: sourceUri.trim(),
          partitionSha256,
          indexSha256,
          changelogRevision: changelogRevision.trim(),
          gapStartUtc: normGapStart,
          gapEndUtc: normGapEnd,
          filledSlotCount,
          conflictCount,
          preservedAuthoritativeCount,
          quarantinedAnomalyCount,
          conflictTimestamps: parsedConflicts,
          remainingGaps: parsedRemaining,
          stagedOutputSha256,
          simulatedGap: Boolean(simulatedGap),
          recordedAt: normRecordedAt,
        };
        const receiptDigest = nativeDigest(receiptCore);
        const receiptEntry = {
          ...receiptCore,
          receiptDigest,
        };

        const existingReceipts = Array.isArray(JSON.parse(sp.backfillReceiptsJson ?? '[]'))
          ? JSON.parse(sp.backfillReceiptsJson ?? '[]')
          : [];
        const prevSameId = existingReceipts.find((r) => r?.receiptId === receiptCore.receiptId);
        if (prevSameId) {
          if (prevSameId.receiptDigest === receiptDigest && prevSameId.recordedAt === normRecordedAt) {
            // 100% idempotent re-run: zero duplicate rows, zero ontology revision drift!
            return;
          }
          throw new Error(`Fail-closed: conflicting backfill receipt '${receiptCore.receiptId}' already exists with digest ${prevSameId.receiptDigest}`);
        }
        const MAX_BACKFILL_RECEIPTS_EDIT = 64;
        if (existingReceipts.length >= MAX_BACKFILL_RECEIPTS_EDIT) {
          throw new Error(`Fail-closed: backfillReceiptsJson capacity (${MAX_BACKFILL_RECEIPTS_EDIT}) reached without silent eviction`);
        }
        const nextReceipts = [...existingReceipts, receiptEntry]
          .sort((a, b) => String(a.recordedAt).localeCompare(String(b.recordedAt), 'en') || String(a.receiptId).localeCompare(String(b.receiptId), 'en'));
        const nextTotalCount = Math.max(Number(sp.backfillReceiptCount ?? 0) + 1, nextReceipts.length);
        const nextReceiptsJson = canonicalJson(nextReceipts);
        if (typeof graph.ingestBatch === 'function' && !graph.model?.scenario) {
          const nextFullProps = {
            sourceId: source.id,
            title: sp.title,
            sourceSlug: sp.sourceSlug,
            providerName: sp.providerName,
            status: sp.status,
            indexUrl: sp.indexUrl,
            ...(sp.docsUrl ? { docsUrl: sp.docsUrl } : {}),
            ...(sp.repositoryUrl ? { repositoryUrl: sp.repositoryUrl } : {}),
            indexSha256: sp.indexSha256,
            changelogRevision: sp.changelogRevision,
            datasetFamily: sp.datasetFamily,
            supportedVenues: sp.supportedVenues,
            ...(sp.excludedVenues !== undefined ? { excludedVenues: sp.excludedVenues } : {}),
            supportedGranularities: sp.supportedGranularities,
            supportedSeriesJson: sp.supportedSeriesJson,
            partitioningSpecJson: sp.partitioningSpecJson,
            coverageStartUtc: sp.coverageStartUtc,
            coverageEndUtc: sp.coverageEndUtc,
            upstreamUpdatedAt: sp.upstreamUpdatedAt,
            licenseSpdx: sp.licenseSpdx,
            attributionTerms: sp.attributionTerms,
            knownIssuesJson: sp.knownIssuesJson,
            backfillReceiptCount: nextTotalCount,
            backfillReceiptsJson: nextReceiptsJson,
            createdAt: sp.createdAt,
            knownAt: sp.knownAt,
            sourceSystem: sp.sourceSystem,
          };
          await graph.ingestBatch(
            [{ ref: source, properties: nextFullProps }],
            `z-receipt-${String(nextReceipts.length).padStart(4, '0')}`,
            sp.knownAt,
          );
        } else {
          await graph.edit(source, cur.revision, {
            backfillReceiptCount: nextTotalCount,
            backfillReceiptsJson: nextReceiptsJson,
          });
        }
      });
    },

    TransitionLearningDirectiveStatus({ directive, toStatus, supersededBy }, context) {
      return context.edit(directive, async (graph) => {
        const cur = await graph.read(directive);
        const patch = { status: toStatus };
        if (toStatus === 'superseded' && supersededBy) {
          await graph.read(supersededBy);
          patch.supersededByRef = supersededBy.id;
        }
        await graph.edit(directive, cur.revision, patch);
        if (toStatus === 'superseded' && supersededBy) {
          const existing = await graph.follow(directive, 'supersededBy');
          for (const item of existing) {
            if (item.ref.id !== supersededBy.id) {
              await graph.unlink({ type: 'LearningDirectiveSupersededBy', from: directive, to: item.ref });
            }
          }
          if (!existing.some((item) => item.ref.id === supersededBy.id)) {
            await graph.link({ type: 'LearningDirectiveSupersededBy', from: directive, to: supersededBy });
          }
        }
      });
    },

    RecordProgramEvaluationAttestation(
      { program, evaluationReport, conclusion, sealedEvaluationHash, evidenceDigest, attestedAt },
      context,
    ) {
      const actor = context.principal?.actorOwner ?? context.principal?.owner ?? 'independent-evaluator';
      return context.edit(program, async (graph) => {
        const cur = await graph.read(program);
        const patch = {
          sealedEvaluationConclusion: conclusion,
          sealedEvaluationEvidenceDigest: evidenceDigest,
          sealedEvaluationAttestedBy: actor,
          sealedEvaluationAttestedAt: attestedAt ?? new Date().toISOString(),
        };
        if (sealedEvaluationHash) patch.sealedEvaluationHash = sealedEvaluationHash;
        if (evaluationReport?.id) patch.primaryEvaluationRef = evaluationReport.id;
        if (conclusion === 'does_not_meet') {
          patch.upstreamHealth = 'evaluation_failed';
        } else if (conclusion === 'meets_objectives' && cur.properties?.upstreamHealth === 'evaluation_failed') {
          patch.upstreamHealth = 'healthy';
        }
        await graph.edit(program, cur.revision, patch);
        if (evaluationReport?.id) {
          const existing = await graph.follow(program, 'primaryEvaluation');
          for (const item of existing) {
            if (item.ref.id !== evaluationReport.id) {
              await graph.unlink({ type: 'PlaybookProgramEvaluation', from: program, to: item.ref });
            }
          }
          if (!existing.some((item) => item.ref.id === evaluationReport.id)) {
            if (await tryRead(graph, evaluationReport)) {
              await graph.link({ type: 'PlaybookProgramEvaluation', from: program, to: evaluationReport });
            }
          }
        }
      });
    },

    UpdateRiskPolicy(input, context) {
      const { riskPolicy, expectedRevision, version } = input;
      assertGovernanceKey('RiskPolicy', riskPolicy.id);
      return context.edit(riskPolicy, async (graph) => {
        await graph.read(riskPolicy);
        const patch = { version };
        for (const field of [
          'maxOrderNotionalUsd',
          'maxSlippageBps',
          'maxAbsDeltaUsd',
          'maxAbsGammaUsd',
          'maxSingleLegUnhedgedMs',
          'minMarginBufferRatio',
          'maxInventorySkewRatio',
          'maxEventJumpLossUsd',
          'allowCrossOracleBasis',
          'maxPromotionsPerWindow',
          'promotionWindowDays',
          'dailyKillSwitchPct',
          'allowLiveExecution',
          'validFrom',
          'validUntil',
        ]) {
          if (Object.hasOwn(input, field) && input[field] !== undefined) {
            patch[field] = input[field];
          }
        }
        await graph.edit(riskPolicy, expectedRevision, patch);
      });
    },

    RelateV3DomainRecords(input, context) {
      const { domain, objectTypes, objectIds, relationNames, additionsOnly, pruneMany } = input;
      if (Object.hasOwn(input, 'objectTypes') && (!Array.isArray(objectTypes) || !objectTypes.length
        || objectTypes.some((type) => typeof type !== 'string' || !type || type.length > 80)
        || new Set(objectTypes).size !== objectTypes.length)) {
        throw new Error('Expected a nonempty list of unique objectTypes');
      }
      const allowedTypes = objectTypes ? new Set(objectTypes) : null;
      if (allowedTypes?.has('ResearchRun')) throw new Error('Experiment ownership is fixed at request time');
      let specs = domainRelations.filter((r) => r.domain === domain && (allowedTypes ? allowedTypes.has(r.type) : r.sourceBacked !== false));
      // A domain sweep projects the newest regime once from the regime batch.
      // Explicit Market batches can also repair their stored pointer directly.
      const pointer = domainRelations.find(r => r.pointer)?.pointer;
      if (domain === pointer?.domain && allowedTypes?.has(pointer.type) && !allowedTypes.has(pointer.to)) {
        specs.push(pointer);
      }
      const selected = Object.hasOwn(input, 'objectIds');
      if (selected && (allowedTypes?.size !== 1 || !specs.length || !Array.isArray(objectIds)
        || !objectIds.length || objectIds.length > 32 || !objectIds.every(relationKey)
        || new Set(objectIds).size !== objectIds.length)) {
        throw new Error('Expected one related type in this domain and 1–32 unique objectIds');
      }
      if (Object.hasOwn(input, 'additionsOnly') && (!selected || typeof additionsOnly !== 'boolean')) {
        throw new Error('Expected boolean additionsOnly with an explicit key batch');
      }
      if (Object.hasOwn(input, 'pruneMany') && (!selected || typeof pruneMany !== 'boolean' || (additionsOnly && pruneMany))) {
        throw new Error('Expected boolean pruneMany with an explicit key batch and additionsOnly !== true');
      }
      if (Object.hasOwn(input, 'relationNames')) {
        if (!selected || !Array.isArray(relationNames) || !relationNames.length || relationNames.length > 32
          || new Set(relationNames).size !== relationNames.length
          || !relationNames.every((name) => specs.some((spec) => !spec.history && spec.name === name))) {
          throw new Error('Expected unique relationNames owned by the selected source type');
        }
        specs = specs.filter((spec) => relationNames.includes(spec.name));
      }
      const anchorSuffix = allowedTypes ? `:${[...allowedTypes].sort().join(',')}` : '';
      const anchor = { type: 'OperationalReview', id: `relate:${domain}${anchorSuffix.length > 175 ? ':' + sha256Hex(anchorSuffix) : anchorSuffix}` };
      return context.edit(anchor, async (graph) => {
        const summary = { domain, linked: 0, unlinked: 0, missingTargetsCount: 0, missingTargetsSample: [] };
        const additions = [];
        const pointerUpdates = [];
        let remainingTargets = 256;
        function unresolved(spec, count = 1) {
          // Do not disclose hidden target keys or distinguish absent from denied.
          summary.missingTargetsCount += count;
          if (summary.missingTargetsSample.length < 2 && !summary.missingTargetsSample.includes(spec.link)) {
            summary.missingTargetsSample.push(spec.link);
          }
        }
        async function target(spec, ref) {
          try {
            return await readRelationObject(graph, ref);
          } catch (err) {
            // Preserve selected-key atomicity. Only known visibility/absence
            // failures are recoverable in bulk, never transport or engine errors.
            if (selected || !(['NOT_FOUND', 'FORBIDDEN'].includes(err.code) || [403, 404].includes(err.status))) throw err;
            unresolved(spec);
            return null;
          }
        }
        async function reconcile(row, spec, knownTarget) {
          const raw = row.properties?.[spec.key];
          const ids = spec.many ? (Array.isArray(raw) ? raw : []) : (raw == null ? [] : [raw]);
          // Mandate subscriptions and account grants are authoritative snapshots.
          // The shadow ETL submits just objectIds, without an explicit prune flag.
          const exact = !spec.many || pruneMany || (!additionsOnly && spec.type === 'TradingMandate');
          if (!ids.length && (additionsOnly || !exact)) return;
          if (selected) {
            remainingTargets -= ids.length;
            if (remainingTargets < 0 || !ids.every(relationKey)) {
              throw new Error('Expected at most 256 valid relation targets per key batch');
            }
          }
          // Foundry masks unreadable cells as null. Only a visible empty key
          // authorizes removal of previously established links.
          if (raw == null && graph.access?.cell && !graph.access.cell(graph.model, spec.type, spec.key, row.properties)) {
            unresolved(spec);
            return;
          }
          if (!selected && graph.access?.canRead && !graph.access.canRead(graph.model, spec.to)) {
            if (ids.length) unresolved(spec, ids.length);
            return;
          }
          const current = await graph.follow(row.ref, spec.name);
          const desired = new Set(ids);
          const stale = exact ? current.filter(item => !desired.has(item.ref.id)) : [];
          if (additionsOnly && stale.length) throw new Error('Conflicting single-valued relation in additionsOnly batch');
          const existing = new Set(current.map(item => item.ref.id));
          const ready = [];
          for (const id of desired) {
            if (existing.has(id)) continue;
            const to = { type: spec.to, id };
            const replacement = knownTarget ?? await target(spec, to);
            if (!replacement) continue;
            if (spec === pointer && replacement.properties.marketRef !== row.ref.id) {
              throw new Error('Market.lastRegimeRef must refer to the same market');
            }
            ready.push({ type: spec.link, from: row.ref, to });
          }
          if (additionsOnly) {
            additions.push(...ready);
            return;
          }
          // A missing replacement is not a clear. Keep the last usable edge.
          if (!spec.many && ids.length && !existing.has(raw) && !ready.length) return;
          for (const item of stale) {
            await graph.unlink({ type: spec.link, from: row.ref, to: item.ref });
            summary.unlinked += 1;
          }
          for (const edge of ready) {
            await graph.link(edge);
            summary.linked += 1;
          }
        }

        for (const [type, bindings] of Object.entries(Object.groupBy(specs, spec => spec.type))) {
          // Scalar-only Opportunity batches are still valid source receipts.
          // A bulk sweep has no reason to walk that history.
          if (!selected && bindings.every(spec => spec.history && !spec.pointer)) continue;
          const regime = bindings.find(spec => spec.pointer);
          const rows = [];
          if (selected) {
            for (const id of [...objectIds].sort()) rows.push(await readRelationObject(graph, { type, id }));
          }
          if (!regime) {
            const sources = selected ? rows : await queryAll(graph, { type, limit: 100 });
            for (const spec of bindings) {
              if (!spec.history) for (const row of sources) await reconcile(row, spec);
            }
            continue;
          }

          // Selected keys identify markets, not an exhaustive slice of history.
          // A bulk upgrade folds every cursor page once, keeping one row per market.
          const winners = selected ? new Map() : await latestMarketRegimes(graph);
          for (const [marketId, batch] of Map.groupBy(rows, row => row.properties.marketRef)) {
            if (!marketId) {
              unresolved(regime, batch.length);
              continue;
            }
            const latest = await latestMarketRegimes(graph, marketId, latestRegimeByEventAt(batch));
            winners.set(marketId, latest.get(marketId));
          }
          for (const [marketId, winner] of winners) {
            const market = await target(regime, { type: 'Market', id: marketId });
            if (!market) continue;
            const previousId = market.properties.lastRegimeRef;
            let latest = winner;
            if (previousId && previousId !== latest.ref.id) {
              const previous = await target(pointer, { type, id: previousId });
              // Never replace a restricted current observation on partial evidence.
              if (!previous) continue;
              if (previous.properties.marketRef === marketId) latest = latestRegimeByEventAt([latest, previous]);
            }
            // A reused source key may have lost its former event time and state.
            if (regressedRegime(market, latest)) continue;
            if (additionsOnly && previousId && previousId !== latest.ref.id) {
              throw new Error('Conflicting single-valued relation in additionsOnly batch');
            }
            const patch = {
              lastRegimeRef: latest.ref.id,
              lastRegimeEventAt: latest.properties.eventAt ?? latest.properties.observedAt,
              lastRegimeState: latest.properties.regimeState,
            };
            if (Object.entries(patch).some(([key, value]) => market.properties[key] !== value)) {
              if (additionsOnly) pointerUpdates.push({ market, patch });
              else await graph.edit(market.ref, market.revision, patch);
            }
            await reconcile({ ...market, properties: { ...market.properties, ...patch } }, pointer, latest);
          }
        }
        // Check the whole additions-only batch before changing pointers or links.
        for (const { market, patch } of pointerUpdates) await graph.edit(market.ref, market.revision, patch);
        for (const edge of additions) {
          await graph.link(edge);
          summary.linked += 1;
        }
        // Engine 0.20.2 parses the locked write (and each replay) as a strict
        // {type,id} ObjectRef. Carry the bounded JSON receipt in the synthetic
        // anchor's id without creating an OperationalReview or another object.
        while (summary.missingTargetsSample.length && JSON.stringify(summary).length > 200) summary.missingTargetsSample.pop();
        return { type: anchor.type, id: JSON.stringify(summary) };
      });
    },

    UpdateOpportunityCostAssumption(
      { opportunity, expectedRevision, venueFeeBps, networkFeeBps, slippageBps, totalCostBps, coverage },
      context,
    ) {
      return context.edit(opportunity, async (graph) => {
        const current = await graph.read(opportunity);
        const before = current.properties?.costBreakdown ?? {};
        await graph.edit(opportunity, expectedRevision, {
          costBreakdown: {
            ...before,
            venueFeeBps,
            networkFeeBps,
            slippageBps,
            totalCostBps,
            coverage,
          },
          estimatedCostBps: totalCostBps,
          costCoverage: coverage,
        });
      });
    },

    RecordOpportunityTriage(
      { opportunity, riskState, rejectionReason, triageNotes, estimatedEdgeBps, totalCostBps, forecastAssessment },
      context,
    ) {
      return context.edit(opportunity, async (graph) => {
        const current = await graph.read(opportunity);
        const before = current.properties?.costBreakdown ?? {};
        const patch = {
          riskState,
          rejectionReason,
          executable: false,
        };
        let nextCostBreakdown = { ...before };
        let costBreakdownDirty = false;
        if (Number.isFinite(estimatedEdgeBps)) {
          patch.estimatedEdgeBps = estimatedEdgeBps;
        }
        if (Number.isFinite(totalCostBps) && totalCostBps >= 0) {
          patch.estimatedCostBps = totalCostBps;
          // A revised estimate alone cannot establish complete cost coverage.
          nextCostBreakdown = { ...nextCostBreakdown, totalCostBps };
          costBreakdownDirty = true;
        }
        if (forecastAssessment && typeof forecastAssessment === 'object') {
          await assertForwardTriage(graph, opportunity, riskState, forecastAssessment);
          patch.forecastAssessment = forecastAssessment;
          if (current.properties?.paradigm === 'prediction_parity') {
            if (forecastAssessment.recommendedExecutionTier === 'taker_shock_snipe') {
              patch.opportunityFamily = 'prediction_arb';
            } else if (forecastAssessment.recommendedExecutionTier === 'maker_zero_fee_bid') {
              patch.opportunityFamily = 'market_making';
            }
          }
        }
        if (typeof triageNotes === 'string' && triageNotes.trim()) {
          const trimmed = triageNotes.trim().slice(0, 990);
          patch.triageNotes = trimmed;
          nextCostBreakdown = {
            ...nextCostBreakdown,
            unverifiedNotes: trimmed,
          };
          costBreakdownDirty = true;
        }
        if (costBreakdownDirty) {
          patch.costBreakdown = nextCostBreakdown;
        }
        await graph.edit(opportunity, current.revision, patch);
      });
    },

    RecordVenueApiNoticeTriage({ notice, mitigationStatus, remediationRef, triageNotes }, context) {
      return context.edit(notice, async (graph) => {
        const current = await graph.read(notice);
        const patch = { mitigationStatus };
        if (typeof remediationRef === 'string' && remediationRef.trim()) {
          patch.remediationRef = remediationRef.trim().slice(0, 200);
        }
        if (typeof triageNotes === 'string' && triageNotes.trim()) {
          patch.triageNotes = triageNotes.trim().slice(0, 2000);
        }
        await graph.edit(notice, current.revision, patch);
      });
    },

    async OpenOperationalReview(
      {
        reviewId, target, reason, recommendations,
        priority, triggerCategory: explicitTriggerCategory, studyStage,
        impactedDecision, verificationCondition, externalRef,
      },
      context,
    ) {
      assertGovernanceKey('OperationalReview', reviewId);
      const binding = REVIEWABLE_TARGET_LINK[target.type];
      if (!binding) throw new Error(`Type ${target.type} does not implement Reviewable`);
      const actor = context.principal?.actorOwner ?? context.principal?.owner ?? 'monday-automate';
      const baseReviewId = resolveOperationalReviewId(reviewId, target);
      let effectiveReviewId = baseReviewId;

      // For Automate-style prefix IDs (ending in ':'), remain idempotent while an active review exists,
      // but open a new recurring review (:r2, :r3, ...) if all prior reviews for this incident were closed!
      if (reviewId.endsWith(':') && context.objects) {
        const baseExisting = await tryRead(context.objects, { type: 'OperationalReview', id: baseReviewId });
        if (baseExisting && ['resolved', 'dismissed'].includes(baseExisting.properties?.status)) {
          let chosen = null;
          for (let occurrence = 2; occurrence <= 100; occurrence += 1) {
            const candId = buildRecurringReviewIdEdit(baseReviewId, occurrence);
            const candExisting = await tryRead(context.objects, { type: 'OperationalReview', id: candId });
            if (!candExisting || !['resolved', 'dismissed'].includes(candExisting.properties?.status)) {
              chosen = candId;
              break;
            }
          }
          if (!chosen) {
            throw new Error(`OperationalReview recurrence limit exceeded for ${baseReviewId}`);
          }
          effectiveReviewId = chosen;
        }
      }
      const reviewRef = { type: 'OperationalReview', id: effectiveReviewId };

      return context.edit(reviewRef, async (graph) => {
        const targetDoc = await graph.read(target);
        const targetTitle = targetDoc.properties?.title ?? target.id;
        const existing = await tryRead(graph, reviewRef);
        if (!existing) {
          const triggerCategory = explicitTriggerCategory ?? inferTriggerCategory(effectiveReviewId, target.type);
          const priorityTag = priority ? `[${priority}] ` : '';
          const stageValue = studyStage ?? (target.type === 'Study' ? targetDoc.properties?.stageKey : undefined);
          const props = {
            reviewId: effectiveReviewId,
            title: `${priorityTag}【${binding.label}】${targetTitle}`,
            targetType: target.type,
            targetId: target.id,
            [binding.prop]: target.id,
            triggerCategory,
            severity: priority === 'P0' || HIGH_SEVERITY_CATEGORIES_EDIT.has(triggerCategory) ? 'high' : 'medium',
            ...(priority ? { priority } : {}),
            ...(stageValue ? { studyStage: stageValue } : {}),
            status: 'pending_review',
            assessment: reason,
            ...(impactedDecision ? { impactedDecision } : {}),
            ...(verificationCondition ? { verificationCondition } : {}),
            ...(recommendations ? { recommendations } : {}),
            ...(externalRef ? { externalRef } : {}),
            openedBy: actor,
            openedAt: new Date().toISOString(),
          };
          await graph.create(reviewRef, props);
          await graph.link({ type: binding.link, from: reviewRef, to: target });
        }
      });
    },

    AdvanceOperationalReview({ review, toStatus, recommendations }, context) {
      return context.edit(review, async (graph) => {
        const current = await graph.read(review);
        const patch = { status: toStatus };
        if (recommendations) patch.recommendations = recommendations;
        await graph.edit(review, current.revision, patch);
      });
    },

    PrecommitForwardReplication: precommitForward,
    VerifyForwardReplicationInputs: verifyForward,
    FreezeResearchReplication: freezeReplication,
    AttestResearchReplication: attestReplication,

    RequestCexReplay({ study, arm, variable, engineSha256, requestJson }, context) {
      const run = researchRunRef(requestJson);
      return context.edit(run, async graph => {
        // The action guard validates exact retries under the write lock.
        if (await tryRead(graph, run)) return;
        const current = await graph.read(study);
        const req = JSON.parse(requestJson);
        const knownAt = new Date().toISOString();
        const split = await replaySplitForRequest(graph, current.properties, req, undefined, knownAt);
        if (!split) throw new Error('Replay split is no longer eligible');
        await graph.create(run, {
          runId: run.id, title: req.symbol + ' · ' + arm + ' · ' + variable + ' · ' + run.id.slice(-8),
          studyRef: study.id, studyRevision: current.revision, planDigest: trialPlanDigest(current.properties, split),
          maxTrials: trialBudget(current.properties), datasetFamily: current.properties.datasetFamily,
          state: 'requested', arm, variable, ...trialParameters(req),
          requestedBy: cexReplayActor(context.principal), knownAt,
          requestJson, requestSha256: sha256HexBoundary(requestJson), engineSha256, splitRevision: split.revision,
        });
        await graph.link({ type: 'ResearchRunStudy', from: run, to: study });
      });
    },

    ApproveResearchRun({ run }, context) {
      return context.edit(run, async graph => {
        const current = await graph.read(run);
        if (current.properties.state === 'approved') return;
        await graph.edit(run, current.revision, { state: 'approved', approvedBy: cexReplayActor(context.principal) });
      });
    },

    RecordCexReplayResult({ run, receiptJson }, context) {
      return context.edit(run, async graph => {
        const current = await graph.read(run);
        if (current.properties.receiptJson) return;
        const receipt = JSON.parse(receiptJson);
        await graph.edit(run, current.revision, {
          state: receipt.state, receiptJson, receiptSha256: sha256HexBoundary(receiptJson), ...trialMeasures(receipt),
        });
      });
    },

    AdvanceStudyState({ study, toState }, context) {
      return context.edit(study, async graph => {
        const current = await graph.read(study);
        const approvesForward = replicationMode(current.properties) === 'forward'
          && current.properties.state === 'AwaitingPlanApproval' && toState === 'Executing';
        await graph.edit(study, current.revision, {
          state: toState, ...(approvesForward ? { forwardPlanApprover: cexReplayActor(context.principal) } : {}),
        });
      });
    },

    RegisterPlaybookProgram({
      programId, title, archetype, paradigm, strategyFamily, isBaselineAnchor, objective, codeDigest,
      factorAstJson, strategyConfigJson,
      modelArtifactResourceId, toxicityGuardMode = 'off', legFailurePolicy,
      maxLegUnhedgedMs = 500, studyRef, baselineProgramRef, primaryEvaluationRef,
      targetUnderlyingRefs = [], addressedDirectiveRefs = [], knownAt,
    }, context) {
      assertGovernanceKey('PlaybookProgram', programId);
      const normalizedKnownAt = assertOptionalStrictIsoUtcEdit('PlaybookProgram.knownAt', knownAt) ?? new Date().toISOString();
      const progRef = { type: 'PlaybookProgram', id: programId };
      return context.edit(progRef, async (graph) => {
        await graph.create(progRef, {
          programId,
          title,
          archetype,
          paradigm,
          ...(strategyFamily ? { strategyFamily } : {}),
          ...(typeof isBaselineAnchor === 'boolean' ? { isBaselineAnchor } : {}),
          objective,
          codeDigest,
          ...(studyRef ? { studyRef } : {}),
          ...(baselineProgramRef ? { baselineProgramRef } : {}),
          ...(primaryEvaluationRef ? { primaryEvaluationRef } : {}),
          ...(factorAstJson ? { factorAstJson } : {}),
          ...(strategyConfigJson ? { strategyConfigJson } : {}),
          ...(modelArtifactResourceId ? { modelArtifactResourceId } : {}),
          executionRules: {
            toxicityGuardMode,
            legFailurePolicy,
            maxLegUnhedgedMs,
          },
          ...(targetUnderlyingRefs.length ? { targetUnderlyingRefs } : {}),
          ...(addressedDirectiveRefs.length ? { addressedDirectiveRefs } : {}),
          knownAt: normalizedKnownAt,
        });
        if (studyRef) {
          const sRef = { type: 'Study', id: studyRef };
          if (await tryRead(graph, sRef)) {
            await graph.link({ type: 'PlaybookProgramStudy', from: progRef, to: sRef });
          }
        }
        if (baselineProgramRef) {
          const bRef = { type: 'PlaybookProgram', id: baselineProgramRef };
          if (await tryRead(graph, bRef)) {
            await graph.link({ type: 'PlaybookProgramBaseline', from: progRef, to: bRef });
          }
        }
        if (primaryEvaluationRef) {
          const eRef = { type: 'EvaluationReport', id: primaryEvaluationRef };
          if (await tryRead(graph, eRef)) {
            await graph.link({ type: 'PlaybookProgramEvaluation', from: progRef, to: eRef });
          }
        }
        for (const uId of targetUnderlyingRefs) {
          const uRef = { type: 'Underlying', id: uId };
          if (await tryRead(graph, uRef)) {
            await graph.link({ type: 'PlaybookProgramUnderlyings', from: progRef, to: uRef });
          }
        }
        for (const dId of addressedDirectiveRefs) {
          const dRef = { type: 'LearningDirective', id: dId };
          if (await tryRead(graph, dRef)) {
            await graph.link({ type: 'PlaybookProgramDirectives', from: progRef, to: dRef });
          }
        }
      });
    },

    CreateTradingMandate({
      mandateId, title, program, portfolio, riskPolicy, computeEndpointResourceId,
      environment, initialState, capitalAsset, capitalAmount, configDigest,
      targetMarketRefs = [], marginAccountRefs = [],
    }, context) {
      assertGovernanceKey('TradingMandate', mandateId);
      const actor = context.principal?.actorOwner ?? context.principal?.owner ?? 'operator';
      const isLive = environment === 'live' || environment === 'live_small';
      const state = initialState ?? (isLive ? 'Draft' : (environment === 'shadow' ? 'ShadowProbing' : 'PaperSimulating'));
      if (isLive && state !== 'Draft') {
        throw new Error(`Fail-closed: ${environment} TradingMandate must start in Draft state`);
      }
      const mandateRef = { type: 'TradingMandate', id: mandateId };

      return context.edit(mandateRef, async (graph) => {
        await graph.read(program);
        await graph.read(portfolio);
        await graph.read(riskPolicy);
        for (const mId of targetMarketRefs) {
          await graph.read({ type: 'Market', id: mId });
        }
        for (const aId of marginAccountRefs) {
          await graph.read({ type: 'MarginAccount', id: aId });
        }
        await graph.create(mandateRef, {
          mandateId,
          title,
          programRef: program.id,
          portfolioRef: portfolio.id,
          riskPolicyRef: riskPolicy.id,
          computeEndpointResourceId,
          environment,
          desiredState: state === 'Draft' ? 'suspended' : 'active',
          observedState: 'unknown',
          ...(state === 'Draft' ? { syncDriftStatus: 'in_sync' } : {}),
          allocatedCapital: { assetId: capitalAsset, amount: capitalAmount },
          configDigest,
          requestedBy: actor,
          ...(targetMarketRefs.length ? { targetMarketRefs } : {}),
          ...(marginAccountRefs.length ? { marginAccountRefs } : {}),
          state,
        });
        await graph.link({ type: 'TradingMandateProgram', from: mandateRef, to: program });
        await graph.link({ type: 'TradingMandatePortfolio', from: mandateRef, to: portfolio });
        await graph.link({ type: 'TradingMandateRiskPolicy', from: mandateRef, to: riskPolicy });
        for (const mId of targetMarketRefs) {
          await graph.link({ type: 'TradingMandateMarkets', from: mandateRef, to: { type: 'Market', id: mId } });
        }
        for (const aId of marginAccountRefs) {
          await graph.link({ type: 'TradingMandateMarginAccounts', from: mandateRef, to: { type: 'MarginAccount', id: aId } });
        }
      });
    },

    UpdateTradingMandateConfig(
      {
        mandate, expectedRevision, environment, riskPolicy,
        capitalAsset, capitalAmount, configDigest, targetMarketRefs, marginAccountRefs,
      },
      context,
    ) {
      assertGovernanceKey('TradingMandate', mandate.id);
      return context.edit(mandate, async (graph) => {
        const cur = await graph.read(mandate);
        const cp = cur.properties ?? {};
        const requestedBy = cexReplayActor(context.principal);
        const patch = requestedBy ? { requestedBy } : {};
        if (environment !== undefined) patch.environment = environment;
        if (riskPolicy !== undefined) {
          await graph.read(riskPolicy);
          patch.riskPolicyRef = riskPolicy.id;
        }
        if (capitalAsset !== undefined || capitalAmount !== undefined) {
          patch.allocatedCapital = {
            assetId: capitalAsset ?? cp.allocatedCapital?.assetId ?? 'USDT',
            amount: capitalAmount ?? cp.allocatedCapital?.amount ?? '0',
          };
        }
        if (configDigest !== undefined) {
          patch.configDigest = configDigest;
          // When reconfiguring a stopped/non-active mandate with a new digest, clear stale
          // prior-deployment observations so redeployment approval is not blocked by the old run.
          // If observedState === 'active', keep the live observation intact so real drift stays visible.
          if (configDigest !== cp.configDigest && cp.observedState !== 'active') {
            patch.observedDigest = undefined;
            patch.observedAt = undefined;
            patch.heartbeatAgeSeconds = undefined;
            patch.observedState = 'unknown';
            patch.syncDriftStatus = 'in_sync';
          }
        }
        if (targetMarketRefs !== undefined) {
          for (const mId of targetMarketRefs) {
            await graph.read({ type: 'Market', id: mId });
          }
          patch.targetMarketRefs = targetMarketRefs;
        }
        if (marginAccountRefs !== undefined) {
          for (const aId of marginAccountRefs) {
            await graph.read({ type: 'MarginAccount', id: aId });
          }
          patch.marginAccountRefs = marginAccountRefs;
        }
        await graph.edit(mandate, expectedRevision, patch);

        if (riskPolicy !== undefined) {
          const existingPolicies = await graph.follow(mandate, 'riskPolicy');
          for (const item of existingPolicies) {
            if (item.ref.id !== riskPolicy.id) {
              await graph.unlink({ type: 'TradingMandateRiskPolicy', from: mandate, to: item.ref });
            }
          }
          if (!existingPolicies.some((item) => item.ref.id === riskPolicy.id)) {
            await graph.link({ type: 'TradingMandateRiskPolicy', from: mandate, to: riskPolicy });
          }
        }
        if (targetMarketRefs !== undefined) {
          const existingMarkets = await graph.follow(mandate, 'targetMarkets');
          const desired = new Set(targetMarketRefs);
          for (const item of existingMarkets) {
            if (!desired.has(item.ref.id)) {
              await graph.unlink({ type: 'TradingMandateMarkets', from: mandate, to: item.ref });
            }
          }
          const existingSet = new Set(existingMarkets.map((item) => item.ref.id));
          for (const mId of desired) {
            if (!existingSet.has(mId)) {
              await graph.link({ type: 'TradingMandateMarkets', from: mandate, to: { type: 'Market', id: mId } });
            }
          }
        }
        if (marginAccountRefs !== undefined) {
          const existingAccounts = await graph.follow(mandate, 'marginAccounts');
          const desired = new Set(marginAccountRefs);
          for (const item of existingAccounts) {
            if (!desired.has(item.ref.id)) {
              await graph.unlink({ type: 'TradingMandateMarginAccounts', from: mandate, to: item.ref });
            }
          }
          const existingSet = new Set(existingAccounts.map((item) => item.ref.id));
          for (const aId of desired) {
            if (!existingSet.has(aId)) {
              await graph.link({ type: 'TradingMandateMarginAccounts', from: mandate, to: { type: 'MarginAccount', id: aId } });
            }
          }
        }
      });
    },

    RecordExecutionReceipt(input, context) {
      assertGovernanceKey('ExecutionReceipt', input.receiptId);
      const ref = { type: 'ExecutionReceipt', id: input.receiptId };
      return context.edit(ref, async (graph) => {
        const existing = await tryRead(graph, ref);
        if (!existing) {
          await graph.create(ref, { ...input });
          return;
        }
        const { evidenceDigest: previous, ...stored } = existing.properties;
        const { evidenceDigest, ...submitted } = input;
        if (previous !== undefined && evidenceDigest !== undefined && previous !== evidenceDigest) {
          throw new Error('Conflicting evidenceDigest for existing ExecutionReceipt');
        }
        if (canonicalJson(stored) !== canonicalJson(submitted)) {
          throw new Error('Conflicting fields for existing ExecutionReceipt');
        }
        // A matching legacy receipt can acquire evidence once. Replays never clear or replace it.
        if (previous === undefined && evidenceDigest !== undefined) {
          await graph.edit(ref, existing.revision, { evidenceDigest });
        }
      });
    },

    RecordMandateHeartbeat({ mandate, observedState, observedAt, observedDigest }, context) {
      assertGovernanceKey('TradingMandate', mandate.id);
      return context.edit(mandate, async (graph) => {
        const doc = await graph.read(mandate);
        const mp = doc.properties ?? {};
        const obsMs = Date.parse(observedAt ?? '');
        const nowMs = Date.now();
        const heartbeatAgeSeconds = Number.isFinite(obsMs)
          ? Math.max(0, Math.floor((nowMs - obsMs) / 1000))
          : MAX_HEARTBEAT_AGE_SECONDS_EDIT + 1;
        let syncDriftStatus = 'in_sync';
        if (observedState !== mp.desiredState) {
          syncDriftStatus = 'state_mismatch';
        } else if (mp.configDigest && (!observedDigest || observedDigest !== mp.configDigest)) {
          syncDriftStatus = 'digest_mismatch';
        } else if (heartbeatAgeSeconds > MAX_HEARTBEAT_AGE_SECONDS_EDIT) {
          syncDriftStatus = 'heartbeat_lost';
        }
        const patch = {
          observedState,
          observedAt,
          syncDriftStatus,
          heartbeatAgeSeconds,
          ...(observedDigest ? { observedDigest } : {}),
        };
        await graph.edit(mandate, doc.revision, patch);
      });
    },

    ApproveMandate({ mandate }, context) {
      return context.edit(mandate, async (graph) => {
        const doc = await graph.read(mandate);
        await graph.edit(mandate, doc.revision, { state: 'Authorized' });
      });
    },

    TransitionTradingMandate: transitionMandate,
    RejectMandate: (input, context) => transitionMandate({ ...input, toState: 'Draft' }, context),
    ActivateMandate: (input, context) => transitionMandate({ ...input, toState: 'Activating' }, context),
    RecordMandateActivated({ mandate, receipt }, context) {
      return context.edit(mandate, async (graph) => {
        const doc = await graph.read(mandate);
        const env = doc.properties?.environment ?? 'shadow';
        let toState = 'ShadowProbing';
        if (env === 'paper') {
          toState = 'PaperSimulating';
        } else if (env === 'live' || env === 'live_small') {
          const policyId = doc.properties?.riskPolicyRef;
          const policy = policyId ? await tryRead(graph, { type: 'RiskPolicy', id: policyId }) : null;
          if (!policy?.properties?.allowLiveExecution || !isRiskPolicyActiveEdit(policy.properties)) {
            throw new Error(`Fail-closed: live TradingMandate '${mandate.id}' cannot enter LiveGuarded while RiskPolicy is inactive or allowLiveExecution is false`);
          }
          toState = 'LiveGuarded';
        }
        let recDoc = null;
        let receiptObservedAt = null;
        let receiptPayloadDigest = null;
        if (receipt) {
          recDoc = await graph.read(receipt);
          receiptObservedAt = recDoc.properties?.observedAt ?? null;
          receiptPayloadDigest = recDoc.properties?.payloadDigest ?? null;
        }
        const digestMatches = !receiptPayloadDigest
          || !doc.properties?.configDigest
          || receiptPayloadDigest === doc.properties.configDigest;
        const patch = {
          state: toState,
          desiredState: 'active',
          observedState: 'active',
          observedAt: receiptObservedAt ?? new Date().toISOString(),
          syncDriftStatus: digestMatches ? 'in_sync' : 'digest_mismatch',
          heartbeatAgeSeconds: 0,
          ...(receipt ? { lastReceiptRef: receipt.id } : {}),
          ...(receiptPayloadDigest ? { observedDigest: receiptPayloadDigest } : {}),
        };
        await graph.edit(mandate, doc.revision, patch);
        if (receipt) {
          await linkMandateReceipt(graph, mandate, receipt, recDoc);
        }
      });
    },
    RecordMandateActivationFailed: (input, context) => transitionMandate({ ...input, toState: 'ActivationFailed' }, context),
    RequestSuspendMandate: (input, context) => transitionMandate({ ...input, toState: 'SuspensionRequested' }, context),
    RecordMandateSuspended: (input, context) => transitionMandate({ ...input, toState: 'Suspended' }, context),
    RequestRetireMandate: (input, context) => transitionMandate({ ...input, toState: 'RetirementRequested' }, context),
    RecordMandateRetired: (input, context) => transitionMandate({ ...input, toState: 'Retired' }, context),

    AdvancePositionGroup({ positionGroup, toState }, context) {
      return context.edit(positionGroup, async (graph) => {
        const cur = await graph.read(positionGroup);
        await graph.edit(positionGroup, cur.revision, { state: toState });
      });
    },

    ConfirmTradingDecisionOutcome({ decision, revision, observation, assessment, lesson, appliesWhen }, context) {
      const reviewer = context.principal?.actorOwner ?? context.principal?.owner ?? 'independent-evaluator';
      return context.edit(decision, async (graph) => {
        const d = await graph.read(decision);
        const o = await graph.read(observation);
        const dp = d.properties ?? {};
        const op = o.properties ?? {};
        const isResearchDecision = dp.decisionDomain === 'research_evaluation' || dp.decisionKind === 'ResearchDecisionLoop';
        const isResearchObs = op.observationDomain === 'research_evaluation';
        let authoritativeEvalDoc = null;
        if (isResearchDecision) {
          if (!isResearchObs || op.mandateRef || op.telemetryRef) {
            throw new Error('Fail-closed: research DecisionLog cannot be verified by a trading_pnl or unlinked Paper DecisionObservation');
          }
          if (!dp.studyRef || op.studyRef !== dp.studyRef || !op.evaluationReportRef || !op.splitRef) {
            throw new Error('Fail-closed: research DecisionObservation must link matching studyRef, evaluationReportRef, and permitted train/inner_dev splitRef');
          }
          if (dp.evaluationReportRef && dp.evaluationReportRef !== op.evaluationReportRef) {
            throw new Error(`Fail-closed: DecisionLog evaluationReportRef (${dp.evaluationReportRef}) mismatches observation (${op.evaluationReportRef})`);
          }
          if (dp.splitRef && dp.splitRef !== op.splitRef) {
            throw new Error(`Fail-closed: DecisionLog splitRef (${dp.splitRef}) mismatches observation (${op.splitRef})`);
          }
          const studyDoc = await graph.read({ type: 'Study', id: dp.studyRef });
          const evalDoc = await graph.read({ type: 'EvaluationReport', id: op.evaluationReportRef });
          const splitDoc = await graph.read({ type: 'ValidationSplit', id: op.splitRef });
          authoritativeEvalDoc = evalDoc;
          const ep = evalDoc.properties ?? {};
          const sp = splitDoc.properties ?? {};
          if (!ep.studyRef || ep.studyRef !== dp.studyRef) {
            throw new Error(`Fail-closed: EvaluationReport ${op.evaluationReportRef} studyRef (${ep.studyRef ?? 'missing'}) mismatches Study ${dp.studyRef}`);
          }
          if (typeof ep.splitRef !== 'string' || !ep.splitRef.trim() || ep.splitRef !== op.splitRef) {
            throw new Error(`Fail-closed: EvaluationReport ${op.evaluationReportRef} splitRef (${ep.splitRef ?? 'missing'}) must be non-empty and match observation splitRef (${op.splitRef})`);
          }
          if (typeof sp.studyRef !== 'string' || !sp.studyRef.trim() || sp.studyRef !== dp.studyRef) {
            throw new Error(`Fail-closed: ValidationSplit ${op.splitRef} studyRef (${sp.studyRef ?? 'missing'}) must be non-empty and match Study ${dp.studyRef}`);
          }
          const splitFamily = typeof sp.datasetFamily === 'string' && sp.datasetFamily.trim() ? sp.datasetFamily.trim() : null;
          const studyFamily = typeof studyDoc.properties?.datasetFamily === 'string' && studyDoc.properties.datasetFamily.trim()
            ? studyDoc.properties.datasetFamily.trim()
            : null;
          if (!splitFamily || !studyFamily || splitFamily !== studyFamily) {
            throw new Error(`Fail-closed: ValidationSplit datasetFamily (${splitFamily ?? 'missing'}) must be non-empty and match Study datasetFamily (${studyFamily ?? 'missing'})`);
          }
          // Anti-spoofing: verify DecisionObservation.metrics matches authoritative EvaluationReport.metrics
          const em = ep.metrics ?? {};
          const cb = ep.costBreakdown ?? {};
          const isFin = (v) => typeof v === 'number' && Number.isFinite(v);
          const authNetBps = isFin(em.meanNetBps) ? em.meanNetBps : (isFin(em.netReturnBps) ? em.netReturnBps : null);
          const authMaxDd = isFin(em.maxDrawdownPct) ? em.maxDrawdownPct : null;
          if (authNetBps === null && authMaxDd === null) {
            throw new Error(`Fail-closed: EvaluationReport ${op.evaluationReportRef} lacks authoritative meanNetBps/netReturnBps/maxDrawdownPct metrics`);
          }
          if (op.metrics !== undefined && op.metrics !== null) {
            if (typeof op.metrics !== 'object' || Array.isArray(op.metrics)) {
              throw new Error('Fail-closed: DecisionObservation.metrics must be an object matching EvaluationReport.metrics');
            }
            const authFloatMap = {
              meanNetBps: authNetBps,
              netReturnBps: isFin(em.netReturnBps) ? em.netReturnBps : authNetBps,
              grossReturnBps: isFin(em.grossReturnBps) ? em.grossReturnBps : null,
              realizedSlippageBps: isFin(em.realizedSlippageBps) ? em.realizedSlippageBps : (isFin(cb.slippageBps) ? cb.slippageBps : null),
              totalCostBps: isFin(cb.totalCostBps) ? cb.totalCostBps : null,
              maxDrawdownPct: authMaxDd,
              winRate: isFin(em.winRate) ? em.winRate : null,
              sharpe: isFin(em.sharpe) ? em.sharpe : null,
            };
            for (const [k, authVal] of Object.entries(authFloatMap)) {
              if (op.metrics[k] === undefined || op.metrics[k] === null) continue;
              if (!isFin(op.metrics[k]) || authVal === null || Math.abs(op.metrics[k] - authVal) > 1e-4) {
                throw new Error(`Fail-closed: DecisionObservation.metrics.${k} (${op.metrics[k]}) contradicts authoritative EvaluationReport (${authVal})`);
              }
            }
            const authCount = isFin(em.tradeCount) ? em.tradeCount : (isFin(em.sampleSize) ? em.sampleSize : null);
            for (const ck of ['tradeCount', 'sampleSize']) {
              if (op.metrics[ck] === undefined || op.metrics[ck] === null) continue;
              if (!isFin(op.metrics[ck]) || authCount === null || op.metrics[ck] !== authCount) {
                throw new Error(`Fail-closed: DecisionObservation.metrics.${ck} (${op.metrics[ck]}) contradicts authoritative EvaluationReport count (${authCount})`);
              }
            }
            if (op.metrics.conclusion !== undefined && op.metrics.conclusion !== null && op.metrics.conclusion !== ep.conclusion) {
              throw new Error(`Fail-closed: DecisionObservation.metrics.conclusion (${op.metrics.conclusion}) contradicts EvaluationReport.conclusion (${ep.conclusion})`);
            }
          }
        } else if (isResearchObs) {
          throw new Error('Fail-closed: trading DecisionLog cannot be verified by a research_evaluation DecisionObservation');
        }
        const expected = dp.judgment?.expectedMetrics ?? {};
        // Authoritative metrics come from EvaluationReport.metrics on research decisions (never spoofable via op.metrics)
        const actual = isResearchDecision ? (authoritativeEvalDoc?.properties?.metrics ?? {}) : (op.metrics ?? {});
        const minNetBps = typeof expected.minMeanNetBps === 'number' ? expected.minMeanNetBps : null;
        const actualNetBps = typeof actual.meanNetBps === 'number'
          ? actual.meanNetBps
          : (typeof actual.netReturnBps === 'number' ? actual.netReturnBps : null);
        const maxDd = typeof expected.maxDrawdownPct === 'number' ? expected.maxDrawdownPct : null;
        const actualDd = typeof actual.maxDrawdownPct === 'number' ? actual.maxDrawdownPct : null;
        if (assessment === 'supported') {
          if (isResearchDecision) {
            if (authoritativeEvalDoc?.properties?.conclusion !== 'meets_objectives') {
              throw new Error(`Fail-closed: cannot confirm research assessment=supported because EvaluationReport ${op.evaluationReportRef} conclusion is '${authoritativeEvalDoc?.properties?.conclusion ?? 'unknown'}' (expected 'meets_objectives')`);
            }
          }
          if (minNetBps !== null && (actualNetBps === null || actualNetBps < minNetBps)) {
            throw new Error(`Fail-closed: cannot confirm assessment=supported because observed meanNetBps (${actualNetBps}) < expected minMeanNetBps (${minNetBps})`);
          }
          if (maxDd !== null && (actualDd === null || actualDd > maxDd)) {
            throw new Error(`Fail-closed: cannot confirm assessment=supported because observed maxDrawdownPct (${actualDd}) > expected maxDrawdownPct (${maxDd})`);
          }
        }
        const obsRev = o.revision ?? 1;
        const obsDigest = nativeDigest(op);

        const patch = {
          state: 'verified',
          observationRef: observation.id,
          ...(isResearchDecision && !dp.decisionDomain ? { decisionDomain: 'research_evaluation' } : {}),
          ...(isResearchDecision && op.evaluationReportRef && !dp.evaluationReportRef ? { evaluationReportRef: op.evaluationReportRef } : {}),
          ...(isResearchDecision && op.splitRef && !dp.splitRef ? { splitRef: op.splitRef } : {}),
          outcome: {
            assessment,
            lesson,
            appliesWhen,
            actualMetrics: actual,
            observationRevision: obsRev,
            observationDigest: obsDigest,
            reviewer,
            reviewedAt: new Date().toISOString(),
          },
        };
        await graph.edit(decision, revision, patch);
        await ensureLinked(graph, 'DecisionLogObservation', decision, 'observation', observation, { single: true });
        if (dp.studyRef) {
          await ensureLinked(graph, 'DecisionLogStudy', decision, 'study', { type: 'Study', id: dp.studyRef }, { single: true });
        }
        if (dp.mandateRef) {
          await ensureLinked(graph, 'DecisionLogMandate', decision, 'mandate', { type: 'TradingMandate', id: dp.mandateRef }, { single: true });
        }
        const effEvalRef = dp.evaluationReportRef ?? (isResearchDecision ? op.evaluationReportRef : null);
        if (effEvalRef) {
          await ensureLinked(graph, 'DecisionLogEvaluation', decision, 'evaluationReport', { type: 'EvaluationReport', id: effEvalRef }, { single: true });
        }
        const effSplitRef = dp.splitRef ?? (isResearchDecision ? op.splitRef : null);
        if (effSplitRef) {
          await ensureLinked(graph, 'DecisionLogSplit', decision, 'split', { type: 'ValidationSplit', id: effSplitRef }, { single: true });
        }
        if (dp.adoptedFromRef) {
          await ensureLinked(graph, 'DecisionLogAdoptedFrom', decision, 'adoptedFrom', { type: 'DecisionLog', id: dp.adoptedFromRef }, { single: true });
        }
        if (op.mandateRef) {
          await ensureLinked(graph, 'DecisionObservationMandate', observation, 'mandate', { type: 'TradingMandate', id: op.mandateRef }, { single: true });
        }
        if (op.telemetryRef) {
          await ensureLinked(graph, 'DecisionObservationTelemetry', observation, 'telemetry', { type: 'ExecutionTelemetry', id: op.telemetryRef }, { single: true });
        }
        if (op.studyRef) {
          await ensureLinked(graph, 'DecisionObservationStudy', observation, 'study', { type: 'Study', id: op.studyRef }, { single: true });
        }
        if (op.evaluationReportRef) {
          await ensureLinked(graph, 'DecisionObservationEvaluation', observation, 'evaluationReport', { type: 'EvaluationReport', id: op.evaluationReportRef }, { single: true });
        }
        if (op.splitRef) {
          await ensureLinked(graph, 'DecisionObservationSplit', observation, 'split', { type: 'ValidationSplit', id: op.splitRef }, { single: true });
        }
      });
    },

    RegisterFactor({
      factorId, canonicalSlug, title, family, paradigm, factorCategory,
      hypothesis, definitionSpecJson, datasetFamily, knownAt, createdAt,
    }, context) {
      assertGovernanceKey('Factor', factorId);
      const normKnownAt = assertOptionalStrictIsoUtcEdit('Factor.knownAt', knownAt);
      const normCreatedAt = assertOptionalStrictIsoUtcEdit('Factor.createdAt', createdAt) ?? normKnownAt;
      const canonicalSpecJson = canonicalizeJsonStringFactor(definitionSpecJson);
      const digest = computeCanonicalFactorDefinitionDigest({
        family: family.trim(),
        factorCategory: factorCategory.trim(),
        definitionSpec: canonicalSpecJson,
      });
      const factorRef = { type: 'Factor', id: factorId };
      return context.edit(factorRef, async (graph) => {
        const existing = await tryRead(graph, factorRef);
        if (existing) {
          // Idempotent replay: guard already verified exact payload equality -> strict no-op (zero revision bump)
          return;
        }
        await graph.create(factorRef, {
          factorId,
          canonicalSlug: canonicalSlug.trim(),
          title: title.trim(),
          family: family.trim(),
          paradigm: paradigm.trim(),
          factorCategory: factorCategory.trim(),
          hypothesis: hypothesis.trim(),
          definitionSpecJson: canonicalSpecJson,
          canonicalDefinitionDigest: digest,
          status: 'active',
          statusLedgerJson: '[]',
          datasetFamily: datasetFamily.trim(),
          knownAt: normKnownAt,
          createdAt: normCreatedAt,
        });
      });
    },

    UpdateFactorStatus({ factor, toStatus, falsifiedReason, falsifyingEvaluation, falsifyingDirective, updatedAt }, context) {
      assertGovernanceKey('Factor', factor.id);
      const normUpdatedAt = assertOptionalStrictIsoUtcEdit('Factor.updatedAt', updatedAt);
      const actor = context.principal?.actorOwner ?? context.principal?.owner ?? 'independent-evaluator';
      return context.edit(factor, async (graph) => {
        const cur = await graph.read(factor);
        const fp = cur.properties ?? {};
        let statusLedger = [];
        if (typeof fp.statusLedgerJson === 'string' && fp.statusLedgerJson.trim()) {
          statusLedger = JSON.parse(fp.statusLedgerJson);
        }
        const trimmedReason = typeof falsifiedReason === 'string' && falsifiedReason.trim()
          ? falsifiedReason.trim()
          : null;
        const candEvalRef = falsifyingEvaluation?.id ?? null;
        const candDirRef = falsifyingDirective?.id ?? null;
        const sortedExistingLedger = [...statusLedger].sort(compareFactorStatusLedgerEntries);
        const latest = sortedExistingLedger.length > 0 ? sortedExistingLedger[sortedExistingLedger.length - 1] : null;
        const latestNormUpdatedAt = latest && Number.isFinite(Date.parse(latest.updatedAt ?? ''))
          ? new Date(Date.parse(latest.updatedAt)).toISOString()
          : latest?.updatedAt;
        if (latest
          && latest.status === toStatus
          && (latest.reason ?? null) === trimmedReason
          && (latest.falsifyingEvaluationRef ?? null) === candEvalRef
          && (latest.falsifyingDirectiveRef ?? null) === candDirRef
          && latestNormUpdatedAt === normUpdatedAt) {
          // Strict idempotent replay -> zero revision bump, no duplicate ledger entry
          return;
        }
        const entry = {
          status: toStatus,
          ...(trimmedReason ? { reason: trimmedReason } : {}),
          ...(candEvalRef ? { falsifyingEvaluationRef: candEvalRef } : {}),
          ...(candDirRef ? { falsifyingDirectiveRef: candDirRef } : {}),
          updatedAt: normUpdatedAt,
          updatedBy: actor,
        };
        const nextLedger = [...statusLedger, entry].sort(compareFactorStatusLedgerEntries);
        const latestStatus = nextLedger[nextLedger.length - 1];

        const patch = {
          status: latestStatus.status,
          statusLedgerJson: JSON.stringify(nextLedger),
          falsifiedReason: latestStatus.reason ?? undefined,
          falsifyingEvaluationRef: latestStatus.falsifyingEvaluationRef ?? undefined,
          falsifyingDirectiveRef: latestStatus.falsifyingDirectiveRef ?? undefined,
        };
        await graph.edit(factor, cur.revision, patch);
        await replaceSingleLinkEdit(
          graph,
          'FactorFalsifyingEvaluation',
          factor,
          'falsifyingEvaluation',
          latestStatus.falsifyingEvaluationRef ? { type: 'EvaluationReport', id: latestStatus.falsifyingEvaluationRef } : null,
        );
        await replaceSingleLinkEdit(
          graph,
          'FactorFalsifyingDirective',
          factor,
          'falsifyingDirective',
          latestStatus.falsifyingDirectiveRef ? { type: 'LearningDirective', id: latestStatus.falsifyingDirectiveRef } : null,
        );
      });
    },

    RegisterFactorVersion({
      factorVersionId, factorRef, version, title,
      expressionKind, expressionAstJson, transformConfigJson, horizonMappingJson,
      datasetFamily, splitRef, studyRef,
      codeRepo, codeCommitSha, codePath, codeDigest, paramsDigest,
      featureMatrixRef, featureMatrixDigest, knownAt, createdAt,
    }, context) {
      assertGovernanceKey('FactorVersion', factorVersionId);
      const normKnownAt = assertOptionalStrictIsoUtcEdit('FactorVersion.knownAt', knownAt);
      const normCreatedAt = assertOptionalStrictIsoUtcEdit('FactorVersion.createdAt', createdAt) ?? normKnownAt;
      const canonicalExprJson = expressionAstJson !== undefined && expressionAstJson !== null
        ? canonicalizeJsonStringFactor(expressionAstJson)
        : null;
      const canonicalTransformJson = canonicalizeJsonStringFactor(transformConfigJson);
      const canonicalHorizonJson = canonicalizeJsonStringFactor(horizonMappingJson);
      const immutabilityDigest = computeFactorVersionImmutabilityDigest({
        factorRef: factorRef.trim(),
        expressionKind: expressionKind.trim(),
        expressionAstJson: canonicalExprJson,
        transformConfigJson: canonicalTransformJson,
        horizonMappingJson: canonicalHorizonJson,
        datasetFamily: datasetFamily.trim(),
        splitRef: splitRef.trim(),
        codeRepo: codeRepo.trim(),
        codeCommitSha: codeCommitSha.trim().toLowerCase(),
        codePath: codePath.trim(),
        codeDigest: codeDigest.trim().toLowerCase(),
        paramsDigest: paramsDigest.trim().toLowerCase(),
        featureMatrixRef: featureMatrixRef.trim(),
        featureMatrixDigest: featureMatrixDigest.trim().toLowerCase(),
      });
      const fvObjRef = { type: 'FactorVersion', id: factorVersionId };
      const parentFactorObjRef = { type: 'Factor', id: factorRef.trim() };
      return context.edit(fvObjRef, async (graph) => {
        const existing = await tryRead(graph, fvObjRef);
        if (existing) {
          // Strict immutability & idempotent replay: guard already verified exact immutable payload match -> zero-op!
          return;
        }
        const parentFactor = await graph.read(parentFactorObjRef);
        await graph.create(fvObjRef, {
          factorVersionId,
          factorRef: factorRef.trim(),
          version: version.trim(),
          title: title.trim(),
          immutabilityDigest,
          lifecycleState: 'registered',
          expressionKind: expressionKind.trim(),
          ...(canonicalExprJson !== null ? { expressionAstJson: canonicalExprJson } : {}),
          transformConfigJson: canonicalTransformJson,
          horizonMappingJson: canonicalHorizonJson,
          ...factorProductionFields(JSON.parse(canonicalHorizonJson)),
          datasetFamily: datasetFamily.trim(),
          splitRef: splitRef.trim(),
          ...(studyRef ? { studyRef: studyRef.trim() } : {}),
          codeRepo: codeRepo.trim(),
          codeCommitSha: codeCommitSha.trim().toLowerCase(),
          codePath: codePath.trim(),
          codeDigest: codeDigest.trim().toLowerCase(),
          paramsDigest: paramsDigest.trim().toLowerCase(),
          featureMatrixRef: featureMatrixRef.trim(),
          featureMatrixDigest: featureMatrixDigest.trim().toLowerCase(),
          knownAt: normKnownAt,
          createdAt: normCreatedAt,
          evaluationLedgerJson: '[]',
          consumptionLedgerJson: '[]',
        });
        // Maintain O(1) bounded Factor.latestVersion pointer deterministically by chronology
        // (knownAt -> createdAt -> factorVersionId): out-of-order older versions persist in history without regressing latestVersion!
        const curLatestId = typeof parentFactor.properties?.latestVersionRef === 'string' && parentFactor.properties.latestVersionRef.trim()
          ? parentFactor.properties.latestVersionRef.trim()
          : null;
        const existingLatestDoc = curLatestId ? await tryRead(graph, { type: 'FactorVersion', id: curLatestId }) : null;
        const existingLatestMeta = existingLatestDoc?.properties
          ? {
            factorVersionId: existingLatestDoc.properties.factorVersionId ?? curLatestId,
            knownAt: existingLatestDoc.properties.knownAt,
            createdAt: existingLatestDoc.properties.createdAt ?? existingLatestDoc.properties.knownAt,
          }
          : null;
        const incomingMeta = {
          factorVersionId,
          knownAt: normKnownAt,
          createdAt: normCreatedAt,
        };
        if (!existingLatestMeta || compareFactorVersionChronology(existingLatestMeta, incomingMeta) < 0) {
          await graph.edit(parentFactorObjRef, parentFactor.revision, { latestVersionRef: factorVersionId });
          await replaceSingleLinkEdit(graph, 'FactorLatestVersion', parentFactorObjRef, 'latestVersion', fvObjRef);
        }
      });
    },

    RecordModelFactorConsumption({
      factorVersion, consumerKind, consumerId, modelFamily, armName,
      trainingRunResourceId, modelArtifactResourceId, artifactUri, artifactDigest,
      playbookProgram, studyRef, datasetFamily, consumedFeatureNames, recordedAt,
    }, context) {
      assertGovernanceKey('FactorVersion', factorVersion.id);
      const normRecordedAt = assertOptionalStrictIsoUtcEdit('FactorConsumption.recordedAt', recordedAt);
      const actor = context.principal?.actorOwner ?? context.principal?.owner ?? 'research-agent';
      return context.edit(factorVersion, async (graph) => {
        const cur = await graph.read(factorVersion);
        const vp = cur.properties ?? {};
        let ledger = [];
        if (typeof vp.consumptionLedgerJson === 'string' && vp.consumptionLedgerJson.trim()) {
          ledger = JSON.parse(vp.consumptionLedgerJson);
        }
        const entry = {
          consumerKind,
          consumerId: consumerId.trim(),
          modelFamily: modelFamily.trim(),
          ...(armName ? { armName: armName.trim() } : {}),
          ...(trainingRunResourceId ? { trainingRunResourceId: trainingRunResourceId.trim() } : {}),
          ...(modelArtifactResourceId ? { modelArtifactResourceId: modelArtifactResourceId.trim() } : {}),
          ...(artifactUri ? { artifactUri: artifactUri.trim() } : {}),
          ...(artifactDigest ? { artifactDigest: artifactDigest.trim().toLowerCase() } : {}),
          ...(playbookProgram?.id ? { playbookProgramRef: playbookProgram.id } : {}),
          ...(studyRef ? { studyRef: studyRef.trim() } : {}),
          datasetFamily: datasetFamily.trim(),
          ...(Array.isArray(consumedFeatureNames) && consumedFeatureNames.length
            ? { consumedFeatureNames: [...new Set(consumedFeatureNames.map((f) => f.trim()))].sort() }
            : {}),
          recordedAt: normRecordedAt,
          recordedBy: actor,
        };
        const alreadyPresent = ledger.some((e) => e?.consumerKind === entry.consumerKind && e?.consumerId === entry.consumerId);
        const nextLedger = alreadyPresent ? ledger : [...ledger, entry];
        nextLedger.sort((a, b) =>
          String(a.recordedAt ?? '').localeCompare(String(b.recordedAt ?? ''), 'en')
          || String(a.consumerKind ?? '').localeCompare(String(b.consumerKind ?? ''), 'en')
          || String(a.consumerId ?? '').localeCompare(String(b.consumerId ?? ''), 'en'));

        const prevProgRefs = Array.isArray(vp.consumedByProgramRefs) ? vp.consumedByProgramRefs : [];
        const nextProgRefs = playbookProgram?.id && !prevProgRefs.includes(playbookProgram.id)
          ? [...prevProgRefs, playbookProgram.id]
          : prevProgRefs;

        // Strictly touch ONLY consumption metadata; NEVER touch any immutable FactorVersion property
        if (!alreadyPresent || nextProgRefs.length !== prevProgRefs.length) {
          const patch = {
            consumptionLedgerJson: JSON.stringify(nextLedger),
            ...(nextProgRefs.length ? { consumedByProgramRefs: nextProgRefs } : {}),
          };
          await graph.edit(factorVersion, cur.revision, patch);
        }
      });
    },

    RecordFactorEvaluation({
      factorVersion, evaluationReport, lifecycleState,
      failureDirective, failureRationale, updateFactorStatus = false, evaluatedAt,
    }, context) {
      assertGovernanceKey('FactorVersion', factorVersion.id);
      const normEvaluatedAt = assertOptionalStrictIsoUtcEdit('FactorEvaluation.evaluatedAt', evaluatedAt);
      const actor = context.principal?.actorOwner ?? context.principal?.owner ?? 'independent-evaluator';
      return context.edit(factorVersion, async (graph) => {
        const cur = await graph.read(factorVersion);
        const vp = cur.properties ?? {};
        const evalDoc = await graph.read(evaluationReport);
        const ep = evalDoc.properties ?? {};

        let ledger = [];
        if (typeof vp.evaluationLedgerJson === 'string' && vp.evaluationLedgerJson.trim()) {
          ledger = JSON.parse(vp.evaluationLedgerJson);
        }
        const entry = {
          reportId: evaluationReport.id,
          conclusion: ep.conclusion,
          splitRef: ep.splitRef,
          ...(ep.studyRef ? { studyRef: ep.studyRef } : {}),
          lifecycleState,
          ...(failureDirective?.id ? { failureDirectiveRef: failureDirective.id } : {}),
          ...(failureRationale && failureRationale.trim() ? { failureRationale: failureRationale.trim() } : {}),
          preAllCostsVerified: ep.metrics?.grossAccountingBasis === 'pre_all_costs',
          evaluatedAt: normEvaluatedAt,
          evaluatedBy: actor,
        };
        const idx = ledger.findIndex((e) => e?.reportId === evaluationReport.id);
        // Immutable evaluation ledger: if reportId already exists (exact idempotent replay verified by guard), skip FactorVersion edit!
        if (idx < 0) {
          const nextLedger = [...ledger, entry].sort(compareFactorEvaluationLedgerEntries);
          let existingAdmLedger = [];
          if (typeof vp.admissionReviewLedgerJson === 'string' && vp.admissionReviewLedgerJson.trim()) {
            existingAdmLedger = JSON.parse(vp.admissionReviewLedgerJson);
          }
          const combinedState = deriveCombinedFactorVersionStateEdit(nextLedger, existingAdmLedger);

          const prevReportRefs = Array.isArray(vp.evaluationReportRefs) ? vp.evaluationReportRefs : [];
          const nextReportRefs = [...new Set([...prevReportRefs, evaluationReport.id])].sort(cmpCodepointFactor);

          // Strictly derive stored lifecycleState & failure pointers from chronologically latest combined ledger entries;
          // out-of-order historical evaluations never regress stored state and never touch immutable FactorVersion fields.
          const patch = {
            lifecycleState: combinedState.lifecycleState,
            evaluationReportRefs: nextReportRefs,
            evaluationLedgerJson: JSON.stringify(nextLedger),
            failureRationale: combinedState.failureRationale,
            failureDirectiveRef: combinedState.failureDirectiveRef,
          };
          await graph.edit(factorVersion, cur.revision, patch);
        }

        if (updateFactorStatus && lifecycleState === 'falsified_retained' && vp.factorRef) {
          const parentRef = { type: 'Factor', id: vp.factorRef };
          const parentDoc = await tryRead(graph, parentRef);
          if (parentDoc) {
            const pfp = parentDoc.properties ?? {};
            let statusLedger = [];
            if (typeof pfp.statusLedgerJson === 'string' && pfp.statusLedgerJson.trim()) {
              statusLedger = JSON.parse(pfp.statusLedgerJson);
            }
            const reasonStr = failureRationale?.trim() || `Falsified by ${evaluationReport.id}`;
            const candDirRef = failureDirective?.id ?? null;
            const alreadyInStatusLedger = statusLedger.some((s) =>
              s.status === 'falsified_retained'
              && (s.reason ?? null) === reasonStr
              && (s.falsifyingEvaluationRef ?? null) === evaluationReport.id
              && (s.falsifyingDirectiveRef ?? null) === candDirRef
              && Number.isFinite(Date.parse(s.updatedAt ?? ''))
              && new Date(Date.parse(s.updatedAt)).toISOString() === normEvaluatedAt);
            if (!alreadyInStatusLedger) {
              const statusEntry = {
                status: 'falsified_retained',
                reason: reasonStr,
                falsifyingEvaluationRef: evaluationReport.id,
                ...(candDirRef ? { falsifyingDirectiveRef: candDirRef } : {}),
                updatedAt: normEvaluatedAt,
                updatedBy: actor,
              };
              const nextStatusLedger = [...statusLedger, statusEntry].sort(compareFactorStatusLedgerEntries);
              const latestStatus = nextStatusLedger[nextStatusLedger.length - 1];
              await graph.edit(parentRef, parentDoc.revision, {
                status: latestStatus.status,
                statusLedgerJson: JSON.stringify(nextStatusLedger),
                falsifiedReason: latestStatus.reason ?? undefined,
                falsifyingEvaluationRef: latestStatus.falsifyingEvaluationRef ?? undefined,
                falsifyingDirectiveRef: latestStatus.falsifyingDirectiveRef ?? undefined,
              });
              // Atomically replace single-value Factor falsification links (zero Link cardinality exceeded, zero MAC taint!)
              await replaceSingleLinkEdit(
                graph,
                'FactorFalsifyingEvaluation',
                parentRef,
                'falsifyingEvaluation',
                latestStatus.falsifyingEvaluationRef ? { type: 'EvaluationReport', id: latestStatus.falsifyingEvaluationRef } : null,
              );
              await replaceSingleLinkEdit(
                graph,
                'FactorFalsifyingDirective',
                parentRef,
                'falsifyingDirective',
                latestStatus.falsifyingDirectiveRef ? { type: 'LearningDirective', id: latestStatus.falsifyingDirectiveRef } : null,
              );
            }
          }
        }
      });
    },

    RecordFactorFactoryRun({
      factoryRunId, title, studyRef, datasetFamily, factorFamily,
      trainSplitRef, innerDevSplitRef, frozenRulesDigest, sourceShardDigest,
      stopReason, maxCandidatesGenerated, maxInnerDevEvaluations, maxCpuSeconds, maxWallSeconds,
      consumedCpuSeconds, consumedWallSeconds,
      generatedCount, pitCoverageRejectedCount, exprDedupRejectedCount, corrDedupRejectedCount,
      innerDevEvaluatedCount, budgetSkippedCount, pendingIndependentReviewCount, falsifiedRetainedCount,
      priorCumulativeTrials, newEvaluatedTrials, cumulativeTrialsDenominator,
      candidateLedgerJson, baselineContextJson,
      startedAt, completedAt, knownAt,
    }, context) {
      const cleanId = factoryRunId.trim();
      assertGovernanceKey('FactorFactoryRun', cleanId);
      const normStartedAt = assertOptionalStrictIsoUtcEdit('FactorFactoryRun.startedAt', startedAt);
      const normCompletedAt = assertOptionalStrictIsoUtcEdit('FactorFactoryRun.completedAt', completedAt);
      const normKnownAt = assertOptionalStrictIsoUtcEdit('FactorFactoryRun.knownAt', knownAt);
      const actor = context.principal?.actorOwner ?? context.principal?.owner ?? 'research-agent';
      const ref = { type: 'FactorFactoryRun', id: cleanId };

      const parsedLedger = JSON.parse(candidateLedgerJson);
      const normLedgerJson = canonicalizeJsonStringFactor(parsedLedger);
      const parsedBaseline = baselineContextJson !== undefined && baselineContextJson !== null
        ? JSON.parse(baselineContextJson)
        : null;
      const normBaselineJson = parsedBaseline ? canonicalizeJsonStringFactor(parsedBaseline) : undefined;
      const effBudgetSkipped = budgetSkippedCount === undefined || budgetSkippedCount === null ? 0 : budgetSkippedCount;

      const computedDigest = computeFactorFactoryRunDigest({
        factoryRunId: cleanId,
        studyRef: studyRef.trim(),
        datasetFamily: datasetFamily.trim(),
        factorFamily: factorFamily.trim(),
        trainSplitRef: trainSplitRef.trim(),
        innerDevSplitRef: innerDevSplitRef.trim(),
        frozenRulesDigest: frozenRulesDigest.trim().toLowerCase(),
        sourceShardDigest: sourceShardDigest.trim().toLowerCase(),
        stopReason,
        maxCandidatesGenerated,
        maxInnerDevEvaluations,
        maxCpuSeconds,
        maxWallSeconds: maxWallSeconds ?? null,
        consumedCpuSeconds,
        consumedWallSeconds: consumedWallSeconds ?? null,
        generatedCount,
        pitCoverageRejectedCount,
        exprDedupRejectedCount,
        corrDedupRejectedCount,
        innerDevEvaluatedCount,
        budgetSkippedCount: effBudgetSkipped,
        pendingIndependentReviewCount,
        falsifiedRetainedCount,
        priorCumulativeTrials,
        newEvaluatedTrials,
        cumulativeTrialsDenominator,
        candidateLedger: parsedLedger,
        baselineContext: parsedBaseline,
        startedAt: normStartedAt,
        completedAt: normCompletedAt,
        knownAt: normKnownAt,
      });

      return context.edit(ref, async (graph) => {
        const existing = await tryRead(graph, ref);
        if (existing) {
          // Strict idempotent replay: guard already verified exact match -> 0 edits, 0 revision bump, 0 denominator inflation!
          return;
        }
        await graph.create(ref, {
          factoryRunId: cleanId,
          title: title.trim(),
          studyRef: studyRef.trim(),
          trainSplitRef: trainSplitRef.trim(),
          innerDevSplitRef: innerDevSplitRef.trim(),
          datasetFamily: datasetFamily.trim(),
          factorFamily: factorFamily.trim(),
          frozenRulesDigest: frozenRulesDigest.trim().toLowerCase(),
          sourceShardDigest: sourceShardDigest.trim().toLowerCase(),
          stopReason,
          maxCandidatesGenerated,
          maxInnerDevEvaluations,
          maxCpuSeconds,
          ...(maxWallSeconds !== undefined && maxWallSeconds !== null ? { maxWallSeconds } : {}),
          consumedCpuSeconds,
          ...(consumedWallSeconds !== undefined && consumedWallSeconds !== null ? { consumedWallSeconds } : {}),
          generatedCount,
          pitCoverageRejectedCount,
          exprDedupRejectedCount,
          corrDedupRejectedCount,
          innerDevEvaluatedCount,
          budgetSkippedCount: effBudgetSkipped,
          pendingIndependentReviewCount,
          falsifiedRetainedCount,
          priorCumulativeTrials,
          newEvaluatedTrials,
          cumulativeTrialsDenominator,
          candidateLedgerJson: normLedgerJson,
          ...(normBaselineJson ? { baselineContextJson: normBaselineJson } : {}),
          runDigest: computedDigest,
          startedAt: normStartedAt,
          completedAt: normCompletedAt,
          knownAt: normKnownAt,
          recordedBy: actor,
        });
        await ensureLinked(graph, 'FactorFactoryRunStudy', ref, 'study', { type: 'Study', id: studyRef.trim() });
      });
    },

    ReviewFactorCandidateAdmission({
      factorVersion, factoryRun, evaluationReport, outcome,
      cumulativeTrialsDenominator, deflatedSharpeRatio, bhFdrQValue,
      incrementalValueJson, eliminationStage, eliminationReason,
      failureDirective, independentAttestedProgram, updateFactorStatus = false, reviewedAt,
    }, context) {
      assertGovernanceKey('FactorVersion', factorVersion.id);
      const normReviewedAt = assertOptionalStrictIsoUtcEdit('FactorCandidateAdmission.reviewedAt', reviewedAt);
      const actor = context.principal?.actorOwner ?? context.principal?.owner ?? 'independent-evaluator';
      const normLifecycleState = normalizeAdmissionOutcomeToLifecycleState(outcome);
      const parsedInc = incrementalValueJson !== undefined && incrementalValueJson !== null
        ? JSON.parse(canonicalizeJsonStringFactor(incrementalValueJson))
        : null;

      return context.edit(factorVersion, async (graph) => {
        const cur = await graph.read(factorVersion);
        const vp = cur.properties ?? {};
        let evalDoc = null;
        if (evaluationReport?.id) {
          const evalMatches = await graph.query({
            type: 'EvaluationReport',
            where: { reportId: evaluationReport.id },
            filter: {
              op: 'all',
              predicates: [
                { op: 'not', predicate: { op: 'contains', property: 'markings', value: 'SEALED_HOLDOUT' } },
                { op: 'not', predicate: { op: 'contains', property: 'markings', value: 'FOLD_VALIDATION' } },
              ],
            },
            limit: 5,
          });
          evalDoc = evalMatches?.items?.find((e) => (e.ref?.id ?? e.properties?.reportId) === evaluationReport.id) ?? null;
        }
        const ep = evalDoc?.properties ?? {};

        let admLedger = [];
        if (typeof vp.admissionReviewLedgerJson === 'string' && vp.admissionReviewLedgerJson.trim()) {
          admLedger = JSON.parse(vp.admissionReviewLedgerJson);
        }
        let evalLedger = [];
        if (typeof vp.evaluationLedgerJson === 'string' && vp.evaluationLedgerJson.trim()) {
          evalLedger = JSON.parse(vp.evaluationLedgerJson);
        }

        // The guard checks exact replay and validates each pending-to-terminal transition.
        const alreadyReviewed = admLedger.some((e) => e?.factoryRunId === factoryRun.id
          && (e.outcome === 'pending_independent_review') === (outcome === 'pending_independent_review'));
        if (!alreadyReviewed) {
          const cleanReason = typeof eliminationReason === 'string' && eliminationReason.trim()
            ? eliminationReason.trim()
            : null;
          const admEntry = {
            factoryRunId: factoryRun.id,
            outcome,
            lifecycleState: normLifecycleState,
            ...(evaluationReport?.id ? { reportId: evaluationReport.id } : {}),
            ...(ep.conclusion ? { reportConclusion: ep.conclusion } : {}),
            ...(ep.splitRef ? { splitRef: ep.splitRef } : {}),
            cumulativeTrialsDenominator,
            ...(deflatedSharpeRatio !== undefined && deflatedSharpeRatio !== null ? { deflatedSharpeRatio } : {}),
            ...(bhFdrQValue !== undefined && bhFdrQValue !== null ? { bhFdrQValue } : {}),
            ...(parsedInc ? { incrementalValue: parsedInc } : {}),
            eliminationStage,
            ...(cleanReason ? { eliminationReason: cleanReason } : {}),
            ...(failureDirective?.id ? { failureDirectiveRef: failureDirective.id } : {}),
            ...(independentAttestedProgram?.id ? { independentAttestedProgramRef: independentAttestedProgram.id } : {}),
            autoPromoted: false,
            requiresIndependentHoldoutValidation: !independentAttestedProgram?.id,
            reviewedAt: normReviewedAt,
            reviewedBy: actor,
          };
          const nextAdmLedger = [...admLedger, admEntry].sort(compareFactorAdmissionReviewEntries);
          const combinedState = deriveCombinedFactorVersionStateEdit(evalLedger, nextAdmLedger);

          const prevReportRefs = Array.isArray(vp.evaluationReportRefs) ? vp.evaluationReportRefs : [];
          const nextReportRefs = evaluationReport?.id
            ? [...new Set([...prevReportRefs, evaluationReport.id])].sort(cmpCodepointFactor)
            : prevReportRefs;

          const patch = {
            lifecycleState: combinedState.lifecycleState,
            ...(nextReportRefs.length > 0 ? { evaluationReportRefs: nextReportRefs } : {}),
            admissionReviewLedgerJson: JSON.stringify(nextAdmLedger),
            failureRationale: combinedState.failureRationale,
            failureDirectiveRef: combinedState.failureDirectiveRef,
          };
          await graph.edit(factorVersion, cur.revision, patch);
        }

        if (updateFactorStatus && normLifecycleState === 'falsified_retained' && vp.factorRef) {
          const parentRef = { type: 'Factor', id: vp.factorRef };
          const parentDoc = await tryRead(graph, parentRef);
          if (parentDoc) {
            const pfp = parentDoc.properties ?? {};
            let statusLedger = [];
            if (typeof pfp.statusLedgerJson === 'string' && pfp.statusLedgerJson.trim()) {
              statusLedger = JSON.parse(pfp.statusLedgerJson);
            }
            const reasonStr = (typeof eliminationReason === 'string' && eliminationReason.trim())
              ? eliminationReason.trim()
              : `Rejected in factory run ${factoryRun.id}`;
            const candReportId = evaluationReport?.id ?? null;
            const candDirRef = failureDirective?.id ?? null;
            const alreadyInStatusLedger = statusLedger.some((s) =>
              s.status === 'falsified_retained'
              && (s.reason ?? null) === reasonStr
              && (s.falsifyingEvaluationRef ?? null) === candReportId
              && (s.falsifyingDirectiveRef ?? null) === candDirRef
              && Number.isFinite(Date.parse(s.updatedAt ?? ''))
              && new Date(Date.parse(s.updatedAt)).toISOString() === normReviewedAt);
            if (!alreadyInStatusLedger) {
              const statusEntry = {
                status: 'falsified_retained',
                reason: reasonStr,
                factoryRunRef: factoryRun.id,
                ...(candReportId ? { falsifyingEvaluationRef: candReportId } : {}),
                ...(candDirRef ? { falsifyingDirectiveRef: candDirRef } : {}),
                updatedAt: normReviewedAt,
                updatedBy: actor,
              };
              const nextStatusLedger = [...statusLedger, statusEntry].sort(compareFactorStatusLedgerEntries);
              const latestStatus = nextStatusLedger[nextStatusLedger.length - 1];
              await graph.edit(parentRef, parentDoc.revision, {
                status: latestStatus.status,
                statusLedgerJson: JSON.stringify(nextStatusLedger),
                falsifiedReason: latestStatus.reason ?? undefined,
                falsifyingEvaluationRef: latestStatus.falsifyingEvaluationRef ?? undefined,
                falsifyingDirectiveRef: latestStatus.falsifyingDirectiveRef ?? undefined,
              });
              await replaceSingleLinkEdit(
                graph,
                'FactorFalsifyingEvaluation',
                parentRef,
                'falsifyingEvaluation',
                latestStatus.falsifyingEvaluationRef ? { type: 'EvaluationReport', id: latestStatus.falsifyingEvaluationRef } : null,
              );
              await replaceSingleLinkEdit(
                graph,
                'FactorFalsifyingDirective',
                parentRef,
                'falsifyingDirective',
                latestStatus.falsifyingDirectiveRef ? { type: 'LearningDirective', id: latestStatus.falsifyingDirectiveRef } : null,
              );
            }
          }
        }
      });
    },

    // =========================================================================
    // P4 Researcher Self-Improvement Governance Edits
    // =========================================================================
    RegisterResearcherVersion({
      versionId, title, family, parentVersionRef, status,
      policySpecJson, configDigest, codeCommitSha, codeDigest,
      addressedDirectiveRefsJson, feedbackLineageJson,
      knownAt, effectiveAt, createdAt, updatedAt,
    }, context) {
      const cleanId = versionId.trim();
      assertGovernanceKey('ResearcherVersion', cleanId);
      const cleanFamily = family.trim();
      const cleanParentRef = typeof parentVersionRef === 'string' && parentVersionRef.trim() ? parentVersionRef.trim() : null;
      const normKnownAt = assertOptionalStrictIsoUtcEdit('ResearcherVersion.knownAt', knownAt);
      const normEffectiveAt = assertOptionalStrictIsoUtcEdit('ResearcherVersion.effectiveAt', effectiveAt);
      const normUpdatedAt = assertOptionalStrictIsoUtcEdit('ResearcherVersion.updatedAt', updatedAt) ?? normEffectiveAt;
      const normCreatedAt = assertOptionalStrictIsoUtcEdit('ResearcherVersion.createdAt', createdAt) ?? normKnownAt;
      const policyVerdict = validateResearcherPolicySpecJson(policySpecJson);
      const dirRefsVerdict = validateAddressedDirectiveRefsJson(addressedDirectiveRefsJson);
      const lineageVerdict = validateFeedbackLineageJson(feedbackLineageJson, { requireCompleteForAdoption: false });
      const versionRef = { type: 'ResearcherVersion', id: cleanId };

      return context.edit(versionRef, async (graph) => {
        const existing = await tryRead(graph, versionRef);
        const effCreatedAt = existing?.properties?.createdAt ?? normCreatedAt;
        const desiredProps = {
          versionId: cleanId,
          title: title.trim(),
          family: cleanFamily,
          ...(cleanParentRef ? { parentVersionRef: cleanParentRef } : {}),
          status,
          policySpecJson: policyVerdict.canonicalJson,
          configDigest: policyVerdict.configDigest,
          codeCommitSha: codeCommitSha.trim().toLowerCase(),
          codeDigest: codeDigest.trim().toLowerCase(),
          addressedDirectiveRefsJson: dirRefsVerdict.canonicalJson,
          feedbackLineageJson: lineageVerdict.canonicalJson,
          knownAt: normKnownAt,
          effectiveAt: normEffectiveAt,
          createdAt: effCreatedAt,
          updatedAt: normUpdatedAt,
        };

        if (existing) {
          // P0-1: Guard already verified exact idempotent replay; RegisterResearcherVersion never mutates an existing version!
          return;
        }

        // Defense-in-depth Single-Active enforcement under the write lock
        if (status === 'active') {
          const existingFamilyVersions = await queryAll(graph, { type: 'ResearcherVersion' });
          for (const v of existingFamilyVersions) {
            const vid = v.ref?.id ?? v.properties?.versionId;
            if (vid && vid !== cleanId && v.properties?.family === cleanFamily) {
              throw new Error(`Conflict (409): family ${cleanFamily} already has ResearcherVersion ${vid}; cannot bootstrap active`);
            }
          }
        }

        // Engine-native bi-temporal create: valid_from = normEffectiveAt (zero embedded history array, zero unbounded parent link!)
        if (typeof graph.ingestBatch === 'function' && !graph.model?.scenario) {
          await graph.ingestBatch([{ ref: versionRef, properties: desiredProps }], 'researcher-version', normEffectiveAt);
        } else {
          await graph.create(versionRef, desiredProps);
        }
      });
    },

    RecordResearchTrajectory({
      trajectoryId, title, studyRef, researcherVersionRef, factoryRunRef,
      datasetFamily, frozenProtocolDigest, datasetSourceDigest, datasetSourceUri, evalSplitRef,
      evalLabelRangeFrom, evalLabelRangeTo, evalLabelHorizonHours, evalPurgeHours,
      seed, maxCandidates, candidatesEvaluated,
      trialsPlanned, trialsExecuted, validCount, falsifiedCount,
      preEvalEliminatedCount, repeatedFailureCount,
      cpuSecondsUsed, cpuSecondsCap, wallClockSecondsUsed, wallClockSecondsCap,
      stopReason, costAccountingJson, netReturnBps, orthogonalizedIncrementalNetBps,
      cumulativeTrialsDenominator, startedAt, completedAt, knownAt,
    }, context) {
      const cleanId = trajectoryId.trim();
      assertGovernanceKey('ResearchTrajectory', cleanId);
      const cleanStudy = studyRef.trim();
      const cleanVersion = researcherVersionRef.trim();
      const cleanFactoryRun = typeof factoryRunRef === 'string' && factoryRunRef.trim() ? factoryRunRef.trim() : null;
      const cleanDatasetFamily = datasetFamily.trim();
      const normProtocolDigest = frozenProtocolDigest.trim().toLowerCase();
      const normSourceDigest = datasetSourceDigest.trim().toLowerCase();
      const normFrom = assertOptionalStrictIsoUtcEdit('ResearchTrajectory.evalLabelRangeFrom', evalLabelRangeFrom);
      const normTo = assertOptionalStrictIsoUtcEdit('ResearchTrajectory.evalLabelRangeTo', evalLabelRangeTo);
      const normStarted = assertOptionalStrictIsoUtcEdit('ResearchTrajectory.startedAt', startedAt);
      const normCompleted = assertOptionalStrictIsoUtcEdit('ResearchTrajectory.completedAt', completedAt);
      const normKnown = assertOptionalStrictIsoUtcEdit('ResearchTrajectory.knownAt', knownAt);
      const costVerdict = validateResearchTrajectoryCostAccountingJson(costAccountingJson, netReturnBps);

      const computedDigest = computeResearchTrajectoryDigest({
        trajectoryId: cleanId,
        studyRef: cleanStudy,
        researcherVersionRef: cleanVersion,
        factoryRunRef: cleanFactoryRun,
        datasetFamily: cleanDatasetFamily,
        frozenProtocolDigest: normProtocolDigest,
        datasetSourceDigest: normSourceDigest,
        datasetSourceUri: datasetSourceUri.trim(),
        evalSplitRef: evalSplitRef.trim(),
        evalLabelRangeFrom: normFrom,
        evalLabelRangeTo: normTo,
        evalLabelHorizonHours,
        evalPurgeHours,
        seed: seed.trim(),
        maxCandidates,
        candidatesEvaluated,
        trialsPlanned,
        trialsExecuted,
        validCount,
        falsifiedCount,
        preEvalEliminatedCount,
        repeatedFailureCount,
        cpuSecondsUsed,
        cpuSecondsCap,
        wallClockSecondsUsed,
        wallClockSecondsCap,
        stopReason,
        costAccounting: costVerdict.value,
        netReturnBps,
        orthogonalizedIncrementalNetBps,
        cumulativeTrialsDenominator,
        startedAt: normStarted,
        completedAt: normCompleted,
        knownAt: normKnown,
      });

      const ref = { type: 'ResearchTrajectory', id: cleanId };
      return context.edit(ref, async (graph) => {
        const existing = await tryRead(graph, ref);
        if (existing) return;
        await graph.create(ref, {
          trajectoryId: cleanId,
          title: title.trim(),
          studyRef: cleanStudy,
          researcherVersionRef: cleanVersion,
          ...(cleanFactoryRun ? { factoryRunRef: cleanFactoryRun } : {}),
          datasetFamily: cleanDatasetFamily,
          frozenProtocolDigest: normProtocolDigest,
          datasetSourceDigest: normSourceDigest,
          datasetSourceUri: datasetSourceUri.trim(),
          evalSplitRef: evalSplitRef.trim(),
          evalLabelRangeFrom: normFrom,
          evalLabelRangeTo: normTo,
          evalLabelHorizonHours,
          evalPurgeHours,
          seed: seed.trim(),
          maxCandidates,
          candidatesEvaluated,
          trialsPlanned,
          trialsExecuted,
          validCount,
          falsifiedCount,
          preEvalEliminatedCount,
          repeatedFailureCount,
          cpuSecondsUsed,
          cpuSecondsCap,
          wallClockSecondsUsed,
          wallClockSecondsCap,
          stopReason,
          costAccountingJson: costVerdict.canonicalJson,
          netReturnBps,
          orthogonalizedIncrementalNetBps,
          cumulativeTrialsDenominator,
          trajectoryDigest: computedDigest,
          startedAt: normStarted,
          completedAt: normCompleted,
          knownAt: normKnown,
        });
        await ensureLinked(graph, 'ResearchTrajectoryStudy', ref, 'study', { type: 'Study', id: cleanStudy });
      });
    },

    RecordResearchEfficiency({
      efficiencyId, title, studyRef, researcherVersionRef, baselineVersionRef,
      datasetFamily, benchmarkId, frozenProtocolDigest, trajectoryRefsJson, evalSplitRef,
      datasetSourceDigest, evalCoverageFrom, evalCoverageTo,
      evalLabelHorizonHours, evalPurgeHours,
      evaluatedAt, knownAt,
    }, context) {
      const cleanId = efficiencyId.trim();
      assertGovernanceKey('ResearchEfficiency', cleanId);
      const cleanStudy = studyRef.trim();
      const cleanVersion = researcherVersionRef.trim();
      const cleanBaseVersion = typeof baselineVersionRef === 'string' && baselineVersionRef.trim() ? baselineVersionRef.trim() : null;
      const cleanDatasetFamily = datasetFamily.trim();
      const cleanEvalSplitRef = evalSplitRef.trim();
      const normSourceDigest = datasetSourceDigest.trim().toLowerCase();
      const normProtocolDigest = frozenProtocolDigest.trim().toLowerCase();
      const protocol = resolveRegisteredP4Protocol(normProtocolDigest);
      const normEvalFrom = assertOptionalStrictIsoUtcEdit('ResearchEfficiency.evalCoverageFrom', evalCoverageFrom);
      const normEvalTo = assertOptionalStrictIsoUtcEdit('ResearchEfficiency.evalCoverageTo', evalCoverageTo);
      const normEvaluatedAt = assertOptionalStrictIsoUtcEdit('ResearchEfficiency.evaluatedAt', evaluatedAt);
      const normKnownAt = assertOptionalStrictIsoUtcEdit('ResearchEfficiency.knownAt', knownAt);
      const cleanTrajRefs = [...new Set(JSON.parse(trajectoryRefsJson).map((r) => r.trim()))]
        .sort((a, b) => (a < b ? -1 : a > b ? 1 : 0));

      const ref = { type: 'ResearchEfficiency', id: cleanId };
      return context.edit(ref, async (graph) => {
        const existing = await tryRead(graph, ref);
        if (existing) return;
        const trajDocs = await Promise.all(cleanTrajRefs.map((tid) => graph.read({ type: 'ResearchTrajectory', id: tid })));
        const recomp = recomputeResearchEfficiencyFromTrajectories(trajDocs, protocol);
        if (!recomp.ok) {
          throw new Error(`Fail-closed: ResearchEfficiency recomputation failed (${recomp.reason})`);
        }
        const m = recomp.metrics;
        const computedDigest = computeResearchEfficiencyDigest({
          efficiencyId: cleanId,
          studyRef: cleanStudy,
          researcherVersionRef: cleanVersion,
          baselineVersionRef: cleanBaseVersion,
          datasetFamily: cleanDatasetFamily,
          benchmarkId: benchmarkId.trim(),
          frozenProtocolDigest: normProtocolDigest,
          trajectoryRefs: cleanTrajRefs,
          evalSplitRef: cleanEvalSplitRef,
          datasetSourceDigest: normSourceDigest,
          evalCoverageFrom: normEvalFrom,
          evalCoverageTo: normEvalTo,
          evalLabelHorizonHours,
          evalPurgeHours,
          maxCandidatesPerSeed: m.maxCandidatesPerSeed,
          trialsPlannedPerSeed: m.trialsPlannedPerSeed,
          cpuSecondsCapPerSeed: m.cpuSecondsCapPerSeed,
          wallClockSecondsCapPerSeed: m.wallClockSecondsCapPerSeed,
          incompleteOrFailedSeedCount: m.incompleteOrFailedSeedCount,
          seedCount: m.seedCount,
          totalTrialsExecuted: m.totalTrialsExecuted,
          validYieldPerTrial: m.validYieldPerTrial,
          validYieldPerCpuSec: m.validYieldPerCpuSec,
          repeatedFailureRate: m.repeatedFailureRate,
          preEvalWasteRate: m.preEvalWasteRate,
          meanNetReturnBps: m.meanNetReturnBps,
          meanOrthogonalizedIncrementalNetBps: m.meanOrthogonalizedIncrementalNetBps,
          totalCpuSeconds: m.totalCpuSeconds,
          totalWallClockSeconds: m.totalWallClockSeconds,
          cumulativeTrialsDenominator: m.cumulativeTrialsDenominator,
          evaluatedAt: normEvaluatedAt,
          knownAt: normKnownAt,
        });
        await graph.create(ref, {
          efficiencyId: cleanId,
          title: title.trim(),
          studyRef: cleanStudy,
          researcherVersionRef: cleanVersion,
          ...(cleanBaseVersion ? { baselineVersionRef: cleanBaseVersion } : {}),
          datasetFamily: cleanDatasetFamily,
          benchmarkId: benchmarkId.trim(),
          frozenProtocolDigest: normProtocolDigest,
          trajectoryRefsJson: JSON.stringify(cleanTrajRefs),
          evalSplitRef: cleanEvalSplitRef,
          datasetSourceDigest: normSourceDigest,
          evalCoverageFrom: normEvalFrom,
          evalCoverageTo: normEvalTo,
          evalLabelHorizonHours,
          evalPurgeHours,
          maxCandidatesPerSeed: m.maxCandidatesPerSeed,
          trialsPlannedPerSeed: m.trialsPlannedPerSeed,
          cpuSecondsCapPerSeed: m.cpuSecondsCapPerSeed,
          wallClockSecondsCapPerSeed: m.wallClockSecondsCapPerSeed,
          incompleteOrFailedSeedCount: m.incompleteOrFailedSeedCount,
          seedCount: m.seedCount,
          totalTrialsExecuted: m.totalTrialsExecuted,
          validYieldPerTrial: m.validYieldPerTrial,
          validYieldPerCpuSec: m.validYieldPerCpuSec,
          repeatedFailureRate: m.repeatedFailureRate,
          preEvalWasteRate: m.preEvalWasteRate,
          meanNetReturnBps: m.meanNetReturnBps,
          meanOrthogonalizedIncrementalNetBps: m.meanOrthogonalizedIncrementalNetBps,
          totalCpuSeconds: m.totalCpuSeconds,
          totalWallClockSeconds: m.totalWallClockSeconds,
          cumulativeTrialsDenominator: m.cumulativeTrialsDenominator,
          efficiencyDigest: computedDigest,
          evaluatedAt: normEvaluatedAt,
          knownAt: normKnownAt,
        });
        await ensureLinked(graph, 'ResearchEfficiencyStudy', ref, 'study', { type: 'Study', id: cleanStudy });
      });
    },

    RecordImprovementDecision({
      decisionId, title, studyRef, family, datasetFamily, benchmarkId,
      frozenProtocolDigest, baselineVersionRef, candidateVersionRef,
      baselineEfficiency, candidateEfficiency,
      verdict, rationale, overlapAuditJson, decidedAt, knownAt,
    }, context) {
      const cleanId = decisionId.trim();
      assertGovernanceKey('ImprovementDecision', cleanId);
      const cleanStudy = studyRef.trim();
      const cleanFamily = family.trim();
      const cleanDatasetFamily = datasetFamily.trim();
      const cleanBenchmarkId = benchmarkId.trim();
      const normProtocolDigest = frozenProtocolDigest.trim().toLowerCase();
      const cleanBaseVer = baselineVersionRef.trim();
      const cleanCandVer = candidateVersionRef.trim();
      const normDecidedAt = assertOptionalStrictIsoUtcEdit('ImprovementDecision.decidedAt', decidedAt);
      const normKnownAt = assertOptionalStrictIsoUtcEdit('ImprovementDecision.knownAt', knownAt);
      const parsedOverlapAudit = JSON.parse(overlapAuditJson);
      const canonicalOverlapAuditJson = canonicalJson(parsedOverlapAudit);

      const computedDigest = computeImprovementDecisionDigest({
        decisionId: cleanId,
        studyRef: cleanStudy,
        family: cleanFamily,
        datasetFamily: cleanDatasetFamily,
        benchmarkId: cleanBenchmarkId,
        frozenProtocolDigest: normProtocolDigest,
        baselineVersionRef: cleanBaseVer,
        candidateVersionRef: cleanCandVer,
        baselineEfficiencyRef: baselineEfficiency.id,
        candidateEfficiencyRef: candidateEfficiency.id,
        verdict,
        rationale: rationale.trim(),
        overlapAudit: parsedOverlapAudit,
        decidedAt: normDecidedAt,
        knownAt: normKnownAt,
      });

      const decisionRef = { type: 'ImprovementDecision', id: cleanId };
      return context.edit(decisionRef, async (graph) => {
        const existing = await tryRead(graph, decisionRef);
        if (existing) return;

        await graph.create(decisionRef, {
          decisionId: cleanId,
          title: title.trim(),
          studyRef: cleanStudy,
          baselineEfficiencyRef: baselineEfficiency.id,
          candidateEfficiencyRef: candidateEfficiency.id,
          family: cleanFamily,
          datasetFamily: cleanDatasetFamily,
          benchmarkId: cleanBenchmarkId,
          frozenProtocolDigest: normProtocolDigest,
          baselineVersionRef: cleanBaseVer,
          candidateVersionRef: cleanCandVer,
          verdict,
          rationale: rationale.trim(),
          overlapAuditJson: canonicalOverlapAuditJson,
          decisionDigest: computedDigest,
          decidedAt: normDecidedAt,
          knownAt: normKnownAt,
        });
        await ensureLinked(graph, 'ImprovementDecisionStudy', decisionRef, 'study', { type: 'Study', id: cleanStudy });
        await ensureLinked(graph, 'ImprovementDecisionBaseEff', decisionRef, 'baselineEfficiency', baselineEfficiency);
        await ensureLinked(graph, 'ImprovementDecisionCandEff', decisionRef, 'candidateEfficiency', candidateEfficiency);

        // Atomic Bi-Temporal Active-Version Transition under the same write lock!
        // Use the decision's effective knowledge time max(decidedAt, knownAt) so ResearcherVersion
        // bi-temporal visibility stays strictly synchronized with ImprovementDecision visibility at every asOf.
        const transitionEffectiveAt = Date.parse(normKnownAt) >= Date.parse(normDecidedAt)
          ? normKnownAt
          : normDecidedAt;
        const baseRef = { type: 'ResearcherVersion', id: cleanBaseVer };
        const candRef = { type: 'ResearcherVersion', id: cleanCandVer };
        const [baseDoc, candDoc] = await Promise.all([graph.read(baseRef), graph.read(candRef)]);
        const baseProps = { ...(baseDoc.properties ?? {}) };
        const candProps = { ...(candDoc.properties ?? {}) };

        const batchUpdates = [];
        if (verdict === 'adopt') {
          batchUpdates.push({
            ref: baseRef,
            revision: baseDoc.revision,
            properties: { ...baseProps, status: 'retired', effectiveAt: transitionEffectiveAt, updatedAt: transitionEffectiveAt },
          });
          batchUpdates.push({
            ref: candRef,
            revision: candDoc.revision,
            properties: { ...candProps, status: 'active', effectiveAt: transitionEffectiveAt, updatedAt: transitionEffectiveAt },
          });
        } else if (verdict === 'reject') {
          batchUpdates.push({
            ref: candRef,
            revision: candDoc.revision,
            properties: { ...candProps, status: 'retired', effectiveAt: transitionEffectiveAt, updatedAt: transitionEffectiveAt },
          });
        } else if (verdict === 'rollback') {
          batchUpdates.push({
            ref: candRef,
            revision: candDoc.revision,
            properties: { ...candProps, status: 'rolled_back', effectiveAt: transitionEffectiveAt, updatedAt: transitionEffectiveAt },
          });
          batchUpdates.push({
            ref: baseRef,
            revision: baseDoc.revision,
            properties: { ...baseProps, status: 'active', effectiveAt: transitionEffectiveAt, updatedAt: transitionEffectiveAt },
          });
        }

        if (batchUpdates.length > 0) {
          if (typeof graph.ingestBatch === 'function' && !graph.model?.scenario) {
            await graph.ingestBatch(
              batchUpdates.map(({ ref, properties }) => ({ ref, properties })),
              'researcher-version',
              transitionEffectiveAt,
            );
          } else {
            for (const u of batchUpdates) {
              await graph.edit(u.ref, u.revision, u.properties);
            }
          }
        }
      });
    },
  };
  for (const fn of Object.values(editHandlers)) {
    if (typeof fn === 'function') fn.scenarioEvaluation = true;
  }
  return editHandlers;
}
