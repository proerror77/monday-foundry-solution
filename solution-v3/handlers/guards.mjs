// MondayV3 (v3.1.0) pure submission-guard Functions (re-evaluated under write lock by @mdn-foundry/engine).
// Zero external I/O, zero hot-path side effects.

const SOURCE_MIRROR_KEY_RE = /^(?:src|sync|ledger|rollup|mirror):/i;
const FORBIDDEN_RECEIPT_PREFIX_RE = /^(?:governance:|foundry:governance|colab:|gcp:|rcpt:gov:|rcpt:resume:|rcpt:request:)/i;
const ALLOWED_RECEIPT_PREFIX_RE = /^(?:monday-executor:|monday:|ActivateStrategy|SuspendStrategy|RetireStrategy|ActivateMandate|SuspendMandate|RetireMandate)/;
const SHA256_RE = /^[a-f0-9]{64}$/;

const REVIEWABLE_TYPES = new Set([
  'MarketRegime', 'Opportunity', 'PlaybookProgram', 'TradingMandate', 'Portfolio', 'MarginAccount',
  'Balance', 'PositionGroup', 'Position', 'Study',
]);

const UNRESOLVED_REVIEW_STATES = new Set([
  'pending_review', 'acknowledged', 'investigating', 'mitigated', 'hard_blocked',
]);
const BLOCKING_DRIFT_STATES = new Set(['state_mismatch', 'digest_mismatch', 'heartbeat_lost']);
const INVALID_UPSTREAM_HEALTH = new Set(['model_invalidated', 'data_stale', 'evaluation_failed']);

const MAX_HEARTBEAT_AGE_SECONDS = 120;

function isHeartbeatStale(mp, nowMs = Date.now()) {
  if (typeof mp.heartbeatAgeSeconds === 'number' && mp.heartbeatAgeSeconds > MAX_HEARTBEAT_AGE_SECONDS) {
    return true;
  }
  if (mp.observedAt) {
    const obsMs = Date.parse(mp.observedAt);
    if (!Number.isFinite(obsMs) || (nowMs - obsMs) > MAX_HEARTBEAT_AGE_SECONDS * 1000) {
      return true;
    }
  }
  return false;
}

function hasUnresolvedReview(reviews) {
  return (reviews ?? []).some((r) => {
    const st = r.properties?.status;
    return st ? UNRESOLVED_REVIEW_STATES.has(st) || !['resolved', 'dismissed'].includes(st) : false;
  });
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
    if (Array.isArray(res?.items)) items.push(...res.items);
    cursor = res?.cursor;
    if (!cursor) break;
  }
  return items;
}

export const guards = {
  async CanOpenOperationalReview({ reviewId, target }, { objects }) {
    if (!reviewId || SOURCE_MIRROR_KEY_RE.test(reviewId)) return false;
    if (!target || !REVIEWABLE_TYPES.has(target.type)) return false;
    const found = await tryRead(objects, target);
    return Boolean(found);
  },

  async ProgramAddressesActiveDirectives({ addressedDirectiveRefs }, { objects }) {
    const addressed = new Set(addressedDirectiveRefs ?? []);
    // Push array exclusion into SQL filter so principals holding SEALED_HOLDOUT do not taint unmarked programs.
    const all = await queryAll(objects, {
      type: 'LearningDirective',
      where: { status: 'active' },
      filter: {
        op: 'all',
        predicates: [
          { op: 'not', predicate: { op: 'contains', property: 'markings', value: 'SEALED_HOLDOUT' } },
          { op: 'not', predicate: { op: 'contains', property: 'markings', value: 'FOLD_VALIDATION' } },
        ],
      },
    });
    const unmarkedActive = all.filter((item) => {
      const p = item.properties ?? item;
      const marks = p.markings ?? [];
      const comps = p.dataClassification?.compartments ?? [];
      return marks.length === 0 && comps.length === 0;
    });
    return unmarkedActive.every((item) => addressed.has(item.ref?.id ?? item.properties?.directiveId));
  },

  async MandateApprovalIsEligible({ mandate }, { objects, principal }) {
    const doc = await tryRead(objects, mandate);
    if (!doc) return false;
    const mp = doc.properties;

    // 1. Strict four-eyes separation: approver cannot equal requester
    if (!principal?.owner || !mp.requestedBy || principal.owner === mp.requestedBy) return false;

    // 2. RiskPolicy must exist
    const policy = mp.riskPolicyRef
      ? await tryRead(objects, { type: 'RiskPolicy', id: mp.riskPolicyRef })
      : null;
    if (!policy) return false;

    // 3. No active state/digest drift or stale/lost heartbeat on this Mandate
    if (BLOCKING_DRIFT_STATES.has(mp.syncDriftStatus)) return false;
    if (mp.observedDigest && mp.configDigest && mp.observedDigest !== mp.configDigest) return false;
    if (isHeartbeatStale(mp)) return false;

    // 4. Zero unresolved OperationalReviews attached to this Mandate
    const reviews = await objects.follow(mandate, 'reviews');
    if (hasUnresolvedReview(reviews)) return false;

    // 5. Every linked MarginAccount must be reconciled and active (no ledger mismatch or restriction)
    for (const accId of mp.marginAccountRefs ?? []) {
      const acc = await tryRead(objects, { type: 'MarginAccount', id: accId });
      if (!acc || acc.properties?.reconciliationStatus !== 'reconciled') return false;
      if (['restricted', 'closed'].includes(acc.properties?.status)) return false;
    }

    // 6. Upstream PlaybookProgram, Model/Data health & EvaluationReport cascade guard
    let allowedRegimes = null;
    if (mp.programRef) {
      const programRef = { type: 'PlaybookProgram', id: mp.programRef };
      const program = await tryRead(objects, programRef);
      if (program) {
        if (INVALID_UPSTREAM_HEALTH.has(program.properties?.upstreamHealth)) return false;
        if (Array.isArray(program.properties?.applicableRegimes)) {
          allowedRegimes = new Set(program.properties.applicableRegimes);
        }
        const progReviews = await objects.follow(programRef, 'reviews');
        if (hasUnresolvedReview(progReviews)) return false;
        const linkedEvals = await objects.follow(programRef, 'evaluations');
        const queriedEvals = await queryAll(objects, { type: 'EvaluationReport', where: { programRef: mp.programRef } });
        const allEvals = [...linkedEvals, ...queriedEvals];
        if (allEvals.some((e) => e.properties?.conclusion === 'does_not_meet')) return false;
      }
    }

    // 7. Upstream MarketRegime toxicity/congestion cascade guard across target markets
    for (const mktId of mp.targetMarketRefs ?? []) {
      const regimes = await objects.follow({ type: 'Market', id: mktId }, 'regimes');
      for (const reg of regimes) {
        const regState = reg.properties?.regimeState;
        if (['toxic_flow_spike', 'chain_congested'].includes(regState)) {
          if (!allowedRegimes || !allowedRegimes.has(regState)) return false;
        }
        const regReviews = await objects.follow(reg.ref, 'reviews');
        if (hasUnresolvedReview(regReviews)) return false;
      }
    }

    // 8. Downstream PositionGroup imbalance / review cascade guard
    const groups = await objects.follow(mandate, 'positionGroups');
    for (const grp of groups) {
      if (grp.properties?.state === 'LegImbalanced') return false;
      const grpReviews = await objects.follow(grp.ref, 'reviews');
      if (hasUnresolvedReview(grpReviews)) return false;
    }

    return true;
  },

  async ExecutionReceiptIsVerified({ receiptId, operationId, payloadDigest }) {
    if (!receiptId || SOURCE_MIRROR_KEY_RE.test(receiptId)) return false;
    if (!SHA256_RE.test(payloadDigest ?? '')) return false;
    if (FORBIDDEN_RECEIPT_PREFIX_RE.test(operationId ?? '')) return false;
    return ALLOWED_RECEIPT_PREFIX_RE.test(operationId ?? '');
  },

  async DecisionOutcomeIsVerifiable({ decision, observation }, { objects }) {
    const d = await tryRead(objects, decision);
    const o = await tryRead(objects, observation);
    if (!d || !o) return false;
    const openStates = new Set(['pending_observation', 'ready_for_review']);
    if (!openStates.has(d.properties.state)) return false;
    return o.properties.decisionId === decision.id;
  },
};
