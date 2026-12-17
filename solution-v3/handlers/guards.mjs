// MondayV3 (v3.1.0) pure submission-guard Functions (re-evaluated under write lock by @mdn-foundry/engine).
// Zero external I/O, zero hot-path side effects.

const SOURCE_MIRROR_KEY_RE = /^(?:src|sync|ledger|rollup|mirror):/i;
const FORBIDDEN_RECEIPT_PREFIX_RE = /^(?:governance:|foundry:governance|colab:|gcp:|rcpt:gov:|rcpt:resume:|rcpt:request:)/i;
const ALLOWED_RECEIPT_PREFIX_RE = /^(?:monday-executor:|monday:|ActivateStrategy|SuspendStrategy|RetireStrategy|ActivateMandate|SuspendMandate|RetireMandate)/;
const SHA256_RE = /^[a-f0-9]{64}$/;

const REVIEWABLE_TYPES = new Set([
  'MarketRegime', 'Opportunity', 'TradingMandate', 'Portfolio', 'MarginAccount',
  'Balance', 'PositionGroup', 'Position', 'Study',
]);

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

    // 3. Zero unresolved OperationalReviews attached to this Mandate
    const reviews = await objects.follow(mandate, 'reviews');
    const hasBlockingReview = reviews.some((r) => {
      const st = r.properties?.status;
      return !['resolved', 'dismissed'].includes(st);
    });
    if (hasBlockingReview) return false;

    // 4. Every linked MarginAccount must be reconciled (no ledger mismatch)
    for (const accId of mp.marginAccountRefs ?? []) {
      const acc = await tryRead(objects, { type: 'MarginAccount', id: accId });
      if (!acc || acc.properties?.reconciliationStatus !== 'reconciled') return false;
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
