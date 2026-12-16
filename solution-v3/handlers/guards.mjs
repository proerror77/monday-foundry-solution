// MondayV3 pure submission-guard Functions (re-evaluated under write lock by @mdn-foundry/engine).
// Zero external I/O, zero hot-path side effects.

const SOURCE_MIRROR_KEY_RE = /^(?:src|sync|ledger|rollup|mirror):/i;
const HOLDOUT_PURPOSE_RE = /^(?:holdout_scored|sealed_holdout|holdout)$/i;
const FORBIDDEN_RECEIPT_PREFIX_RE = /^(?:governance:|foundry:governance|colab:|gcp:|rcpt:gov:|rcpt:resume:|rcpt:request:)/i;
const ALLOWED_RECEIPT_PREFIX_RE = /^(?:monday-executor:|monday:|ActivateStrategy|SuspendStrategy|RetireStrategy)/;
const SHA256_RE = /^[a-f0-9]{64}$/;

const REVIEWABLE_TYPES = new Set([
  'DataQualityReport', 'Opportunity', 'SearchSession', 'StrategyDeployment', 'ReconciliationCase', 'RiskIncident',
  'Position', 'Balance', 'PortfolioSnapshot',
]);

function intervalsOverlap(aFrom, aTo, bFrom, bTo) {
  const s1 = Date.parse(aFrom);
  const e1 = Date.parse(aTo);
  const s2 = Date.parse(bFrom);
  const e2 = Date.parse(bTo);
  if (![s1, e1, s2, e2].every(Number.isFinite) || s1 > e1 || s2 > e2) return false;
  return s1 <= e2 && s2 <= e1;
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

  async ExposureRespectsHoldout({ datasetVersion, rangeFrom, rangeTo, purpose }, { objects }) {
    const dv = await tryRead(objects, datasetVersion);
    if (!dv) return false;
    const s = Date.parse(rangeFrom);
    const e = Date.parse(rangeTo);
    if (!Number.isFinite(s) || !Number.isFinite(e) || s > e) return false;

    const splits = await queryAll(objects, { type: 'ValidationSplit', where: { datasetVersionRef: datasetVersion.id } });
    const holdoutOverlap = splits.some((sp) => {
      const p = sp.properties ?? sp;
      return p.role === 'holdout' && p.frozen === true && intervalsOverlap(rangeFrom, rangeTo, p.rangeFrom, p.rangeTo);
    });
    if (holdoutOverlap && !HOLDOUT_PURPOSE_RE.test(purpose)) {
      return false;
    }
    return true;
  },

  async PlanAddressesActiveDirectives({ addressedDirectiveRefs }, { objects }) {
    const addressed = new Set(addressedDirectiveRefs ?? []);
    // Push array exclusion into SQL filter and exhaust all cursor pages so principals holding
    // SEALED_HOLDOUT do not read sealed rows and plans cannot bypass directives beyond page 1.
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

  async DeploymentApprovalIsIndependent({ deployment, approval }, { objects, principal }) {
    const dep = await tryRead(objects, deployment);
    const app = await tryRead(objects, approval);
    if (!dep || !app) return false;
    const dp = dep.properties;
    const ap = app.properties;

    // Four-eyes separation: approver cannot equal requester or caller submitting self-approval
    if (!ap.approver || !dp.requestedBy || ap.approver === dp.requestedBy) return false;
    if (principal?.owner && principal.owner === dp.requestedBy && principal.owner !== ap.approver) return false;

    // Unexpired approval
    const validUntil = Date.parse(ap.validUntil);
    if (!Number.isFinite(validUntil) || validUntil <= Date.now()) return false;

    // Pinned deployment digest must match configDigest
    if (ap.deploymentDigest !== dp.configDigest) return false;

    // Deployment must bind to an explicit AllocationProposal (and matching RiskAssessment when already pinned)
    if (!dp.allocationProposalRef) return false;
    if (dp.riskAssessmentRef && dp.riskAssessmentRef !== ap.assessmentRef) return false;

    // Passing, unexpired RiskAssessment linked to the deployment's EXACT AllocationProposal & reconciled PortfolioSnapshot
    const assessment = await tryRead(objects, { type: 'RiskAssessment', id: ap.assessmentRef });
    if (!assessment) return false;
    const asp = assessment.properties;
    if (asp.result !== 'pass') return false;
    if (!Number.isFinite(Date.parse(asp.validUntil)) || Date.parse(asp.validUntil) <= Date.now()) return false;
    if (asp.strategyVersionRef !== dp.strategyVersionRef) return false;
    if (asp.allocationProposalRef !== dp.allocationProposalRef) return false;

    const proposal = await tryRead(objects, { type: 'AllocationProposal', id: dp.allocationProposalRef });
    if (!proposal || proposal.properties.state !== 'Approved') return false;
    if (proposal.properties.portfolioRef !== dp.targetPortfolioRef) return false;
    if (ap.amount < proposal.properties.amount) return false;

    const snapshot = await tryRead(objects, { type: 'PortfolioSnapshot', id: asp.portfolioSnapshotRef });
    if (!snapshot) return false;
    if (snapshot.properties.reconciliationStatus !== 'reconciled') return false;
    if (snapshot.properties.revision !== ap.portfolioRevision) return false;
    if (snapshot.properties.portfolioRef !== dp.targetPortfolioRef) return false;

    return true;
  },

  async ExecutionReceiptIsVerified({ receiptId, operationId, payloadDigest }) {
    if (!receiptId || SOURCE_MIRROR_KEY_RE.test(receiptId)) return false;
    if (!SHA256_RE.test(payloadDigest ?? '')) return false;
    if (FORBIDDEN_RECEIPT_PREFIX_RE.test(operationId ?? '')) return false;
    return ALLOWED_RECEIPT_PREFIX_RE.test(operationId ?? '');
  },

  async ComputeLeaseFitsBudget({ lease }, { objects }) {
    const l = await tryRead(objects, lease);
    if (!l) return false;
    const lp = l.properties;
    if (typeof lp.estimatedCost !== 'number' || !Number.isFinite(lp.estimatedCost) || lp.estimatedCost < 0) return false;
    const budget = await tryRead(objects, { type: 'Budget', id: lp.budgetRef });
    if (!budget) return false;
    const bp = budget.properties;
    return (bp.reservedAmount ?? 0) + lp.estimatedCost <= bp.limitAmount;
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
