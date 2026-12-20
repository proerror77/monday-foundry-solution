// MondayV3 (v3.1.0) pure submission-guard Functions (re-evaluated under write lock by @mdn-foundry/engine).
// Zero external I/O, zero hot-path side effects.

const SOURCE_MIRROR_KEY_RE = /^(?:src|sync|ledger|rollup|mirror):/i;
const FORBIDDEN_RECEIPT_PREFIX_RE = /^(?:governance:|foundry:governance|colab:|gcp:|rcpt:gov:|rcpt:resume:|rcpt:request:)/i;
const ALLOWED_RECEIPT_PREFIX_RE = /^(?:monday-executor:|monday:|ActivateStrategy|SuspendStrategy|RetireStrategy|ActivateMandate|SuspendMandate|RetireMandate)/;
const SHA256_RE = /^[a-f0-9]{64}$/;

const REVIEWABLE_TYPES = new Set([
  'VenueApiSurface', 'VenueApiChangeNotice',
  'MarketRegime', 'TransferCorridor', 'Opportunity', 'PlaybookProgram', 'TradingMandate', 'Portfolio', 'MarginAccount',
  'Balance', 'PositionGroup', 'Position', 'Study',
]);

const UNRESOLVED_REVIEW_STATES = new Set([
  'pending_review', 'acknowledged', 'investigating', 'mitigated', 'hard_blocked',
]);
const MITIGATED_NOTICE_STATES = new Set(['mitigated', 'not_applicable', 'verified']);
const BLOCKING_DRIFT_STATES = new Set(['state_mismatch', 'digest_mismatch', 'heartbeat_lost']);
const INVALID_UPSTREAM_HEALTH = new Set(['model_invalidated', 'data_stale', 'evaluation_failed']);

function isBlockingVenueApiNoticeGuard(props, nowMs = Date.now()) {
  if (!props) return false;
  if (MITIGATED_NOTICE_STATES.has(props.mitigationStatus)) return false;
  if (props.severity === 'breaking_live') return true;
  if (props.severity === 'breaking_upcoming' && props.effectiveAt) {
    const effMs = Date.parse(props.effectiveAt);
    if (Number.isFinite(effMs) && effMs <= nowMs) return true;
  }
  return false;
}

function addMarketScopesToSet(scopeSet, mkt, inst, venueDoc) {
  const productKind = inst?.properties?.productKind;
  const mech = mkt?.properties?.marketMechanism;
  if (productKind === 'spot' || productKind === 'tokenized_security') {
    scopeSet.add('spot');
  } else if (productKind === 'perpetual' || productKind === 'future' || productKind === 'option') {
    scopeSet.add('perp_futures');
  } else if (productKind === 'prediction_outcome' || productKind === 'event_contract' || mech === 'ctf_clob') {
    scopeSet.add('prediction_clob');
  } else if (venueDoc?.properties?.kind === 'prediction_clob') {
    scopeSet.add('prediction_clob');
  } else {
    // Fail-closed wildcard when Instrument productKind is absent or synthetic/unknown.
    scopeSet.add('*');
  }
}

function impactScopeMatchesMandate(itemScope, venueScopes) {
  const scope = itemScope || 'all_venue';
  if (!venueScopes || scope === 'all_venue' || venueScopes.has('*')) return true;
  return venueScopes.has(scope);
}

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

function latestRegimeByEventAt(regimes) {
  let latest = null;
  let latestTs = Number.NEGATIVE_INFINITY;
  for (const reg of regimes ?? []) {
    const raw = reg?.properties?.eventAt;
    const ts = raw ? Date.parse(raw) : Number.NEGATIVE_INFINITY;
    const score = Number.isFinite(ts) ? ts : Number.NEGATIVE_INFINITY;
    if (!latest || score > latestTs || (score === latestTs && String(reg?.ref?.id ?? '') > String(latest?.ref?.id ?? ''))) {
      latest = reg;
      latestTs = score;
    }
  }
  return latest;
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

export function createGuards({ machineryTransitions = {} } = {}) {
  function isAllowedTransition(objectType, actionName, fromState, toState) {
    if (!fromState || !toState) return false;
    const spec = machineryTransitions[objectType];
    if (!spec) return false;
    const allowedFromAction = spec.byAction?.[actionName]?.[fromState];
    if (Array.isArray(allowedFromAction)) return allowedFromAction.includes(toState);
    return false;
  }

  function resolveActivatedTargetState(environment) {
    if (environment === 'paper') return 'PaperSimulating';
    if (environment === 'live' || environment === 'live_small') return 'LiveGuarded';
    return 'ShadowProbing';
  }

  const guardHandlers = {
    async CanCreateGovernanceRecord({ id }) {
      return typeof id === 'string' && id.length > 0 && !SOURCE_MIRROR_KEY_RE.test(id);
    },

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

    // 0. Strict Machinery pre-state guard: ApproveMandate is legal ONLY from AwaitingApproval -> Authorized
    if (!isAllowedTransition('TradingMandate', 'ApproveMandate', mp.state, 'Authorized')) return false;

    // 1. Strict four-eyes separation using individual actorOwner (not shared org: scope)
    const approverActor = principal?.actorOwner ?? principal?.owner;
    if (!approverActor || !mp.requestedBy || approverActor === mp.requestedBy) return false;
    if (mp.requestedBy.startsWith('org:') || approverActor.startsWith('org:')) return false;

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
    const inspectedVenueIds = new Set();
    for (const accId of mp.marginAccountRefs ?? []) {
      const acc = await tryRead(objects, { type: 'MarginAccount', id: accId });
      if (!acc || acc.properties?.reconciliationStatus !== 'reconciled') return false;
      if (['restricted', 'closed'].includes(acc.properties?.status)) return false;
      if (acc.properties?.venueRef) inspectedVenueIds.add(acc.properties.venueRef);
    }

    // 6. Upstream PlaybookProgram, Model/Data health & EvaluationReport cascade guard
    let allowedRegimes = null;
    let programParadigm = null;
    if (mp.programRef) {
      const programRef = { type: 'PlaybookProgram', id: mp.programRef };
      const program = await tryRead(objects, programRef);
      if (program) {
        programParadigm = program.properties?.paradigm ?? null;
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

    // 7. Upstream MarketRegime toxicity/congestion cascade guard across target markets (evaluate ONLY latest regime per market!)
    const inspectedUnitIds = new Set();
    const mandateScopesByVenue = new Map();
    const ensureVenueScopes = (venueId) => {
      let s = mandateScopesByVenue.get(venueId);
      if (!s) {
        s = new Set(['all_venue']);
        mandateScopesByVenue.set(venueId, s);
      }
      return s;
    };
    for (const mktId of mp.targetMarketRefs ?? []) {
      const mktRef = { type: 'Market', id: mktId };
      const mkt = await tryRead(objects, mktRef);
      if (mkt?.properties?.baseUnitRef) inspectedUnitIds.add(mkt.properties.baseUnitRef);
      if (mkt?.properties?.quoteUnitRef) inspectedUnitIds.add(mkt.properties.quoteUnitRef);
      if (mkt?.properties?.venueRef) {
        const vid = mkt.properties.venueRef;
        inspectedVenueIds.add(vid);
        const inst = mkt.properties.instrumentRef
          ? await tryRead(objects, { type: 'Instrument', id: mkt.properties.instrumentRef })
          : null;
        const venueDoc = await tryRead(objects, { type: 'ExecutionVenue', id: vid });
        const scopeSet = ensureVenueScopes(vid);
        addMarketScopesToSet(scopeSet, mkt, inst, venueDoc);
        if (programParadigm === 'cross_arb_carry') scopeSet.add('funding_transfer');
      }

      const regimes = await objects.follow(mktRef, 'regimes');
      const latestReg = latestRegimeByEventAt(regimes);
      if (latestReg) {
        const regState = latestReg.properties?.regimeState;
        if (['toxic_flow_spike', 'chain_congested'].includes(regState)) {
          if (!allowedRegimes || !allowedRegimes.has(regState)) return false;
        }
        const regReviews = await objects.follow(latestReg.ref, 'reviews');
        if (hasUnresolvedReview(regReviews)) return false;
      }
    }

    // 7a. Upstream ExecutionVenue breaking API change & schema drift cascade guard (scope-aware: no false cross-product blocking)
    for (const venueId of inspectedVenueIds) {
      const venueRef = { type: 'ExecutionVenue', id: venueId };
      const venueScopes = mandateScopesByVenue.get(venueId);
      if (venueScopes && programParadigm === 'cross_arb_carry') {
        venueScopes.add('funding_transfer');
      }
      const notices = await objects.follow(venueRef, 'apiChangeNotices');
      for (const notice of notices) {
        if (!impactScopeMatchesMandate(notice.properties?.impactScope, venueScopes)) continue;
        if (isBlockingVenueApiNoticeGuard(notice.properties)) return false;
        const noticeReviews = await objects.follow(notice.ref, 'reviews');
        if (hasUnresolvedReview(noticeReviews)) return false;
      }
      const surfaces = await objects.follow(venueRef, 'apiSurfaces');
      for (const surface of surfaces) {
        if (!impactScopeMatchesMandate(surface.properties?.impactScope, venueScopes)) continue;
        if (surface.properties?.driftStatus === 'schema_drifted') return false;
        const surfReviews = await objects.follow(surface.ref, 'reviews');
        if (hasUnresolvedReview(surfReviews)) return false;
      }
    }

    // 7b. TransferCorridor pause guard for cross-venue arbitrage mandates
    if (programParadigm === 'cross_arb_carry' && inspectedUnitIds.size > 0) {
      for (const unitId of inspectedUnitIds) {
        const unitRef = { type: 'SettlementUnit', id: unitId };
        const outbound = await objects.follow(unitRef, 'outboundCorridors');
        const inbound = await objects.follow(unitRef, 'inboundCorridors');
        for (const corridor of [...outbound, ...inbound]) {
          if (corridor.properties?.status === 'paused') return false;
          const corReviews = await objects.follow(corridor.ref, 'reviews');
          if (hasUnresolvedReview(corReviews)) return false;
        }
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

  async MandateCanActivate({ mandate }, { objects }) {
    const doc = await tryRead(objects, mandate);
    if (!doc) return false;
    const mp = doc.properties;
    // Strict Machinery pre-state guard: closes Draft -> Activating four-eyes bypass!
    if (!isAllowedTransition('TradingMandate', 'ActivateMandate', mp.state, 'Activating')) return false;
    const policy = mp.riskPolicyRef
      ? await tryRead(objects, { type: 'RiskPolicy', id: mp.riskPolicyRef })
      : null;
    if (!policy) return false;
    if (BLOCKING_DRIFT_STATES.has(mp.syncDriftStatus)) return false;
    const reviews = await objects.follow(mandate, 'reviews');
    if (hasUnresolvedReview(reviews)) return false;
    return true;
  },

  async MandateTransitionIsValid({ mandate, action, toState }, { objects }) {
    const doc = await tryRead(objects, mandate);
    if (!doc) return false;
    const mp = doc.properties;
    if (action === 'RecordMandateActivated') {
      const targetState = resolveActivatedTargetState(mp.environment);
      if (!isAllowedTransition('TradingMandate', 'RecordMandateActivated', mp.state, targetState)) return false;
      if (targetState === 'LiveGuarded') {
        const policy = mp.riskPolicyRef
          ? await tryRead(objects, { type: 'RiskPolicy', id: mp.riskPolicyRef })
          : null;
        if (!policy?.properties?.allowLiveExecution) return false;
      }
      return true;
    }
    return isAllowedTransition('TradingMandate', action, mp.state, toState);
  },

  async StudyTransitionIsValid({ study, toState }, { objects }) {
    const doc = await tryRead(objects, study);
    if (!doc) return false;
    return isAllowedTransition('Study', 'AdvanceStudyState', doc.properties?.state, toState);
  },

  async PositionGroupTransitionIsValid({ positionGroup, toState }, { objects }) {
    const doc = await tryRead(objects, positionGroup);
    if (!doc) return false;
    return isAllowedTransition('PositionGroup', 'AdvancePositionGroup', doc.properties?.state, toState);
  },

  async OperationalReviewTransitionIsValid({ review, toStatus }, { objects }) {
    const doc = await tryRead(objects, review);
    if (!doc) return false;
    return isAllowedTransition('OperationalReview', 'AdvanceOperationalReview', doc.properties?.status, toStatus);
  },

  async VenueApiNoticeTriageIsValid({ notice, mitigationStatus, remediationRef }, { objects }) {
    if (!notice || notice.type !== 'VenueApiChangeNotice') return false;
    const found = await tryRead(objects, notice);
    if (!found) return false;
    if (['mitigated', 'verified'].includes(mitigationStatus)) {
      if (typeof remediationRef !== 'string' || remediationRef.trim().length < 3) return false;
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
    if (o.properties.decisionId !== decision.id) return false;
    const existingObs = await objects.follow(decision, 'observation');
    if (existingObs.some((item) => item.ref.id !== observation.id)) return false;
    return true;
  },
  };
  for (const fn of Object.values(guardHandlers)) {
    if (typeof fn === 'function') fn.scenarioEvaluation = true;
  }
  return guardHandlers;
}
