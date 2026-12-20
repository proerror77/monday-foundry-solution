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
const BLOCKING_ACCOUNT_STATUSES = new Set(['restricted', 'closed', 'margin_warning', 'unknown']);
const BLOCKING_REGIME_STATES_GUARD = new Set(['toxic_flow_spike', 'chain_congested', 'pre_resolution_jump']);
const BLOCKING_SURFACE_DRIFT_GUARD = new Set(['schema_drifted', 'probe_failed']);
const MUTABLE_MANDATE_CONFIG_STATES = new Set(['Draft', 'Suspended', 'ActivationFailed', 'PausedByRegimeOrRisk']);

function isLiveEnvGuard(env) {
  return env === 'live' || env === 'live_small';
}

function isRiskPolicyActiveGuard(policyProps, nowMs = Date.now()) {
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

function sortedUniqueStringsGuard(values) {
  return [...new Set((values ?? []).filter((v) => typeof v === 'string'))].sort();
}

function receiptMatchesActionGuard(actionName, recProps, mandateId, mandateProps, lastReceiptProps) {
  if (!recProps) return false;
  if (recProps.mandateRef && recProps.mandateRef !== mandateId) return false;
  const status = typeof recProps.status === 'string' ? recProps.status.trim().toLowerCase() : '';
  const opId = typeof recProps.operationId === 'string' ? recProps.operationId.trim() : '';

  if (actionName === 'RecordMandateActivated') {
    if (status && !/^(?:activated|active|running|ok)$/.test(status)) return false;
    if (opId && !/(?:ActivateStrategy|ActivateMandate|heartbeat)/i.test(opId)) return false;
    if (mandateProps?.configDigest && recProps.payloadDigest && recProps.payloadDigest !== mandateProps.configDigest) {
      return false;
    }
  } else if (actionName === 'RecordMandateActivationFailed') {
    if (status && !/^(?:activation_failed|failed|error)$/.test(status)) return false;
    if (opId && !/(?:ActivateStrategy|ActivateMandate)/i.test(opId)) return false;
  } else if (actionName === 'RecordMandateSuspended') {
    if (status && !/^(?:suspended|paused|stopped)$/.test(status)) return false;
    if (opId && !/(?:SuspendStrategy|SuspendMandate)/i.test(opId)) return false;
  } else if (actionName === 'RecordMandateRetired') {
    if (status && !/^(?:retired|stopped|absent)$/.test(status)) return false;
    if (opId && !/(?:RetireStrategy|RetireMandate)/i.test(opId)) return false;
  }

  if (lastReceiptProps
    && typeof lastReceiptProps.sequence === 'number'
    && typeof recProps.sequence === 'number'
    && recProps.sequence < lastReceiptProps.sequence) {
    return false;
  }
  return true;
}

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

  async function evaluateMandateGatesGuard(mandate, mp, objects, nowMs = Date.now()) {
    // 1. RiskPolicy must exist and be within its active [validFrom, validUntil) window
    const policy = mp.riskPolicyRef
      ? await tryRead(objects, { type: 'RiskPolicy', id: mp.riskPolicyRef })
      : null;
    if (!policy || !isRiskPolicyActiveGuard(policy.properties, nowMs)) return false;

    const liveEnv = isLiveEnvGuard(mp.environment);
    if (liveEnv && !policy.properties?.allowLiveExecution) return false;

    // 2. No active state/digest drift or stale/lost heartbeat on this Mandate
    if (BLOCKING_DRIFT_STATES.has(mp.syncDriftStatus)) return false;
    if (mp.observedDigest && mp.configDigest && mp.observedDigest !== mp.configDigest) return false;
    if (isHeartbeatStale(mp, nowMs)) return false;

    // 3. Zero unresolved OperationalReviews attached to this Mandate (or its Portfolio if present)
    const reviews = await objects.follow(mandate, 'reviews');
    if (hasUnresolvedReview(reviews)) return false;
    if (mp.portfolioRef) {
      const portRef = { type: 'Portfolio', id: mp.portfolioRef };
      const port = await tryRead(objects, portRef);
      if (port) {
        const portReviews = await objects.follow(portRef, 'reviews');
        if (hasUnresolvedReview(portReviews)) return false;
      }
    }

    // 4. Every linked MarginAccount must be reconciled, healthy, above minMarginBufferRatio, and review-free
    //    (along with its linked Balances and Positions)
    const accIds = mp.marginAccountRefs ?? [];
    if (liveEnv && accIds.length === 0) return false;
    const minMarginBuffer = typeof policy.properties?.minMarginBufferRatio === 'number'
      ? policy.properties.minMarginBufferRatio
      : null;
    const inspectedVenueIds = new Set();
    for (const accId of accIds) {
      const accRef = { type: 'MarginAccount', id: accId };
      const acc = await tryRead(objects, accRef);
      if (!acc || acc.properties?.reconciliationStatus !== 'reconciled') return false;
      if (BLOCKING_ACCOUNT_STATUSES.has(acc.properties?.status)) return false;
      if (minMarginBuffer !== null
        && (typeof acc.properties?.marginBufferRatio !== 'number'
          || !Number.isFinite(acc.properties.marginBufferRatio)
          || acc.properties.marginBufferRatio < minMarginBuffer)) {
        return false;
      }
      const accReviews = await objects.follow(accRef, 'reviews');
      if (hasUnresolvedReview(accReviews)) return false;
      const balances = await objects.follow(accRef, 'balances');
      for (const bal of balances) {
        if (bal.properties?.reconciliationStatus === 'mismatch') return false;
        const balReviews = await objects.follow(bal.ref, 'reviews');
        if (hasUnresolvedReview(balReviews)) return false;
      }
      const positions = await objects.follow(accRef, 'positions');
      for (const pos of positions) {
        if (pos.properties?.reconciliationStatus === 'mismatch') return false;
        const posReviews = await objects.follow(pos.ref, 'reviews');
        if (hasUnresolvedReview(posReviews)) return false;
      }
      if (acc.properties?.venueRef) inspectedVenueIds.add(acc.properties.venueRef);
    }

    // 5. Upstream PlaybookProgram MUST exist (fail-closed!), be healthy, and pass sealed evaluation checks
    if (!mp.programRef) return false;
    const programRef = { type: 'PlaybookProgram', id: mp.programRef };
    const program = await tryRead(objects, programRef);
    if (!program) return false;
    const pp = program.properties ?? {};
    const programParadigm = pp.paradigm ?? null;
    if (INVALID_UPSTREAM_HEALTH.has(pp.upstreamHealth)) return false;
    const allowedRegimes = Array.isArray(pp.applicableRegimes) ? new Set(pp.applicableRegimes) : null;
    const progReviews = await objects.follow(programRef, 'reviews');
    if (hasUnresolvedReview(progReviews)) return false;

    const linkedEvals = await objects.follow(programRef, 'evaluations');
    const queriedEvals = await queryAll(objects, { type: 'EvaluationReport', where: { programRef: mp.programRef } });
    const allEvals = [...linkedEvals, ...queriedEvals];
    const hasFailedEval = pp.sealedEvaluationConclusion === 'does_not_meet'
      || allEvals.some((e) => e.properties?.conclusion === 'does_not_meet');
    if (hasFailedEval) return false;

    const hasAttestedSealedEval = pp.sealedEvaluationConclusion === 'meets_objectives'
      && SHA256_RE.test(pp.sealedEvaluationHash ?? '');
    const hasVisibleSealedEval = allEvals.some(
      (e) => e.properties?.conclusion === 'meets_objectives' && SHA256_RE.test(e.properties?.sealedEvaluationHash ?? ''),
    );
    if (liveEnv && !hasAttestedSealedEval && !hasVisibleSealedEval) return false;

    // 6. Upstream Market & MarketRegime toxicity/congestion cascade guard across target markets (fail-closed on missing market)
    const mktIds = mp.targetMarketRefs ?? [];
    if (liveEnv && mktIds.length === 0) return false;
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
    for (const mktId of mktIds) {
      const mktRef = { type: 'Market', id: mktId };
      const mkt = await tryRead(objects, mktRef);
      if (!mkt) return false;
      if (mkt.properties?.baseUnitRef) inspectedUnitIds.add(mkt.properties.baseUnitRef);
      if (mkt.properties?.quoteUnitRef) inspectedUnitIds.add(mkt.properties.quoteUnitRef);
      if (mkt.properties?.venueRef) {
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
        if (BLOCKING_REGIME_STATES_GUARD.has(regState)) {
          if (!allowedRegimes || !allowedRegimes.has(regState)) return false;
        }
        const regReviews = await objects.follow(latestReg.ref, 'reviews');
        if (hasUnresolvedReview(regReviews)) return false;
      }
    }

    // 6a. Upstream ExecutionVenue breaking API change & schema/probe drift cascade guard (scope-aware)
    for (const venueId of inspectedVenueIds) {
      const venueRef = { type: 'ExecutionVenue', id: venueId };
      const venueScopes = mandateScopesByVenue.get(venueId);
      if (venueScopes && programParadigm === 'cross_arb_carry') {
        venueScopes.add('funding_transfer');
      }
      const notices = await objects.follow(venueRef, 'apiChangeNotices');
      for (const notice of notices) {
        if (!impactScopeMatchesMandate(notice.properties?.impactScope, venueScopes)) continue;
        if (isBlockingVenueApiNoticeGuard(notice.properties, nowMs)) return false;
        const noticeReviews = await objects.follow(notice.ref, 'reviews');
        if (hasUnresolvedReview(noticeReviews)) return false;
      }
      const surfaces = await objects.follow(venueRef, 'apiSurfaces');
      for (const surface of surfaces) {
        if (!impactScopeMatchesMandate(surface.properties?.impactScope, venueScopes)) continue;
        if (BLOCKING_SURFACE_DRIFT_GUARD.has(surface.properties?.driftStatus)) return false;
        const surfReviews = await objects.follow(surface.ref, 'reviews');
        if (hasUnresolvedReview(surfReviews)) return false;
      }
    }

    // 6b. TransferCorridor pause guard for cross-venue arbitrage mandates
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

    // 7. Downstream PositionGroup imbalance / review cascade guard
    const groups = await objects.follow(mandate, 'positionGroups');
    for (const grp of groups) {
      if (grp.properties?.state === 'LegImbalanced') return false;
      const grpReviews = await objects.follow(grp.ref, 'reviews');
      if (hasUnresolvedReview(grpReviews)) return false;
    }

    return true;
  }

  const guardHandlers = {
    async CanCreateGovernanceRecord({ id }) {
      return typeof id === 'string' && id.length > 0 && !SOURCE_MIRROR_KEY_RE.test(id);
    },

    async ScenarioIsApprovedForMerge({ scenario, expectedRevision }, { objects }) {
      if (!scenario) return false;
      const doc = await tryRead(objects, { type: 'OntologyScenario', id: scenario });
      if (!doc) return false;
      const sp = doc.properties ?? {};
      if (sp.state !== 'open') return false;
      if (sp.reviewStatus !== 'approved') return false;
      if (typeof expectedRevision === 'number' && Number(sp.revision) !== expectedRevision) return false;
      return true;
    },

    async CanCreateLearningDirective({ directiveId, dataClassification, markings, supersededByRef }) {
      if (typeof directiveId !== 'string' || !directiveId || SOURCE_MIRROR_KEY_RE.test(directiveId)) return false;
      if (supersededByRef) return false;
      const m = sortedUniqueStringsGuard(markings);
      const c = sortedUniqueStringsGuard(dataClassification?.compartments);
      if (m.length !== c.length || m.some((v, idx) => v !== c[idx])) return false;
      return true;
    },

    async CanTransitionLearningDirectiveStatus({ directive, toStatus, supersededBy }, { objects }) {
      const doc = await tryRead(objects, directive);
      if (!doc) return false;
      const cur = doc.properties?.status;
      if (cur === 'archived') return false;
      if (cur === 'superseded' && toStatus === 'superseded') return false;
      if (toStatus === 'superseded') {
        if (!supersededBy || supersededBy.id === directive.id) return false;
        const supDoc = await tryRead(objects, supersededBy);
        if (!supDoc || supDoc.properties?.status === 'archived') return false;
      }
      return true;
    },

    async CanRecordProgramEvaluationAttestation({ program, conclusion, sealedEvaluationHash }, { objects }) {
      const doc = await tryRead(objects, program);
      if (!doc) return false;
      if (conclusion === 'meets_objectives' && !SHA256_RE.test(sealedEvaluationHash ?? '')) return false;
      return true;
    },

    async CanUpdateRiskPolicy({ riskPolicy, validFrom, validUntil }, { objects }) {
      if (!riskPolicy?.id || SOURCE_MIRROR_KEY_RE.test(riskPolicy.id)) return false;
      const doc = await tryRead(objects, riskPolicy);
      if (!doc) return false;
      const effFrom = validFrom ?? doc.properties?.validFrom;
      const effUntil = validUntil ?? doc.properties?.validUntil;
      if (effFrom && effUntil) {
        const fromMs = Date.parse(effFrom);
        const untilMs = Date.parse(effUntil);
        if (!Number.isFinite(fromMs) || !Number.isFinite(untilMs) || untilMs <= fromMs) return false;
      }
      return true;
    },

    async CanCreateTradingMandate({ mandateId, environment, initialState, targetMarketRefs = [], marginAccountRefs = [] }, { objects }) {
      if (typeof mandateId !== 'string' || !mandateId || SOURCE_MIRROR_KEY_RE.test(mandateId)) return false;
      if (isLiveEnvGuard(environment) && initialState && initialState !== 'Draft') return false;
      for (const mId of targetMarketRefs) {
        if (!(await tryRead(objects, { type: 'Market', id: mId }))) return false;
      }
      for (const aId of marginAccountRefs) {
        if (!(await tryRead(objects, { type: 'MarginAccount', id: aId }))) return false;
      }
      return true;
    },

    async CanUpdateTradingMandateConfig({ mandate, riskPolicy, targetMarketRefs, marginAccountRefs }, { objects }) {
      if (!mandate?.id || SOURCE_MIRROR_KEY_RE.test(mandate.id)) return false;
      const doc = await tryRead(objects, mandate);
      if (!doc) return false;
      if (!MUTABLE_MANDATE_CONFIG_STATES.has(doc.properties?.state)) return false;
      if (riskPolicy && !(await tryRead(objects, riskPolicy))) return false;
      for (const mId of targetMarketRefs ?? []) {
        if (!(await tryRead(objects, { type: 'Market', id: mId }))) return false;
      }
      for (const aId of marginAccountRefs ?? []) {
        if (!(await tryRead(objects, { type: 'MarginAccount', id: aId }))) return false;
      }
      return true;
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

    return evaluateMandateGatesGuard(mandate, mp, objects);
  },

  async MandateCanActivate({ mandate }, { objects }) {
    const doc = await tryRead(objects, mandate);
    if (!doc) return false;
    const mp = doc.properties;
    // Strict Machinery pre-state guard: closes Draft -> Activating four-eyes bypass!
    if (!isAllowedTransition('TradingMandate', 'ActivateMandate', mp.state, 'Activating')) return false;
    // Full TOCTOU gate re-verification under write lock!
    return evaluateMandateGatesGuard(mandate, mp, objects);
  },

  async MandateTransitionIsValid({ mandate, action, toState, receipt }, { objects }) {
    const doc = await tryRead(objects, mandate);
    if (!doc) return false;
    const mp = doc.properties;

    if (action === 'TransitionTradingMandate') {
      if (isLiveEnvGuard(mp.environment) && ['ShadowProbing', 'PaperSimulating'].includes(toState)) {
        return false;
      }
      return isAllowedTransition('TradingMandate', action, mp.state, toState);
    }

    const receiptActions = new Set([
      'RecordMandateActivated',
      'RecordMandateActivationFailed',
      'RecordMandateSuspended',
      'RecordMandateRetired',
    ]);
    if (receiptActions.has(action)) {
      const targetState = action === 'RecordMandateActivated'
        ? resolveActivatedTargetState(mp.environment)
        : toState;
      if (!isAllowedTransition('TradingMandate', action, mp.state, targetState)) return false;
      if (action === 'RecordMandateActivated' && targetState === 'LiveGuarded') {
        const policy = mp.riskPolicyRef
          ? await tryRead(objects, { type: 'RiskPolicy', id: mp.riskPolicyRef })
          : null;
        if (!policy || !isRiskPolicyActiveGuard(policy.properties) || !policy.properties?.allowLiveExecution) {
          return false;
        }
      }
      if (receipt) {
        const recDoc = await tryRead(objects, receipt);
        if (!recDoc) return false;
        const lastRecDoc = mp.lastReceiptRef && mp.lastReceiptRef !== receipt.id
          ? await tryRead(objects, { type: 'ExecutionReceipt', id: mp.lastReceiptRef })
          : null;
        if (!receiptMatchesActionGuard(action, recDoc.properties, mandate.id, mp, lastRecDoc?.properties)) {
          return false;
        }
      }
      return true;
    }

    return isAllowedTransition('TradingMandate', action, mp.state, toState);
  },

  async StudyTransitionIsValid({ study, toState }, { objects, principal }) {
    const doc = await tryRead(objects, study);
    if (!doc) return false;
    const fromState = doc.properties?.state;
    if (!isAllowedTransition('Study', 'AdvanceStudyState', fromState, toState)) return false;
    if (fromState === 'AwaitingPlanApproval' && (toState === 'Executing' || toState === 'RunningOnCloud')) {
      const approver = principal?.actorOwner ?? principal?.owner;
      const owner = doc.properties?.owner;
      if (!approver || approver.startsWith('org:')) return false;
      if (owner && approver === owner) return false;
    }
    return true;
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

  async MandateHeartbeatIsValid(
    { mandate, operationId, observedState, observedAt, observedDigest, evidenceDigest, verifiedSource },
    { objects },
  ) {
    if (!mandate?.id || SOURCE_MIRROR_KEY_RE.test(mandate.id)) return false;
    if (!SHA256_RE.test(evidenceDigest ?? '')) return false;
    if (observedDigest !== undefined && !SHA256_RE.test(observedDigest)) return false;
    if (!['active', 'suspended', 'retired', 'unknown'].includes(observedState)) return false;
    if (!operationId || FORBIDDEN_RECEIPT_PREFIX_RE.test(operationId)) return false;
    if (!ALLOWED_RECEIPT_PREFIX_RE.test(operationId) || !/(?:HeartbeatMandate|heartbeat)/i.test(operationId)) {
      return false;
    }
    if (!verifiedSource || typeof verifiedSource !== 'string' || FORBIDDEN_RECEIPT_PREFIX_RE.test(verifiedSource)) {
      return false;
    }
    const obsMs = Date.parse(observedAt ?? '');
    const nowMs = Date.now();
    if (!Number.isFinite(obsMs) || obsMs > nowMs + 300_000) return false;
    const doc = await tryRead(objects, mandate);
    if (!doc) return false;
    const mp = doc.properties ?? {};
    if (!['ShadowProbing', 'PaperSimulating', 'LiveGuarded'].includes(mp.state)) return false;
    if (mp.desiredState !== 'active') return false;
    if (mp.observedAt) {
      const prevMs = Date.parse(mp.observedAt);
      if (Number.isFinite(prevMs) && obsMs < prevMs) return false;
    }
    return true;
  },

  async DecisionOutcomeIsVerifiable({ decision, observation }, { objects }) {
    const d = await tryRead(objects, decision);
    const o = await tryRead(objects, observation);
    if (!d || !o) return false;
    const dp = d.properties ?? {};
    const op = o.properties ?? {};
    const openStates = new Set(['pending_observation', 'ready_for_review']);
    if (!openStates.has(dp.state)) return false;
    if (dp.outcome != null) return false;
    if (op.decisionId !== decision.id) return false;
    if (dp.approvedAt && dp.verifyBy) {
      const obsMs = Date.parse(op.observedAt);
      const appMs = Date.parse(dp.approvedAt);
      const verMs = Date.parse(dp.verifyBy);
      if (!Number.isFinite(obsMs) || !Number.isFinite(appMs) || !Number.isFinite(verMs)) return false;
      if (obsMs < appMs || obsMs > verMs) return false;
    }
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
